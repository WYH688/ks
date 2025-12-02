import redis, json, threading, os, time, sys, logging
from conf import REDIS_HOST, REDIS_PORT, NUM_WORKERS, REDIS_QUEUE_KEY, REDIS_PROCESSING_KEY, REDIS_PASSWORD
from conf import REDIS_PENDING_KEY, REDIS_QUOTA_KEY, USER_MAX
from data_model import UserGenRequest
from runners.gen_runner.gen_runner import run_datagen_async
import asyncio

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)


# 连接同一网络内的Redis容器
redis_client = redis.StrictRedis(
    host=REDIS_HOST,  # 必须是Redis容器的名称（而非localhost或IP）
    port=REDIS_PORT,        # Redis容器的内部端口（默认6379，与启动时一致）
    decode_responses=True,  # 自动解码为字符串
    # db=0,             # 数据库编号（默认0）
    password=REDIS_PASSWORD
)

logger.info(f"Redis 配置: HOST={REDIS_HOST}, PORT={REDIS_PORT}, KEY={REDIS_QUEUE_KEY}")

def release_quota(user_name: str, redis_client, quota_key=REDIS_QUOTA_KEY, user_max=USER_MAX):
        """释放用户配额（供 Worker 调用）
        功能：
        1. 减少用户配额计数
        2. 如果配额降为0或负数，删除该用户记录（避免表爆炸）
        
        返回：
        - 释放后的配额值（如果已删除则返回0）
        """
        try:
            new_val = redis_client.hincrby(quota_key, user_name, -1)
            
            # 配额降为0或负数，删除键值对
            if new_val <= 0:
                redis_client.hdel(quota_key, user_name)
                logger.info(f"📉 [Dispatcher] {user_name} 配额已清零并删除")
                return 0
            else:
                logger.info(f"📉 [Dispatcher] {user_name} 释放配额 (当前: {new_val}/{user_max})")
                return new_val
        except Exception as e:
            logger.error(f"❌ [Dispatcher] 释放配额失败: {e}")
            raise

def datagen_worker(worker_id: int):
    """
    Worker 线程 - 只负责消费任务
    执行调度
    """
    logger.info(f"🚀 [Worker-{worker_id}] 启动，开始监听 Redis 任务队列...")

    while not shutdown_event.is_set():
        try:
            # 配额说明：
            # - ready_queue (REDIS_QUEUE_KEY): Dispatcher 分配的、等待 Worker 处理的任务
            # - processing_queue (REDIS_PROCESSING_KEY): Worker 正在处理的任务
            # - quota_key: 记录每个用户在这两个队列中的总任务数
            
            # 从 ready 队列移到 processing 队列（原子操作，不影响配额）
            task_json = redis_client.brpoplpush(REDIS_QUEUE_KEY, REDIS_PROCESSING_KEY, timeout=1)
            if not task_json:
                continue
                
            # 解析任务数据
            task_data = json.loads(task_json)
            user_name = task_data['user_name']
            task_id = task_data['task_id']
            
            logger.info(f"📦 [Worker-{worker_id}] 获取任务（来自用户{user_name}）: {task_id}")
        
            # 4: 使用 try-finally 确保配额一定被释放
            try:
                gen_request = UserGenRequest(**task_data['gen_config'])
                # 这里构建了一个新的类BatchGenerator_async，要切回去，修改一下名字即可
                gen_status, gendb = asyncio.run(run_datagen_async(gen_request, task_id, task_type=task_data['task_type']))  # 异步请求,使用asyncio.run执行异步函数
                
                # 执行所有后台任务（等待 batch_pool 完成）
                logger.info(f"🔄 [Worker-{worker_id}] 执行后台任务: {task_id}")
                
                # 处理成功：删除处理中队列的任务
                redis_client.lrem(REDIS_PROCESSING_KEY, 0, task_json)
                logger.info(f"✅ [Worker-{worker_id}] 后台任务执行完成: {task_id}")
                
                # 从数据库读取最终任务状态（测试用，后面删除）
                try:
                    final_status = gendb.tcb_op.get_status(task_id)
                    err_code = gendb.tcb_op.get_field(task_id,'error_code')
                    
                    logger.info(f"✅ [Worker-{worker_id}] 用户{user_name}的任务完成: {task_id}, 最终状态: {final_status}, 错误码: {err_code}")
                    
                except Exception as e:
                    logger.warning(f"⚠️ [Worker-{worker_id}] 无法获取最终状态: {e}, 初始状态: {gen_status}")
                    logger.info(f"✅ [Worker-{worker_id}] 任务完成: {task_id}, 状态: {gen_status}")
            
            finally:
                # 关键：任务完成后，从 processing_queue 移除 + 释放配额
                try:
                    release_quota(user_name, redis_client)
                except Exception as e:
                    logger.error(f"❌ [Worker-{worker_id}] 释放配额失败: {e}")
            
            
        except Exception as e:
            logger.error(f"❌ [Worker-{worker_id}] 异常: {e}", exc_info=True)

            # 任务失败，删除当前处理中任务的记录 + 释放配额
            try:
                redis_client.lrem(REDIS_PROCESSING_KEY, 0, task_json)
                # 调度器释放配额，如果配额为0会自动删除键值对
                release_quota(user_name, redis_client)
            except Exception as e:
                logger.error(f"❌ [Worker-{worker_id}] 清理失败任务失败: {e}")

            time.sleep(3)

if __name__ == "__main__":
    logger.info(f"启动 {NUM_WORKERS} 个 Worker 线程...")
    
    # 创建退出事件
    shutdown_event = threading.Event()
    
    # # 启动多个 Worker 线程
    for i in range(NUM_WORKERS):
        worker_thread = threading.Thread(
            target=datagen_worker,
            args=(i + 1,),
            daemon=True
        )
        worker_thread.start()
    
    # 保持主线程运行，直到收到终止信号（非sleep方法，不占用CPU）
    try:
        logger.info("✅ 所有 Worker 线程已启动，等待任务...")
        shutdown_event.wait()  # 阻塞等待，不消耗 CPU
    except KeyboardInterrupt:
        logger.info("⚠️ 收到 Ctrl+C，正在关闭...")
        shutdown_event.set()
    except Exception as e:
        logger.error(f"❌ 主线程异常: {e}")
        shutdown_event.set()
    finally:
        logger.info("✅ Worker 服务已停止")