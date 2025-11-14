import redis, json, threading, os, time, sys, logging
from conf import REDIS_HOST, REDIS_PORT, NUM_WORKERS, REDIS_QUEUE_KEY, REDIS_PROCESSING_KEY, REDIS_DEAD_KEY
from data_model import UserGenRequest
from runners.gen_runner.gen_runner import run_datagen
from runners.gen_runner.gen_dboperator import GenDBOperator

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
    # 如果Redis设置了密码，需添加：
    # password='你的Redis密码'
)
logger.info(f"Redis 配置: HOST={REDIS_HOST}, PORT={REDIS_PORT}, KEY={REDIS_QUEUE_KEY}")

class SyncBackgroundTasks:
    """同步版本的 BackgroundTasks,直接执行任务并等待完成"""
    def __init__(self):
        self.tasks = []
    
    def add_task(self, func, *args, **kwargs):
        """记录任务,后续执行"""
        # 没有await方法，是同步执行的
        self.tasks.append((func, args, kwargs))
    
    def execute_all(self):
        """执行所有任务并等待完成"""
        for func, args, kwargs in self.tasks:
            func(*args, **kwargs)

def datagen_worker(worker_id: int):
    """Worker 线程 - 只负责消费任务"""
    logger.info(f"🚀 [Worker-{worker_id}] 启动，开始监听 Redis 任务队列...")

    # 这里就设置为true, 主线程退出就好了
    while not shutdown_event.is_set():
        try:
            # 从主队列移到处理中队列（原子操作）
            task_json = redis_client.rpoplpush(REDIS_QUEUE_KEY, REDIS_PROCESSING_KEY)
            if not task_json:
                time.sleep(1)  # 空队列时短暂休眠，避免频繁轮询
                continue
            # 注意生成任务数据库操作第一步会出实话任务数据结构，所以一定不能任意放置
            # 解析json
            task_data = json.loads(task_json)
            
            logger.info(f"📦 [Worker-{worker_id}] 获取任务（来自用户{task_data['user_name']}）: {task_data['task_id']}")
            
            # 创建同步版本的 BackgroundTasks
            sync_bg_tasks = SyncBackgroundTasks()
            
            gen_request = UserGenRequest(**task_data['gen_config'])
            gen_status, gendb = run_datagen(gen_request, sync_bg_tasks) # 同步请求
            
            # 执行所有后台任务（等待 batch_pool 完成）
            logger.info(f"🔄 [Worker-{worker_id}] 执行后台任务: {task_data['task_id']}")
            
            sync_bg_tasks.execute_all()
                        # 处理成功：删除处理中队列的任务
            redis_client.lrem(REDIS_PROCESSING_KEY, 0, task_json)
            logger.info(f"✅ [Worker-{worker_id}] 后台任务执行完成: {task_data['task_id']}")
            
            # 从数据库读取最终任务状态（测试用，后面删除）
            try:
                final_status = gendb.db_status_get('status')
                err_code = gendb.db_status_get('err_code')
                # err_message = gendb.db_status_get('message')
                
                logger.info(f"✅ [Worker-{worker_id}] 用户{task_data['user_name']}的任务完成: {task_data['task_id']}, 最终状态: {final_status}, 错误码: {err_code}")
                
            except Exception as e:
                logger.warning(f"⚠️ [Worker-{worker_id}] 无法获取最终状态: {e}, 初始状态: {gen_status}")
                logger.info(f"✅ [Worker-{worker_id}] 任务完成: {task_data['task_id']}, 状态: {gen_status}")
            
            
        except Exception as e:
            logger.error(f"❌ [Worker-{worker_id}] 异常: {e}", exc_info=True)
            # 处理失败：移到死信队列（或主队列重试，视业务需求）
            redis_client.lrem(REDIS_PROCESSING_KEY, 0, task_json)
            redis_client.rpush(REDIS_DEAD_KEY, task_json)  # 死信队列用于人工排查
            time.sleep(3)

if __name__ == "__main__":
    logger.info(f"启动 {NUM_WORKERS} 个 Worker 线程...")
    
    # 创建退出事件
    shutdown_event = threading.Event()
    
    # 启动多个 Worker 线程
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