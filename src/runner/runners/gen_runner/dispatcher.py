import threading
import json
import time
import logging
import redis

logger = logging.getLogger(__name__)

class TaskDispatcher:
    def __init__(self, 
                 redis_client: redis.StrictRedis,
                 pending_key: str,      # 待处理队列 (入口)
                 ready_key: str,        # 就绪队列 (出口 -> 给Worker消费)
                 processing_key: str,   # 处理中队列
                 quota_key: str,        # 用户配额 Hash表 Key
                 user_max: int,         # 单用户最大并发数
                 shutdown_event: threading.Event,
                 db=None):              # 数据库连接（用于更新任务状态）
        
        self.redis = redis_client
        self.pending_key = pending_key
        self.ready_key = ready_key
        self.processing_key = processing_key
        self.quota_key = quota_key
        self.user_max = user_max
        self.shutdown_event = shutdown_event
        self.db = db
        
        # 创建调度线程
        self._thread = threading.Thread(target=self._run_loop, name="Dispatcher-Thread", daemon=False)

    def start(self):
        """启动调度线程（启动前先恢复配额）"""
        self._recover_quotas()
        logger.info(f"🚦 [Dispatcher] 启动 | 限制: {self.user_max}/用户")
        self._thread.start()

    def join(self):
        """等待线程结束"""
        if self._thread.is_alive():
            self._thread.join()
    
    def release_quota(self, user_name: str):
        """释放用户配额（供 Worker 调用）
        
        功能：
        1. 减少用户配额计数
        2. 如果配额降为0或负数，删除该用户记录（避免表爆炸）
        
        返回：
        - 释放后的配额值（如果已删除则返回0）
        """
        try:
            new_val = self.redis.hincrby(self.quota_key, user_name, -1)
            
            # 配额降为0或负数，删除键值对
            if new_val <= 0:
                self.redis.hdel(self.quota_key, user_name)
                logger.info(f"📉 [Dispatcher] {user_name} 配额已清零并删除")
                return 0
            else:
                logger.info(f"📉 [Dispatcher] {user_name} 释放配额 (当前: {new_val}/{self.user_max})")
                return new_val
        except Exception as e:
            logger.error(f"❌ [Dispatcher] 释放配额失败: {e}")
            raise

    # 暂未使用，后续扩展使用
    def get_status(self):
        """获取调度器状态（用于监控）"""
        # 获取所有用户的配额使用情况
        all_quotas = self.redis.hgetall(self.quota_key)
        pending_size = self.redis.llen(self.pending_key)
        ready_size = self.redis.llen(self.ready_key)
        
        return {
            'pending_queue_size': pending_size,
            'ready_queue_size': ready_size,
            'user_quotas': all_quotas,
            'is_alive': self._thread.is_alive()
        }

    # 这里是因为要经常重启容器，手动删除一个个ready队列任务太麻烦
    # 如果服务器长期不断运行，可以考虑去掉这个功能
    def _recover_quotas(self):
        """恢复配额状态
        
        配额语义：quota[user] = ready_queue 中该用户任务数 + processing_queue 中该用户任务数
        
        启动时需要做的事：
        1. 统计 ready_queue 中每个用户的任务数
        2. 将 processing_queue 中的遗留任务全部标记为 failed（假设是 Worker 异常退出导致），然后清空队列
        3. 重建配额（只计算 ready_queue，因为 processing_queue 已清空）
        """
        logger.info("🔍 [Dispatcher] 启动检查，重建配额状态...")
        
        # 1. 清空配额（准备重新计算）
        self.redis.delete(self.quota_key)
        
        # 2. 统计 ready_queue 中每个用户的任务数
        ready_tasks = self.redis.lrange(self.ready_key, 0, -1)
        user_counts = {}
        
        for task_json in ready_tasks:
            try:
                task_data = json.loads(task_json)
                user_name = task_data.get('user_name', 'unknown')
                user_counts[user_name] = user_counts.get(user_name, 0) + 1
            except Exception as e:
                logger.error(f"❌ 解析 ready_queue 任务失败: {e}")
        
        logger.info(f"📊 Ready 队列统计: {user_counts}")
        
        # 3. 处理 processing_queue 中的遗留任务，标记为 failed 并清空队列
        # 需要检测是不是failed状态，如果是running更新为failed
        processing_tasks = self.redis.lrange(self.processing_key, 0, -1)
        
        if processing_tasks:
            logger.warning(f"⚠️ 发现 {len(processing_tasks)} 个遗留任务（Worker 异常退出导致）")
            
            for task_json in processing_tasks:
                try:
                    task_data = json.loads(task_json)
                    user_name = task_data.get('user_name', 'unknown')
                    task_id = task_data.get('task_id', 'unknown')
                    
                    # 从 processing 队列中删除
                    self.redis.lrem(self.processing_key, 0, task_json)
                    
                    # 更新数据库任务状态为 aborted（如果有数据库连接）
                    # 这里复用之前的 TCBOperator 逻辑
                    if self.db is not None:
                        try:
                            from runners.gen_runner.gen_dboperator import TCBOperator
                            tcb_op = TCBOperator(self.db, user_name)
                            current_status = tcb_op.get_status(task_id)
                            if current_status == 'running':
                                logger.info(f"🔄 任务 {task_id} ({user_name}) 状态异常，正在更新为 failed")
                                tcb_op.set_status(task_id, 'failed')
                                tcb_op.add_error(task_id, 'Worker 异常退出，任务标记失败')
                                logger.info(f"❌ 任务 {task_id} ({user_name}) 已标记为 failed")
                            else:
                                logger.info(f"ℹ️ 任务 {task_id} ({user_name}) 当前状态为 {current_status}，无需删除")
                        except Exception as db_err:
                            logger.error(f"❌ 更新任务状态失败: {db_err}")
                    else:
                        logger.warning(f"⚠️ 任务 {task_id} ({user_name}) 已从队列删除，但无法更新数据库状态（未提供 db 连接）")
                    
                except Exception as e:
                    logger.error(f"❌ 处理遗留任务失败: {e}")
        else:
            logger.info("✅ 无遗留任务")
        
        # 4. 重建配额（只计算 ready_queue，因为 processing_queue 已清空）
        for user_name, count in user_counts.items():
            self.redis.hset(self.quota_key, user_name, count)
        
        logger.info(f"✅ 配额已重建: {user_counts}")
    
    def _run_loop(self):
        """核心调度循环"""
        while not self.shutdown_event.is_set():
            try:
                # 遍历 pending 队列，找到第一个配额未满的任务
                dispatched = self._try_dispatch_from_pending()
                
                if not dispatched:
                    # 没有可调度的任务，休眠一下避免空转
                    time.sleep(0.5)

            except redis.exceptions.ConnectionError:
                logger.error("❌ [Dispatcher] Redis 连接失败，5秒后重试...")
                time.sleep(5)
            except Exception as e:
                logger.error(f"❌ [Dispatcher] 循环异常: {e}", exc_info=True)
                time.sleep(1)

    def _try_dispatch_from_pending(self):
        """从 pending 队列中尝试调度一个任务
        
        配额说明：
        - 配额 = ready_queue 中的任务数 + processing_queue 中的任务数
        - Dispatcher 分配任务时 quota++（任务进入 ready_queue）
        - Worker 开始处理时不变（任务从 ready_queue 移到 processing_queue）
        - Worker 完成任务时 quota--（任务从 processing_queue 移除）
        
        返回：
        - True: 成功调度一个任务
        - False: pending队列为空或所有用户配额都满
        """
        try:
            # 1. 获取 pending 队列的所有任务（不删除）
            pending_tasks = self.redis.lrange(self.pending_key, 0, -1)
            
            if not pending_tasks:
                return False  # 队列为空
            
            # 2. 遍历任务，找到第一个配额未满的
            for task_json_str in pending_tasks:
                try:
                    task_data = json.loads(task_json_str)
                    user_name = task_data.get('user_name', 'unknown')
                    task_id = task_data.get('task_id', 'unknown')
                    
                    # 3. 检查该用户的当前配额（新用户返回0）
                    current_quota = int(self.redis.hget(self.quota_key, user_name) or 0)
                    
                    if current_quota < self.user_max:
                        # 4. 配额未满：从 pending 删除该任务
                        removed = self.redis.lrem(self.pending_key, 1, task_json_str)
                        
                        if removed == 0:
                            # 任务已被其他线程处理，跳过
                            # 比如用户手动删除ready队列任务
                            continue
                        
                        # 5. 移到 ready 队列
                        self.redis.lpush(self.ready_key, task_json_str)
                        
                        # 6. 自动创建/更新配额
                        new_quota = self.redis.hincrby(self.quota_key, user_name, 1)
                        
                        logger.info(f"✅ [调度] {user_name} 任务 {task_id} -> Ready队列 (配额: {new_quota}/{self.user_max})")
                        return True  # 成功调度一个任务
                    else:
                        # 配额已满，跳过该用户，继续检查下一个任务
                        logger.debug(f"⏳ [跳过] {user_name} 配额已满 ({current_quota}/{self.user_max})，任务 {task_id} 留在 pending")
                        continue
                
                except json.JSONDecodeError:
                    logger.error(f"🗑️ [丢弃] 无法解析的任务: {task_json_str}")
                    # 删除无效任务
                    self.redis.lrem(self.pending_key, 1, task_json_str)
                    continue
                except Exception as e:
                    logger.error(f"❌ [处理失败] 任务处理异常: {e}")
                    continue
            
            # 所有任务的用户配额都满了
            return False
        
        except Exception as e:
            logger.error(f"❌ [Dispatcher] 调度异常: {e}", exc_info=True)
            return False