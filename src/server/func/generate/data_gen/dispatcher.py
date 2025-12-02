import threading, json, time, logging, redis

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
                 db=None,
                 init_reids: bool = True):              # 数据库连接（用于更新任务状态）
        
        self.redis = redis_client
        self.pending_key = pending_key
        self.ready_key = ready_key
        self.processing_key = processing_key
        self.quota_key = quota_key
        self.user_max = user_max
        self.shutdown_event = shutdown_event
        self.db = db
        self.init_redis = init_reids
        
        # 创建调度线程
        self._thread = threading.Thread(target=self._run_loop, name="Dispatcher-Thread", daemon=False)

    def start(self):
        """启动调度线程（启动前先恢复配额）"""
        logger.info(f"🚦 [Dispatcher] 启动 | 限制: {self.user_max}/用户")
        
        if self.init_redis:
            self._init_redis_data()
            
        self._thread.start()
        
    def _init_redis_data(self):
        """新增：Redis数据初始化（清空所有关联的队列和配额表）"""
        logger.info("🧹 [Dispatcher] 开始初始化Redis数据（清空历史队列和配额）...")
        try:
            # 1. 清空3个任务队列（pending/ready/processing）
            queues = [self.pending_key, self.ready_key, self.processing_key]
            for queue_key in queues:
                deleted = self.redis.delete(queue_key)
                if deleted > 0:
                    logger.info(f"✅ 清空队列 {queue_key}（删除 {deleted} 个键）")
                else:
                    logger.info(f"✅ 队列 {queue_key} 原本为空，无需清空")
            
            # 2. 清空用户配额表
            quota_deleted = self.redis.delete(self.quota_key)
            if quota_deleted > 0:
                logger.info(f"✅ 清空配额表 {self.quota_key}（删除 {quota_deleted} 个键）")
            else:
                logger.info(f"✅ 配额表 {self.quota_key} 原本为空，无需清空")
            
            logger.info("✅ [Dispatcher] Redis数据初始化完成")
        except redis.exceptions.ConnectionError:
            logger.error("❌ [Dispatcher] Redis连接失败，初始化终止！", exc_info=True)
            raise  # 初始化失败直接终止启动，避免脏数据运行
        except Exception as e:
            logger.error("❌ [Dispatcher] Redis数据初始化异常！", exc_info=True)
            raise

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
                        self._change_tcb_status(user_name, task_data['slot_id'], "ready")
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
        
    def _change_tcb_status(self, user_name: str, slot_id: int, status: str):
        collection = self.db['init']
        update_result = collection.update_one(
            # 过滤条件：1. 匹配用户名 2. 匹配 task_slots 中 slot_id = target_slot_id 的元素
            {
                "name": user_name,
                "task_slots.slot_id": slot_id  # 数组元素匹配
            },
            # 更新操作：将匹配到的数组元素的 status 设为 "ready"
            {
                "$set": {
                    "task_slots.$.status": "ready"  # $ 是数组定位符，指向匹配到的第一个元素
                }
            }
        )
        
        # 2. 检查更新结果
        if update_result.modified_count == 1:
            logger.info(f"✅ 成功将 slot_id={slot_id} 的状态修改为 ready")
            # 3. 可选：查询更新后的文档，返回修改后的槽位信息
            user_doc = collection.find_one(
                {"name": user_name},
                {"task_slots": {"$elemMatch": {"slot_id": slot_id}}}  # 只返回匹配的槽位
            )
            return user_doc["task_slots"][0] if user_doc else None
        elif update_result.matched_count == 0:
            logger.info(f"❌ 未找到用户 {user_name} 的 slot_id={slot_id}（可能不存在）")
            return None
        else:
            logger.info(f"⚠️  未修改任何数据（slot_id={slot_id} 状态已为 ready）")
            return None