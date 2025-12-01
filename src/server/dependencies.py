import requests, json, redis
from pymongo import MongoClient
from fastapi import Depends

import os
SERVER_PORT = os.getenv("SERVER_PORT", 10002)
SERVER_HOST = os.getenv("SERVER_HOST", '0.0.0.0')

PAGE_LIMIT=2000
GEN_STORE_THREASHOLD = 5000

# 全局配置常量
MAX_TASK_SLOTS = int(os.getenv("MAX_TASK_SLOTS", 10))  # 最大任务槽位数    # 最多N个任务TCB总数
MAX_CONCURRENT_TASKS = int(os.getenv("MAX_CONCURRENT_TASKS", 3))  # 最大任务槽位数 # 最多K个同时运行的任务
import os

# 从环境变量读取 MongoDB 配置
MONGO_HOST = os.getenv('MONGO_HOST', 'mongodb_test')  # 默认值兜底
MONGO_PORT = os.getenv('MONGO_PORT', '27017')
MONGO_USER = os.getenv('MONGO_USER', 'admin')
MONGO_PASS = os.getenv('MONGO_PASS', '123')
MONGO_DB = os.getenv('MONGO_DB', 'admin')

# 动态构建连接字符串
client = MongoClient(f'mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}')

# 数据库
def get_db():
    return client.XRDF

def deprecated_info(old_name, new_name, deadline=''):
    print(f"[ Deprecated ] 函数{old_name}将在后期被删除，请使用新函数{new_name}替代! deadline:{deadline}")

# Redis 服务配置
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "redis123") 
# 队列名字
REDIS_QUEUE_KEY = os.getenv("REDIS_QUEUE_KEY", "datagen:task_queue")  # ready_queue（Worker 消费）
REDIS_PENDING_KEY = os.getenv("REDIS_PENDING_KEY", "datagen:pending_queue")  # pending_queue（Dispatcher 调度）
REDIS_QUOTA_KEY = os.getenv("REDIS_QUOTA_KEY", "datagen:user_quota")

# 连接同一网络内的Redis容器
redis_client = redis.StrictRedis(
    host=REDIS_HOST,  # 必须是Redis容器的名称（而非localhost或IP）
    port=REDIS_PORT,        # Redis容器的内部端口（默认6379，与启动时一致）
    db=0,             # 数据库编号（默认0）
    decode_responses=True,  # 自动解码为字符串
    # 如果Redis设置了密码，需添加：
    # password='你的Redis密码'
    password=REDIS_PASSWORD
)
# 加载向量模型
class CustomEmbeddings:
    def __init__(self, url, timeout):
        self.url = url
        self.timeout = timeout

    def embed_query(self, text, **kwargs):
        data = {
            "text": [text],
            **kwargs 
        }
        response = json.loads(requests.post(self.url, json=data, timeout=self.timeout).text)
        return response['data']['embedding'][0]