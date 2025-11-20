import requests, json
from pymongo import MongoClient
from conf import MONGO_USER, MONGO_PASS, MONGO_HOST, MONGO_PORT, MONGO_DB

MAX_TASK_SLOTS=10


# 动态构建连接字符串
client = MongoClient(f'mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}')

# 数据库
def get_db():
    return client.XRDF

def deprecated_info(old_name, new_name, deadline=''):
    print(f"[ Deprecated ] 函数{old_name}将在后期被删除，请使用新函数{new_name}替代! deadline:{deadline}")