# dependencies.py
# import re, torch
import requests, json
# from transformers import NougatProcessor, VisionEncoderDecoderModel

from pymongo import MongoClient
from fastapi import Depends

import os
SERVER_PORT = os.getenv("SERVER_PORT", 10002)
SERVER_HOST = os.getenv("SERVER_HOST", '0.0.0.0')

PAGE_LIMIT=2000
GEN_STORE_THREASHOLD = 5000

# client = MongoClient('mongodb://admin:123@mongodb:27017/')
# client = MongoClient('mongodb://admin:123@192.168.5.120:17017/')
import os
# MongoDB 配置（含容器名）
# MONGO_NAME=mongodb_test  # 容器名变量
# MONGO_USER=admin
# MONGO_PASSWORD=123
# MONGO_PORT=27017
# MONGO_LOCAL_PORT=17018 # 11-4 pxh添加
# MONGO_HOST=${MONGO_NAME}  # 数据库连接地址 = 容器名（关键：桥接网络支持容器名解析）
# 从环境变量读取 MongoDB 配置
MONGO_HOST = os.getenv('MONGO_HOST', 'mongodb_test')  # 默认值兜底
MONGO_PORT = os.getenv('MONGO_PORT', '27017')
MONGO_USER = os.getenv('MONGO_USER', 'admin')
MONGO_PASS = os.getenv('MONGO_PASS', '123')
MONGO_DB = os.getenv('MONGO_DB', 'admin')
# MONGO_HOST = os.getenv('MONGO_HOST', 'localhost')  # 默认值兜底
# MONGO_PORT = os.getenv('MONGO_PORT', '27017')
# MONGO_USER = os.getenv('MONGO_USER', 'admin')
# MONGO_PASS = os.getenv('MONGO_PASS', '123')
# MONGO_DB = os.getenv('MONGO_DB', 'admin')

# 动态构建连接字符串
client = MongoClient(f'mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}')

# 数据库
def get_db():
    return client.XRDF

def deprecated_info(old_name, new_name, deadline=''):
    print(f"[ Deprecated ] 函数{old_name}将在后期被删除，请使用新函数{new_name}替代! deadline:{deadline}")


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