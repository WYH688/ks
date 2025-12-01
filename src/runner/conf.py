import os 

# Redis 配置
REDIS_HOST = os.getenv("REDIS_HOST", "my-redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
NUM_WORKERS = int(os.getenv("NUM_WORKERS", 10))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "redis123")  # 密码（可选）

REDIS_QUEUE_KEY = os.getenv("REDIS_QUEUE_KEY", "datagen:task_queue")
REDIS_PROCESSING_KEY = os.getenv("REDIS_PROCESSING_KEY", "datagen:processing_queue")
REDIS_DEAD_KEY = os.getenv("REDIS_DEAD_KEY", "datagen:dead_queue")
REDIS_PENDING_KEY = os.getenv("REDIS_PENDING_KEY", "datagen:pending_queue")
REDIS_QUOTA_KEY = os.getenv("REDIS_QUOTA_KEY", "datagen:user_quota")
USER_MAX = int(os.getenv("USER_MAX", 4))  # 单用户最大并发数

# 定义MongoDB配置变量
MONGO_HOST = os.getenv('MONGO_HOST', 'mongodb_test')  # 默认值兜底
MONGO_PORT = os.getenv('MONGO_PORT', '27017')
MONGO_USER = os.getenv('MONGO_USER', 'admin')
MONGO_PASS = os.getenv('MONGO_PASSWORD', '123')
MONGO_DB = os.getenv('MONGO_DB', 'admin')

import random, copy, sys, json, re, os, logging
import pandas as pd
from dataclasses import dataclass, field
from typing import Literal, Optional
