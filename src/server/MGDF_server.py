import uvicorn, json, threading, redis, pymongo
from multiprocessing import Process, Manager
from fastapi import FastAPI
from fastapi.routing import APIRoute


from dependencies import SERVER_PORT, SERVER_HOST, get_db, REDIS_CONFIG, MONGO_DB_CONFIG, REDIS_PENDING_KEY, REDIS_QUEUE_KEY, REDIS_PROCESSING_KEY, REDIS_QUOTA_KEY, USER_MAX

# from bson import json_util
from pydantic import BaseModel
from typing import Dict
from common import router_common
from func.user.user import router_user
from func.file.store import router_store
from func.generate.generate_api import router_generate
from func.generate.data_gen.dispatcher import TaskDispatcher
from func.datamanager.datamanager_api import router_datamanager
from func.analysis.analysis_api import router_analysis

app = FastAPI()

app.include_router(router_common)
app.include_router(router_user)
app.include_router(router_store)
app.include_router(router_generate)
app.include_router(router_datamanager)
app.include_router(router_analysis)

class DBRequest(BaseModel):
    db_name: str
    coll_name: str
    
class DBData(BaseModel):
    db_name: str
    coll_name: str
    db_data: dict

@app.get("/")
def read_root():
    return {"Hello": "World"}

def init_dispatcher_resources():
    """给 dispatcher 进程单独初始化 Redis/DB 连接（关键！）"""
    # 每个进程必须用独立的连接，不能共享主进程的 redis_client/db
    redis_client = redis.StrictRedis(**REDIS_CONFIG)
    mongo_client = pymongo.MongoClient(MONGO_DB_CONFIG)  # 替换为你的 DB 连接逻辑
    db = mongo_client.XRDF
    return redis_client, mongo_client, db

if __name__ == "__main__":
    # 1. 初始化跨进程退出事件（必须用 Manager.Event()，不能用 threading.Event()）
    manager = Manager()
    shutdown_event = manager.Event()

    # 2. 初始化 dispatcher 进程的独立资源（避免和 uvicorn 进程共享连接）
    dispatcher_redis, dispatcher_mongo_client,dispatcher_db = init_dispatcher_resources()

    # 3. 创建并启动 dispatcher 独立进程
    dispatcher_process = Process(
        target=TaskDispatcher(
            redis_client=dispatcher_redis,
            pending_key=REDIS_PENDING_KEY,
            ready_key=REDIS_QUEUE_KEY,
            processing_key=REDIS_PROCESSING_KEY,
            quota_key=REDIS_QUOTA_KEY,
            user_max=USER_MAX,
            shutdown_event=shutdown_event,
            db=dispatcher_db
        ).start  # 确保 TaskDispatcher 有 run() 方法（循环执行调度逻辑）
    )
    dispatcher_process.start()
    print(f"dispatcher 进程启动，PID: {dispatcher_process.pid}")
    
    # 4. 启动 uvicorn 多进程（workers=4，reload=False）
    try:
        uvicorn.run(
            "MGDF_server:app",
            host=SERVER_HOST,
            port=int(SERVER_PORT),
            reload=False,
            workers=4
        )
    finally:
        # 5. uvicorn 退出后（如 Ctrl+C、进程终止），优雅停止 dispatcher 进程
        print("开始停止 dispatcher 进程...")
        shutdown_event.set()
        dispatcher_process.join(timeout=10)  # 等待 10 秒，避免卡死
        if dispatcher_process.is_alive():
            print("dispatcher 进程未正常退出，强制终止")
            dispatcher_process.terminate()
        
        # 关闭 dispatcher 进程的资源连接
        dispatcher_redis.close()
        dispatcher_mongo_client.close()
        print("dispatcher 进程已停止")
