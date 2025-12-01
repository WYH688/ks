import time
from datetime import datetime
from abc import ABC, abstractmethod
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from dependencies import get_db, deprecated_info
import pandas as pd
from typing import Union
from func.utils import get_search_condition
import json
import threading

from dependencies import get_db, redis_client, REDIS_QUEUE_KEY, REDIS_PENDING_KEY, REDIS_QUOTA_KEY
import logging

router_common = APIRouter()
logger = logging.getLogger(__name__)

class DBOperator(ABC):
    db = get_db()
    def __init__(self, user_name):
        self.user_name = user_name
    # 状态记录系统
    # @abstractmethod
    # def db_status_init(self):
    #     pass
    # @abstractmethod 
    # def db_status_set(self, key, value):
    #     pass
    # @abstractmethod
    # def db_status_get(self, key):
    #     pass
    # 异常日志记录
    def db_logs_write(self, info):
        collection = self.db['init']
        doc = collection.find_one({'name': self.user_name})
        new_logs = doc.get('logs', '') + self.__format_logs__(info)
        collection.update_one({'name': self.user_name}, {"$set": {"logs": new_logs}})

    def db_get_dataset(self, dataset_name):
        collections = self.db[self.user_name]['dataset_info']
        dataset = collections.find_one({'name': dataset_name})
        if dataset:
            df = pd.DataFrame(dataset['content'])
        else:
            df = pd.DataFrame({})
        return df

    # 标准日志格式字符串
    @classmethod
    def __format_logs__(cls, info):
        # 获取时间戳
        timestamp = time.time()
        dt_object = datetime.fromtimestamp(timestamp)
        formatted_time = dt_object.strftime('%Y%m%d_%H:%M:%S')
        format_info = f'[ {formatted_time} ] {info}\n'
        return format_info

class UtilsDBOperator(DBOperator):
    @classmethod
    def db_logs_write_util(cls, user_name, info):
        collection = cls.db['init']
        doc = collection.find_one({'name': user_name})
        new_logs = doc.get('logs', '') + cls.__format_logs__(info)
        collection.update_one({'name': user_name}, {"$set": {"logs": new_logs}})

# 状态监控系统--进度监控
# @router_common.get("/standard-api/monitor/progress/")
# async def monitor_progress(user_name: str, slot_id: int, func_typ: str, db=Depends(get_db)):
#     '''进度监控：读取用户任务状态空间中的状态结构体'''
#     try:
#         collection = db['init']
#         process = collection.find_one({'name': user_name}, {'_id':0, f'{func_typ}_status': 1})
#         return {'code':200, 'data':process, 'message':'success'}
#     except:
#         return {'code':500, 'data':'', 'message':'数据库查询失败'}

# 状态监控--11-25
@router_common.get("/standard-api/monitor/progress/")
async def monitor_progress(user_name: str, slot_id: int, db=Depends(get_db)):
    '''
    进度监控：读取用户任务状态空间中，task_slots 数组中 slot_id 匹配的单个任务槽结构体。
    '''
    try:
        collection = db['init']
        
        # 1. 查询条件：匹配 user_name
        query = {'name': user_name}
        
        # 2. 投影操作：直接在根级别的 'task_slots' 数组上使用 $elemMatch
        projection = {
            '_id': 0,
            'task_slots': {
                '$elemMatch': {'slot_id': slot_id}
            }
        }

        document = collection.find_one(query, projection)
        
        if document:
            # 提取结果。document 结构现在类似 {'task_slots': [...]}
            task_slots = document.get('task_slots')
            
            # 检查是否成功找到匹配的 slot。$elemMatch 返回的数组只会有一个元素或为空。
            if task_slots and len(task_slots) > 0:
                slot_data = task_slots[0]
                
                # 4. 【关键优化】清理二进制字段，解决 UnicodeDecodeError
                if 'bitmap' in slot_data:
                    del slot_data['bitmap']
                    
                return {'code': 200, 'data': slot_data, 'message': 'success'}
            else:
                return {'code': 404, 'data': None, 'message': f'未找到用户 {user_name} 且 slot_id={slot_id} 的任务信息'}
        else:
            return {'code': 404, 'data': None, 'message': f'未找到用户 {user_name} 的状态信息'}

    except Exception as e:
        # 捕获更具体的错误信息，有助于调试
        print(f"数据库查询失败: {e}")
        return {'code': 500, 'data': '', 'message': '数据库查询失败'}
    
# 状态监控系统--增量数据读取
@router_common.get("/standard-api/monitor/argu-read/")
def monitor_read_argu(user_name: str, db_type: str, name: str, start: int = 0, filedname:Union[None, str] = None, filedvalue:Union[None, str] = None, db=Depends(get_db)):
    '''
    功能简述：大型数据读取接口：读取匹配的doc name的content域的内容。该API包括大数据读取，域匹配读取。 \n
    参数：
        user_name,db_type组成collections的名字 \n
        name：用于匹配doc中name域的值 \n
        start: 设置最大读取的数据数量；如果值为0，表示读取全部数据。
        filedname, filedvalue: 域和值匹配项，默认不进行限制。
    备注：1. 添加大数据读取子域。(24.6.3)
    '''

    try:
        search_condition = get_search_condition(name, filedname, filedvalue)

        user_collection = db[user_name][db_type]
        result = user_collection.find_one(search_condition, {'_id':0})

        if result:
            if result.get('is_large', False):  # 如果is_large字段为True
                if filedname == 'type' and filedvalue in ['seed', 'template', 'generated_data']:
                    large_collection = db[user_name]['large'][filedvalue][result['content']]  # 在大数据的集
                else:
                    large_collection = db[user_name]['large'][result['content']]  # 在大数据的集

                large_data = [doc['content'] for doc in large_collection.find({}, {'_id':0, 'content':1}).skip(start)]  

                result['content'] = large_data  # 将查询到的大数据放回原位置

            elif isinstance(result['content'], list):
                result['content'] = result['content'][start:]
                
            return {'code':200, 'data':result['content'], 'message':'success'} 

        return {'code':500, 'data':'', 'message':'没有查找到对应数据'}
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# wyh 新版本的暂停操作
# 暂停操作存在问题，是假设worker会定期检查abort标志位，但是worker突然挂掉，没有人去检查abort
@router_common.get("/standard-api/monitor/abort/")
def monitor_abort(user_name: str, slot_id: str):
    '''
    中断置位：将用户任务状态空间中的中断标志置位
    除了running状态外，不允许中断
    '''
    try:
        # 0. 解决循环依赖的问题
        from func.generate.data_gen.dbOperation import GenDBOperator
        # 1. 类型转换：前端传来的 slot_id 是字符串，必须转为 int
        try:
            slot_id_int = int(slot_id)
        except ValueError:
            return {'code': 400, 'data': '', 'message': 'Slot ID 必须是数字'}
        
        # 2. 实例化操作器
        gen_db_operator = GenDBOperator(user_name=user_name)

        # 添加容错，除了running状态外，不允许中断
        slot_info = gen_db_operator.slot_manager.get_slot_info(slot_id_int)
        if not slot_info:
            return {'code': 404, 'data':'', 'message':'未找到对应任务槽位信息'}
        current_status = slot_info.get('status', '')
        if current_status not in ['running']:
            return {'code': 400, 'data':'', 'message':f'当前任务状态为 {current_status}，不允许中断操作'}

        # 3. 设置 abort 标志
        gen_db_operator.slot_manager.update_slot(slot_id_int, abort=1)
        logger.info(f"✅ 用户 {user_name} 任务 {slot_id_int} 已发送中断指令")
        return {'code': 200, 'data': '', 'message': '中断指令已发送'}

    except Exception as e:
        logger.error(f"❌ 中断操作失败: {e}", exc_info=True)
        return {'code': 500, 'data':'', 'message': f'数据库更新失败: {str(e)}'}

# wyh 新版本的删除操作
@router_common.get("/standard-api/monitor/delete/")
def monitor_delete(user_name: str, slot_id: str):
    '''
    删除任务槽位：物理删除指定 slot_id 的任务记录
    规则：
    1. running 状态：禁止删除，返回错误。
    2. ready 状态：必须先从 Redis 待处理（pending+queue）队列中移除，然后再删除数据库记录。
    3. 其他状态（finish/failed/abort）：直接删除数据库记录。
    '''
    try:
        # 0. 解决循环依赖的问题
        from func.generate.data_gen.dbOperation import GenDBOperator
        # 1. 类型转换：前端传来的 slot_id 是字符串，必须转为 int
        try:
            slot_id_int = int(slot_id)
        except ValueError:
            return {'code': 400, 'data': '', 'message': 'Slot ID 必须是数字'}

        # 2. 实例化操作器
        gen_db_operator = GenDBOperator(user_name=user_name)
        
        
        # 3. 获取当前槽位信息（为了检查状态）
        slot_info = gen_db_operator.slot_manager.get_slot_info(slot_id_int)
        
        # 如果槽位不存在，直接返回成功或提示（视业务而定，这里假设如果不存则视为已删除）
        if not slot_info:
            return {'code': 404, 'data': '', 'message': f'未找到槽位 {slot_id_int}'}
            
        current_status = slot_info.get('status', 'unknown')
        
        # 4. 规则一：Running 状态不允许删除
        if current_status == 'running':
            return {
                'code': 403, 
                'data': '', 
                'message': f'任务正在运行中 (Running)，请先执行中断操作 (Abort) 后再尝试删除。'
            }
            
        # 5. 规则二：Ready 状态需先从 Redis 队列撤回
        # 注意：任务可能在 pending_queue 或 ready_queue 中
        # pending_queue: 等待调度，不占用配额
        # ready_queue: 已调度，占用配额，删除时需要释放配额
        if current_status == 'ready':
            is_removed_from_redis = False
            from_ready_queue = False  # 标记是否从 ready 队列删除（需要释放配额）
            
            try:
                # 先尝试从 pending_queue 中删除（任务还在等待调度，不占配额）
                pending_items = redis_client.lrange(REDIS_PENDING_KEY, 0, -1)
                logger.info(f"🔍 开始在 pending 队列中查找: user={user_name}, slot={slot_id_int}, 队列长度={len(pending_items)}")
                
                target_item = None
                for item in pending_items:
                    try:
                        task_dict = json.loads(item)
                        if (str(task_dict.get('user_name')) == str(user_name) and 
                            str(task_dict.get('slot_id')) == str(slot_id_int)):
                            target_item = item
                            break
                    except json.JSONDecodeError:
                        continue
                
                if target_item:
                    removed_count = redis_client.lrem(REDIS_PENDING_KEY, 0, target_item)
                    if removed_count > 0:
                        is_removed_from_redis = True
                        logger.info(f"♻️ 任务已从 pending 队列撤回: slot={slot_id_int}（无需释放配额）")
                
                # 如果 pending 队列没找到，再从 ready_queue 中删除（任务已被调度，占用配额）
                if not is_removed_from_redis:
                    queue_items = redis_client.lrange(REDIS_QUEUE_KEY, 0, -1)
                    logger.info(f"🔍 开始在 ready 队列中查找: user={user_name}, slot={slot_id_int}, 队列长度={len(queue_items)}")
                    
                    target_item = None
                    for item in queue_items:
                        try:
                            task_dict = json.loads(item)
                            
                            # 获取队列中的值
                            q_user = task_dict.get('user_name')
                            q_slot = task_dict.get('slot_id')

                            # 转换成字符串 (防止 int vs str)
                            if (str(q_user) == str(user_name) and 
                                str(q_slot) == str(slot_id_int)):
                                
                                target_item = item 
                                logger.info(f"   ✅ 找到匹配目标！")
                                break
                                
                        except json.JSONDecodeError:
                            logger.warning(f"   - 解析失败: {item}")
                            continue
                    
                    if target_item:
                        # 从 ready 队列删除任务
                        removed_count = redis_client.lrem(REDIS_QUEUE_KEY, 0, target_item)
                        
                        if removed_count > 0:
                            is_removed_from_redis = True
                            from_ready_queue = True  # 标记需要释放配额
                            logger.info(f"♻️ 任务已从 ready 队列撤回: slot={slot_id_int}")
                        else:
                            # 找到了 item 但没删掉？说明就在这一毫秒间被 Worker 取走了
                            logger.warning(f"⚠️ 竞态发生：任务刚被 Worker 取走，拦截失败: slot={slot_id_int}")
                    else:
                        logger.warning(f"⚠️ 状态显示 Ready 但队列中未找到任务 (可能已被取走): slot={slot_id_int}")

            except Exception as redis_e:
                logger.error(f"❌ Redis 操作异常: {str(redis_e)}")
                return {'code': 500, 'data': '', 'message': 'Redis 操作失败'}

            # ⛔️ 核心防御逻辑：
            # 如果没能成功从 Redis 删掉（说明被 Worker 抢走了，或者本来就不在），
            # 那么就把它当作 Running 状态处理，禁止物理删除 DB！
            if not is_removed_from_redis:
                return {
                    'code': 409,  # Conflict
                    'data': '', 
                    'message': '删除失败：任务刚刚已被后台 Worker 领取并开始运行。请刷新页面查看最新状态，或尝试使用中断操作。'
                }
            
            # 📌 如果从 ready 队列删除，需要释放配额
            if from_ready_queue:
                try:
                    new_quota = redis_client.hincrby(REDIS_QUOTA_KEY, user_name, -1)
                    logger.info(f"📉 删除 ready 任务，释放配额: {user_name} (当前配额: {new_quota})")
                except Exception as quota_e:
                    logger.error(f"❌ 释放配额失败: {str(quota_e)}")
                    # 配额释放失败不影响删除流程，继续执行

        # 6. 调用管理器的删除方法 (DB物理删除)
        gen_db_operator.slot_manager.delete_slot(slot_id_int)
        
        logger.info(f"✅ 用户 {user_name} 已删除槽位: {slot_id_int} (原状态: {current_status})")
        return {'code': 200, 'data': '', 'message': f'槽位 {slot_id_int} 删除成功'}

    except Exception as e:
        logger.error(f"❌ 删除槽位失败: {str(e)}", exc_info=True)
        return {'code': 500, 'data': '', 'message': f'数据库删除失败: {str(e)}'}

# 日志系统
class LogInfo(BaseModel):
    user_name: str
    info: str

# TODO 待删除
@router_common.post("/logs/")
def logs_write(log_info: LogInfo, db=Depends(get_db)):
    '''Deprecated Mark'''
    try:
        deprecated_info('logs', 'standard-api/logs', '2024-5-10')
        collection = db['init']
        doc = collection.find_one({'name': log_info.user_name})
        new_logs = doc.get('logs', '') + log_info.info
        collection.update_one({'name': log_info.user_name}, {"$set": {"logs": new_logs}})
        return {'code': 200, 'data':'', 'message':'success'}
    except:
        return {'code': 500, 'data':'', 'message':'日志更新失败'}

@router_common.post("/standard-api/logs/")
def logs_write(log_info: LogInfo, db=Depends(get_db)):
    '''更新用户日志信息'''
    try:
        collection = db['init']
        doc = collection.find_one({'name': log_info.user_name})
        new_logs = doc.get('logs', '') + log_info.info
        collection.update_one({'name': log_info.user_name}, {"$set": {"logs": new_logs}})
        return {'code': 200, 'data':'', 'message':'success'}
    except:
        return {'code': 500, 'data':'', 'message':'日志更新失败'}

@router_common.get("/logs/")
def logs_read(user_name: str, db=Depends(get_db)):
    '''Deprecated Mark'''
    deprecated_info('/logs/', '/standard-api/logs', '2024-5-10')
    collection = db['init']
    logs = collection.find_one({'name': user_name}, {"logs": 1})
    if logs:
        return logs['logs']
    return '未查找到日志'

@router_common.get("/standard-api/logs/")
def logs_read(user_name: str, db=Depends(get_db)):
    '''读取用户日志信息'''
    try: 
        collection = db['init']
        logs = collection.find_one({'name': user_name}, {"logs": 1})
        if not logs: 
            return {'code': 500, 'data':'', 'message':'未查找到日志'}
        return {'code': 200, 'data':logs['logs'], 'message':'success'}
    except:
        return {'code': 500, 'data':'', 'message':'数据库查找失败'}

@router_common.get("/standard-api/logs/clear/")
def logs_clear(user_name: str, db=Depends(get_db)):
    '''清理用户日志'''
    try:
        collection = db['init']
        collection.update_one({'name': user_name}, {"$set": {"logs": ''}})
        return {'code': 200, 'data':'', 'message':'success'}
    except:
        return {'code': 500, 'data':'', 'message':'数据库操作失败'}
