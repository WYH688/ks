from typing import Optional, Union
import requests
from datetime import datetime
from fastapi import APIRouter, Depends, BackgroundTasks
from dependencies import get_db, redis_client, REDIS_QUEUE_KEY, REDIS_PENDING_KEY, REDIS_QUOTA_KEY
from pydantic import BaseModel

from .data_gen.dbOperation import GenDBOperator
import logging, uuid, redis, json, time

logger = logging.getLogger(__name__)

router_generate = APIRouter()

class GenConfigFSG(BaseModel):
    FSG_min: int=1
    FSG_max: int=2
    FSG_typ: Optional[str]='prompt-response'
    FSG_template_map: Union[str, list, None]=''
    FSG_sep_map: Union[str, list, None]=''
    FSG_prompt_map: Union[str, list, None]=''
    FSG_response_map: Union[str, list, None]=''

class GenConfigBA(BaseModel):
    BA_template_map: Union[str, list, None]=''
    BA_prompt_map: Union[str, list, None]=''


class ModelConfig(BaseModel):
    api_type: Optional[str]=''
    api_base: Optional[str]=''
    api_key: Optional[str]=''
    deployment_name: Optional[str]=''
    temperature: float=0.8
    top_p: float=0.7
    thread_num: int=20
    rpm: int=30
    sleep_time: int=0
    
class NamedModelConfig(BaseModel):
    models_config_name: str=''
    models_config: ModelConfig=ModelConfig()

FiledConfig = Union[NamedModelConfig]

class Extra(BaseModel):
    FSG: GenConfigFSG = GenConfigFSG()
    BA: GenConfigBA = GenConfigBA()

class GenRequestData(BaseModel):
    generate_method: Optional[str]=''
    template_name: Optional[str]=''
    seed_name: Optional[str]=''
    models_config_list: Optional[str]=''
    generate_fault_tolerance: int=0
    generate_number: int=10
    generate_filename: Optional[str]=''
    generate_overwrite: bool=False
    extra: Extra=Extra()

class UserGenRequest(BaseModel):
    user_name: str
    generation: GenRequestData = GenRequestData()

@router_generate.post("/standard-api/generate/")
async def generate_data(gen_config: UserGenRequest):
    '''
    功能简介：调度器中任务分配函数，创建新的任务槽位并分配任务
    TCB状态： idle，pending, ready，running，abort，finish，failed
    检查条件：
    1. 新任务输出文件名不能与任何已有任务输出文件同名。
    2. 新任务输出文件名不能与用户生成空间存储的文件名同名（除非设置了覆盖标志）。
    3. 需要能够被分配任务槽位。
    '''
    user_name = gen_config.user_name
    output_filename = gen_config.generation.generate_filename
    task_id = str(uuid.uuid4())
    # 假设 gen_config.generation.overwrite 存在且是布尔值
    overwrite_allowed = getattr(gen_config.generation, 'generate_overwrite', False) 
    
    # 实例化 GenDBOperator
    gen_db_operator = GenDBOperator(user_name=user_name)

    try:
        # ==============================================
        # ====== 0. 新增：配置参数预检查 ======
        # ==============================================
        validation_result = validate_generation_config(user_name, gen_config, gen_db_operator)
        if validation_result['code'] != 200:
            logger.warning(f"❌ 用户 {user_name} 任务配置校验失败: {validation_result['message']}")
            return {
                'code': validation_result['code'],
                'data': '',
                'message': validation_result['message']
            }
        # ==============================================
        # ====== 1. 检查输出文件名冲突（条件 1 & 2） ======
        # ==============================================
        
        # --- 检查条件 1: 与所有已有任务冲突 ---
        conflicting_slots = gen_db_operator.slot_manager.get_conflicting_tasks(
            target_filename=output_filename
        )
        if conflicting_slots:
            conflict_slot_ids = [slot['slot_id'] for slot in conflicting_slots]
            logger.warning(f"❌ 文件名冲突 (任务): filename={output_filename}, 冲突槽位={conflict_slot_ids}")
            return {
                'code': 409,
                'data': '',
                'message': f'输出文件名 "{output_filename}" 已被其他任务占用，请更换文件名'
            }
            
        # --- 检查条件 2: 与用户生成空间文件冲突 ---
        if not overwrite_allowed:
            # 只有在不允许覆盖时才进行检查
            try:
                # 检查文件名是否已存在于用户生成的数据集中
                file_exists = gen_db_operator.db_check_filename_exists(
                    filename=output_filename, 
                    file_type='generated_data' # 假设这是生成数据的类型标识
                )
                
                if file_exists:
                    logger.warning(f"❌ 文件名冲突 (空间): filename={output_filename} 已存在于用户生成空间。")
                    return {
                        'code': 409,
                        'data': '',
                        'message': f'输出文件名 "{output_filename}" 已存在于您的生成空间中，请更改文件名或设置覆盖标志。'
                    }
            except Exception as e:
                logger.error(f"❌ 检查用户生成空间文件冲突失败: {str(e)}", exc_info=True)
                return {'code': 500, 'data': '', 'message': f'检查文件冲突失败: {str(e)}'}

        # ==============================================
        # ====== 2. 分配任务槽位（条件 3） ======
        # ==============================================
        try:
            # 创建新槽位（直接初始化任务信息）
            slot_id = gen_db_operator.slot_manager.create_new_task(
                task_id=task_id,
                generate_number=gen_config.generation.generate_number,
                template_name=gen_config.generation.template_name,
                seed_name=gen_config.generation.seed_name,
                generate_filename=gen_config.generation.generate_filename,
                task_config_dict=gen_config.generation.dict()
            )
            
            # 检查槽位创建是否成功
            if not slot_id:
                return {
                    'code': 429, 
                    'data': '', 
                    'message': '当前任务槽位已满或并发数已达上限，请等待已有任务完成后再试'
                }
                
            logger.info(f"✅ 用户 {user_name} 创建新任务槽位成功: slot_id={slot_id}, task_id={task_id}")
            
        except Exception as e:
            logger.error(f"❌ 创建任务槽位失败: {str(e)}")
            return {'code': 500, 'data': '', 'message': f'初始化任务槽位失败: {str(e)}'}
        
        # ==============================================
        # ====== 3. 推入 Redis 待处理队列 (pending_queue) 
        # ==============================================
        try:
            # 构造任务载荷 (使用之前修正的正确结构)
            task = {
                "task_id": task_id,
                # 【修正】这里 gen_config.dict() 包含了 user_name 和 generation
                "gen_config": gen_config.dict(), 
                "task_type": "create",
                "user_name": user_name,
                "slot_id": slot_id,
                "create_time": time.time()
            }
            # 任务先进入 pending_queue，由 Dispatcher 检查配额后分配到 ready_queue(任务的调度也视为任务消费的一部分，所以放在worker中)
            result = redis_client.lpush(REDIS_PENDING_KEY, json.dumps(task))
            
            logger.info(f"✅ 任务已入队 (pending): task_id={task_id}, slot_id={slot_id}, 队列长度={result}")
            
            return {'code': 200, 'data': {'task_id': task_id, 'slot_id': slot_id}, 'message': '任务创建成功'}
            
        except redis.exceptions.ConnectionError as e:
            # 入队失败时清理槽位
            gen_db_operator.slot_manager.delete_slot(slot_id)
            logger.error(f"❌ Redis 连接失败: {str(e)}")
            return {'code': 503, 'data': '', 'message': 'Redis队列服务连接失败，请确保Redis已启动'}
        except Exception as e:
            # 其他入队失败时清理槽位
            gen_db_operator.slot_manager.delete_slot(slot_id)
            logger.error(f"❌ 任务入队失败: {str(e)}")
            return {'code': 500, 'data': '', 'message': f'任务入队失败: {str(e)}'}
            
    except Exception as e:
        try:
            # 全局异常处理，清理已创建的槽位
            if 'slot_id' in locals() and 'gen_db_operator' in locals():
                gen_db_operator.slot_manager.delete_slot(slot_id)
        except:
            pass
        logger.error(f"❌ 数据生成任务处理失败: {str(e)}")
        return {'code': 500, 'data': '', 'message': f'数据生成任务处理失败: {str(e)}'}

# --- 配置参数预检查函数 ---
def validate_generation_config(user_name: str, gen_config: UserGenRequest, gen_db_operator: GenDBOperator) -> dict:
    """
    在任务创建前，检查所有关键配置参数的有效性。
    """
    gen_args = gen_config.generation
    
    # 1. 检查模型配置名称
    model_config_name = getattr(gen_args, 'models_config_list', None)
    if not model_config_name:
        return {'code': 400, 'message': '模型配置名称 (models_config_list) 不能为空。'}

    try:
        models_config_item = gen_db_operator.db_get_model_config(model_config_name)
        
        if not models_config_item:
            return {'code': 400, 'message': f'找不到模型配置 "{model_config_name}"，请检查配置列表。'}
    except Exception as e:
        logger.error(f"查询模型配置失败: {str(e)}", exc_info=True)
        return {'code': 500, 'message': '查询模型配置时发生内部错误。'}

    # 2. 检查生成数量
    generate_number = getattr(gen_args, 'generate_number', 0)
    if not isinstance(generate_number, int) or generate_number <= 0:
        return {'code': 400, 'message': f'生成数量 (generate_number) 必须是大于0的整数，当前值: {generate_number}。'}
    
    # 3. 检查模板文件是否存在 (使用 db_check_item_exists 检查 'generation' 集合)
    template_name = getattr(gen_args, 'template_name', None)
    if not template_name:
        return {'code': 400, 'message': '模板名称 (template_name) 不能为空。'}
        
    try:
        if not gen_db_operator.db_check_item_exists(template_name, 'template'): 
            return {'code': 400, 'message': f'找不到指定模板文件 "{template_name}"，请检查。'}
    except Exception as e:
        logger.error(f"检查模板文件失败: {str(e)}", exc_info=True)
        return {'code': 500, 'message': '检查模板文件时发生内部错误。'}

    # 4. 检查种子文件是否存在 (使用 db_check_seed_exists 检查 'dataset_info' 集合)
    seed_name = getattr(gen_args, 'seed_name', None)
    if not seed_name:
        return {'code': 400, 'message': '种子文件名称 (seed_name) 不能为空。'}

    try:
        if not gen_db_operator.db_check_seed_exists(seed_name): 
            return {'code': 400, 'message': f'找不到指定种子文件 "{seed_name}"，请检查。'}
    except Exception as e:
        logger.error(f"检查种子文件失败: {str(e)}", exc_info=True)
        return {'code': 500, 'message': '检查种子文件时发生内部错误。'}
    
    # 所有检查通过
    return {'code': 200, 'message': 'OK'}

# TODO 待删除
@router_generate.get("/monitor/generate/content/")
def monitor_regresstest_content(user_name: str, tab: str, filename: str, data_typ:str, db=Depends(get_db)):
    deprecated_info("/monitor/generate/content/", "/standard-api/monitor/generate/content/", '2024-6-17')
    collection = db[user_name][tab]
    content = collection.find_one({'name': filename}, {'_id':0, data_typ: 1})
    return content

# 生成任务管理--内容监控
@router_generate.get("/standard-api/monitor/generate/content/")
def monitor_regresstest_content(user_name: str, tab: str, filename: str, data_typ:str, db=Depends(get_db)):
    '''
    功能简述：获取指定collection中name域未filename中data_typ域中的内容
    '''
    try:
        collection = db[user_name][tab]
        content = collection.find_one({'name': filename}, {'_id':0, data_typ: 1})
        if content is None or not content:
            return {'code':200, 'data':'', 'message':'未找到数据'} 
        return {'code':200, 'data':content[data_typ], 'message':'success'} 
            
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# 继续任务 11-26
@router_generate.get("/standard-api/generate/continue/")
async def generate_continue(user_name: str, slot_id: int):
    '''
    功能简介：继续状态为 'failed' 或 'abort' 的任务。
    1. 检查任务状态，只允许继续 failed/abort 状态的任务。
    2. 将任务状态设置为 'ready'。
    3. 重新推入 Redis 队列。
    '''
    
    # 确保 slot_id 是整数，与数据库操作兼容
    try:
        slot_id = int(slot_id)
    except ValueError:
        return {'code': 400, 'data': '', 'message': 'slot_id 必须是有效的整数。'}

    try:
        # 实例化数据库操作器 (GenDBOperator 会自动初始化 TaskSlotManager)
        gen_db_operator = GenDBOperator(user_name=user_name)
        task_manager = gen_db_operator.slot_manager

        # ====== 1. 检查任务状态和获取任务信息 ======
        
        # 使用 TaskSlotManager 的 get_slot_info 获取当前槽位的详细信息
        task_info = task_manager.get_slot_info(slot_id)
        
        if not task_info:
            logger.warning(f"❌ 用户 {user_name} 槽位 {slot_id} 不存在。")
            return {'code': 404, 'data': '', 'message': f'槽位 {slot_id} 不存在。'}
        
        current_status = task_info.get('status')
        task_id = task_info.get('task_id')
        
        # 检查状态：只有 failed 或 abort 才能继续
        ALLOWED_STATUSES = ['failed', 'aborted']
        if current_status not in ALLOWED_STATUSES:
            logger.warning(f"❌ 任务 {slot_id} 状态不允许继续: 当前状态为 {current_status}")
            return {
                'code': 403, 
                'data': '', 
                'message': f'任务 {slot_id} 当前状态为 {current_status}，只有 {", ".join(ALLOWED_STATUSES)} 状态的任务可以继续。'
            }
        
        # ====== 2. 更新任务状态为 'ready' 并清除位图（断点续连的关键） ======
        try:
            # 状态设置为 'ready'
            task_manager.update_slot(slot_id, status='pending', abort=0, error_code="")        
            logger.info(f"✅ 任务 {slot_id} 状态已更新为 pending")

        except Exception as e:
            logger.error(f"❌ 更新任务 {slot_id} 状态失败: {str(e)}", exc_info=True)
            return {'code': 500, 'data': '', 'message': f'更新任务状态失败: {str(e)}'}

        # ====== 3. 重新推入 Redis 队列 ======
        task_config = {
            "user_name": user_name,
            "generation": task_info['task_config']
        }
        
        task = {
            "task_id": task_id,
            "gen_config": task_config,
            "task_type": "continue", 
            "user_name": user_name,
            "slot_id": slot_id,
            "create_time": time.time() # 记录重新入队时间
        }
        
        try:
            # 重新推入队列，等待调度器拉取
            result = redis_client.lpush(REDIS_PENDING_KEY, json.dumps(task))
            logger.info(f"✅ 任务已重新入队: task_id={task_id}, slot_id={slot_id}, 队列长度={result}")
            
            return {'code': 200, 'data': {'task_id': task_id, 'slot_id': slot_id}, 'message': '任务已成功继续并重新入队。'}
            
        except redis.exceptions.ConnectionError as e:
            # 入队失败时，将状态恢复到 'failed'
            task_manager.update_slot(slot_id, status='failed')
            logger.error(f"❌ Redis 连接失败，任务继续失败: {str(e)}")
            return {'code': 503, 'data': '', 'message': 'Redis队列服务连接失败，任务继续失败。'}
        except Exception as e:
            # 其他入队失败时，将状态恢复到 'failed'
            task_manager.update_slot(slot_id, status='failed')
            logger.error(f"❌ 任务重新入队失败: {str(e)}")
            return {'code': 500, 'data': '', 'message': f'任务重新入队失败: {str(e)}'}

    except Exception as e:
        logger.error(f"❌ 继续任务处理失败: {str(e)}", exc_info=True)
        return {'code': 500, 'data': '', 'message': f'继续任务处理失败: {str(e)}'}
    
# 重启任务 12-1
@router_generate.get("/standard-api/generate/restart/")
async def generate_restart(user_name: str, slot_id: int):
    '''
    功能简介：重启指定槽位的任务（原状态需要是failed，abort或者finish），重置进度和位图。
    1. 检查槽位是否存在。
    2. 将任务状态设置为 'ready'，process 清零，初始化位图。
    3. 重新推入 Redis 队列。
    '''
    
    # 确保 slot_id 是整数，与数据库操作兼容
    try:
        slot_id = int(slot_id)
    except ValueError:
        return {'code': 400, 'data': '', 'message': 'slot_id 必须是有效的整数。'}

    try: 
        # 实例化数据库操作器 (GenDBOperator 会自动初始化 TaskSlotManager)
        gen_db_operator = GenDBOperator(user_name=user_name)
        task_manager = gen_db_operator.slot_manager

        # ====== 1. 检查任务状态和获取任务信息 ======
        
        # 使用 TaskSlotManager 的 get_slot_info 获取当前槽位的详细信息
        task_info = task_manager.get_slot_info(slot_id)
        
        if not task_info:
            logger.warning(f"❌ 用户 {user_name} 槽位 {slot_id} 不存在。")
            return {'code': 404, 'data': '', 'message': f'槽位 {slot_id} 不存在。'}
        
        task_id = task_info.get('task_id')
        current_status = task_info.get('status')
        
        # 检查状态：只有 failed 或 abort 才能继续
        ALLOWED_STATUSES = ['failed', 'aborted', 'finish']
        if current_status not in ALLOWED_STATUSES:
            logger.warning(f"❌ 任务 {slot_id} 状态不允许继续: 当前状态为 {current_status}")
            return {
                'code': 403, 
                'data': '', 
                'message': f'任务 {slot_id} 当前状态为 {current_status}，只有 {", ".join(ALLOWED_STATUSES)} 状态的任务可以继续。'
            }
        logger.info(f"🔄 开始重启任务: slot_id={slot_id}, 当前状态={current_status}")
        
        # ====== 2. 更新任务状态为 'ready' 并清除位图（断点续连的关键） ======
        try:
            # 状态设置为 'ready'
            task_manager.update_slot(slot_id, status='pending', abort=0, error_code="", process=0)        
            logger.info(f"✅ 任务 {slot_id} 状态已更新为 pending。")
            
            total = task_manager.get_slot_info(slot_id)['total']
            task_manager.bitmap_manager.initialize_bitmap(slot_id, total)

        except Exception as e:
            logger.error(f"❌ 更新任务 {slot_id} 状态失败: {str(e)}", exc_info=True)
            return {'code': 500, 'data': '', 'message': f'更新任务状态失败: {str(e)}'}

        # ====== 3. 重新推入 Redis 队列 ======
        task_config = {
            "user_name": user_name,
            "generation": task_info['task_config']
        }
        
        task = {
            "task_id": task_id,
            "gen_config": task_config, 
            "task_type": "restart",
            "user_name": user_name,
            "slot_id": slot_id,
            "create_time": time.time() # 记录重新入队时间
        }
        
        try:
            # 📌 重新推入 pending_queue，等待 Dispatcher 检查配额后调度
            result = redis_client.lpush(REDIS_PENDING_KEY, json.dumps(task))
            logger.info(f"✅ 任务已重新入队 (pending): task_id={task_id}, slot_id={slot_id}, 队列长度={result}")
            
            return {'code': 200, 'data': {'task_id': task_id, 'slot_id': slot_id}, 'message': '任务已成功继续并重新入队。'}
            
        except redis.exceptions.ConnectionError as e:
            # 入队失败时，将状态恢复到 'failed'
            task_manager.update_slot(slot_id, status='failed')
            logger.error(f"❌ Redis 连接失败，任务继续失败: {str(e)}")
            return {'code': 503, 'data': '', 'message': 'Redis队列服务连接失败，任务继续失败。'}
        except Exception as e:
            # 其他入队失败时，将状态恢复到 'failed'
            task_manager.update_slot(slot_id, status='failed')
            logger.error(f"❌ 任务重新入队失败: {str(e)}")
            return {'code': 500, 'data': '', 'message': f'任务重新入队失败: {str(e)}'}

    except Exception as e:
        logger.error(f"❌ 继续任务处理失败: {str(e)}", exc_info=True)
        return {'code': 500, 'data': '', 'message': f'继续任务处理失败: {str(e)}'}

# wyh 新版本的暂停操作
@router_generate.get("/standard-api/generate/abort/")
def generate_abort(user_name: str, slot_id: str):
    '''
    中断置位：将用户任务状态空间中的中断标志置位
    除了running状态外，不允许中断
    '''
    try:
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

# pxh：12-2
@router_generate.get("/standard-api/generate/delete/")
def generate_delete(user_name: str, slot_id: str):
    """
    删除任务槽位：物理删除指定 slot_id 的任务记录
    规则优化：
    1. running 状态：禁止删除，返回错误；
    2. pending 状态：仅从 pending 队列删除 → 再删 DB（不释放配额，因 pending 不占配额）；
    3. ready 状态：仅从 ready 队列删除 → 释放配额 → 再删 DB；
    4. 其他状态（finish/failed/abort）：直接删除 DB 记录。
    """
    # 状态-队列映射：精准绑定，避免无效遍历
    STATUS_QUEUE_MAP = {
        "pending": REDIS_PENDING_KEY,
        "ready": REDIS_QUEUE_KEY
    }

    # 辅助函数：从指定 Redis 队列删除匹配任务
    def remove_task_from_queue(queue_key: str) -> bool:
        """从指定队列删除匹配 user_name + slot_id 的任务，返回是否删除成功"""
        try:
            items = redis_client.lrange(queue_key, 0, -1)
            logger.info(f"[Redis] 遍历 {queue_key} 队列（长度: {len(items)}），匹配 user={user_name}, slot={slot_id_int}")
            
            # 查找匹配任务（用生成器优化遍历效率）
            target_item = next(
                (item for item in items if _is_match_task(item)),
                None
            )
            if not target_item:
                logger.warning(f"[Redis] 队列 {queue_key} 中未找到目标任务")
                return False

            # 删除任务（lrem 0 表示删除所有匹配项，避免漏删）
            removed_count = redis_client.lrem(queue_key, 0, target_item)
            if removed_count > 0:
                logger.info(f"[Redis] 从 {queue_key} 成功删除任务（slot={slot_id_int}）")
                return True
            logger.warning(f"[Redis] 找到任务但删除失败（可能已被 Worker 取走）")
            return False
        except Exception as e:
            logger.error(f"[Redis] 操作队列 {queue_key} 异常: {str(e)}", exc_info=True)
            raise

    # 辅助函数：判断任务是否匹配（user_name + slot_id）
    def _is_match_task(task_item: str) -> bool:
        """内部辅助：校验任务是否匹配目标用户和槽位"""
        try:
            task_dict = json.loads(task_item)
            return (str(task_dict.get("user_name")) == str(user_name) and 
                    str(task_dict.get("slot_id")) == str(slot_id_int))
        except json.JSONDecodeError:
            logger.warning(f"[Redis] 跳过无法解析的任务: {task_item[:50]}...")
            return False

    # 辅助函数：释放 ready 状态任务的配额
    def release_quota() -> None:
        """仅在 ready 队列任务删除成功后调用"""
        try:
            new_quota = redis_client.hincrby(REDIS_QUOTA_KEY, user_name, -1)
            logger.info(f"[配额] 释放用户 {user_name} 配额，当前配额: {new_quota}")
        except Exception as e:
            logger.error(f"[配额] 释放失败: {str(e)}", exc_info=True)

    try:
        # 1. 校验并转换 slot_id 类型
        try:
            slot_id_int = int(slot_id)
        except ValueError:
            return {"code": 400, "data": "", "message": "Slot ID 必须是数字"}

        # 2. 初始化 DB 操作器 + 获取槽位信息
        gen_db_operator = GenDBOperator(user_name=user_name)
        slot_info = gen_db_operator.slot_manager.get_slot_info(slot_id_int)
        
        if not slot_info:
            return {"code": 404, "data": "", "message": f"未找到槽位 {slot_id_int}"}
        
        current_status = slot_info.get("status", "unknown")
        logger.info(f"[删除任务] 开始处理: user={user_name}, slot={slot_id_int}, 状态={current_status}")

        # 3. 按状态执行对应逻辑
        if current_status == "running":
            # 规则1：running 状态禁止删除
            return {
                "code": 403,
                "data": "",
                "message": "任务正在运行中，需先执行中断操作后再删除"
            }
        elif current_status in STATUS_QUEUE_MAP:
            # 规则2/3：pending/ready 状态 → 精准操作对应队列
            target_queue = STATUS_QUEUE_MAP[current_status]
            deleted = remove_task_from_queue(target_queue)
            
            # 核心防御：队列未删除成功（竞态/状态不一致），禁止删 DB
            if not deleted:
                msg = (f"删除失败：任务状态为 {current_status}，但 {target_queue} 队列中未找到任务（可能已被调度/领取）"
                       "请刷新页面查看最新状态后重试")
                return {"code": 409, "data": "", "message": msg}
            
            # 仅 ready 状态需要释放配额
            if current_status == "ready":
                release_quota()

        # 4. 所有前置条件满足 → 物理删除 DB 记录（其他状态直接删）
        gen_db_operator.slot_manager.delete_slot(slot_id_int)
        logger.info(f"[删除任务] 成功: user={user_name}, slot={slot_id_int}")
        return {"code": 200, "data": "", "message": f"槽位 {slot_id_int} 删除成功"}

    except Exception as e:
        logger.error(f"[删除任务] 失败: {str(e)}", exc_info=True)
        error_type = "Redis 操作失败" if "Redis" in str(e) else "数据库删除失败"
        return {"code": 500, "data": "", "message": f"{error_type}: {str(e)}"}

# 多插槽任务块获取
@router_generate.get("/standard-api/monitor/get_all_generation_tasks/")
def get_all_generation_tasks(
    user_name: str,  # 获取当前用户
    db=Depends(get_db)
):
    '''
    功能简述：获取当前用户的生成任务槽位（task_slots）状态
    '''
    try:
        # 1. 查询当前用户的文档（假设用户信息存储在init集合）
        user_collection = db['init']
        user_doc = user_collection.find_one(
            {'name': user_name},  # 根据用户名匹配
            {'_id': 0, 'name': 1, 'task_slots': 1}  # 只返回需要的字段
        )
        
        # 2. 处理用户不存在的情况
        if not user_doc:
            return {'code': 404, 'data': '', 'message': f'用户 {user_name} 不存在'}
        
        # 3. 提取task_slots（无则返回空列表）
        task_slots = user_doc.get('task_slots', [])
        
        # 4. **【优化点】** 清理二进制数据字段
        clean_task_slots = []
        for slot in task_slots:
            # 创建一个副本，避免修改原始数据库对象
            clean_slot = slot.copy() 
            
            # 删除不能序列化的字段，假设它叫做 'bitmap'
            if 'bitmap' in clean_slot:
                del clean_slot['bitmap']

            clean_task_slots.append(clean_slot)
        
        return {'code': 200, 'data': clean_task_slots, 'message': 'success'} 
            
    except Exception as e:
        # 捕获具体异常并记录日志
        logger.error(f"查询用户任务失败: {str(e)}")
        return {'code': 500, 'data': '', 'message': f'数据库操作失败: {str(e)}'}

#TODO 待删除
@router_generate.get("/generate/get_config/")
def get_generation_config(user_name, db=Depends(get_db)):
    '''获取用户名的配置字段的值'''
    deprecated_info("/generate/get_config/", "/standard-api/generate/get_config/", '2024-6-17')
    collection = db['init']
    generation_config = collection.find_one({'name': user_name}, {'_id':0, 'generation': 1})
    if generation_config:
        return generation_config['generation']
    return {'err_code': -1, 'err_content':f'没有找到{user_name}的配置信息！'}

@router_generate.get("/standard-api/generate/get_config/")
def get_generation_config(user_name, db=Depends(get_db)):
    '''
    功能简介：获取用户名的生成模块的配置字段的值。
    '''
    try:
        collection = db['init']
        generation_config = collection.find_one({'name': user_name}, {'_id':0, 'generation': 1})
        if generation_config:
            return {'code':200, 'data': generation_config['generation'], 'message':'success'} 
        return {'code':200, 'data':'', 'message':'未找到数据'} 
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

class TemplateSave(BaseModel):
    user_name: str
    template_content: str
    save_name: str

@router_generate.post("/generate/save_template/")
def save_generation_template(template_save: TemplateSave, db=Depends(get_db)):
    '''
    功能简介：存储用户的自定义模板。
    '''
    try:
        user_name = template_save.user_name
        collection = db[user_name]['generation']
        res = collection.update_one({'name': template_save.save_name}, {"$set":{"content":template_save.template_content, "type":"template"}}, upsert=True)
        return {'code':200, 'data':'', 'message':'success'} 
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# TODO
@router_generate.post("/standard-api/generate/save_template/")
def save_generation_template(template_save: TemplateSave, db=Depends(get_db)):
    '''
    功能简介：存储用户的自定义模板。
    '''
    try:
        user_name = template_save.user_name
        collection = db[user_name]['generation']
        res = collection.update_one({'name': template_save.save_name}, {"$set":{"content":template_save.template_content, "type":"template"}}, upsert=True)
        return {'code':200, 'data':'', 'message':'success'} 
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# 用户空间增删改查
# 查-列表
@router_generate.get("/standard-api/userspace/filedlist/")
def userspace_filedlist(user_name, filedname, db=Depends(get_db)):
    '''
    功能简介：获取用户空间中指定数据域的命名列表。
    '''

    # 聚合管道：将 models_config 转换为数组形式
    pipeline = [
        {"$match": {"name":user_name}},
        {"$project": {"model_fields": {"$objectToArray": "$models_config"}}},
        {"$unwind": "$model_fields"},
        {"$group": {"_id": None, "fields": {"$addToSet": "$model_fields.k"}}}
    ]
    collection = db['init']
    # 执行聚合查询
    try:
        result = list(collection.aggregate(pipeline))
        # 提取结果中的字段名
        if result:
            fields = result[0]['fields']
            return {'code':200, 'data':fields, 'message':'success'}
        return {'code':200, 'data':[], 'message':'success'}
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}
# 查-详细配置
@router_generate.get("/standard-api/userspace/filedvalue/")
def userspace_filedvalue(user_name, filedname, item_name, db=Depends(get_db)):
    '''
    功能简介：获取用户空间中指定数据域的命名列表。
    '''
    query = {'name':user_name}
    content = {f'{filedname}.{item_name}':1}
    collection = db['init']
    # 执行聚合查询
    try:
        res = collection.find_one(query, content)
        if res: return {'code':200, 'data':res[filedname][item_name], 'message':'success'}
        return {'code':200, 'data':'', 'message':'success'}
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# 增
@router_generate.post("/standard-api/userspace/add/")
def userspace_filedlist_add(user_name, filedname: str, item: FiledConfig, db=Depends(get_db)):
    '''
    功能简介：为用户空间指定域中添加一条信息。
    '''
    def update_config(collection, user_name, config_name, config_info):
        if not config_name: return False
        query = {"name": user_name}
        update = {"$set": {f"models_config.{config_name}":config_info}}
        # 执行查询
        result = collection.update_one(query, update)
        if result.modified_count > 0: return True
        return False

    try:
        user_collection = db['init']
        config_dict = item.models_config.dict()
        models_config_dict = {key: (value.strip() if isinstance(value, str) else value) for key, value in config_dict.items()} # 去除前尾空格
        res = update_config(user_collection, user_name, item.models_config_name.strip(), models_config_dict)
        if not res: return {'code':500, 'data':'', 'message':'数据库操作失败'}
        return {'code':200, 'data':'', 'message':'success'}
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}
# 删
@router_generate.get("/standard-api/userspace/delete/")
def userspace_filedlist_delete(user_name, filedname: str, item_name: str, db=Depends(get_db)):
    '''
    功能简介：为用户空间指定域中删除一条。
    '''
    try:
        user_collection = db['init']
        query = {"name":user_name}
        update = {"$unset": {f"models_config.{item_name}":""}}
        # 执行查询
        result = user_collection.update_one(query, update)
        if result.modified_count == 0: return {'code':500, 'data':'', 'message':'数据库操作失败'}
        return {'code':200, 'data':'', 'message':'success'}
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# 测试(查询)
@router_generate.get("/standard-api/userspace/test/")
def userspace_filedlist_delete(user_name, filedname: str, item_name: str, db=Depends(get_db)):
    '''功能简介：测试指定API的联通性'''
    try:
        # 1. 数据库查询：获取API配置
        collection = db['init']
        query = {"name": user_name}
        # 投影仅保留models_config下的目标item（与查询条件匹配）
        projection = {f"models_config.{item_name}": 1, "_id": 0}  # 排除_id字段
        res = collection.find_one(query, projection)
        
        # 检查查询结果是否存在
        if not res:
            return {"code": 404, "data": "", "message": "未找到用户或配置"}
        
        # 提取API配置（注意：从models_config下获取，与投影条件对应）
        # 若filedname实际是"models_config"，可直接用res.get("models_config")
        models_config = res.get("models_config")
        if not models_config or item_name not in models_config:
            return {"code": 404, "data": "", "message": f"未找到{item_name}对应的API配置"}
        api_config = models_config[item_name]
        
        # 2. 构造外部API请求参数
        # 处理URL拼接（确保正确的路径分隔）
        api_base = api_config.get("api_base", "").rstrip("/")
        url = f"{api_base}/chat/completions" if api_base else ""
        if not url:
            return {"code": 400, "data": "", "message": "API基础地址配置为空"}
        
        api_key = api_config.get("api_key")
        deployment_name = api_config.get("deployment_name")
        if not api_key or not deployment_name:
            return {"code": 400, "data": "", "message": "API密钥或模型部署名配置缺失"}
        
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}"
        }
        data = {
            "model": deployment_name,
            "messages": [
                {"role": "system", "content": "You are a helpful assistant."},
                {"role": "user", "content": "你好，请问你是谁!"}
            ],
            "stream": False
        }
        
        # 3. 发送请求并处理响应
        try:
            response = requests.post(url, headers=headers, json=data, timeout=10)  # 增加超时控制
            response.raise_for_status()  # 触发HTTP错误（如401、404）
            return {
                "code": 200,
                "data": response.json(),
                "message": "success"
            }
        except requests.exceptions.RequestException as e:
            # 细化外部API错误信息
            return {
                "code": 502,
                "data": str(e),
                "message": "外部API请求失败（检查地址、密钥或网络）"
            }
    
    except KeyError as e:
        return {"code": 500, "data": str(e), "message": "配置字段缺失（检查数据库结构）"}
    except Exception as e:
        return {"code": 500, "data": str(e), "message": "服务器内部错误"}
    


