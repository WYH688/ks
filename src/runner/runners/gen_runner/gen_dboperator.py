import copy, logging
from typing import Union
from pymongo import MongoClient
from pymongo.collection import Collection
from dependencies import get_db
from data_model import DBOperator, GENERATION_STATUS

db = get_db()
logger = logging.getLogger(__name__)

# 为什么种子文件一定要单独使用一个数据域？为什么不能够使用通用上传的数据集？
def get_search_condition(name, filedname, filedvalue):
    '''
    功能简介：根据name、filedname、filedvalue构建搜索条件
    备注：1. 当filedname或filedvalue为None或"None"时，search_condition只包含name字段
    '''
    # 兼容filedname和filedvalue参数
    filedname = None if filedname == "None" else filedname 
    filedvalue = None if filedvalue == "None" else filedvalue 
    if not filedname or not filedvalue:
        search_condition = {'name': name}
    else:
        search_condition = {'name': name, filedname:filedvalue}
    return search_condition

def get_content(user_name, tab, filename, db, filedname=None, filedvalue=None, limit=0):
    '''
    功能简介：从指定数据域空间中读取数据
    '''
    collections = db[user_name][tab]
    search_condition = get_search_condition(filename, filedname, filedvalue)
    result = collections.find_one(search_condition, {'_id':0})
    sub_type = '' if filedname != 'type' else filedvalue
    if result:
        if result.get('is_large', False):  # 如果is_large字段为True
            if not sub_type:
                large_collection = db[user_name]['large'][result['content']]  # 在大数据的集
            else:
                large_collection = db[user_name]['large'][sub_type][result['content']]  # 在大数据的集
            if limit:
                large_data = [doc['content'] for doc in large_collection.find({}, {'_id':0, 'content':1}).limit(limit)]  
            else:
                large_data = [doc['content'] for doc in large_collection.find({}, {'_id':0, 'content':1})]  

            if large_data:
                result['content'] = large_data  # 将查询到的大数据放回原位置
    return result['content']

def data_delete_std(user_name: str, db_type: str, name: str, filedname:Union[None, str] = None, filedvalue:Union[None, str] = None, sub_type: str='', db=db):
    '''
    功能简述：删除指定文件名的doc,包括大数据删除
    备注：1. 添加大数据子域sub_type的删除(24.6.3)
    '''

    try:
        user_collection = db[user_name][db_type]
        search_condition = get_search_condition(name, filedname, filedvalue)

        dataset = user_collection.find_one(search_condition, {'_id':0})
        if not dataset:
            return {'code':500, 'data':'', 'message':'没有对应数据'}

        if dataset.get('is_large', False):
            if not sub_type:
                db[user_name]['large'][dataset['content']].drop()
            else:
                db[user_name]['large'][sub_type][dataset['content']].drop()

        user_collection.delete_one({'name': name})
        return {'code':200, 'data':'', 'message':'success'} 
    except:
        return {'code':500, 'data':'', 'message':'数据库操作失败'}

# 添加位图管理器
class TaskBitmapManager:
    """
    任务位图管理器。用于在 MongoDB 文档中嵌入式管理任务的完成状态位图。
    适用于任务总数在 50 万左右的场景 (~62.5 KB 数据)。
    
    注意：为了性能和 MongoDB 限制，位图更新采用先读后写 ($set) 的方式，
          在高并发下可能存在更新丢失的风险，需要调用方保证互斥或使用版本号。
    """
    # MongoDB 集合名和字段名
    USER_COLLECTION_NAME = 'init'
    TASK_SLOTS_FIELD = 'task_slots'
    BITMAP_FIELD = 'bitmap'
    
    def __init__(self, db, user_name: str):
        """
        初始化管理器。
        :param db: MongoDB 数据库连接对象。
        :param user_name: 当前操作的用户名。
        """
        self.db = db
        self.user_name = user_name
        self.user_collection: Collection = self.db[self.USER_COLLECTION_NAME]
        
    def _get_slot_document(self, slot_id: int):
        """
        获取包含特定 slot_id 的任务槽文档。
        """
        projection = {
            '_id': 0,
            self.TASK_SLOTS_FIELD: {'$elemMatch': {'slot_id': slot_id}}
        }
        document = self.user_collection.find_one({'name': self.user_name}, projection)
        
        if document and document.get(self.TASK_SLOTS_FIELD):
            return document[self.TASK_SLOTS_FIELD][0]
        return None

    # TODO 这里地方需要添加额外初始化字段，同时该操作应该是调度器来完成的
    def initialize_bitmap(self, slot_id: int, total: int):
        """
        初始化或清空任务槽的位图。
        :param slot_id: 任务槽 ID。
        :param total: 任务总数 (数据的总行数)。
        """
        required_bytes = (total + 7) // 8  # 向上取整计算所需字节数
        empty_bitmap = b'\x00' * required_bytes
        
        # 将 process 字段清零，并将位图设置为全 0 字节块
        update_result = self.user_collection.update_one(
            {'name': self.user_name, f'{self.TASK_SLOTS_FIELD}.slot_id': slot_id},
            {
                '$set': {
                    f'{self.TASK_SLOTS_FIELD}.$.process': 0,
                    f'{self.TASK_SLOTS_FIELD}.$.{self.BITMAP_FIELD}': empty_bitmap
                }
            }
        )
        return update_result.modified_count > 0

    def set_completed_batch(self, slot_id: int, indices: list[int]):
        """
        批量更新 task_slots 中的 process 计数，并更新 bitmap_bytes。
        
        :param slot_id: 任务槽 ID。
        :param indices: 已完成数据的索引列表 (0-based)。
        """
        
        if not indices:
            return True # 无需更新，返回成功

        # 1. 从 DB 拉取当前任务槽的数据和位图
        slot_data = self._get_slot_document(slot_id)
        if not slot_data:
            return 0
        
        current_bytes = slot_data.get(self.BITMAP_FIELD, b'')
        byte_array = bytearray(current_bytes)
        
        max_index = max(indices) if indices else -1
        required_length = (max_index // 8) + 1
        
        # 2. 确保 byte_array 长度足够 (防止索引超出当前位图长度)
        if len(byte_array) < required_length:
            byte_array.extend(b'\x00' * (required_length - len(byte_array)))

        # 3. 批量在应用层修改位图并计算总增量
        total_inc_value = 0
        
        # 遍历所有待标记的索引
        for index in indices:
            byte_offset = index // 8
            bit_offset = index % 8
            mask = 1 << bit_offset

            # 检查索引是否有效（应在生成器端保证，这里作为防御性检查）
            if byte_offset >= len(byte_array):
                # 如果索引超出最大可能长度，说明 total 参数设置错误，跳过
                continue 

            # 检查该位是否已被设置 (判断是否是新增完成)
            is_newly_completed = not (byte_array[byte_offset] & mask)
            
            if is_newly_completed:
                byte_array[byte_offset] |= mask  # 设置位
                total_inc_value += 1             # 统计新增完成的数量
        
        # 4. 一次性原子更新 DB: $inc 和 $set 在一次操作中更新
        # 只有当有新完成的数据时才需要写入 DB
        if total_inc_value > 0 or len(indices) > 0:
            update_result = self.user_collection.update_one(
                {'name': self.user_name, f'{self.TASK_SLOTS_FIELD}.slot_id': slot_id},
                {
                    # 累加新增完成的数量
                    '$inc': {f'{self.TASK_SLOTS_FIELD}.$.process': total_inc_value}, 
                    # $set 整个修改后的位图
                    '$set': {f'{self.TASK_SLOTS_FIELD}.$.{self.BITMAP_FIELD}': bytes(byte_array)} 
                }
            )
            return update_result.modified_count > 0
        
        return True # 所有索引都已标记完成

    def get_incomplete_indices(self, slot_id: int, total: int, limit: int = 0) -> list[int]:
        """
        根据位图找到未生成的数据索引。
            :param slot_id: 任务槽 ID。
            :param total: 任务总数。
            :param limit: 最多返回的索引数量 (0 表示不限制)。
            :return: 未完成数据的索引列表。
        """
        slot_data = self._get_slot_document(slot_id)
        if not slot_data:
            return []
        
        bitmap_bytes = slot_data.get(self.BITMAP_FIELD, b'')
        incomplete_indices = []
        
        # 1. 遍历已存储的位图字节
        for byte_index, byte_value in enumerate(bitmap_bytes):
            for bit_offset in range(8):
                i = byte_index * 8 + bit_offset
                
                # 检查是否已达到总数或限制
                if i >= total or (limit > 0 and len(incomplete_indices) >= limit):
                    break 

                # 检查位是否为 0 (未完成)
                if not (byte_value & (1 << bit_offset)):
                    incomplete_indices.append(i)
            
            if i >= total or (limit > 0 and len(incomplete_indices) >= limit):
                break

        # 2. 处理位图末尾之外，但仍在 total 范围内的索引 (如果 total > len(bitmap_bytes)*8)
        current_max_index = len(bitmap_bytes) * 8
        while current_max_index < total and (limit == 0 or len(incomplete_indices) < limit):
            incomplete_indices.append(current_max_index)
            current_max_index += 1
            
        return incomplete_indices
        
from datetime import datetime

class TCBOperator:
    """适配无slot_id的TCB操作类（通过task_id定位）"""
    
    def __init__(self, db, user_name):
        self.db = db
        self.user_name = user_name
        self.collections = self.db['init']
        self.bitmap_manager = TaskBitmapManager(db, user_name)
    
    def _find_tcb_index(self, task_id: str) -> int:
        """查找TCB在列表中的索引位置"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return -1
        
        for index, slot in enumerate(user_doc['task_slots']):
            if slot.get('task_id') == task_id:
                return index
        return -1
    
    def get_tcb(self, task_id: str) -> dict:
        """获取完整的TCB对象"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return None
        
        for slot in user_doc['task_slots']:
            if slot.get('task_id') == task_id:
                return slot.copy()
        return None
    
    def get_field(self, task_id: str, field_name: str):
        """获取TCB字段值"""
        tcb = self.get_tcb(task_id)
        return tcb.get(field_name) if tcb else None
    
    def set_field(self, task_id: str, field_name: str, value):
        """设置TCB字段值"""
        result = self.collections.update_one(
            {
                'name': self.user_name,
                'task_slots.task_id': task_id
            },
            {
                '$set': {
                    f'task_slots.$.{field_name}': value,
                    'task_slots.$.update_time': datetime.now(),
                    'task_slots.$.last_active_time': datetime.now()
                }
            }
        )
        return result.modified_count > 0
    
    def set_fields(self, task_id: str, **kwargs):
        """批量设置字段"""
        update_data = {}
        for key, value in kwargs.items():
            update_data[f'task_slots.$.{key}'] = value
        
        # 自动更新时间戳
        update_data['task_slots.$.update_time'] = datetime.now()
        update_data['task_slots.$.last_active_time'] = datetime.now()
        
        result = self.collections.update_one(
            {
                'name': self.user_name,
                'task_slots.task_id': task_id
            },
            {'$set': update_data}
        )
        return result.modified_count > 0
    
    def increment_field(self, task_id: str, field_name: str, step: int = 1):
        """递增字段值"""
        result = self.collections.update_one(
            {
                'name': self.user_name,
                'task_slots.task_id': task_id
            },
            {
                '$inc': {f'task_slots.$.{field_name}': step},
                '$set': {
                    'task_slots.$.update_time': datetime.now(),
                    'task_slots.$.last_active_time': datetime.now()
                }
            }
        )
        return result.modified_count > 0
    
    # ======== 快捷方法 ========
    def get_template_name(self, task_id: str) -> str:
        """获取模板名称"""
        return self.get_field(task_id, 'template_name')
    
    def get_seed_name(self, task_id: str) -> str:
        """获取种子名称"""
        return self.get_field(task_id, 'seed_name')
    
    def get_total(self, task_id: str) -> str:
        """获取种子名称"""
        return self.get_field(task_id, 'total')
    
    def set_total(self, task_id: str, total: int) -> bool:
        """设置任务状态"""
        return self.set_field(task_id, 'total', total)
    
    def get_abort(self, task_id: str) -> bool:
        """获取中断标志"""
        return self.get_field(task_id, 'abort')
    
    def get_status(self, task_id: str) -> str:
        """获取任务状态"""
        return self.get_field(task_id, 'status')
    
    def set_status(self, task_id: str, status: str) -> bool:
        """设置任务状态"""
        return self.set_field(task_id, 'status', status)
    
    def set_progress(self, task_id: str, progress: int) -> bool:
        """设置进度"""
        return self.set_field(task_id, 'process', progress)
    
    def update_progress(self, task_id: str, step: int = 1) -> bool:
        """更新进度（递增）"""
        return self.increment_field(task_id, 'process', step)
    
    def set_heartbeat(self, task_id: str, heartbeat: str = None) -> bool:
        """设置心跳"""
        if heartbeat is None:
            heartbeat = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return self.set_field(task_id, 'heart', heartbeat)
    
    def add_error(self, task_id: str, error_code: str) -> bool:
        """设置错误码"""
        return self.set_fields(task_id, error_code=error_code, status='failed', abort=1)
    
    def get_all_tasks(self) -> list:
        """获取所有任务"""
        user_doc = self.collections.find_one({'name': self.user_name})
        return user_doc.get('task_slots', []) if user_doc else []
    
    def get_active_tasks(self) -> list:
        """获取活跃任务（ready/running）"""
        all_tasks = self.get_all_tasks()
        return [task for task in all_tasks if task.get('status') in ['ready', 'running']]

class GenDBOperator(DBOperator):
    """
    数据库操作器：
    1. 利用TaskSlotManager操作数据库中任务TCB管理（执行端不用）
    2. 利用TCBoperator操作数据库TCB（调度端不用）
    3. 对生成空间进行操作，例如取seed，取template，存储生成数据
    """
    def __init__(self, user_name):
        super().__init__(user_name)

        self.tcb_op = TCBOperator(
            db=self.db,
            user_name=self.user_name
        )

    def db_get_template(self, template_name):
        '''
        功能简介：读取模板文件内容，支持大数据存储
        返回：字典格式 {'text': '...', 'sep': '...'} 或原格式
        '''
        content = get_content(self.user_name, 'generation', template_name, self.db, filedname='type', filedvalue='template')
        # 适配新的 list[dict] 格式 - 取第一个元素
        if isinstance(content, list) and len(content) > 0:
            return content[0]
        return content

    def db_get_seed(self, seed_name, limit=0):
        '''
        version: 24.5.13
        功能简介：读取种子文件中的内容，添加大数据读取。
        '''
        return get_content(self.user_name, 'dataset_info', seed_name, self.db, limit=limit)

    def db_fetch_seed_data_by_indices(self, seed_name: str, indices: list[int]):
        """
        根据索引列表从数据源获取数据，不再兼容小数据模式！！
        优化：这里只取数据，不带元信息。
        """
        tab = 'dataset_info'
        seed_info_collection = self.db[self.user_name][tab]
        
        # 1. 查找种子元信息
        result = seed_info_collection.find_one({'name': seed_name}, {'_id': 0})
        if not result:
            return []

        # 获取 large_collection 名称（简化处理）
        large_collection_name = result['content'] 
        large_collection = self.db[self.user_name]['large'][large_collection_name]

        # 使用 $in 查询指定的索引
        find_query = {'index': {'$in': indices}}
        
        # 排序和投影
        large_data_cursor = large_collection.find(
            find_query, 
            {'_id': 0, 'content': 1, 'index': 1}
        ).sort('index', 1) 
        
        # 组装结果
        return [doc['content'] for doc in large_data_cursor]

    def db_set_generated(self, generate_filename, is_large=False):
        '''
        version: 24.6.3
        功能简介：删除旧生成数据，创建空的生成数据空间。支持大数据
        '''
        collections = self.db[self.user_name]['generation']
        # 删除生成的旧数据
        data_delete_std(self.user_name, 'generation', generate_filename, 'type', 'generated_data', 'generated_data', db=self.db)
        # 创建生成存储空间
        content = [] if not is_large else generate_filename
        collections.update_one(
            {'name':generate_filename, "type":"generated_data"}, 
            {"$set":{"content":content, 'is_large':is_large, "total_nums":0, "columns":[]}}, upsert=True)

        collection = self.db[self.user_name]['large']['generated_data'][generate_filename]

    def db_append_sample(self, sample, generate_filename, slot_id, idx=0):
        '''
        功能简介：单条数据写入数据库
        备注：11-25，不再支持小数据存储方式！！！其不方便断点续连位图处理
        '''
        collections = self.db[self.user_name]['large']['generated_data'][generate_filename]
        data = {'name':generate_filename, 'line_number':idx, 'content':sample}
        collections.insert_one(data)
        self.tcb_op.bitmap_manager.set_completed_batch(slot_id, [idx])
            
    def db_append_samples_batch(self, 
                                samples: list[dict], 
                                generate_filename: str, 
                                indices: list[int],
                                slot_id: int) -> bool:
        """
        【新增核心方法】批量写入生成数据并批量更新位图。
        
        :param samples: 要写入的数据列表（每个元素包含 'prompt' 和 'response'）。
        :param indices: 对应样本的原始索引列表。
        :return: 成功返回 True。
        """
        if not samples or len(samples) != len(indices):
            return False

        try:
            # 大数据模式：使用 insert_many 实现高效批量写入
            collections = self.db[self.user_name]['large']['generated_data'][generate_filename]
            
            documents_to_insert = [
                {'index': idx, 'content': sample}
                for idx, sample in zip(indices, samples)
            ]
            
            collections.insert_many(documents_to_insert)

            self.tcb_op.bitmap_manager.set_completed_batch(slot_id, indices)
            
            return True

        except Exception as e:
            # 记录写入或位图更新失败的日志
            logger.error(f"批量写入数据或更新位图失败: {str(e)}")
            # 注意：这里需要考虑事务或回滚，但对于简单的任务控制，通常选择失败即终止。
            return False

    def db_set_meta(self, generate_filename, filedname=None, filedvalue=None):
        '''
        功能简介：实现数据的元信息添加。使得生成和数据上传的数据结构一致。
        元信息包括：数据名(name),大数据存储标志(is_large),数据总数(total_nums),数据列名列表(columns)共4个元信息。
        备注： 1.添加大数据元信息的计算。(v24.6.4)
        '''
        # 1. 准备数据
        collections = self.db[self.user_name]['generation']

        # 2. 元信息计算
        if not filedname or not filedvalue:
            search_condition = {'name': generate_filename}
        else:
            search_condition = {'name': generate_filename, filedname: filedvalue}

        data = collections.find_one(search_condition, {'_id':0})
        is_large = data['is_large']
 
        if not is_large:
            total_nums = len(data['content'])
        else:
            collections_large = self.db[self.user_name]['large']['generated_data'][generate_filename]
            total_nums = collections_large.count_documents({})

        meta_info = {
            "total_nums": total_nums,
            "columns":['prompt', 'response'],
        }
        # 3. 插入元信息
        collections.update_one(
            search_condition,
            {"$set": meta_info}, 
            upsert=True
        )
    
    def db_add_heart(self, heart):
        '''
        功能简介：数据生成状态空间心跳。
        '''
        collections = self.db['init']
        # heart = collections.find_one({"name":self.user_name})['generation_status']['heart']
        collections.update_one({'name':self.user_name}, {"$set":{f'generation_status.heart':heart}})

def db_userspace_filedvalue(user_name, filedname, item_name):
    '''
    功能简介：获取用户空间中指定数据域的命名列表。
    '''
    query = {'name':user_name}
    content = {f'{filedname}.{item_name}':1}
    collection = db['init']
    res = collection.find_one(query, content)
    return res[filedname][item_name]
