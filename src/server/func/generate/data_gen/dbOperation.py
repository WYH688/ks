import copy
from datetime import datetime
from common import DBOperator
from dependencies import get_db, MAX_TASK_SLOTS, MAX_CONCURRENT_TASKS
from func.utils import get_content
from func.file.store import data_delete_std
from taskdata import TASK_CONTROL_BLOCK as TCB
from pymongo.collection import Collection

db = get_db()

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

# 用于管理用户状态空间中TCB内容的
class TaskSlotManager:
    """任务槽位管理器 - 简化版（不复用TCB）""" 
    def __init__(self, db, user_name, max_total_slots=MAX_TASK_SLOTS, max_concurrent_tasks=MAX_CONCURRENT_TASKS):
        self.db = db
        self.bitmap_manager = TaskBitmapManager(db, user_name)
        self.user_name = user_name
        self.collections = self.db['init']
        self.MAX_TASK_SLOTS = max_total_slots    # 最大槽位总数
        self.MAX_CONCURRENT_TASKS = max_concurrent_tasks  # 最大并发任务数
        self.ACTIVE_STATUSES = {'ready', 'running'}  # 活跃任务状态
    
    def init_task_slots(self):
        """初始化用户的任务槽位空间（原设计方式）"""
        user_doc = self.collections.find_one({'name': self.user_name})
        
        if not user_doc or 'task_slots' not in user_doc:
            # 初始化空的任务槽位列表
            self.collections.update_one(
                {'name': self.user_name},
                {"$set": {'task_slots': []}},
                upsert=True
            )
    
    def can_create_new_task(self):
        """
        检查是否可以创建新任务：11-25版本
        1. 激活状态任务少于总最大任务槽数，则可以创建任务
        """
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return True
        
        active_count = sum(
            1 for slot in user_doc['task_slots'] 
            if slot.get('status') in self.ACTIVE_STATUSES
        )
        
        return active_count < self.MAX_TASK_SLOTS
    
    def create_new_task(self, task_id, generate_number, template_name=None, seed_name=None, generate_filename=None, task_config_dict: dict=None):
        """创建新槽位并直接初始化任务信息（不复用）"""
        # 1. 检查并发限制
        if not self.can_create_new_task():
            return None
        
        # 2. 清理空间
        self._clean_old_slots(required_slots=1)
        
        # 3. 检查是否有空间
        user_doc = self.collections.find_one({'name': self.user_name})
        current_count = len(user_doc.get('task_slots', [])) if user_doc else 0
        
        if current_count >= self.MAX_TASK_SLOTS:
            return None
        
        # 4. 创建新槽位
        slot_id = self._get_next_slot_id()
        current_time = datetime.now()
        
        # TODO 这个地方还有问题，total并不是数据长度是多上，而是数据长度和用户设置上限中最小值决定
        total = min(self._get_seed_total_count(seed_name), generate_number)
        new_slot = copy.deepcopy(TCB)
        
        new_slot.update({
            "slot_id": slot_id,
            "task_id": task_id,
            "status": "pending",  # 直接设为就绪状态
            "template_name": template_name,
            "seed_name": seed_name,
            "generate_filename": generate_filename,
            "create_time": current_time,
            "last_active_time": current_time,
            "update_time": current_time,
            "total": total, 
            "bitmap": b"",
            # 【新增字段】存储完整的任务配置字典
            "task_config": task_config_dict or {}
        })
        
        # 5. 插入新槽位
        self.collections.update_one(
            {'name': self.user_name},
            {
                "$push": {'task_slots': new_slot},
                "$set": {'update_time': datetime.now()}
            }
        )
            
        res = self.bitmap_manager.initialize_bitmap(slot_id, total)
        if not res:
            return None
        
        return slot_id
    
    # --- 保留的核心方法 ---
    def update_slot(self, slot_id, **kwargs):
        """更新槽位字段"""
        update_data = {
            f'task_slots.$.{k}': v for k, v in kwargs.items()
        }
        update_data['task_slots.$.last_active_time'] = datetime.now()
        update_data['task_slots.$.update_time'] = datetime.now()
        
        self.collections.update_one(
            {'name': self.user_name, 'task_slots.slot_id': slot_id},
            {'$set': update_data}
        )
    
    def get_slot_info(self, slot_id):
        """获取槽位信息"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if user_doc and 'task_slots' in user_doc:
            for slot in user_doc['task_slots']:
                if slot.get('slot_id') == slot_id:
                    return slot
        return None
    
    def get_all_slots(self):
        """获取所有槽位"""
        user_doc = self.collections.find_one({'name': self.user_name})
        return user_doc.get('task_slots', []) if user_doc else []
    
    def delete_slot(self, slot_id):
        """删除指定槽位"""
        self.collections.update_one(
            {'name': self.user_name},
            {
                '$pull': {'task_slots': {'slot_id': slot_id}},
                '$set': {'update_time': datetime.now()}
            }
        )
    
    def get_active_tasks(self):
        """获取活跃任务"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return []
        
        return [
            slot for slot in user_doc['task_slots'] 
            if slot.get('status') in self.ACTIVE_STATUSES
        ]
    
    # 修正：查询文件名冲突的任务（核心方法 - 检查所有任务）
    def get_conflicting_tasks(self, target_filename):
        """
        查询当前用户下，文件名相同的冲突任务，无论任务状态如何。
        这意味着任何已存在任务的 generate_filename 都不能与 target_filename 相同。
        
        :param target_filename: 目标输出文件名
        :return: 冲突的任务槽位列表
        """
        # 1. 获取当前用户文档
        user_doc = self.collections.find_one({'name': self.user_name})
        
        # 优化：如果文档或槽位不存在，直接返回空列表
        if not user_doc or 'task_slots' not in user_doc:
            return []  
        
        # 2. 过滤冲突任务：仅检查文件名是否匹配
        # 移除状态过滤条件，检查所有槽位
        conflicting_slots = [
            slot for slot in user_doc['task_slots']
            if slot.get('generate_filename') == target_filename # 匹配输出文件名
        ]
        
        # 3. 返回冲突列表
        return conflicting_slots
    
    def _get_next_slot_id(self):
        """获取下一个可用的slot_id（原设计方式：通过查找最大值）"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if user_doc and 'task_slots' in user_doc and user_doc['task_slots']:
            # 找到当前最大的slot_id并加1
            max_id = max(slot['slot_id'] for slot in user_doc['task_slots'])
            return max_id + 1
        return 1  # 如果没有槽位，从1开始
    
    def _clean_old_slots(self, required_slots=1):
        """按需清理槽位"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return 0
        
        task_slots = user_doc['task_slots']
        total_slots = len(task_slots)
        
        slots_to_clean = max(0, (total_slots + required_slots) - self.MAX_TASK_SLOTS)
        if slots_to_clean <= 0:
            return 0
        
        # 分类槽位
        active_slots = []
        cleanable_slots = []
        
        for slot in task_slots:
            slot_status = slot.get('status', 'idle')
            if slot_status in self.ACTIVE_STATUSES:
                active_slots.append(slot)
            else:
                cleanable_slots.append(slot)
        
        if len(cleanable_slots) < slots_to_clean:
            return 0
        
        # 清理最旧的槽位
        cleanable_slots_sorted = sorted(
            cleanable_slots,
            key=lambda x: x.get('create_time', datetime.min)
        )
        slots_to_keep_cleanable = cleanable_slots_sorted[slots_to_clean:]
        
        # 合并并更新
        slots_to_keep = active_slots + slots_to_keep_cleanable
        slots_to_keep_sorted = sorted(slots_to_keep, key=lambda x: x['slot_id'])
        
        self.collections.update_one(
            {'name': self.user_name},
            {"$set": {
                'task_slots': slots_to_keep_sorted,
                'update_time': datetime.now()
            }}
        )
        
        return slots_to_clean

    def _get_seed_total_count(self, seed_name: str) -> int:
            """
            【新增方法】获取种子文件的总行数。
            假设 total_nums 存储在 'generation' 集合的元信息中，类型为 'seed'。
            """
            try:
                collections = self.db[self.user_name]['dataset_info']
                
                # 查找类型为 'seed' 的元信息
                result = collections.find_one(
                    {'name': seed_name}, 
                    {'_id': 0, 'total_nums': 1}
                )
                
                if result and 'total_nums' in result:
                    return result['total_nums']
                return 0
            except Exception as e:
                # 应该记录日志，但为了简洁，这里返回 0
                # logger.error(f"获取种子总行数失败 ({seed_name}): {e}")
                return 0

class GenDBOperator(DBOperator):
    def __init__(self, user_name):
        super().__init__(user_name)
        # 初始化槽位管理器
        self.slot_manager = TaskSlotManager(
            db=self.db,
            user_name=self.user_name,
        )
        # 确保槽位已初始化
        self.slot_manager.init_task_slots()

    def db_get_template(self):
        if self.template_name:
            collections = self.db[self.user_name]['generation']
            template = collections.find_one({'name':self.template_name})
            return template['content']
        else:
            self.db_status_set('abort', '1')
            return None

    def db_get_seed(self, limit=0):
        '''
        version: 24.5.13
        功能简介：读取种子文件中的内容，添加大数据读取。
        '''
        if self.seed_name:
            return get_content(self.user_name, 'generation', self.seed_name, self.db, 'type', 'seed', limit)
        else:
            self.db_status_set('abort', '1')
            return None

    def db_set_generated(self, is_large=False):
        '''
        version: 24.6.3
        功能简介：删除旧生成数据，创建空的生成数据空间。支持大数据
        '''
        collections = self.db[self.user_name]['generation']
        # 删除生成的旧数据
        data_delete_std(self.user_name, 'generation', self.generate_filename, 'type', 'generated_data', 'generated_data', db=self.db)
        # 创建生成存储空间
        content = [] if not is_large else self.generate_filename
        collections.update_one(
            {'name':self.generate_filename, "type":"generated_data"}, 
            {"$set":{"content":content, 'is_large':is_large, "total_nums":0, "columns":[]}}, upsert=True)

        collection = self.db[self.user_name]['large']['generated_data'][self.generate_filename]

    def db_set_meta(self, filedname=None, filedvalue=None):
        '''
        功能简介：实现数据的元信息添加。使得生成和数据上传的数据结构一致。
        元信息包括：数据名(name),大数据存储标志(is_large),数据总数(total_nums),数据列名列表(columns)共4个元信息。
        备注： 1.添加大数据元信息的计算。(v24.6.4)
        '''
        # 1. 准备数据
        collections = self.db[self.user_name]['generation']

        # 2. 元信息计算
        if not filedname or not filedvalue:
            search_condition = {'name': self.generate_filename}
        else:
            search_condition = {'name': self.generate_filename, filedname: filedvalue}

        data = collections.find_one(search_condition, {'_id':0})
        is_large = data['is_large']
 
        if not is_large:
            total_nums = len(data['content'])
        else:
            collections_large = self.db[self.user_name]['large']['generated_data'][self.generate_filename]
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
        
    def db_status_set(self, key, value):
        collections = self.db['init']
        collections.update_one({'name':self.user_name}, {"$set":{f'generation_status.{key}':value}})

    def db_status_get(self, key):
        collections = self.db['init']
        status = collections.find_one({"name":self.user_name})
        return status['generation_status'][key]
    
    def db_add_heart(self, heart):
        '''
        功能简介：数据生成状态空间心跳。
        '''
        collections = self.db['init']
        # heart = collections.find_one({"name":self.user_name})['generation_status']['heart']
        collections.update_one({'name':self.user_name}, {"$set":{f'generation_status.heart':heart}})
        
    def db_check_filename_exists(self, filename: str, file_type: str = 'generated_data') -> bool:
            """
            检查指定文件名是否已存在于用户的数据空间中（基于 name 和 type）。
            
            Args:
                filename (str): 待检查的文件名。
                file_type (str): 待检查的数据类型（默认为生成的成品数据）。
                
            Returns:
                bool: 如果文件存在，返回 True；否则返回 False。
            """
            # 访问用户的数据集合
            collections = self.db[self.user_name]['generation']
            
            # 构造查询条件
            query_condition = {
                'name': filename,
                'type': file_type
            }
            
            # 使用 count_documents 或 find_one 进行高效查找
            # find_one 比 count_documents 更快，因为它可以在找到第一个匹配项时停止
            result = collections.find_one(query_condition, {'_id': 1}) # 只投影 _id
            
            return result is not None
    # --- 通用检查方法（检查 generation 集合中的配置项，如模板）---
    def db_check_item_exists(self, item_name: str, item_type: str) -> bool:
        """
        通用方法：检查用户 'generation' 集合中是否存在指定名称和类型的数据项。
        适用于模板等配置项。
        """
        if not item_name or not item_type:
            return False
            
        collections = self.db[self.user_name]['generation']
        
        query_condition = {
            'name': item_name,
            'type': item_type
        }
        
        result = collections.find_one(query_condition, {'_id': 1})
        return result is not None

    # --- 新增种子文件检查方法（检查 dataset_info 集合）---
    def db_check_seed_exists(self, seed_name: str) -> bool:
        """
        专用方法：检查用户 'dataset_info' 集合中是否存在指定的种子文件。
        """
        if not seed_name:
            return False
            
        # ⚠️ 注意：集合名称是 'dataset_info'
        collections = self.db[self.user_name]['dataset_info']
        
        query_condition = {'name': seed_name}
        
        result = collections.find_one(query_condition, {'_id': 1})
        return result is not None

    # --- 新增获取模型配置方法（封装原来的逻辑） ---
    def db_get_model_config(self, model_name: str) -> dict | None:
        """
        获取用户配置中的指定模型配置详情。
        这封装了之前在全局函数中对 db['init']['models_config'] 的访问。
        """
        if not model_name:
            return None
            
        # 假设 db['init'] 存储了用户配置
        collection = self.db['init'] 
        query = {'name': self.user_name}
        
        # 投影出指定的模型配置
        content = {f'models_config.{model_name}': 1, '_id': 0}
        res = collection.find_one(query, content)
        
        # 安全地访问嵌套字段
        if res and 'models_config' in res and isinstance(res['models_config'], dict):
            return res['models_config'].get(model_name)
        
        return None

def db_userspace_filedvalue(user_name, filedname, item_name):
    '''
    功能简介：获取用户空间中指定数据域的命名列表。
    '''
    query = {'name':user_name}
    content = {f'{filedname}.{item_name}':1}
    collection = db['init']
    res = collection.find_one(query, content)
    return res[filedname][item_name]