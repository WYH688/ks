import copy
from datetime import datetime
from common import DBOperator
from dependencies import get_db, MAX_TASK_SLOTS, MAX_CONCURRENT_TASKS
from func.utils import get_content
from func.file.store import data_delete_std
from taskdata import TASK_CONTROL_BLOCK as TCB

db = get_db()

# 用于管理用户状态空间中TCB内容的
class TaskSlotManager:
    """任务槽位管理器 - 简化版（不复用TCB）""" 
    def __init__(self, db, user_name, max_total_slots=MAX_TASK_SLOTS, max_concurrent_tasks=MAX_CONCURRENT_TASKS):
        self.db = db
        self.user_name = user_name
        self.collections = self.db['init']
        self.MAX_TOTAL_SLOTS = max_total_slots    # 最大槽位总数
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
        
        slots_to_clean = max(0, (total_slots + required_slots) - self.MAX_TOTAL_SLOTS)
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
    
    def can_create_new_task(self):
        """检查是否可以创建新任务"""
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return True
        
        active_count = sum(
            1 for slot in user_doc['task_slots'] 
            if slot.get('status') in self.ACTIVE_STATUSES
        )
        
        return active_count < self.MAX_CONCURRENT_TASKS
    
    def create_new_task(self, task_id, template_name=None, seed_name=None, generate_filename=None):
        """创建新槽位并直接初始化任务信息（不复用）"""
        # 1. 检查并发限制
        if not self.can_create_new_task():
            return None
        
        # 2. 清理空间
        self._clean_old_slots(required_slots=1)
        
        # 3. 检查是否有空间
        user_doc = self.collections.find_one({'name': self.user_name})
        current_count = len(user_doc.get('task_slots', [])) if user_doc else 0
        
        if current_count >= self.MAX_TOTAL_SLOTS:
            return None
        
        # 4. 创建新槽位
        slot_id = self._get_next_slot_id()
        current_time = datetime.now()
        
        new_slot = copy.deepcopy(TCB)
        new_slot.update({
            "slot_id": slot_id,
            "task_id": task_id,
            "status": "ready",  # 直接设为就绪状态
            "template_name": template_name,
            "seed_name": seed_name,
            "generate_filename": generate_filename,
            "create_time": current_time,
            "last_active_time": current_time,
            "update_time": current_time
        })
        
        # 5. 插入新槽位
        self.collections.update_one(
            {'name': self.user_name},
            {
                "$push": {'task_slots': new_slot},
                "$set": {'update_time': datetime.now()}
            }
        )
        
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
    
    # 新增：查询文件名冲突的任务（核心方法）
    def get_conflicting_tasks(self, target_filename):
        """
        查询当前用户下，状态为 ready/running 且文件名相同的冲突任务
        :param target_filename: 目标输出文件名
        :return: 冲突的任务槽位列表
        """
        # 1. 获取当前用户文档
        user_doc = self.collections.find_one({'name': self.user_name})
        if not user_doc or 'task_slots' not in user_doc:
            return []  # 无用户文档或无任务槽位，无冲突
        
        # 2. 过滤冲突任务：状态在 CONFLICT_STATUSES + 文件名匹配
        conflicting_slots = [
            slot for slot in user_doc['task_slots']
            if (slot.get('status') in self.ACTIVE_STATUSES) and 
               (slot.get('generate_filename') == target_filename)  # 匹配输出文件名
        ]
        return conflicting_slots

class GenDBOperator(DBOperator):
    def __init__(self, user_name):
        super().__init__(user_name)
        # self.db_status_init()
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


    def db_append_sample(self, sample, filedname=None, filedvalue=None, is_large=False, idx=0):
        if not is_large:
            collections = self.db[self.user_name]['generation']

            if not filedname or not filedvalue:
                collections.update_one(
                    {'name': self.generate_filename}, 
                    {"$push": {"content": sample}}, 
                    upsert=True
                )
            else:
                collections.update_one(
                    {'name': self.generate_filename, filedname: filedvalue}, 
                    {"$push": {"content": sample}}, 
                    upsert=True
                )
        else:
            collections = self.db[self.user_name]['large']['generated_data'][self.generate_filename]
            data = {'name':self.generate_filename, 'line_number':idx, 'content':sample}
            collections.insert_one(data)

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

def db_userspace_filedvalue(user_name, filedname, item_name):
    '''
    功能简介：获取用户空间中指定数据域的命名列表。
    '''
    query = {'name':user_name}
    content = {f'{filedname}.{item_name}':1}
    collection = db['init']
    res = collection.find_one(query, content)
    return res[filedname][item_name]