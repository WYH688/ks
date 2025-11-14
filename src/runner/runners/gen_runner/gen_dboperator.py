import copy, logging
from typing import Union
from pymongo import MongoClient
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

class GenDBOperator(DBOperator):
    def __init__(self, user_name, template_name, seed_name, generate_filename):
        super().__init__(user_name)
        self.template_name = template_name 
        self.seed_name = seed_name
        self.generate_filename = generate_filename

    def db_get_template(self):
        if self.template_name:
            collections = self.db[self.user_name]['generation']
            template = collections.find_one({'name':self.template_name})
            return template['content']
        else:
            self.db_status_set('abort', '1')
            return None

    def db_get_seed_count(self):
        """
        优化：直接读取元信息中的total_nums（种子总条数）
        从 user_name.generation 集合中，type=seed且name=seed_name的文档中获取total_nums
        """
        if not self.seed_name:
            logger.warning(f"[GenDBOperator] 用户{self.user_name}的seed_name为空，无法获取种子总数")
            return 0
        
        try:
            # 1. 查询种子的元文档（type=seed，name=seed_name）
            generation_col = self.db[self.user_name]['generation']
            search_condition = {
                'name': self.seed_name,
                'type': 'seed'  # 明确匹配type=seed的文档
            }
            # 只需要返回total_nums字段，排除其他字段（提升查询效率）
            meta_doc = generation_col.find_one(
                search_condition,
                {'_id': 0, 'total_nums': 1}  # 只取total_nums
            )

            # 2. 处理查询结果
            if not meta_doc:
                logger.warning(f"[GenDBOperator] 用户{self.user_name}未找到种子元文档（name={self.seed_name}, type=seed）")
                return 0
            
            # 3. 提取total_nums（确保是整数，默认-1）
            total_nums = meta_doc.get('total_nums', -1)
            if not isinstance(total_nums, int) or total_nums < 0:
                logger.warning(f"[GenDBOperator] 种子元文档的total_nums异常（值={total_nums}），使用默认值0")
                total_nums = 0

            logger.info(f"[GenDBOperator] 从元信息读取种子总数：{total_nums}（user={self.user_name}, seed={self.seed_name}）")
            return total_nums
        
        except Exception as e:
            logger.error(f"[GenDBOperator] 获取种子总数失败：{e}", exc_info=True)
            return 0


    def db_get_seed(self, limit=0):
        '''
        version: 24.5.13
        功能简介：读取种子文件中的内容，添加大数据读取。
        '''
        if self.seed_name:
            return get_content(self.user_name, 'dataset_info', self.seed_name, self.db, limit=limit)
        else:
            self.db_status_set('abort', '1')
            return None
    
    def db_get_seed_batch(self, skip=0, limit=0):
        """
        分批读取种子数据（兼容普通存储和大数据存储）
        :param skip: 跳过的条数（从0开始，默认0）
        :param limit: 每批读取的最大条数（0表示读取从skip到末尾的所有数据）
        :return: 当前批次的种子数据列表（单条数据格式与原db_get_seed返回一致）
        """
        if not self.seed_name:
            logger.warning(f"[GenDBOperator] 用户{self.user_name}的seed_name为空，无法读取种子批次")
            return []
        
        try:
            # 1. 获取种子的元文档（包含存储类型和内容位置）
            generation_col = self.db[self.user_name]['generation']
            search_condition = {
                'name': self.seed_name,
                'type': 'seed'  # 明确匹配type=seed的元文档
            }
            # 只获取必要的字段：is_large（存储类型）、content（内容位置）
            meta_doc = generation_col.find_one(
                search_condition,
                {'_id': 0, 'is_large': 1, 'content': 1}
            )
            
            if not meta_doc:
                logger.warning(f"[GenDBOperator] 未找到种子元文档（user={self.user_name}, seed={self.seed_name}, type=seed）")
                return []
            
            # 2. 解析存储类型和内容位置
            is_large = meta_doc.get('is_large', False)
            content_key = meta_doc.get('content', '')  # 普通存储：content是列表；大数据存储：content是集合名
            current_batch = []  # 存储当前批次的结果
            
            # 3. 处理limit=0的情况（读取从skip到末尾的所有数据）
            #   先获取总条数，避免普通存储时切片越界
            total_nums = self.db_get_seed_count()  # 复用之前的方法获取总条数
            if limit <= 0:
                limit = max(0, total_nums - skip)  # 总条数 - 已跳过 = 剩余需读取的条数
            
            # 4. 按存储类型分批读取
            if is_large:
                # 大数据存储：种子数据在 username.large.seed.[content_key] 集合中
                # 对应get_content中"large_collection = db[user_name]['large'][sub_type][result['content']]"（sub_type=seed）
                large_col = self.db[self.user_name]['large']['seed'][content_key]
                
                # 分页查询：跳过skip条，最多取limit条，只返回content字段
                cursor = large_col.find(
                    {},  # 无查询条件（取所有数据）
                    {'_id': 0, 'content': 1}  # 只保留content字段，排除_id
                ).skip(skip).limit(limit)
                
                # 提取content字段组成列表（与普通存储格式对齐）
                current_batch = [doc['content'] for doc in cursor]
            
            else:
                # 普通存储：种子数据在元文档的content列表中
                full_content = meta_doc.get('content', [])  # 普通存储的种子列表
                
                # 计算切片范围（避免越界）
                start = max(0, skip)
                end = start + limit
                current_batch = full_content[start:end]  # 切片获取当前批次
            
            logger.info(
                f"[GenDBOperator] 种子批次读取完成（user={self.user_name}, seed={self.seed_name}, "
                f"skip={skip}, limit={limit}, 实际条数={len(current_batch)}）"
            )
            return current_batch
        
        except Exception as e:
            logger.error(
                f"[GenDBOperator] 种子批次读取失败（user={self.user_name}, seed={self.seed_name}, "
                f"skip={skip}, limit={limit}）：{e}",
                exc_info=True
            )
            return []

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
    # 状态记录系统
    def db_status_init(self):
        collections = self.db['init']
        status = copy.deepcopy(GENERATION_STATUS)
        status['template_name'], status['seed_name'], status['generate_filename'] = self.template_name, self.seed_name, self.generate_filename
        collections.update_one({'name':self.user_name}, {"$set":{'generation_status':status}})
        
    def db_status_set(self, key, value):
        collections = self.db['init']
        # collections.update_one({'name':self.user_name}, {"$set":{f'generation_status.{key}':value}})
            # 执行更新并获取结果对象
        result = collections.update_one(
            {'name': self.user_name},  # 查询条件
            {"$set": {f'generation_status.{key}': value}}  # 更新内容
        )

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
