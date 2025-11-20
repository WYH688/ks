import time, logging
import pandas as pd
from typing import Optional, Union
from pydantic import BaseModel
from dataclasses import dataclass
from abc import ABC, abstractmethod
from dependencies import get_db
from datetime import datetime

logger = logging.getLogger(__name__)


GENERATION_STATUS = {
    'process': 0,
    'status': "ready", # "ready", "running","abort", "finish"
    'abort': 0,
    'total': -1, 
    "err_code": "",
    'template_name': '',
    'seed_name': '',
    'generate_filename': '',
    'heart': 0,
}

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
    extra: Extra=Extra()
    
class UserGenRequest(BaseModel):
    user_name: str
    generation: GenRequestData = GenRequestData()

# 数据生成器状态结构
@dataclass
class GenerateStatus:
    err_code = ""

# MongoDB数据库操作基类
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
    
