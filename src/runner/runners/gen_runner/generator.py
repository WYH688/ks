import re, json, logging
from typing import List
import threading, time
from data_model import GenerateStatus
from concurrent.futures import ThreadPoolExecutor
from functools import partial

logger = logging.getLogger(__name__)
GEN_STORE_THREASHOLD = 1000 # 生成数据超过1000条，则使用异步存储

def clean(response):
    ques = response.split('\n\n')
    # 去掉序号：如1.
    ques = [re.sub(r'\d+\.\s+', '', i) for i in ques]
    ques = [re.sub(r'\d+\.', '', i) for i in ques]
    # 
    ques = [i.replace('\\', '') for i in ques]
    ques = [i.strip('\n') for i in ques]
    # 去掉过短问题
    ques = [i for i in ques if len(i) > 5]
    return ques

def get_template(response, sep='\n\n'):
    ques = response.split(sep)
    return ques

def replace_sample_str(goal_str, samples_str: List[str]):
    '''
    功能简介：将prompt与template进行结合
    更新：支持多列拼接prompt。update 2024-6-11
    '''
    # goal_str = re.sub(r'\{samples_str\}', sample_str, goal_str)
    for idx, sample_str in enumerate(samples_str):
        goal_str = goal_str.replace("{sample_str" + str(idx) + "}", sample_str)
    return goal_str

class Generator:
    '''
    通用生成器基类-2025.11.13
    1. 定义生成中常见错误码
    2. 构建生成器基本组成：数据库操作器，模型请求客户端，模版，数据
    3. 生成任务的状态空间
    '''
    err_map = {
                "-1":"缺少种子文件；", 
                "-2":'模板字段不匹配字段；', 
                "-3":"样本【采样异常】！请检查采样参数和种子文件；", 
                "-4":"样本【拼接异常】！请检查模板和种子样本格式符合要求；", 
                "-6":"模板处理异常；", 
                "-7":"API请求异常，请检查API配置；", 
                "-8":"缺少模板文件；" ,
                "-9":"未选择生成方法；",
                "-10":"后处理异常，请检查分隔符以及分割情况；",
            }
    
    def __init__(self, user_name, gen_args, models_config_item, gendboperator, llm_client):
        self.gendboperator = gendboperator # 生成器需要操作数据库
        self.gendboperator.db_status_init()
        self.template = self.gendboperator.db_get_template() # 获取模版
        # TODO 待优化，最好不要一次把所有数据取出，采用动态取数据最好
        self.seed_samples = self.gendboperator.db_get_seed() # 创建生成器时，会将所有数据都从数据库中取出
        self.llm_client = llm_client 
        
        # 生成配置
        self.chat_config = {'model':models_config_item['deployment_name'], 'temperature':models_config_item['temperature'], 'top_p':models_config_item['top_p']}
        
        # 生成状态控制空间
        self.status = GenerateStatus()
        self.stop_heartbeat_event = threading.Event()  # 创建停止心跳的事件
    
    # 每个生成器具有心跳机制
    def heart_beat(self, interval, dbobj):
        ''' 
        心跳机制：定时向数据库中写入心跳信息，表示生成器仍在运行
        '''
        heart = 0
        while not self.stop_heartbeat_event.is_set():  # 如果 self.stop_heartbeat_event.set() 被调用，循环将终止
            dbobj.db_add_heart(heart)
            time.sleep(interval)
            heart += 1

class BatchGenerator(Generator):
    '''
    批量算法数据生成器，核心需要种子文件并且一批一批生成数据。
    '''
    def __preprocess__(self, template, extra_BA, seed_len):
        '''预处理：将种子数据和模版拼接生成一条一条用于请求的数据'''
        queries = []
        for i in range(seed_len):
            try:
                seed_samples = [self.seed_samples[i][x] for x in extra_BA.BA_prompt_map]
                query = replace_sample_str(template, seed_samples)

            except Exception as e:
                print(str(e))
                self.gendboperator.db_logs_write('模板处理异常')
                self.status.err_code += self.err_map['-6']
                return 
            queries.append(query)
        return queries

    def batch_gen_samples_multithread(self, num_samples, generate_fault_tolerance, thread_num, sleep_time, extra_BA, background_tasks):
        '''
        批量数据生成主逻辑
        数据预处理 --> 多线程生成 -> 结果后处理
        '''
        self.gendboperator.db_logs_write(f'[{__name__}]启动【BatchGenerator】开始生成')
        # import ipdb; ipdb.set_trace()
        try:
            template = self.template[extra_BA.BA_template_map]
        except:
            logger.warning('[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
            self.gendboperator.db_logs_write(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
            return {'code': 421, 'data':'', 'message':f'模板缺少{extra_BA.BA_template_map}字段'}

        seed_len = min(len(self.seed_samples), num_samples)
        self.gendboperator.db_status_set('total', seed_len)

        is_large = seed_len > GEN_STORE_THREASHOLD
        self.gendboperator.db_set_generated(is_large)
        # 1. 前处理
        queries = self.__preprocess__(template, extra_BA, seed_len)
        self.gendboperator.db_status_set('status', 'running')

        error_container = generate_fault_tolerance
        heart_thread = threading.Thread(target=self.heart_beat, args=(1, self.gendboperator))
        heart_thread.daemon = True
        heart_thread.start()

        self.batch_pool(thread_num, sleep_time, queries, error_container, extra_BA, is_large)

        return {'code':200, 'data':'', 'message':'生成任务开启成功'}

    def batch_pool(self, thread_num, sleep_time, queries, error_container, extra_BA, is_large):
        # 2. 大模型并发响应
        try:
            with ThreadPoolExecutor(max_workers=thread_num) as executor:
                chat_api_request_partial = partial(self.llm_client.get_gpt4_response, chat_config=self.chat_config, sleep_time=sleep_time)
                for idx, response in enumerate(executor.map(chat_api_request_partial, [query for query in queries])):
                    if isinstance(response, dict):
                        error_container -= 1
                        response = '[API异常]'
                        if error_container < 0:
                            raise Exception("API异常")
                    self.gendboperator.db_append_sample({'prompt':[self.seed_samples[idx][x] for x in extra_BA.BA_prompt_map], 'response':response}, 'type', 'generated_data', is_large, idx=idx)
                    
                    self.gendboperator.db_status_set('process', idx+1)
                    if self.gendboperator.db_status_get('abort'):  
                        self.gendboperator.db_status_set('status', 'abort')
                        self.stop_heartbeat_event.set() # 触发 Event 对象(用于触发心跳线程的停止。)
                        executor.shutdown(wait=False)
                        self.gendboperator.db_logs_write('中断生成')
                        break    

        except Exception as e:
            logger.error(f"[ Error ] 批处理错误；{e}")
            self.gendboperator.db_logs_write(f'[ Error ] 批处理错误；{e}')
            self.status.err_code += self.err_map['-7']
        finally:
            self.stop_heartbeat_event.set()
            logger.info(f"多线程生成结束{self.status.err_code}")
            self.gendboperator.db_set_meta('type', 'generated_data')
            self.gendboperator.db_status_set('status', 'finish')
            self.gendboperator.db_status_set('err_code', self.status.err_code)
            self.gendboperator.db_logs_write(f'[{__name__}]结束【BatchGenerator】')
            # 查看错误状态
