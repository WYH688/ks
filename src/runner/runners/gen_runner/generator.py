import re, json, logging
from typing import List
import threading, time
from data_model import GenerateStatus
from concurrent.futures import ThreadPoolExecutor, as_completed  # 导入as_completed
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

import time
import threading

class TokenBucket:
    def __init__(self, rpm_limit):
        """
        初始化令牌桶
        :param rpm_limit: 每分钟最大请求数（RPM）
        """
        self.rpm = rpm_limit
        self.tokens_per_second = self.rpm / 60  # 每秒生成的令牌数
        self.capacity = self.rpm  # 令牌桶最大容量（允许突发请求不超过1分钟总量）
        self.tokens = 0  # 当前可用令牌数
        self.last_refresh_time = time.time()  # 上次刷新令牌的时间
        self.lock = threading.Lock()  # 线程锁（保证多线程安全）

    def acquire(self):
        """获取1个令牌，若令牌不足则等待"""
        with self.lock:  # 确保多线程下令牌计算正确
            now = time.time()
            # 计算从上次刷新到现在新增的令牌数
            elapsed = now - self.last_refresh_time
            new_tokens = elapsed * self.tokens_per_second
            self.tokens = min(self.capacity, self.tokens + new_tokens)  # 令牌不超过桶容量
            self.last_refresh_time = now

            # 若令牌不足，计算需要等待的时间
            if self.tokens < 1:
                # 需要等待的时间 = 缺少的令牌数 / 每秒生成速率
                wait_time = (1 - self.tokens) / self.tokens_per_second
                time.sleep(wait_time)
                # 等待后刷新令牌并消耗1个
                self.tokens = min(self.capacity, (time.time() - self.last_refresh_time) * self.tokens_per_second) - 1
                self.last_refresh_time = time.time()
            else:
                # 直接消耗1个令牌
                self.tokens -= 1
        return True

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
                "-11":"失败数超出容错数；",
            }
    
    def __init__(self, user_name, gen_args, models_config_item, gendboperator, llm_client, task_id):
        self.task_id = task_id
        self.gendboperator = gendboperator # 生成器需要操作数据库
        # 获取模版
        template_name = self.gendboperator.tcb_op.get_template_name(task_id) # 获取模板名称
        self.template = self.gendboperator.db_get_template(template_name) # 获取模版
        # TODO 待优化，最好不要一次把所有数据取出，采用动态取数据最好
        seed_name = self.gendboperator.tcb_op.get_seed_name(task_id) # 获取种子名称
        self.seed_samples = self.gendboperator.db_get_seed(seed_name) # 创建生成器时，会将所有数据都从数据库中取出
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
            dbobj.set_heartbeat(self.task_id, heart)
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

    def batch_gen_samples_multithread(self, num_samples, error_container, thread_num, rpm, sleep_time, extra_BA):
        '''
        批量数据生成主逻辑
        数据预处理 --> 多线程生成 -> 结果后处理
        '''
        self.gendboperator.db_logs_write(f'[{__name__}]启动【BatchGenerator】开始生成')
        # import ipdb; ipdb.set_trace()
        try:
            template = self.template[extra_BA.BA_template_map]
        except:
            logger.warning(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
            self.gendboperator.db_logs_write(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
            return {'code': 421, 'data':'', 'message':f'模板缺少{extra_BA.BA_template_map}字段'}

        seed_len = min(len(self.seed_samples), num_samples)
        # self.gendboperator.db_status_set('total', seed_len)
        self.gendboperator.tcb_op.set_total(self.task_id, seed_len)

        is_large = seed_len > GEN_STORE_THREASHOLD
        generate_filename = self.gendboperator.tcb_op.get_field(self.task_id, "generate_filename")
        self.gendboperator.db_set_generated(generate_filename, is_large)
        # 1. 前处理
        queries = self.__preprocess__(template, extra_BA, seed_len)
        # self.gendboperator.db_status_set('status', 'running')
        self.gendboperator.tcb_op.set_status(self.task_id, 'running')

        heart_thread = threading.Thread(target=self.heart_beat, args=(1, self.gendboperator.tcb_op))
        heart_thread.daemon = True
        heart_thread.start()

        self.batch_pool(thread_num, rpm, sleep_time, queries, error_container, extra_BA, generate_filename,is_large)

        return {'code':200, 'data':'', 'message':'生成任务开启成功'}

    def batch_pool(self, thread_num, rpm, sleep_time, queries, error_container, extra_BA, generate_filename, is_large):
        # 1. 初始化线程安全的控制变量
        self.stop_flag = threading.Event()  # 全局停止标志
        futures, counter = [], 0  # 存储所有任务的Future对象
        try:
            # 2. 初始化RPM令牌桶限流
            rpm_limit = rpm
            if rpm_limit <= 0:
                token_bucket = None
            else:
                token_bucket = TokenBucket(rpm_limit)
            
            # 3. 定义包装的API请求函数（带停止检查和超时）
            def wrapped_api_request(query, idx):
                # 前置检查：任务已终止则直接返回
                if self.stop_flag.is_set():
                    return '[任务已终止]'
                
                # RPM限流：获取令牌（如果启用）
                if token_bucket is not None:
                    token_bucket.acquire()
                
                # 二次检查：防止等待令牌期间任务被终止
                if self.stop_flag.is_set():
                    return '[任务已终止]'
                
                # 执行API请求（添加超时保护）
                # TODO timeout应该设置为一个超参数给用户
                try:
                    return self.llm_client.get_gpt4_response(
                        query,
                        chat_config=self.chat_config,
                        sleep_time=sleep_time,
                        timeout=60  # API请求超时时间（可根据需求调整）
                    )
                except Exception as e:
                    logger.error(f"任务{idx} API请求异常: {str(e)}")
                    return {'error': str(e)}  # 返回dict以便统一异常处理
            
            # 4. 启动线程池并提交任务
            with ThreadPoolExecutor(max_workers=thread_num) as executor:
                # 逐个提交任务并保存Future对象
                for idx, query in enumerate(queries):
                    if self.stop_flag.is_set():
                        break
                    future = executor.submit(wrapped_api_request, query, idx)
                    future.idx = idx  # 附加索引信息
                    futures.append(future)
                
                # 处理已完成的任务
                for future in as_completed(futures):
                    idx = future.idx
                    try:
                        response = future.result()
                    except Exception as e:
                        logger.error(f"任务{idx}执行失败: {str(e)}")
                        response = {'error': f'{str(e)}'}
                    
                    # 检查停止标志：已终止则跳过后续操作
                    if self.stop_flag.is_set():
                        break
                    
                    # 5. 处理API异常（错误数量超限逻辑）
                    if isinstance(response, dict):
                        error_container -= 1
                        response = '[API异常]'
                        if error_container < 0:
                            self.stop_flag.set()  # 设置全局停止标志
                            # 主动取消所有未完成的任务
                            for pending_future in futures:
                                if not pending_future.done():
                                    pending_future.cancel()
                            logger.warning(f"API异常数量超限（剩余:{error_container}），终止所有任务")
                            self.gendboperator.db_logs_write(f'API异常数量超限（剩余:{error_container}），终止所有任务')
                            self.gendboperator.tcb_op.set_status(self.task_id, 'failed')
                            self.status.err_code += self.err_map['-11']
                            raise Exception("API异常数量超出限制")
                    
                    # 6. 数据库操作（加锁防止竞态条件）
                    if not self.stop_flag.is_set():
                        counter += 1
                        self.gendboperator.db_append_sample(
                            {
                                'prompt': [self.seed_samples[idx][x] for x in extra_BA.BA_prompt_map],
                                'response': response
                            },
                            generate_filename,
                            'type', 'generated_data', is_large, idx=idx
                        )
                        self.gendboperator.tcb_op.set_progress(self.task_id, counter)
                    
                    # 7. 检查用户终止信号（abort）
                    if self.gendboperator.tcb_op.get_abort(self.task_id):
                        self.stop_flag.set()
                        self.gendboperator.tcb_op.set_status(self.task_id, 'abort')
                        self.stop_heartbeat_event.set()
                        # 取消所有未完成任务
                        for pending_future in futures:
                            if not pending_future.done():
                                pending_future.cancel()
                        self.gendboperator.db_logs_write('用户中断生成')
                        break
        
        except Exception as e:
            logger.error(f"批处理执行异常: {str(e)}")
            self.gendboperator.db_logs_write(f'[Error] 批处理错误: {str(e)}')
            self.status.err_code += self.err_map['-7']
        
        finally:
            # 确保所有控制信号生效
            self.stop_flag.set()
            self.stop_heartbeat_event.set()
            
            # 最终状态更新（确保任务完全终止后再设置finish）
            # if not self.gendboperator.db_status_get('abort') and not self.status.err_code:
            status = self.gendboperator.tcb_op.get_status(self.task_id)
            if status != 'abort' and status != 'failed':
                self.gendboperator.tcb_op.set_status(self.task_id, 'finish')
            
            # 统一的数据库元信息更新
            self.gendboperator.db_set_meta(generate_filename, 'type', 'generated_data') # 生成数据集添加元信息
            if self.status.err_code:
                self.gendboperator.tcb_op.add_error(self.task_id, self.status.err_code)
            self.gendboperator.db_logs_write(f'[{__name__}] BatchGenerator执行结束（错误码:{self.status.err_code}）')
            logger.info(f"多线程生成结束，错误码:{self.status.err_code}")
