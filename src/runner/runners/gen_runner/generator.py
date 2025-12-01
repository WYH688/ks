import re, json, logging, asyncio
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
        初始化令牌桶（同步版本）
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

class AsyncTokenBucket:
    def __init__(self, rpm_limit):
        """
        初始化异步令牌桶
        :param rpm_limit: 每分钟最大请求数（RPM）
        """
        self.rpm = rpm_limit
        self.tokens_per_second = self.rpm / 60  # 每秒生成的令牌数
        self.capacity = self.rpm  # 令牌桶最大容量
        self.tokens = 0  # 当前可用令牌数
        self.last_refresh_time = time.time()  # 上次刷新令牌的时间
        self.lock = asyncio.Lock()  # 异步锁（保证异步并发安全）

    async def acquire(self):
        """异步获取1个令牌，若令牌不足则等待"""
        async with self.lock:  # 确保异步并发下令牌计算正确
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
                await asyncio.sleep(wait_time)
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
                "-12":"批量处理未知异常；",
            }
    
    def __init__(self, user_name, gen_args, models_config_item, gendboperator, llm_client, task_id):
        self.task_id = task_id
        self.gendboperator = gendboperator # 生成器需要操作数据库
        self.slot_id = self.gendboperator.tcb_op.get_field(task_id, "slot_id")
        self.total = self.gendboperator.tcb_op.get_total(task_id)
        
        # 获取模版
        template_name = self.gendboperator.tcb_op.get_template_name(task_id) # 获取模板名称
        self.template = self.gendboperator.db_get_template(template_name) # 获取模版
        # TODO 待优化，最好不要一次把所有数据取出，采用动态取数据最好
        # 这里开始采用位图取数
        seed_name = self.gendboperator.tcb_op.get_seed_name(task_id) # 获取种子名称
        self.indices = self.gendboperator.tcb_op.bitmap_manager.get_incomplete_indices(self.slot_id, self.total) # 获取总共需要生成的数据量
        self.seed_samples = self.gendboperator.db_fetch_seed_data_by_indices(seed_name, self.indices) # 创建生成器时，会将所有数据都从数据库中取出
        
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
    def __preprocess__(self, template, extra_BA):
        '''预处理：将种子数据和模版拼接生成一条一条用于请求的数据'''
        queries_with_index = []

        for i, seed_columns in enumerate(self.seed_samples):
            try:
                # 从种子数据中取对应列的数据
                seed_columns = [seed_columns[x] for x in extra_BA.BA_prompt_map]
                query = replace_sample_str(template, seed_columns)

            except Exception as e:
                print(str(e))
                self.gendboperator.db_logs_write('模板处理异常')
                self.status.err_code += self.err_map['-6']
                return []
            queries_with_index.append((self.indices[i], query))
        return queries_with_index

    def batch_gen_samples_multithread(self, num_samples, error_container, thread_num, rpm, sleep_time, extra_BA):
        '''
        批量数据生成主逻辑
        数据预处理 --> 多线程生成 -> 结果后处理
        '''
        self.gendboperator.db_logs_write(f'[{__name__}]启动【BatchGenerator】开始生成')
        try:
            template = self.template[extra_BA.BA_template_map]
        except:
            logger.warning(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
            self.gendboperator.db_logs_write(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
            return {'code': 421, 'data':'', 'message':f'模板缺少{extra_BA.BA_template_map}字段'}


        generate_filename = self.gendboperator.tcb_op.get_field(self.task_id, "generate_filename")
        self.gendboperator.db_set_generated(generate_filename, is_large=True)
        # 1. 前处理
        queries_with_index = self.__preprocess__(template, extra_BA)

        self.gendboperator.tcb_op.set_status(self.task_id, 'running')

        heart_thread = threading.Thread(target=self.heart_beat, args=(1, self.gendboperator.tcb_op))
        heart_thread.daemon = True
        heart_thread.start()

        self.batch_pool(thread_num, rpm, sleep_time, queries_with_index, error_container, extra_BA, generate_filename)

        return {'code':200, 'data':'', 'message':'生成任务开启成功'}

    def batch_pool(self, thread_num, rpm, sleep_time, queries_with_index, error_container, extra_BA, generate_filename):
        # 1. 初始化线程安全的控制变量
        self.stop_flag = threading.Event()  # 全局停止标志
        futures, counter = [], self.gendboperator.tcb_op.get_field(self.task_id, "process")  # 存储所有任务的Future对象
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
                        slot_id=self.slot_id,
                        timeout=60  # API请求超时时间（可根据需求调整）
                    )
                except Exception as e:
                    logger.error(f"任务{idx} API请求异常: {str(e)}")
                    return {'error': str(e)}  # 返回dict以便统一异常处理
            
            # 添加批量写提升IO性能，采用达批量大小或定时条件进行刷写的机制
            BATCH_SIZE = 5 
            BATCH_INTERVAL_SEC = 1
            write_buffer = []  # 存储待写入的 {response, original_seed_index}
            buffer_lock = threading.Lock()
            last_write_time = time.time()
            # ---------------------------------------------------------------------
            # 【新增函数】：执行批处理写入操作
            # ---------------------------------------------------------------------
            def flush_buffer(slot_id, force=False):
                nonlocal counter, last_write_time
                
                with buffer_lock:
                    if not write_buffer:
                        return

                    # 检查是否满足写入条件：时间到了，或者缓冲区满了，或者强制写入（如结束时）
                    if not force and len(write_buffer) < BATCH_SIZE and (time.time() - last_write_time) < BATCH_INTERVAL_SEC:
                        return # 条件不满足，不写入
                        
                    current_batch = write_buffer[:]
                    write_buffer.clear()
                    
                if not current_batch:
                    return

                # 准备批量数据和位图索引
                samples_to_write = []
                indices_to_mark = []
                
                for item in current_batch:
                    samples_to_write.append(item['sample'])
                    indices_to_mark.append(item['idx'])

                # 写入操作（这里需要调用 GenDBOperator 提供的批量写入方法）
                try:
                    # **注意：您需要修改 GenDBOperator 以支持批量写入 samples_to_write**
                    # 假设 GenDBOperator 提供了 db_append_samples_batch 方法
                    self.gendboperator.db_append_samples_batch(
                        samples_to_write, 
                        generate_filename,
                        indices_to_mark, # 包含正确的索引列表
                        slot_id,
                    )
                    
                    # 更新 TCB 进度（计数器累加）
                    counter += len(current_batch)
                    self.gendboperator.tcb_op.set_progress(self.task_id, counter)
                    
                except Exception as e:
                    # 批处理写入失败，记录错误并可能终止任务
                    logger.error(f"批量写入数据库失败: {str(e)}")
                    # 这里的错误处理逻辑需要完善 (例如：将数据放回队列/标记任务失败)
                    
                finally:
                    last_write_time = time.time()
            
            # 4. 启动线程池并提交任务
            with ThreadPoolExecutor(max_workers=thread_num) as executor:
                # 逐个提交任务并保存Future对象
                for idx, (original_seed_idx, query) in enumerate(queries_with_index): 
                    if self.stop_flag.is_set():
                        break
                    
                    # 提交任务，将原始索引 (original_seed_idx) 传递给 Future
                    future = executor.submit(wrapped_api_request, query, original_seed_idx)
                    future.idx = original_seed_idx  # 附加索引信息 (使用原始种子索引)
                    future.prompt = self.seed_samples[idx]
                    futures.append(future)
                
                # 处理已完成的任务
                for future in as_completed(futures):
                    original_seed_idx = future.idx
                    try:
                        response = future.result()
                    except Exception as e:
                        logger.error(f"任务{original_seed_idx}执行失败: {str(e)}")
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
                                    
                            # 强制写入剩余数据（如果写操作本身没有失败）        
                            flush_buffer(self.slot_id, force=True)
                            logger.warning(f"API异常数量超限（剩余:{error_container}），终止所有任务")
                            self.gendboperator.db_logs_write(f'API异常数量超限（剩余:{error_container}），终止所有任务')
                            self.gendboperator.tcb_op.set_status(self.task_id, 'failing')
                            self.status.err_code += self.err_map['-11']
                            raise Exception("API异常数量超出限制")
   
                    # 6. 数据库操作（加入缓冲区）
                    if not self.stop_flag.is_set() and not (isinstance(response, dict) and 'error' in response):  
                        # logger.info(future.prompt)                 
                        sample_to_write = {
                            'prompt': [future.prompt[x] for x in extra_BA.BA_prompt_map],
                            'response': response
                        }
                        
                        # 加入缓冲区
                        with buffer_lock:
                            write_buffer.append({
                                'sample': sample_to_write, 
                                'idx': original_seed_idx # 使用原始索引
                            })

                        flush_buffer(self.slot_id)
                    
                    # 7. 检查用户终止信号（abort）
                    if self.gendboperator.tcb_op.get_abort(self.task_id):
                        self.stop_flag.set()
                        self.gendboperator.tcb_op.set_status(self.task_id, 'aborting')
                        self.stop_heartbeat_event.set()
                        # 取消所有未完成任务
                        for pending_future in futures:
                            if not pending_future.done():
                                pending_future.cancel()
                        self.gendboperator.db_logs_write('用户中断生成')
                        break
        
        except Exception as e:
            # 主动取消所有未完成的任务
            for pending_future in futures:
                if not pending_future.done():
                    pending_future.cancel()
            # 强制写入剩余数据（如果写操作本身没有失败）        
            flush_buffer(self.slot_id, force=True)
            self.gendboperator.tcb_op.set_status(self.task_id, 'failing')
                    
            logger.error(f"批处理执行异常: {str(e)}")
            self.gendboperator.db_logs_write(f'[Error] 批处理错误: {str(e)}')
            self.status.err_code += self.err_map['-12']
                    
        
        finally:
            # 确保所有控制信号生效
            self.stop_flag.set()
            self.stop_heartbeat_event.set()
            
            status = self.gendboperator.tcb_op.get_status(self.task_id)
            
            # 统一的数据库元信息更新
            self.gendboperator.db_set_meta(generate_filename, 'type', 'generated_data') # 生成数据集添加元信息
            if self.status.err_code:
                self.gendboperator.tcb_op.add_error(self.task_id, self.status.err_code)
            self.gendboperator.db_logs_write(f'[{__name__}] BatchGenerator执行结束（错误码:{self.status.err_code}）')
            logger.info(f"多线程生成结束，错误码:{self.status.err_code}")
            
            if status == 'aborting':
                self.gendboperator.tcb_op.set_status(self.task_id, 'aborted')
            elif status == 'failing':
                self.gendboperator.tcb_op.set_status(self.task_id, 'failed')
            elif status != 'abort' and status != 'failed':
                self.gendboperator.tcb_op.set_status(self.task_id, 'finish')



class BatchGenerator_async(Generator):
    '''
    批量算法数据生成器，核心需要种子文件并且一批一批生成数据。
    '''
    def __preprocess__(self, template, extra_BA):
        '''预处理：将种子数据和模版拼接生成一条一条用于请求的数据'''
        queries_with_index = []

        for i, seed_columns in enumerate(self.seed_samples):
            try:
                # 从种子数据中取对应列的数据
                seed_columns = [seed_columns[x] for x in extra_BA.BA_prompt_map]
                query = replace_sample_str(template, seed_columns)

            except Exception as e:
                print(str(e))
                self.gendboperator.db_logs_write('模板处理异常')
                self.status.err_code += self.err_map['-6']
                return []
            queries_with_index.append((self.indices[i], query))
        return queries_with_index

    async def batch_gen_samples_multithread(self, num_samples, error_container, thread_num, rpm, sleep_time, extra_BA):
        '''
        批量数据生成主逻辑
        数据预处理 --> 多线程生成 -> 结果后处理
        '''
        try:
            self.gendboperator.db_logs_write(f'[{__name__}]启动【BatchGenerator】开始生成')
            try:
                template = self.template[extra_BA.BA_template_map]
            except:
                logger.warning(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
                self.gendboperator.db_logs_write(f'[ Warning ] [{__name__}]模板缺少{extra_BA.BA_template_map}字段')
                return {'code': 421, 'data':'', 'message':f'模板缺少{extra_BA.BA_template_map}字段'}


            generate_filename = self.gendboperator.tcb_op.get_field(self.task_id, "generate_filename")
            self.gendboperator.db_set_generated(generate_filename, is_large=True)
            # 1. 前处理
            queries_with_index = self.__preprocess__(template, extra_BA)

            self.gendboperator.tcb_op.set_status(self.task_id, 'running')

            heart_thread = threading.Thread(target=self.heart_beat, args=(1, self.gendboperator.tcb_op))
            heart_thread.daemon = True
            heart_thread.start()

            await self.batch_pool(thread_num, rpm, sleep_time, queries_with_index, error_container, extra_BA, generate_filename)

            return {'code':200, 'data':'', 'message':'生成任务开启成功'}
        
        except Exception as e:
            # 这里捕获预处理或其他非 batch_pool 内部的未知错误
            logger.error(f"生成主流程异常: {e}", exc_info=True)
            self.gendboperator.db_logs_write(f"生成主流程异常: {e}")
            return {'code': 500, 'data':'', 'message':f'生成主流程异常: {str(e)}'}

        finally:
            # 2. 【新增】资源释放关键点
            # 无论上面是 return 了，还是报错了，这里都会执行
            if hasattr(self, 'llm_client') and self.llm_client:
                try:
                    await self.llm_client.close()
                    logger.info(f"Task {self.task_id} LLM_Client closed successfully.")
                except Exception as close_e:
                    logger.warning(f"Task {self.task_id} LLM_Client close failed: {close_e}")


    async def batch_pool(self, thread_num, rpm, sleep_time, queries_with_index, error_container, extra_BA, generate_filename):
        """异步批量生成 - 使用真正的异步并发替代线程池，使用 bitmap 支持断点续传"""
        # 创建一个异步信号量，用于限制同时运行的任务数量
        sem = asyncio.Semaphore(thread_num)
        tasks = []
        counter = self.gendboperator.tcb_op.get_field(self.task_id, "process")
        
        # 初始化RPM令牌桶限流
        rpm_limit = rpm
        if rpm_limit <= 0:
            token_bucket = None
        else:
            token_bucket = AsyncTokenBucket(rpm_limit)
        
        # 添加批量写提升IO性能
        BATCH_SIZE = 5
        BATCH_INTERVAL_SEC = 1
        write_buffer = []
        write_lock = asyncio.Lock()
        last_write_time = time.time()
        
        # 批量写入函数，里面的db_append_samples_batch会阻塞事件循环
        async def flush_buffer(slot_id, force=False):
            nonlocal counter, last_write_time
            
            # 去掉线程锁，改用异步锁
            async with write_lock:
                if not write_buffer:
                    return
                
                # 检查是否满足写入条件
                if not force and len(write_buffer) < BATCH_SIZE and (time.time() - last_write_time) < BATCH_INTERVAL_SEC:
                    return
                
                current_batch = write_buffer[:]
                write_buffer.clear()
            
            if not current_batch:
                return
            
            # 准备批量数据和位图索引
            samples_to_write = []
            indices_to_mark = []
            
            for item in current_batch:
                samples_to_write.append(item['sample'])
                indices_to_mark.append(item['idx'])
            
            try:
                self.gendboperator.db_append_samples_batch(
                    samples_to_write,
                    generate_filename,
                    indices_to_mark, 
                    slot_id,
                )
                
                # 更新进度
                counter += len(current_batch)
                self.gendboperator.tcb_op.set_progress(self.task_id, counter)
                
            except Exception as e:
                logger.error(f"批量写入数据库失败: {str(e)}")
            finally:
                last_write_time = time.time()
        
        # 定义了一个异步协程，用于调用 API 并处理结果
        async def call_with_idx(original_seed_idx, query, seed_idx):
            # 并发量通过sem信号量控制
            async with sem:
                # 每次发起请求前检查 abort
                if self.gendboperator.tcb_op.get_abort(self.task_id):
                    return original_seed_idx, None, True, seed_idx  # 返回中断标志
                
                # RPM限流：获取令牌（如果启用）
                if token_bucket is not None:
                    await token_bucket.acquire()
                
                # 二次检查：防止等待令牌期间任务被终止
                if self.gendboperator.tcb_op.get_abort(self.task_id):
                    return original_seed_idx, None, True, seed_idx
                
                try:
                    # 异步调用，直接await异步方法，无需线程池
                    response = await self.llm_client.get_gpt4_response_async(
                        query, 
                        self.chat_config, 
                        sleep_time, 
                        self.slot_id
                    )
                    return original_seed_idx, response, False, seed_idx
                except Exception as e:
                    logger.error(f"任务{original_seed_idx} API请求异常: {str(e)}")
                    return original_seed_idx, {'code': 500, 'message': str(e)}, False, seed_idx
        
        try:
            # 逐个启动任务，但启动前检查 abort
            for seed_idx, (original_seed_idx, query) in enumerate(queries_with_index):
                if self.gendboperator.tcb_op.get_abort(self.task_id):
                    break
                # 将协程call_with_idx注册到事件循环中，立刻开始异步执行，返回一个Task对象
                task = asyncio.create_task(call_with_idx(original_seed_idx, query, seed_idx))
                # 加入到列表，后续统一处理
                tasks.append(task)
            
            # 等待所有任务完成或检测到中断
            while tasks:
                # 检查 abort 状态
                if self.gendboperator.tcb_op.get_abort(self.task_id):
                    self.gendboperator.tcb_op.set_status(self.task_id, 'aborting')
                    self.stop_heartbeat_event.set()
                    # 取消所有未完成任务
                    for t in tasks:
                        if not t.done():
                            t.cancel()
                    self.gendboperator.db_logs_write('用户中断生成')
                    break
                
                # 等待任意任务完成
                # 在最多的0.5秒的时间内，等待有任务完成，返回已完成和未完成任务列表
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED, timeout=1)
                
                # 处理已完成的任务对象，fut是Task对象
                for fut in done:
                    try:
                        # 获取fut的返回值
                        original_seed_idx, response, aborted, seed_idx = await fut
                        if aborted:
                            continue
                        
                        # 检查 abort（在处理前）
                        if self.gendboperator.tcb_op.get_abort(self.task_id):
                            continue
                        
                        # 错误处理
                        if isinstance(response, dict) and 'code' in response:
                            error_container -= 1
                            response = '[API异常]'
                            if error_container < 0:
                                self.status.err_code += self.err_map['-11']
                                self.gendboperator.db_logs_write(f'API异常数量超限（剩余:{error_container}），终止所有任务')
                                self.gendboperator.tcb_op.set_status(self.task_id, 'failing')
                                # 取消所有未完成任务
                                for t in tasks:
                                    if not t.done():
                                        t.cancel()
                                # 强制写入剩余数据
                                await flush_buffer(self.slot_id, force=True)
                                raise Exception("API异常数量超出限制")
                        
                        # 构建样本数据（使用 bitmap 索引，支持断点续传）
                        sample_to_write = {
                            'prompt': [self.seed_samples[seed_idx][x] for x in extra_BA.BA_prompt_map],
                            'response': response
                        }
                        
                        # 加入写入缓冲区
                        async with write_lock:
                            write_buffer.append({
                                'sample': sample_to_write,
                                'idx': original_seed_idx  # 使用原始 bitmap 索引
                            })
                        
                        # 尝试刷写缓冲区
                        await flush_buffer(self.slot_id)
                        
                    except asyncio.CancelledError:
                        continue
                    except Exception as e:
                        logger.error(f"处理任务结果异常: {e}", exc_info=True)
                        self.gendboperator.db_logs_write(f'[ Error ] 处理任务结果异常: {e}')
                
                tasks = list(pending)
            
        except Exception as e:
            # 取消所有未完成任务
            for t in tasks:
                if not t.done():
                    t.cancel()
            # 强制写入剩余数据
            await flush_buffer(self.slot_id, force=True)
            self.gendboperator.tcb_op.set_status(self.task_id, 'failing')
            
            logger.error(f"异步批量生成异常: {e}", exc_info=True)
            self.gendboperator.db_logs_write(f'[Error] 批处理错误: {str(e)}')
            self.status.err_code += self.err_map['-12']
                    
        finally:
            # 确保所有控制信号生效
            self.stop_heartbeat_event.set()
            
            status = self.gendboperator.tcb_op.get_status(self.task_id)
            
            # 统一的数据库元信息更新
            self.gendboperator.db_set_meta(generate_filename, 'type', 'generated_data') # 生成数据集添加元信息
            if self.status.err_code:
                self.gendboperator.tcb_op.add_error(self.task_id, self.status.err_code)
            self.gendboperator.db_logs_write(f'[{__name__}] BatchGenerator_async执行结束（错误码:{self.status.err_code}）')
            logger.info(f"异步生成结束，错误码:{self.status.err_code}")
            
            if status == 'aborting':
                self.gendboperator.tcb_op.set_status(self.task_id, 'aborted')
            elif status == 'failing':
                self.gendboperator.tcb_op.set_status(self.task_id, 'failed')
            elif status != 'abort' and status != 'failed':
                self.gendboperator.tcb_op.set_status(self.task_id, 'finish')
