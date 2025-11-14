import random, threading, multiprocessing, time#, re, json
import regex as re
from typing import List
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from tqdm import tqdm
from .utils import get_gpt4_response, clean_patterns, heart_beat
from dataclasses import dataclass
from dependencies import GEN_STORE_THREASHOLD
from .dbOperation import GenDBOperator

import asyncio
import aiohttp
import time
from collections import deque
from threading import Event as ThreadEvent  # 用于跨线程中断（如果需要）
from openai import AsyncOpenAI  # 需安装 openai>=1.0

@dataclass
class GenerateStatus:
    err_code = ""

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
    def __init__(self, user_name, gen_args, models_config_item, gendboperator, client):
        self.gendboperator = gendboperator
        self.template = self.gendboperator.db_get_template()
        self.seed_samples = self.gendboperator.db_get_seed() # 创建生成器时，会将所有数据都从数据库中取出
        self.client = client
        self.chat_config = {'model':models_config_item['deployment_name'], 'temperature':models_config_item['temperature'], 'top_p':models_config_item['top_p']}
        # add lmr
        self.status = GenerateStatus()
        self.stop_heartbeat_event = threading.Event()  # 创建停止心跳的事件

    def heart_beat(self, interval, dbobj):
        heart = 0
        while not self.stop_heartbeat_event.is_set():  # 如果 self.stop_heartbeat_event.set() 被调用，循环将终止
            dbobj.db_add_heart(heart)
            time.sleep(interval)
            heart += 1
        # self.gendboperator.db_logs_write('心跳线程已停止')


class FewShotGenerator(Generator):

    def __preprocess__(self, num_samples, template, extra_FSG):
        queries = []
        for i in tqdm(range(num_samples), desc='[ 问题预处理 ]'):
            try:
                n = random.randint(extra_FSG.FSG_min, extra_FSG.FSG_max)
                samples_tmp = random.sample(self.seed_samples, n)
            except:
                self.gendboperator.db_logs_write('样本【采样异常】！请检查采样参数和种子文件')
                return []
            try:
                sep = f'\{self.template[extra_FSG.FSG_sep_map]}\n'
                if extra_FSG.FSG_typ == 'prompt-response':
                    samples_str = sep + sep.join([f"Prompt:\n{s[extra_FSG.FSG_prompt_map]}\nResponse:{s[extra_FSG.FSG_response_map]}" for s in samples_tmp]) + sep
                elif extra_FSG.FSG_typ == 'prompt-only':
                    samples_str = sep + sep.join([f"Prompt:\n{s[extra_FSG.FSG_prompt_map]}" for s in samples_tmp]) + sep
                elif extra_FSG.FSG_typ == 'response-only':
                    samples_str = sep + sep.join([f"Response:\n{s[extra_FSG.FSG_response_map]}" for s in samples_tmp])+ sep

                query = replace_sample_str(template, [samples_str])
                queries.append(query)
            except:
                self.gendboperator.db_logs_write('样本【拼接异常】！请检查模板和种子样本格式符合要求')
                self.status.err_code += self.err_map['-4']
                return []
        return queries

    def __postprocess__(self, response, extra, is_large, idx):
        try:
            if response == '[API异常]':
                ques = ['[API异常]']
            else:
                ques = response
                # ques = get_template(response, extra.FSG_sep_map)
        except:
            self.gendboperator.db_logs_write('后处理异常，请检查分隔符以及分割情况；')
            self.status.err_code += self.err_map['-10']
            return 
        self.gendboperator.db_append_sample({'prompt':str(idx), 'response':ques}, 'type', 'generated_data', is_large, idx)
        # self.gendboperator.db_append_sample({'prompt':str(idx), 'response':ques[0]}, 'type', 'generated_data', is_large, idx)

    def fewshot_gen_samples_multithread(self, num_samples, generate_fault_tolerance, thread_num, sleep_time, extra_FSG, background_tasks):
        self.gendboperator.db_logs_write(f'[{__name__}]启动【FewShotGenerator】开始生成')

        try:
            template = self.template[extra_FSG.FSG_template_map]
        except:
            self.gendboperator.db_logs_write(f'[ Warning ] 模板不存在{extra_FSG.FSG_template_map}字段')
            self.status.err_code += self.err_map['-2']
            return []
        self.gendboperator.db_status_set('total', num_samples)

        is_large = num_samples > GEN_STORE_THREASHOLD
        self.gendboperator.db_set_generated(is_large)
        # 1. 前处理
        queries = self.__preprocess__(num_samples, template, extra_FSG)
        # 2. 大模型并发响应
        self.gendboperator.db_status_set('status', 'running')

        error_container = generate_fault_tolerance
        heart_thread = threading.Thread(target=self.heart_beat, args=(1, self.gendboperator))
        heart_thread.daemon = True
        heart_thread.start()
        # 后台任务
        background_tasks.add_task(self.process_task, thread_num, sleep_time, queries, error_container, extra_FSG, is_large)
        # 多进程
        # process = multiprocessing.Process(target=self.process_task, args=(thread_num, sleep_time, queries, error_container, extra_FSG, is_large))
        # process.start()
        # 不返回
        # try:
        #     with ThreadPoolExecutor(max_workers=thread_num) as executor:
        #         chat_api_request_partial = partial(get_gpt4_response, client=self.client, chat_config=self.chat_config, sleep_time=sleep_time)
        #         for idx, response in enumerate(executor.map(chat_api_request_partial, [query for query in queries])):
        #             if isinstance(response, dict):
        #                 error_container -= 1
        #                 response = '[API异常]'
        #                 if error_container < 0:
        #                     raise Exception("API异常")
        #             self.__postprocess__(response, extra_FSG, is_large, idx)
        #             if self.status.err_code != '':
        #                 executor.shutdown(wait=False)
        #                 break
        #             self.gendboperator.db_status_set('process', idx+1)
        #             if self.gendboperator.db_status_get('abort'):  
        #                 self.gendboperator.db_logs_write('中断生成')
        #                 executor.shutdown(wait=False)
        #                 break
        # except:
        #     self.gendboperator.db_logs_write(f'[ Error ] API请求异常，请检查API配置；')
        #     self.status.err_code += self.err_map['-7']
        # self.gendboperator.db_set_meta('type', 'generated_data')
        # self.gendboperator.db_status_set('status', 'finish')
        # self.gendboperator.db_status_set('err_code', self.status.err_code)
        # # 查看错误状态
        # self.gendboperator.db_logs_write(f'[{__name__}]结束【FewShotGenerator】')
        # self.gendboperator.db_status_set('err_code', self.status.err_code)
        return {'code':200, 'data':'', 'message':'生成任务开启成功'}

    def process_task(self, thread_num, sleep_time, queries, error_container, extra_FSG, is_large):
        try:
            with ThreadPoolExecutor(max_workers=thread_num) as executor:
                chat_api_request_partial = partial(get_gpt4_response, client=self.client, chat_config=self.chat_config, sleep_time=sleep_time)
                for idx, response in enumerate(executor.map(chat_api_request_partial, [query for query in queries])):
                    if isinstance(response, dict):
                        error_container -= 1
                        response = '[API异常]'
                        if error_container < 0:
                            raise Exception("API异常")
                    self.__postprocess__(response, extra_FSG, is_large, idx)
                    if self.status.err_code != '':
                        executor.shutdown(wait=False)
                        break
                    self.gendboperator.db_status_set('process', idx+1)
                    if self.gendboperator.db_status_get('abort'):  
                        self.gendboperator.db_status_set('status', 'abort')
                        self.stop_heartbeat_event.set()
                        executor.shutdown(wait=False)
                        self.gendboperator.db_logs_write('中断生成')
                        break
        except:
            self.gendboperator.db_logs_write(f'[ Error ] API请求异常，请检查API配置；')
            self.status.err_code += self.err_map['-7']
        finally:
            self.stop_heartbeat_event.set()
        self.gendboperator.db_set_meta('type', 'generated_data')
        self.gendboperator.db_status_set('status', 'finish')
        self.gendboperator.db_status_set('err_code', self.status.err_code)
        # 查看错误状态
        self.gendboperator.db_logs_write(f'[{__name__}]结束【FewShotGenerator】')
        self.gendboperator.db_status_set('err_code', self.status.err_code)

    # def batch_pool(self, thread_num, sleep_time, queries, error_container, extra_FSG, is_large):
    #     process = multiprocessing.Process(target=self.process_task, args=(thread_num, sleep_time, queries, error_container, extra_FSG, is_large))
    #     process.start()


class BatchGenerator(Generator):
    def __preprocess__(self, template, extra_BA, seed_len):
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
        self.gendboperator.db_logs_write(f'[{__name__}]启动【BatchGenerator】开始生成')
        # import ipdb; ipdb.set_trace()
        try:
            template = self.template[extra_BA.BA_template_map]
        except:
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
    
        background_tasks.add_task(self.batch_pool, thread_num, sleep_time, queries, error_container, extra_BA, is_large)
        return {'code':200, 'data':'', 'message':'生成任务开启成功'}

    def batch_pool(self, thread_num, sleep_time, queries, error_container, extra_BA, is_large):
        # 2. 大模型并发响应
        try:
            with ThreadPoolExecutor(max_workers=thread_num) as executor:
                chat_api_request_partial = partial(get_gpt4_response, client=self.client, chat_config=self.chat_config, sleep_time=sleep_time)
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
            self.gendboperator.db_logs_write(f'[ Error ] API请求异常，请检查API配置；{e}')
            self.status.err_code += self.err_map['-7']
        finally:
            self.stop_heartbeat_event.set()
        self.gendboperator.db_set_meta('type', 'generated_data')
        self.gendboperator.db_status_set('status', 'finish')
        self.gendboperator.db_status_set('err_code', self.status.err_code)
        self.gendboperator.db_logs_write(f'[{__name__}]结束【BatchGenerator】')
        self.gendboperator.db_status_set('err_code', self.status.err_code)
            # 查看错误状态

        # if self.gendboperator.db_status_get('err_code') != '':
        #     self.gendboperator.db_status_set('status', 'aborted')
        #     self.gendboperator.db_status_set('abort', 1)

        # return self.gendboperator.db_status_get('err_code')

    async def batch_pool_async(self, 
                                concurrency=5, 
                                sleep_time=0, 
                                queries=[], 
                                error_container=5, 
                                extra_BA=None, 
                                is_large=False, 
                                rpm=60):
            """
            异步批量处理API请求（核心方法）
            :param concurrency: 并发数（同时发送的请求数）
            :param sleep_time: 每个请求后的延迟（秒）
            :param queries: 待请求的查询列表
            :param error_container: 最大允许错误数（超过则中断）
            :param extra_BA: BA配置（用于生成prompt）
            :param is_large: 是否为大数据模式
            :param rpm: 每分钟最大请求数（限速控制）
            """
            # 1. 初始化队列和信号
            task_queue = asyncio.Queue(maxsize=concurrency)  # 任务队列（限制内存）
            result_queue = asyncio.Queue()  # 结果队列
            stop_event = asyncio.Event()  # 异步中断信号


            # 2. 令牌桶限速（控制RPM）
            max_tokens = concurrency  # 令牌桶最大容量（避免突发请求）
            tokens_per_second = rpm / 60  # 每秒生成的令牌数
            token_bucket = deque(maxlen=max_tokens)

            async def token_generator():
                """持续生成令牌，控制请求速率"""
                last_fill_time = time.time()
                while not stop_event.is_set():
                    current_time = time.time()
                    elapsed = current_time - last_fill_time
                    new_tokens = elapsed * tokens_per_second  # 计算应生成的令牌数

                    if new_tokens > 0:
                        # 向桶中添加令牌（取整数）
                        for _ in range(int(new_tokens)):
                            if len(token_bucket) < max_tokens:
                                token_bucket.append(1)
                        last_fill_time = current_time  # 更新填充时间

                    await asyncio.sleep(0.1)  # 降低循环频率，减少CPU占用


            # 3. 结果处理协程（异步写入数据库）
            async def result_worker():
                """从结果队列取数据，处理并写入数据库"""
                nonlocal error_container  # 引用外部的error_container
                while not stop_event.is_set():
                    try:
                        # 等待结果（1秒超时，避免无限阻塞）
                        idx, response = await asyncio.wait_for(
                            result_queue.get(), timeout=1
                        )
                    except asyncio.TimeoutError:
                        continue

                    # 处理API错误
                    if isinstance(response, dict):
                        error_container -= 1
                        response = "[API异常]"
                        if error_container < 0:
                            self.status["err_code"] += self.err_map["-7"]
                            self.gendboperator.db_logs_write("错误数超过上限，中断任务")
                            stop_event.set()  # 触发全局中断
                            break

                    # 写入数据库（同步方法包装为异步，避免阻塞事件循环）
                    try:
                        await asyncio.get_event_loop().run_in_executor(
                            None,  # 使用默认线程池
                            self.gendboperator.db_append_sample,
                            {
                                "prompt": [self.seed_samples[idx][x] for x in extra_BA.BA_prompt_map],
                                "response": response
                            },
                            "type", "generated_data", is_large, idx=idx
                        )
                        # 更新进度
                        await asyncio.get_event_loop().run_in_executor(
                            None,
                            self.gendboperator.db_status_set,
                            "process", idx + 1
                        )
                    except Exception as e:
                        self.gendboperator.db_logs_write(f"结果写入失败（idx={idx}）：{e}")

                    # 检查用户主动中断
                    abort_flag = await asyncio.get_event_loop().run_in_executor(
                        None, self.gendboperator.db_status_get, "abort"
                    )
                    if abort_flag:
                        self.gendboperator.db_logs_write("用户主动中断任务")
                        stop_event.set()
                        break

                    result_queue.task_done()


            # 4. 发送协程（并发发送请求）
            async def send_worker():
                """从任务队列取任务，获取令牌后发送请求"""
                while not stop_event.is_set():
                    try:
                        # 取任务（1秒超时，避免无限阻塞）
                        idx, query = await asyncio.wait_for(
                            task_queue.get(), timeout=1
                        )
                    except asyncio.TimeoutError:
                        continue

                    # 等待令牌（限速控制）
                    while not token_bucket and not stop_event.is_set():
                        await asyncio.sleep(0.1)  # 无令牌时短暂等待
                    if stop_event.is_set():
                        task_queue.task_done()
                        break
                    token_bucket.popleft()  # 消耗一个令牌

                    # 发送API请求
                    try:
                        response = await self.async_get_gpt4_response(
                            query=query,
                            sleep_time=sleep_time
                        )
                    except Exception as e:
                        response = {"code": 502, "message": f"发送协程异常【{e}】"}

                    # 结果放入队列（由结果协程处理）
                    if not stop_event.is_set():
                        await result_queue.put((idx, response))

                    task_queue.task_done()


            # 5. 启动核心协程
            asyncio.create_task(token_generator())  # 启动令牌生成器
            asyncio.create_task(result_worker())  # 启动结果处理协程
            send_workers = [asyncio.create_task(send_worker()) for _ in range(concurrency)]  # 启动发送协程


            # 6. 推送任务到队列（按并发量逐步推送，控制内存）
            try:
                for idx, query in enumerate(queries):
                    if stop_event.is_set():
                        break
                    # 队列满时会阻塞，直到有空间（避免一次性加载所有任务）
                    await task_queue.put((idx, query))
                    # 可选：记录推送进度
                    # self.gendboperator.db_logs_write(f"已推送任务 {idx+1}/{len(queries)}")
            except Exception as e:
                self.gendboperator.db_logs_write(f"任务推送异常：{e}")
                stop_event.set()


            # 7. 等待所有任务完成（或中断）
            try:
                # 等待任务队列处理完毕
                await task_queue.join()
                # 等待结果队列处理完毕
                await result_queue.join()
            finally:
                # 触发终止信号，清理资源
                stop_event.set()
                # 等待所有发送协程退出
                await asyncio.gather(*send_workers, return_exceptions=True)


            # 8. 最终状态更新
            if await asyncio.get_event_loop().run_in_executor(
                None, self.gendboperator.db_status_get, "abort"
            ):
                self.gendboperator.db_status_set("status", "abort")
                self.gendboperator.db_logs_write("任务已中断")
            else:
                self.gendboperator.db_status_set("status", "finish")

            self.gendboperator.db_set_meta("type", "generated_data")
            self.gendboperator.db_status_set("err_code", self.status["err_code"])
            self.gendboperator.db_logs_write(f"[{__name__}] 异步批量生成结束")