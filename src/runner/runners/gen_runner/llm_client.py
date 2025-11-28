import os, json, time, httpx, requests, asyncio, aiohttp
import logging

logger = logging.getLogger(__name__)

class RequestAI:
    def __init__(self, base_url, api_key):
        self.base_url = base_url + "chat/completions"
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": 'application/json'
            }

# 支持同步和异步请求
class LLM_Client:
    
    def __init__(self, config):
        self.client = self._load_openai_client(config)
        self.async_client = self._load_async_openai_client(config)

        # 为 RequestAI 类型创建一个复用的 httpx.AsyncClient
        self.httpx_client = httpx.AsyncClient(timeout=120.0) if isinstance(self.async_client, RequestAI) else None
    
    def _load_openai_client(self, config):
        if config['api_type'] == 'azure':
            from openai import AzureOpenAI
            client = AzureOpenAI(api_key=config['api_key'], azure_endpoint=config['api_base'], api_version="2023-05-15")
        elif config['api_type'] == 'openai':
            from openai import OpenAI
            client = OpenAI(api_key=config['api_key'], base_url=config['api_base'])
            client._retry = None
        else:
            client = RequestAI(api_key=config['api_key'], base_url=config['api_base'])
        return client
    
    def _load_async_openai_client(self, config):
        if config['api_type'] == 'azure':
            from openai import AsyncAzureOpenAI
            client = AsyncAzureOpenAI(api_key=config['api_key'], azure_endpoint=config['api_base'], api_version="2023-05-15")
        elif config['api_type'] == 'openai':
            from openai import AsyncOpenAI
            client = AsyncOpenAI(api_key=config['api_key'], base_url=config['api_base'])
            client._retry = None
        else:
            client = RequestAI(api_key=config['api_key'], base_url=config['api_base'])
        return client
    
    async def close(self):
        """
        显式释放所有异步资源
        必须在 Event Loop 关闭前调用此方法！
        """
        # 1. 关闭我们自己为 RequestAI 创建的 httpx 客户端
        if self.httpx_client is not None:
            try:
                await self.httpx_client.aclose()
                logger.info("Custom httpx_client closed.")
            except Exception as e:
                logger.warning(f"关闭 httpx_client 失败: {e}")
        
        # 2. 【关键补充】关闭 OpenAI/Azure SDK 自带的连接池
        # OpenAI 的 AsyncClient 也有 .close() 方法，必须调用它
        if self.async_client and hasattr(self.async_client, 'close'):
            try:
                await self.async_client.close()
                logger.info("OpenAI/Azure async_client closed.")
            except Exception as e:
                logger.warning(f"关闭 OpenAI/Azure client 失败: {e}")
    
    # 在垃圾回收时候出发，异步需要手动调用 close 方法
    def __del__(self):
        """析构函数：同步环境下尝试清理（非强制）"""
        if self.httpx_client is not None and not self.httpx_client.is_closed:
            try:
                # 尝试在当前运行的事件循环中关闭
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    # 如果事件循环正在运行，创建一个任务（但不等待）
                    asyncio.create_task(self.httpx_client.aclose())
                else:
                    # 如果没有运行的事件循环，直接运行
                    loop.run_until_complete(self.httpx_client.aclose())
            except Exception:
                # 忽略清理错误，避免影响程序退出
                pass
    
    def get_gpt4_response(self, query, chat_config, sleep_time, slot_id, timeout=60):
            '''
            功能简介：请求方式优化，可以采用OpenAI和Request方式请求。
            新增参数：slot_id，用于在日志中标识是哪个任务槽位的请求。
            '''
            log_prefix = f"[Task Slot ID: {slot_id}]"
            
            try:
                if isinstance(self.client, RequestAI):
                    json_data = dict(
                        model=chat_config['model'],
                        messages=[
                            {"role": "user", "content": query}
                        ],
                        temperature=chat_config['temperature'],
                        top_p=chat_config['top_p'],
                    )
                    response = requests.post(self.client.base_url, headers=self.client.headers, json=json_data, timeout=timeout)
                    # 记录请求信息时加入 slot_id
                    logger.info(f"{log_prefix} [ RequestAI ]HTTP Request: POST {self.client.base_url} \"HTTP/1.1 {response.status_code} {response.reason}\"")

                else:
                    # 使用 OpenAI 库的 client
                    response = self.client.chat.completions.create(
                        model=chat_config['model'],
                        messages=[
                            {"role": "user", "content": query}
                        ],
                        temperature=chat_config['temperature'],
                        top_p=chat_config['top_p'],
                        timeout=timeout
                        # presence_penalty=0.5,
                        # frequency_penalty=0.2,
                    )
                    # 针对 OpenAI 的请求，虽然库自身也会打印，但这里可以添加一个额外的日志以包含 slot_id
                    logger.info(f"{log_prefix} [ OpenAI ] API Request to model {chat_config['model']} sent.")
                    
            except Exception as e:
                # 记录错误时加入 slot_id
                return {'code': 500, 'data':query, 'message':f'{log_prefix} API访问失败【{e}】'}
            
            try:
                if isinstance(self.client, RequestAI):
                    response = response.json()["choices"][0]["message"]["content"]
                else:
                    response = response.choices[0].message.content
            except Exception as e:
                # 记录数据解析错误时加入 slot_id
                return {'code': 501, 'data':query, 'message':f'{log_prefix} API数据获取失败【{e}】'}
            
            time.sleep(sleep_time)
            return response
    
    # wyh 添加了异步方法，同步方法可以正常使用
    async def get_gpt4_response_async(self, query, chat_config, sleep_time, slot_id, timeout=60):
        '''
        异步方法：使用 httpx.AsyncClient 或异步 OpenAI 客户端
        新增参数：slot_id，用于在日志中标识是哪个任务槽位的请求。
        '''
        log_prefix = f"[Task Slot ID: {slot_id}]"
        
        try:
            if isinstance(self.async_client, RequestAI):
                json_data = dict(
                    model=chat_config['model'],
                    messages=[
                        {"role": "user", "content": query}
                    ],
                    temperature=chat_config['temperature'],
                    top_p=chat_config['top_p'],
                    stream=False,
                    enable_thinking=False,
                )
                # 使用复用的 httpx_client，避免每次创建和销毁
                response = await self.httpx_client.post(
                    self.async_client.base_url, 
                    headers=self.async_client.headers, 
                    json=json_data, 
                    timeout=timeout
                )
                response_data = response.json()
                # 记录请求信息时加入 slot_id
                logger.info(f"{log_prefix} [ RequestAI Async ]HTTP Request: POST {self.async_client.base_url} \"HTTP/1.1 {response.status_code} {response.reason_phrase}\"")
            else:
                # 使用异步 OpenAI SDK
                # 万擎的API是修复了吗？不用添加enable_thinkings
                response = await self.async_client.chat.completions.create(
                    model=chat_config['model'],
                    messages=[
                        {"role": "user", "content": query}
                    ],
                    temperature=chat_config['temperature'],
                    top_p=chat_config['top_p'],
                    timeout=timeout,
                    stream=False,
                    extra_body={"enable_thinking": False},
                )
                # 针对 OpenAI 的请求，添加日志以包含 slot_id
                logger.info(f"{log_prefix} [ OpenAI Async ] API Request to model {chat_config['model']} sent.")
        except Exception as e:
            # 记录错误时加入 slot_id
            logger.error(f"{log_prefix} API访问异常: {e}", exc_info=True)
            return {'code': 500, 'data': query, 'message': f'{log_prefix} API访问失败【{e}】'}
        
        try:
            if isinstance(self.async_client, RequestAI):
                response_text = response_data["choices"][0]["message"]["content"]
            else:
                response_text = response.choices[0].message.content
        except Exception as e:
            # 记录数据解析错误时加入 slot_id
            logger.error(f"{log_prefix} API数据解析异常: {e}", exc_info=True)
            return {'code': 501, 'data': query, 'message': f'{log_prefix} API数据获取失败【{e}】'}
        
        if sleep_time > 0:
            await asyncio.sleep(sleep_time)
        return response_text

   
def load_jsonl(file_path):
    dat = open(file_path, 'r').readlines()
    dat = [json.loads(i) for i in dat]
    return dat


def save_jsonl(sample_ls, save_path):
    with open(save_path, 'w', encoding='utf-8') as f:
        for ipt in sample_ls:
            json_str = json.dumps(ipt, ensure_ascii=False)
            f.write(json_str + '\n')


def clean_patterns(txt, patterns):
    for pattern in patterns:
        txt = txt.replace(pattern, '')
    return txt

# async def get_gpt4_response(query, client, chat_config, sleep_time):
#     '''
#     功能简介：请求方式优化，可以采用OpenAI和Request方式请求。
#     '''
#     try:
#         if isinstance(client, RequestAI):
#             json_data = dict(
#                 model=chat_config['model'],
#                 messages=[
#                     {"role": "user", "content": query}
#                 ],
#                 temperature=chat_config['temperature'],
#                 top_p=chat_config['top_p'],
#             )
#             # async with aiohttp.ClientSession() as session:
#             #     async with session.post(client.base_url, headers=client.headers, json=json_data, timeout=60) as response:
#             #         response_json = await response.json()
#             async with httpx.AsyncClient() as cli:
#                 response = await cli.post(client.base_url, headers=client.headers, json=json_data, timeout=60)
#         else:
#             response = await client.chat.completions.create(
#                 model=chat_config['model'],
#                 messages=[
#                     {"role": "user", "content": query}
#                 ],
#                 temperature=chat_config['temperature'],
#                 top_p=chat_config['top_p'],
#                 # timeout=20
#                 # presence_penalty=0.5,
#                 # frequency_penalty=0.2,
#             )
#     except Exception as e:
#         return {'code': 500, 'data': query, 'message': f'API访问失败【{e}】'}

#     try:
#         if isinstance(client, RequestAI):
#             response_text = response_json["choices"][0]["message"]["content"]
#         else:
#             response_text = response.choices[0].message.content
#     except Exception as e:
#         return {'code': 501, 'data': query, 'message': f'API数据获取失败【{e}】'}

#     await asyncio.sleep(sleep_time)
#     return response_text

def heart_beat(interval, dbobj):
    heart = 0
    while True:
        # from ipdb import set_trace
        # set_trace()
        dbobj.db_add_heart(heart)
        time.sleep(interval)
        heart += 1