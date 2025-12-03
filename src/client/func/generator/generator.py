import os, requests, time, random, threading
import regex as re
import gradio as gr
import pandas as pd
from dataclasses import asdict
from manager import manager
from conf.userconf import URL, PAGE_LIMIT
from typing import Optional, Dict, Any, Generator
from concurrent.futures import ThreadPoolExecutor
from apiweb import api_read, api_read_page, api_refresh_field, api_store, api_store_filed, api_login, api_logout, api_logs_write, api_logs_read, api_write, api_delete, api_get_filed_list, deprecated_info, api_get_meta_std, api_check_repeat, api_additem_userspace, api_deleteitem_userspace, api_test, api_get_userspace, api_get_userspace_item, api_get_argu_data, api_status_abort, api_task_continue, api_status_status, api_get_all_generation_tasks, api_task_delete, api_task_reset

from common import update_process_bar, get_logs, response_checker
from .utils import gen_config_checker, replace_sample_str, generate_query, get_gen_status, watchdogs, get_task_meta
from func.utils import WindowData

import threading
STATE_LOCK = threading.Lock()

# ---------------- 生成过程控制 ----------------
# 生成控制---创建生成任务---主函数
def generate_data(component_data):
    '''
    功能简介：生成功能逻辑可控制函数，最终根据配置调用gr_generate来真正请求数据生成API。
    '''
    # 1. 生成参数获取
    generate_config = manager.get_current_conf(component_data)
    user_name = component_data[manager.get_elem_by_name('top.user_name')]
    generate_overwrite = generate_config['generate_overwrite']
    generate_config['generate_filename'] = generate_config['generate_filename'].strip()

    # 2. 生成参数检查
    if not gen_config_checker(user_name, generate_overwrite, generate_config): 
        return gr.update(), get_logs(user_name)
    if not check_template_glue(user_name, generate_config): 
        return gr.update(), get_logs(user_name)
    
    # 3. 生成请求与监控
    success = gr_generate({'user_name':user_name, 'generation':generate_config})
    
    # 4. 根据生成结果更新任务表格
    if success:
        # 生成成功：刷新任务表格
        df = get_task_table_df(user_name)
        df_processed = _process_task_dataframe(df)
        return gr.update(value=df_processed, visible=True), get_logs(user_name)
    else:
        # 生成失败：保持表格状态不变，只更新日志
        return gr.update(), get_logs(user_name)

# wyh
# 生成控制---创建生成任务和监控窗口---核心函数
def gr_generate(request_config):
    """
    功能简介：实现生成功能API的调用。
    返回值：成功返回 True，失败返回 False
    """
    user_name = request_config['user_name']
    gr.Info('[ Status ] 准备开启生成任务... ')

    # 开启生成任务
    url_generate = URL + f'standard-api/generate/'
    response = requests.post(url_generate, json=request_config)
    if response.json()['code'] != 200: 
        gr.Warning('【 失败 】 '+ response.json()['message'])
        api_logs_write(user_name, f'[{__name__}] 生成任务提交失败：{response.json()["message"]}')
        return False
    
    gr.Info('[ Status ] 生成任务已提交，正在后台执行... ')
    api_logs_write(user_name, f'[{__name__}] 生成任务已提交成功')
    return True

# 生成控制---断点续连
def gr_generate_show(user_name, session_flag, slot_id):
    """
    功能简介：实现生成功能的断点续连。
    1. 实现增量数据请求，增加数据性能(v24.6.4)
    """
    # 参数检查
    if not slot_id:
        gr.Warning('请选择任务')
        return gr.update(), get_logs(user_name), gr.update()
    
    stop_event: threading.Event = session_flag['stop_event']
    stop_event.clear() # 开始时清除信号
    
    _, filename, generation_status = get_gen_status(user_name, slot_id)
    session_flag['generation_window'] = True

    if not watchdogs(user_name, slot_id):
        gr.Info('所有任务已完成')
        yield update_process_bar(generation_status), gr.update(value=[], visible=True), get_logs(user_name)
        return

    is_closing = False
    cache_response_content = WindowData(500)
    while watchdogs(user_name, slot_id) and session_flag['generation_window'] and not stop_event.is_set():

        _, _, generation_status = get_gen_status(user_name, slot_id)
        # 状态保险丝：防止后端死掉后状态未改变(10s数据状态未改变，强制反转abort和status)
        # 增量数据请求
        response_content = api_get_argu_data(user_name, 'generation', filename, cache_response_content.total, 'type', 'generated_data')
        if response_content['code'] != 200: break
        # 数据累积
        cache_response_content.add_data(response_content['data'])
        yield update_process_bar(generation_status), gr.update(value=cache_response_content.data, visible=True), get_logs(user_name)
        # time.sleep(0.1)
        # 【核心修改点】使用 Event.wait(2)
        if stop_event.wait(2): # 等待 2 秒，但可被中断
            is_closing = True
            break
        if generation_status['status'] == 'finish': break
        if is_closing:
            stop_event.clear()
            session_flag['generation_window'] = False # 确保标志更新
            
            gr.Warning("实时显示窗口已关闭。")
            
            # 返回一个最小化、不可见的更新，避免 I/O 冲突
            yield (
                update_process_bar(generation_status, visible=False), 
                gr.update(value=[], visible=False), 
                get_logs(user_name)
            )
            return # 立即退出生成器 
    
    if generation_status['error_code'] != '':
        gr.Warning('[ 失败 ] '+ generation_status['error_code'])
        return 

    _, _, generation_status = get_gen_status(user_name, slot_id)
    response_content = api_get_argu_data(user_name, 'generation', filename, cache_response_content.total, 'type', 'generated_data')
    if response_content['code'] != 200: response_content['data'] = []
    cache_response_content.add_data(response_content['data'])
    
    
    yield update_process_bar(generation_status, visible=session_flag['generation_window']), gr.update(value=cache_response_content.data, visible=session_flag['generation_window']), get_logs(user_name)


# 生成控制----关闭实时进度显示窗口
def close_generation_window(session_flag: Dict[str, Any]):
    
    stop_event: threading.Event = session_flag['stop_event']
    
    # 1. 设置标志 (联动)
    session_flag["generation_window"] = False
    
    # 2. 触发 Event (中断)
    stop_event.set()
    
    # 返回更新后的 State，完成 Gradio 的 State 更新要求
    return session_flag

# 生成控制---中断
def make_interrupt(user_name, func_typ):
    gr.Info("发出中断信号")
    response = api_status_abort(user_name, func_typ) # abort：1
    if not response_checker(response): 
        gr.Warning("发送中断请求信号失败")
        return 
    start_time = time.time()
    while True:
        time.sleep(5)  # 每5秒检查一次
        if watchdogs(user_name):  # 如果任务进程仍然存在
            if (time.time() - start_time) >= 60:  # 超过1分钟
                gr.Warning("任务无法在1分钟内终止，请再次中断或联系管理员")
                return False
            else:
                gr.Info("任务正在中断，请耐心等待")
        else:
            gr.Info("未完成任务已经终止")
            return True

# 任务管理--全任务请求
def reorder_columns(df, first_columns_list:list):
    """
    根据给定的列表重新排列 DataFrame 的列，将列表中的列放在最前面，
    且保持列表中列的相对顺序。
    
    Args:
        df (pd.DataFrame): 待处理的 DataFrame。
        first_columns_list (list): 应该放在最前面的列名列表。
        
    Returns:
        pd.DataFrame: 列已重排的 DataFrame。
    """
    
    # 1. 获取所有当前列名
    current_columns = df.columns.tolist()

    # 如果 DataFrame 为空，或当前没有列，直接返回
    if df.empty or not current_columns:
        return df 

    # 2. 确定实际存在的、需要前置的列
    # 筛选出 first_columns_list 中在 df.columns 中实际存在的列
    target_columns = [col for col in first_columns_list if col in current_columns]
    
    # 3. 确定剩余的列
    # 从当前列中移除所有目标列
    other_columns = [col for col in current_columns if col not in target_columns]
    
    # 4. 构建新的列顺序：目标列 + 其他列
    # target_columns 已经保持了 first_columns_list 的顺序
    new_column_order = target_columns + other_columns
    
    # 5. 应用新的列顺序到 DataFrame
    # 注意：如果 df 是空的，我们应该已经在步骤 1 返回了，所以这里是安全的。
    df_reordered = df[new_column_order]
    
    return df_reordered

# 获取全局任务
def get_all_tasks(user_name):
    df = get_task_table_df(user_name)

    # 安全性检查
    if df is None or df.empty:
        df = pd.DataFrame()
        return gr.update(value=df, visible=True)
    
    df_processed = _process_task_dataframe(df)
            
    return gr.update(value=df_processed, visible=True) 

# 任务管理--任务id列表
def get_task_list(user_name):
    response = api_get_all_generation_tasks(user_name)
    if not response_checker(response): return 
    df = pd.DataFrame(response['data'])
    if response['data']:
        return gr.update(choices=df['slot_id'].to_list(), value=None)
    return gr.update(choices=[], value=None)

# 任务管理--指定任务信息展示
def get_task_info(user_name, task_id):
    df = get_task_table_df(user_name)
    if df is None or df.empty:
        return gr.update()

    if not df.empty and 'slot_id' in df.columns:
        # 强转字符串对比，防止类型不一致
        df = df[df['slot_id'].astype(str) == str(task_id)]
    
    # 数据汉化
    df_processed = _process_task_dataframe(df)
    
    return gr.update(value=df_processed, visible=True)

## ------------ 模板预览 -----------------
# 模板预览----fewshot
def gr_generate_query(user_name, seed_name, template_name, FSG_min, FSG_max, FSG_typ, FSG_template_map, FSG_sep_map, FSG_prompt_map, FSG_response_map):
    '''
    功能简介：生成few-shot的query预览。
    '''
    if not seed_name or not template_name:
        api_logs_write(user_name, f'[{__name__}] 模板或种子文件未选择')
        gr.Warning("模板或种子文件未选择")
        return gr.update()
    response = api_read(user_name, 'generation', template_name, 'type', 'template')
    if not response_checker(response): return ''
    template_data = response['data']
    # 适配新的 list[dict] 格式
    if isinstance(template_data, list) and len(template_data) > 0:
        template_content = template_data[0]
    elif isinstance(template_data, dict):
        template_content = template_data
    else:
        template_content = {}

    response = api_read(user_name, 'generation', seed_name, 'type', 'seed')
    if not response_checker(response): return ''
    seed_content = response['data']

    query = generate_query(user_name, seed_content, template_content, (FSG_min, FSG_max), FSG_typ, FSG_template_map, FSG_sep_map, FSG_prompt_map, FSG_response_map)
    return query
# 模板预览----batch
def gr_generate_ba_query(user_name, template_name, seed_name, BA_template_map, BA_prompt_map):
    '''
    功能简介：生成batch-generation的query预览。
    '''
    if not seed_name or not template_name:
        api_logs_write(user_name, f'[{__name__}] 模板或种子文件未选择')
        gr.Warning("模板或种子文件未选择")
        return None
    if not BA_template_map or not BA_prompt_map:
        api_logs_write(user_name, f'[{__name__}] 模板字段或种子字段未选择')
        gr.Warning("模板字段或种子字段未选择")
        return None

    response = api_read(user_name, 'generation', template_name, 'type', 'template')
    if not response_checker(response): return None
    template_data = response['data']
    # 适配新的 list[dict] 格式
    if isinstance(template_data, list) and len(template_data) > 0:
        template_content = template_data[0]
    elif isinstance(template_data, dict):
        template_content = template_data
    else:
        api_logs_write(user_name, f'[{__name__}] 模板数据格式错误')
        gr.Warning("模板数据格式错误")
        return None
    # 默认只读取2000条
    response = api_read(user_name, 'dataset_info', seed_name, limit=1)
    if not response_checker(response): return None

    seed_content = response['data']
    samples_str = [seed_content[0][x] for x in BA_prompt_map]
    query = replace_sample_str(template_content[BA_template_map], samples_str)

    return query

# 模板预览 ------- 检测模板拼接是否正常
def check_template_glue(user_name, generate_config):
    query = None
    if generate_config['generate_method'] == 'FewShotGenerator':
        query = gr_generate_query(user_name, generate_config['seed_name'], generate_config['template_name'], generate_config['extra']['FSG']['FSG_min'], generate_config['extra']['FSG']['FSG_max'], generate_config['extra']['FSG']['FSG_typ'], generate_config['extra']['FSG']['FSG_template_map'], generate_config['extra']['FSG']['FSG_sep_map'], generate_config['extra']['FSG']['FSG_prompt_map'], generate_config['extra']['FSG']['FSG_response_map'])

    elif generate_config['generate_method'] == 'BatchGenerator':
        query = gr_generate_ba_query(user_name, generate_config['template_name'], generate_config['seed_name'], generate_config['extra']['BA']['BA_template_map'], generate_config['extra']['BA']['BA_prompt_map'])
    else:
        gr.Warning('[ 失败 ] 请选择生成方法！')
        api_logs_write(user_name, f'[{__name__}] [ 失败 ] 请选择生成方法！')
        return False
    if query == None: 
        gr.Warning('[ 失败 ] 配置错误')
        api_logs_write(user_name, f'[{__name__}] [失败] 配置错误')
        return False
    return True

# ------------- LLM 配置空间增删改查 ----------------
# 查：配置列表
def find_list_models_config(user_name):
    response = api_get_userspace(user_name, 'models_config')
    if not response_checker(response): models_config_list=[]
    else: models_config_list = response['data']
    return gr.update(choices=list(reversed(models_config_list)), value=None)

# 查：查具体的配置
def find_item_models_config(user_name, config_name):
    if not config_name:
        gr.Warning("请选择LLM配置")
        return [gr.update()]*10
    response = api_get_userspace_item(user_name, 'models_config', config_name)
    if not response_checker(response): return [gr.update()]*10
    else: models_config = response['data']
    gr.Info(f"配置[{config_name}]更新成功")

    return gr.update(value=models_config['api_type']), gr.update(value=models_config['api_base']), gr.update(value=models_config['api_key']), gr.update(value=models_config['deployment_name']), gr.update(value=models_config['thread_num']), gr.update(value=models_config['rpm']), gr.update(value=models_config['sleep_time']), gr.update(value=models_config['temperature']), gr.update(value=models_config['top_p']), gr.update(value=config_name)

# 增
def save_models_config(component_data):
    namedModelConfig = manager.get_current_conf(component_data)
    if not namedModelConfig['models_config_name']: 
        gr.Warning('请输入API配置的存储名')
        return gr.update()
    # 在MongoDB查询中"."符号有特殊作用
    elif '.' in namedModelConfig['models_config_name']: 
        gr.Warning('存储名中不能存在“.”')
        return gr.update()
    user_name = component_data[manager.get_elem_by_name('top.user_name')]
    result = api_additem_userspace(user_name, 'models_config', namedModelConfig)

    gr.Info(f"配置[{namedModelConfig['models_config_name']}存储成功]")
    return gr.update()

# 删
def delete_models_config(user_name, config_name):
    if not config_name:
        gr.Warning('请选择LLM配置')
        return gr.update()
    result = api_deleteitem_userspace(user_name, 'models_config', config_name)
    gr.Info(f"配置[{config_name}]删除成功")
    return gr.update()

# 测
def check_llm_api(user_name, config_name):
    if not config_name:
        gr.Warning('请选择LLM配置')
        return gr.update()
    result = api_test(user_name, 'models_config', config_name)
    gr.Info(f"API探活完成，状态[{result['message']}]")
    api_logs_write(user_name, f'API探活完成，状态[{result["message"]}]')
    if result["message"] == 'success':
        return gr.update(value=result['data'], visible=True)
    return gr.update(value=result, visible=True)


def list_files(dir_path: Optional[str] = None, file_type=['json', 'jsonl', 'txt']) -> Dict[str, Any]:
    try:
        file_list = [file_name for file_name in os.listdir(dir_path) if file_name.endswith(tuple(file_type))]
    except:
        file_list = []
    return gr.update(value=[], choices=file_list)

def upload_file(user_name):
    if isinstance(user_name, str) and user_name != '':
        return gr.update(interactive=True)
    return gr.update(interactive=False)
def clear_file():
    return gr.update(interactive=False)

def refresh(user_name, typ, fieldname, filedvalue):
    options = api_refresh_field(user_name, typ, fieldname, filedvalue)
    return gr.update(choices=options)

def store_data(file, user_name, tab, typ):
    '''
    存储模板和种子文件
    tab:指界面上的tab，不同tab理论上存储域不同；
    typ:指存储doc的type字段的值；
    '''
    api_logs_write(user_name, f'开始上传【{file.name}】数据。')
    yield gr.update(interactive=False)
    if file.name.rpartition('.')[-1] in ['jsonl', 'json']:
        api_store(user_name, tab, file)
        filename = os.path.basename(file.name)
        api_store_filed(user_name, tab, filename, 'type', typ)
        api_logs_write(user_name, f'数据【{file.name}】上传成功!')
        yield gr.update(interactive=True)
    else:
        api_logs_write(user_name, '请上传【json】或【jsonl】类型的文件')
        yield gr.update(interactive=False)

def read_data(user_name, tab, file_name, filedname, filedvalue, pages=1):
    '''
    功能简介：读取生成数据并显示。支持分页读取。
    '''
    if file_name in ['', None, []]:
        gr.Warning('请选择数据集！')
        api_logs_write(user_name, f'[{__name__}] 请选择数据集！')
        return gr.update()

    response = api_read_page(user_name, tab, file_name, pages, filedname, filedvalue, limit=PAGE_LIMIT)

    if response['code'] != 200:
        gr.Warning(response['message'])
        api_logs_write(user_name, f'[{__name__}] 生成数据【{file_name}】读取失败!\n{response["message"]}')
        return gr.update()
    if response['data'] == []:
        gr.Warning(f'数据集【{file_name}】没有数据')
        api_logs_write(user_name, f'[{__name__}] 生成数据【{file_name}】读取失败!\n没有数据')
        return gr.update()
    try:
        df = pd.DataFrame(response['data'], columns=['prompt', 'response']).reset_index()
    except:
        df = pd.DataFrame(response['data'], columns=['text']).reset_index()
    api_logs_write(user_name, f'[{__name__}] 生成数据【{file_name}】读取成功!')
    return gr.update(value=df, visible=True)

def show_meta(user_name, tab, dataset_name, filedname, filedvalue):
    if not dataset_name:
        gr.Warning('请先选择数据集！')
        return gr.update()
    response = api_get_meta_std(user_name, tab, dataset_name, filedname, filedvalue)
    if response['code'] != 200:
        gr.Warning(f"元信息数据请求失败。\ncode:{response['code']}: {response['message']}")
    return gr.update(value=response['data'], visible=True)

def clouseshow(num):
    return [gr.update(visible=False)]*num

def get_generation_config(user_name):
    deprecated_info('get_generation_config', 'Not implement', '24-5-15')
    url = URL + f'generate/get_config/?user_name={user_name}'
    response = requests.get(url)
    if response.status_code == 200:
        return response.json()
    return {'error_code': -2, 'err_content': f'请求用户{user_name}配置信息失败！'}

def template_input_save(user_name, template_input, template_sep, template_save_name, template_input_overwrite=False):
    '''
    功能简介：模板存储功能实现
    '''
    template_save_name = template_save_name.strip()
    if template_input.strip() == '' or template_save_name.strip() == '':
        gr.Warning(f'请输入模板和模板存储名！')
        api_logs_write(user_name, f'[{__name__}] 请输入模板和模板存储名！')
        return 
        
    check_result = api_check_repeat(user_name, "generation", template_save_name)
    if not response_checker(check_result):
        api_logs_write(user_name, f"重复文件检查API请求失败。\ncode:{check_result['code']}: {check_result['message']}")
        return 
    name_checked = check_result['data']
    if name_checked and not template_input_overwrite:
        gr.Warning(f"文件【{template_save_name}】已存在，请更改输出文件名称重新保存")
        api_logs_write(user_name, f"文件【{template_save_name}】已存在，请更改输出文件名称重新保存")
        return 
    
    check_result = api_check_repeat(user_name, "generation", template_save_name, 'type', 'template')
    if not response_checker(check_result):
        api_logs_write(user_name, f"重复文件检查API请求失败。\ncode:{check_result['code']}: {check_result['message']}")
        return 
    typ_checked = check_result['data']
    if template_input_overwrite and name_checked and not typ_checked:
        gr.Warning(f"文件【{template_save_name}】在其他类型数据存在重复，无法覆盖，请重新命名文件")
        api_logs_write(user_name, f"文件【{template_save_name}】在其他类型数据存在重复，无法覆盖，请重新命名文件")
        return 

    # template = {'text': template_input, 'sep': template_sep}
    # 包装成list以适配存储接口
    template = [{'text': template_input, 'sep': template_sep}]

    api_write(user_name, 'generation', template_save_name, template, sub_type='template')
    api_store_filed(user_name, 'generation', template_save_name, 'type', 'template')
    gr.Info(f'用户{user_name}存储模板{template_save_name}成功！')
    api_logs_write(user_name, f"[{__name__}] 用户{user_name}存储模板{template_save_name}成功！")


def fsg_typ_select(fsg_typ):
    if fsg_typ == 'prompt-response':
        return gr.update(visible=True), gr.update(visible=True)
    elif fsg_typ == 'prompt-only':
        return gr.update(visible=True), gr.update(visible=False)
    else:
        return gr.update(visible=False), gr.update(visible=True)

def fsg_PR_flush(user_name, seed_name):
    '''
    功能简介：刷新生成时，额外参数的种子字段的值。包括fewshot和batch。
    '''
    response = api_read(user_name, 'dataset_info', seed_name)
    if not response_checker(response): return [gr.update()]*3
    # from ipdb import set_trace
    # set_trace()
    seed_content = response['data']
    if len(seed_content) > 0:
        return gr.update(choices=list(seed_content[0].keys()), value=None), gr.update(choices=list(seed_content[0].keys()), value=None), gr.update(choices=list(seed_content[0].keys()), value=[])

    gr.Warning('种子文件内容为空！请检查种子文件。')
    api_logs_write(user_name, f'[{__name__}] 种子文件内容为空！请检查种子文件。')
    return [gr.update()]*3

def fsg_Temp_flush(user_name, template_name, filename, filevalue):
    '''
    功能简介：获取fewshot中模板的可映射列名列表。
    '''
    response = api_read(user_name, 'generation', template_name, filename, filevalue)
    if not response_checker(response): return [gr.update()]*3

    template_data = response['data']
    # 适配新的 list[dict] 格式
    if isinstance(template_data, list) and len(template_data) > 0:
        template_content = template_data[0]
    elif isinstance(template_data, dict):
        template_content = template_data
    else:
        template_content = {}
    return [gr.update(choices=list(template_content.keys() if template_content else []), value=None)]*3

# ---数据管理---
# def generation_get_filed_list(user_name, tab, filedname, filedvalue):
#     content_list = api_get_filed_list(user_name, tab, filedname, filedvalue)
#     if isinstance(content_list, dict) and content_list.get('error_code', 0) != 0:
#         api_logs_write(user_name, f'[{__name__}] '+content_list['err_content'])
#         return gr.update()
#     return gr.update(choices=content_list, value=None)

def generation_get_filed_list(user_name, tab, filedname, filedvalue, origin_file=None):
    content_list = api_get_filed_list(user_name, tab, filedname, filedvalue)
    if isinstance(content_list, dict) and content_list.get('error_code', 0) != 0:
        api_logs_write(user_name, f'[{__name__}] '+content_list['err_content'])
        return gr.update()
    if origin_file:
        if origin_file in content_list:
            return gr.update(choices=content_list)
        else:
            return gr.update(choices=content_list, value=None)
    return gr.update(choices=content_list, value=None)

# 删除
def delete_data(user_name, tab, file_name=None, filedname=None, filedvalue=None, sub_type=''):

    if file_name in ['', [], None]:
        gr.Warning('【删除失败】没有选择数据名')
        api_logs_write(user_name, f'[{__name__}] 【删除失败】没有选择数据名')
        return 

    sub_type = filedvalue if filedvalue else ''
    if filedvalue == 'template':
        response = api_delete(user_name, tab, file_name, filedname, filedvalue, sub_type)
    else:
        response = api_delete(user_name, 'dataset_info', file_name)
    if "error_code" not in response:
        gr.Info(f'【删除成功】{file_name}数据集已删除')
        api_logs_write(user_name, f'[{__name__}] 【删除成功】{file_name}数据集已删除')
        return 
    gr.Info(f'【删除失败】{file_name} 响应错误{response["error_code"]}')
    api_logs_write(user_name, f'[{__name__}]【删除失败】{file_name} 响应错误{response["error_code"]}')

# 加载temlate
def loda_template(user_name, tab, file_name, filedname=None, filedvalue=None):
    if not file_name:
        gr.Warning('请选择模板名')
        # api_logs_write(user_name, f'[{__name__}] 请选择模板名')
        return [gr.update()]*3
    response = api_read_page(user_name, tab, file_name, page=1, filedname=filedname, filedvalue=filedvalue, limit=PAGE_LIMIT)
    if not response_checker(response): return 0, [], gr.update()
    data = response['data']
    # template = data['text']
    # sep = data['sep']
    if isinstance(data, list) and len(data) > 0:
        # 取列表的第一个元素
        template_content = data[0]
        template = template_content.get('text', '')
        sep = template_content.get('sep', '')
    elif isinstance(data, dict):
        # 兼容旧数据的逻辑
        template = data.get('text', '')
        sep = data.get('sep', '')
    else:
        template = ''
        sep = ''

    return template, sep, file_name


# wyh 暂停任务
def pause_task(user_name, slot_id):
    response = api_status_abort(user_name, slot_id)
    if response['code'] == 200:
        gr.Info(f'任务{slot_id}已暂停')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}已暂停')
        
    else:
        gr.Warning(f'任务{slot_id}暂停失败')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}暂停失败')
    return

# pxh 11-26 继续任务
def continue_task(user_name, slot_id):
    """
    功能简介：调用 API 接口，继续指定 slot_id 的任务。
    """
    # 假设存在一个用于继续任务的 API 函数
    response = api_task_continue(user_name, slot_id) 
    
    if response['code'] == 200:
        gr.Info(f'任务{slot_id}已开始继续')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}已开始继续')
    else:
        # 可以根据实际返回的错误信息优化提示
        gr.Warning(f'任务{slot_id}继续失败')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}继续失败')
        
    return

# wyh 删除任务
def delete_task(user_name, slot_id):
    response = api_task_delete(user_name, slot_id)
    
    # 获取最新的任务表格数据
    df = get_task_table_df(user_name)
    df_processed = _process_task_dataframe(df)
    
    # 安全地获取新的选项列表（处理空 DataFrame 的情况）
    if df.empty or 'slot_id' not in df.columns:
        new_choices = []
    else:
        new_choices = [str(sid) for sid in df['slot_id'].tolist()]
    
    if response['code'] == 200:
        gr.Info(f'任务{slot_id}已删除')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}已删除')
        # 删除成功：更新表格、日志、清空下拉框选择和隐藏详情
        return gr.update(value=df_processed, visible=True), get_logs(user_name), gr.update(choices=new_choices, value=None), gr.update(value=None, visible=False)
    else:
        error_msg = response.get('message', '未知错误')
        gr.Warning(f'任务{slot_id}删除失败：{error_msg}')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}删除失败：{error_msg}')
        # 删除失败：只更新表格和日志，保持下拉框选择和详情面板不变
        return gr.update(value=df_processed, visible=True), get_logs(user_name), gr.update(choices=new_choices), gr.update()
  

# pxh 11-27 重启任务
def restart_task(user_name, slot_id):
    # --- 步骤 1: 尝试重置任务进度和状态 ---
    gr.Info(f'正在尝试重置任务{slot_id}的进度...')
    api_logs_write(user_name, f'[{__name__}] 正在尝试重置任务{slot_id}的进度...')

    try:
        # 假设后端提供了一个重置接口
        response_reset = api_task_reset(user_name, slot_id)
    except NameError:
        # 如果 api_task_reset 接口未定义，提供一个临时的错误处理
        gr.Error("API接口 api_task_reset 未定义或不可用。")
        api_logs_write(user_name, f'[{__name__}] 重启失败: 接口 api_task_reset 不可用。')
        return

    if response_reset['code'] != 200:
        # 重置失败，直接返回警告
        gr.Warning(f'任务{slot_id}重置失败：{response_reset.get("message", "未知错误")}')
        api_logs_write(user_name, f'[{__name__}] 任务{slot_id}重置失败：{response_reset.get("message", "未知错误")}')
    return

# 数据表和单个任务的处理逻辑是相同的
def _process_task_dataframe(df):
    """
    内部工具函数：专门负责将原始的任务 DataFrame 进行时间格式化、排序和汉化。
    不涉及 API 请求，只处理数据。
    """
    if df.empty:
        return df

    # --- A. 时间格式化 ---
    time_cols = ['create_time', 'update_time', 'last_active_time']
    def safe_time_fmt(ts):
        try:
            if ts is None or ts == "" or ts == 0 or pd.isna(ts): return "-"
            return pd.to_datetime(ts).strftime('%Y-%m-%d %H:%M:%S')
        except: return str(ts)

    for col in time_cols:
        if col in df.columns:
            df[col] = df[col].apply(safe_time_fmt)

    # --- B. 列排序 ---
    priority_cols = [
        'slot_id', 'generate_filename', 'status', 'process', 
        'total', 'create_time', 'error_code'
    ]
    df = reorder_columns(df, priority_cols)

    # --- C. 隐藏列 ---
    cols_to_drop = ['task_config']
    df = df.drop(columns=[c for c in cols_to_drop if c in df.columns])

    # --- D. task_id 后置 ---
    if 'task_id' in df.columns:
        cols = [c for c in df.columns if c != 'task_id'] + ['task_id']
        df = df[cols]

    # --- E. 汉化 ---
    rename_map = {
        'slot_id': '任务槽',
        'task_id': '任务ID',
        'status': '当前状态',
        'process': '已完成数',
        'abort': '暂停',
        'total': '总任务量',
        'error_code': '错误码',
        'template_name': '模板名称',
        'seed_name': '种子名称',
        'generate_filename': '生成文件名',
        'update_time': '更新时间',
        'create_time': '创建时间',
        'last_active_time': '最后活跃',
    }
    df = df.rename(columns=rename_map)
    
    return df

# 任务管理--任务表格数据处理
def get_task_table_df(user_name):
    # 1. 请求数据
    response = api_get_all_generation_tasks(user_name)
    if not response_checker(response): return pd.DataFrame()
    df = pd.DataFrame(response['data'])
    
    # 2. 返回任务表格数据
    return df