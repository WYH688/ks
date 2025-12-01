from dataclasses import dataclass, asdict
import logging
from data_model import GenerateStatus
from .generator import Generator, BatchGenerator_async
from .llm_client import LLM_Client
from .gen_dboperator import GenDBOperator, db_userspace_filedvalue

logger = logging.getLogger(__name__)

def check_params(gen_args, gendboperator):
    # 1. 未选择生成方法
    if not gen_args.generate_method:
        gendboperator.db_logs_write(f'[{__name__}] 参数错误 {Generator.err_map["-9"]}')
        gendboperator.db_status_set('err_code', Generator.err_map["-9"])
        return Generator.err_map["-9"]
    # 2. 模板未设置
    elif not gen_args.template_name:
        gendboperator.db_logs_write(f'[{__name__}] 参数错误 {Generator.err_map["-8"]}')
        gendboperator.db_status_set('err_code', Generator.err_map["-8"])
        return Generator.err_map["-8"]
    # 3. 种子文件未设置
    elif not gen_args.seed_name:
        gendboperator.db_logs_write(f'[{__name__}] 参数错误 {Generator.err_map["-8"]}')
        gendboperator.db_status_set('err_code', Generator.err_map["-1"])
        return Generator.err_map["-1"]
    return True

def run_datagen(args_user, task_id):
    """
    功能简介：数据生成函数。
    构建模型客户端->构建数据库操作客户端->构建生成器->开始生成
    同步阻塞方法，只有长任务执行完毕后才会返回。
    """
    # 1. 准备数据和组件
    # 获取配置：用户名，生成配置，模型配置
    user_name, gen_args = args_user.user_name, args_user.generation
    # 需要注意的是，模型配置具体参数不是请求传递的，而是通过选择的模型配置名自己从数据库中获取
    models_config_item = db_userspace_filedvalue(user_name, 'models_config', gen_args.models_config_list)
    # 模型客户端，数据库操作器
    client = LLM_Client(models_config_item)
    gendboperator = GenDBOperator(user_name)
    # 2. 任务开启前准备
    # 参数检查与错误记录
    check_res = check_params(gen_args, gendboperator)
    if check_res != True:
        return {'code': 421, 'data':'', 'message':check_res}

    # 2. 开启任务
    generator = BatchGenerator(user_name, gen_args, models_config_item, gendboperator, client, task_id)
    gen_status = generator.batch_gen_samples_multithread(gen_args.generate_number, gen_args.generate_fault_tolerance, models_config_item['thread_num'], models_config_item['rpm'], models_config_item['sleep_time'], gen_args.extra.BA) 

    return gen_status, gendboperator

async def run_datagen_async(args_user, task_id, task_type):
    """
    功能简介：数据生成函数。
    构建模型客户端->构建数据库操作客户端->构建生成器->开始生成
    同步阻塞方法，只有长任务执行完毕后才会返回。
    """
    # 1. 准备数据和组件
    # 获取配置：用户名，生成配置，模型配置
    user_name, gen_args = args_user.user_name, args_user.generation
    # 需要注意的是，模型配置具体参数不是请求传递的，而是通过选择的模型配置名自己从数据库中获取
    models_config_item = db_userspace_filedvalue(user_name, 'models_config', gen_args.models_config_list)

    # 模型客户端，数据库操作器
    client = LLM_Client(models_config_item)
    gendboperator = GenDBOperator(user_name)
    # 2. 任务开启前准备
    # 参数检查与错误记录
    check_res = check_params(gen_args, gendboperator)
    if check_res != True:
        return {'code': 421, 'data':'', 'message':check_res}

    # 2. 开启任务
    generator = BatchGenerator_async(user_name, gen_args, models_config_item, gendboperator, client, task_id)
    try:
        gen_status = await generator.batch_gen_samples_multithread(gen_args.generate_number, gen_args.generate_fault_tolerance, models_config_item['thread_num'], models_config_item['rpm'], models_config_item['sleep_time'], gen_args.extra.BA, task_type)
    finally:
        # 确保在任务结束时关闭 httpx 客户端
        await client.close()

    return gen_status, gendboperator