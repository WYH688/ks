# GENERATION_STATUS = {
#     'process': 0,
#     'status': "ready", # "ready", "running","abort", "finish"
#     'abort': 0,
#     'total': -1, 
#     "error_code": "",
#     'template_name': '',
#     'seed_name': '',
#     'generate_filename': '',
#     'heart': 0,
# }
TASK_CONTROL_BLOCK = {
    "task_id": "",
    "status": "idle",          # 统一的任务状态：idle/ready/running/abort/finish/failed
    "process": 0,
    "abort":0, 
    "total": -1,
    "error_code": "",
    "template_name": "",
    "seed_name": "",
    "generate_filename": "",
    "heart": 0,
    "update_time": None,
    "create_time": None,
    "last_active_time": None,
    "logs":"",
    "task_config":{}
}