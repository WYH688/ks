
# URL="http://mg_server:10004/"
# URL="http://127.0.0.1:19008/"
import os
CLIENT_PORT = os.getenv("CLIENT_PORT", 10001)
CLIENT_HOST = os.getenv("CLIENT_HOST", '0.0.0.0')

# 从环境变量读取后端地址（与 docker-compose.yml 中 mg_client 的 environment 对应）
SERVER_HOST = os.getenv("SERVER_HOST", "127.0.0.1")  # 动态获取后端容器名（.env 中的 SERVER_NAME）
SERVER_PORT = os.getenv("SERVER_PORT", "19008")  # 端口默认值兜底（避免未配置时报错）

# 拼接后端 API 根地址（前端所有 API 调用都基于此 URL）
# 动态生成，适配容器名变更
URL = f"http://{SERVER_HOST}:{SERVER_PORT}/"  

PAGE_LIMIT=2000
GENERATION_SEED_LIMIT=100000
# GENERATION_SEED_LIMIT=100000
GENERATION_LARGE_STD=5000

GENERATE_METHOD=['请选择', 'FewShotGenerator', 'BatchGenerator']
# GENERATE_METHOD=['请选择', 'FewShotGenerator', 'BatchGenerator', 'ImitateGenerator', 'AbilityDirectGenerator']
PREPROCESS_METHOD=['请选择', 'pdf2markdown']
# SEARCH_METHOD=['请选择', 'keysearch']
SEARCH_METHOD_NEW=['请选择', 'key_search', 'regex_search', 'similar_search', 'cluster_search']
DUMPLICATE_METHOD=["Exact_Match", "MinHash"]
SIMILAR_METHOD=["Exact_Match", "difflib_distance", "levenshtein_distance", "embedding_cosine_similarity", "jaccard_distance", "ngram_similarity", "bleu_similarity", "rouge_similarity"]
