import redis
from redis.exceptions import ConnectionError, AuthenticationError

def test_redis_connection(redis_host, redis_port=6379, redis_password=None):
    """
    测试Redis连接及基本操作
    :param redis_host: Redis容器名称（Docker网络内）或IP地址
    :param redis_port: Redis端口（默认6379）
    :param redis_password: Redis密码（若未设置则为None）
    """
    print("===== 开始Redis连接验证 =====")
    redis_client = None

    try:
        # 1. 创建Redis客户端
        redis_client = redis.StrictRedis(
            host=redis_host,
            port=redis_port,
            password=redis_password,
            db=0,
            decode_responses=True,  # 自动将返回结果转为字符串
            socket_timeout=5  # 连接超时时间（秒）
        )

        # 2. 测试连接（发送PING命令）
        print(f"[1/4] 测试连接到 {redis_host}:{redis_port}...")
        ping_response = redis_client.ping()
        if ping_response:
            print(f"✅ 连接成功！Redis服务器响应：{ping_response}")
        else:
            print("❌ 连接失败：服务器无响应")
            return

        # 3. 测试设置键值对（SET操作）
        test_key = "redis_test_key"
        test_value = "hello_redis_from_test_script"
        print(f"[2/4] 测试设置键值对（{test_key} = {test_value}）...")
        set_result = redis_client.set(test_key, test_value, ex=300)  # 5分钟过期
        if set_result:
            print(f"✅ 设置成功！返回结果：{set_result}")
        else:
            print("❌ 设置失败")
            return

        # 4. 测试读取值（GET操作）
        print(f"[3/4] 测试读取键 {test_key} 的值...")
        get_value = redis_client.get(test_key)
        if get_value == test_value:
            print(f"✅ 读取成功！值为：{get_value}")
        else:
            print(f"❌ 读取失败！实际值：{get_value}，预期值：{test_value}")
            return

        # 5. 测试删除键（DEL操作）
        print(f"[4/4] 测试删除键 {test_key}...")
        del_result = redis_client.delete(test_key)
        if del_result == 1:
            print(f"✅ 删除成功！影响行数：{del_result}")
        else:
            print(f"❌ 删除失败！影响行数：{del_result}")
            return

        print("\n===== 所有测试通过！Redis连接和操作正常 =====")

    except AuthenticationError:
        print(f"\n❌ 认证失败：请检查Redis密码是否正确")
    except ConnectionError as e:
        print(f"\n❌ 连接失败：无法连接到 {redis_host}:{redis_port}，错误信息：{str(e)}")
    except Exception as e:
        print(f"\n❌ 发生未知错误：{str(e)}")
    finally:
        if redis_client:
            # 关闭连接（非必须，StrictRedis会自动管理，但显式关闭更规范）
            redis_client.close()


if __name__ == "__main__":
    # --------------------------
    # 请根据你的实际环境修改以下参数
    # --------------------------
    REDIS_HOST = "my-redis"  # Redis容器的名称（Docker网络内），例如你启动时的--name参数值
    REDIS_PORT = 6379        # Redis容器内部端口（默认6379，与启动时一致）
    REDIS_PASSWORD = None    # 若Redis设置了密码，填写实际密码（如"123456"），否则为None

    # 执行测试
    test_redis_connection(REDIS_HOST, REDIS_PORT, REDIS_PASSWORD)