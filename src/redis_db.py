# -*- coding: utf-8 -*-
"""
Redis 连接池模块：实时缓存与状态层的唯一访问入口。

架构约束（A2）：所有"判断 + 写入"必须使用单条原子命令完成，禁止先查询再写：
- 昵称占位 / 在线加入：SADD（返回 0 表示已存在，天然原子判断+写入）
- 刷屏限流：SET key value NX EX（不存在才设置 + 自带过期，原子判断+写入+过期）
- 多命令原子性：MULTI / EXEC 事务（如 LPUSH + LTRIM + RPUSH 一次提交）

架构约束（A1）：视图层禁止直接 import 本模块，必须通过 services 包间接访问。
"""
import threading

import redis

from config import Config

# 全局连接池单例：redis-py 的 Redis 客户端本身线程安全，连接池负责复用底层 TCP 连接
_pool = None
_pool_lock = threading.Lock()  # 保护连接池首次创建，避免并发首请求重复建池造成连接泄漏


def get_redis():
    """获取 Redis 客户端（连接池复用，线程安全）。

    首次调用时创建 ConnectionPool 并缓存到模块级 _pool，后续调用复用同一连接池。
    decode_responses=True 使所有返回值自动从 bytes 解码为 str，省去业务层手动 decode。

    :return: redis.Redis 客户端实例
    """
    global _pool
    if _pool is None:
        with _pool_lock:  # 双重检查：仅首次创建时加锁，后续调用直接复用
            if _pool is None:
                # 连接池参数：最大 20 连接，连接/读写超时均 2 秒（避免 Redis 故障时长时间阻塞请求线程）
                _pool = redis.ConnectionPool(
                    host=Config.REDIS_HOST,
                    port=Config.REDIS_PORT,
                    db=Config.REDIS_DB,
                    password=Config.REDIS_PASSWORD,
                    decode_responses=Config.REDIS_DECODE_RESPONSES,
                    max_connections=20,            # 连接池上限
                    socket_connect_timeout=2,      # 建立连接超时（秒）
                    socket_timeout=2,              # 命令读写超时（秒）
                )
    return redis.Redis(connection_pool=_pool)


def check_redis():
    """Redis 探活：返回 bool，用于启动检查 / 降级提示。

    :return: True 表示 Redis 可用；False 表示不可用（捕获所有异常，不向上抛）
    """
    try:
        return get_redis().ping()  # 发 PING 命令探测连通性；Redis 正常响应则返回 True
    except Exception:  # noqa: BLE001 —— 任何异常都视为不可用，返回 False 触发降级
        return False
