# -*- coding: utf-8 -*-
"""Redis 连接池：实时缓存与状态层的唯一访问入口。
所有判断+写入必须使用单原子命令（SADD / SET NX EX / MULTI 事务），禁止先查询再写。
"""
import redis

from config import Config

# 全局连接池单例：redis-py 客户端线程安全，连接池复用 TCP 连接
_pool = None


def get_redis():
    """获取 Redis 客户端（连接池复用）。decode_responses=True 使返回值为 str。"""
    global _pool
    if _pool is None:
        _pool = redis.ConnectionPool(
            host=Config.REDIS_HOST,
            port=Config.REDIS_PORT,
            db=Config.REDIS_DB,
            password=Config.REDIS_PASSWORD,
            decode_responses=Config.REDIS_DECODE_RESPONSES,
            max_connections=20,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
    return redis.Redis(connection_pool=_pool)


def check_redis():
    """探活：返回 bool，用于降级提示。"""
    try:
        return get_redis().ping()
    except Exception:  # noqa: BLE001
        return False
