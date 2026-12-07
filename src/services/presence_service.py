# -*- coding: utf-8 -*-
"""实时服务层：在线集合、活跃时间映射、超时清理、登出。
职责（架构 4.2）：在线集合与心跳；不落库。
数据：chat:online（Set）、chat:active（Hash：昵称 -> 最近活跃时间戳）。
"""
import threading
import time

from config import Config
from redis_db import get_redis

_stop_event = threading.Event()


def heartbeat(nickname):
    """心跳/活跃刷新：SADD online（幂等）+ HSET active，MULTI 原子。"""
    r = get_redis()
    now = int(time.time())
    pipe = r.pipeline(transaction=True)
    pipe.sadd(Config.KEY_ONLINE, nickname)
    pipe.hset(Config.KEY_ACTIVE, nickname, now)
    pipe.execute()


def touch(nickname):
    """仅刷新活跃时间（每次已认证请求调用，保持在线不被超时清理）。"""
    get_redis().hset(Config.KEY_ACTIVE, nickname, int(time.time()))


def get_online():
    """返回在线昵称列表（排序后展示）。"""
    members = get_redis().smembers(Config.KEY_ONLINE)
    return sorted(members)


def logout(nickname):
    """登出：从在线集合与活跃映射移除（幂等）。"""
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.srem(Config.KEY_ONLINE, nickname)
    pipe.hdel(Config.KEY_ACTIVE, nickname)
    pipe.execute()


def cleanup_once():
    """清理超过 ONLINE_TIMEOUT 未活动的用户（F5：10 分钟无活动视为离线）。
    返回被清理的昵称列表。
    """
    r = get_redis()
    now = int(time.time())
    active = r.hgetall(Config.KEY_ACTIVE) or {}
    expired = [
        nick for nick, ts in active.items()
        if now - int(ts) > Config.ONLINE_TIMEOUT
    ]
    if expired:
        pipe = r.pipeline(transaction=True)
        for nick in expired:
            pipe.srem(Config.KEY_ONLINE, nick)
            pipe.hdel(Config.KEY_ACTIVE, nick)
        pipe.execute()
    return expired


def start_cleanup():
    """启动后台清理线程（守护线程，随主进程退出）。"""
    def _loop():
        while not _stop_event.is_set():
            try:
                cleanup_once()
            except Exception:  # noqa: BLE001  Redis 抖动不中断清理线程
                pass
            _stop_event.wait(Config.PRESENCE_CLEANUP_INTERVAL)

    t = threading.Thread(target=_loop, daemon=True, name='presence-cleanup')
    t.start()
    return t


def stop_cleanup():
    _stop_event.set()
