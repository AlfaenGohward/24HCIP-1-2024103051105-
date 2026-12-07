# -*- coding: utf-8 -*-
"""
实时服务层：在线状态服务（在线集合、活跃时间映射、心跳、超时清理、登出）。

所属分层：实时服务层（走 Redis，不落库）。
对应架构：4.2 节"在线集合与心跳"。
对应需求：F5（10 分钟无活动视为离线）。

数据结构：
- chat:online（Set）：当前在线昵称集合；
- chat:active（Hash）：昵称 -> 最近活跃时间戳（秒），用于超时清理判定。

原子性（A2）：心跳 / 登出 / 批量清理均使用 MULTI 事务，保证 Set 与 Hash 状态一致。
后台线程：start_cleanup() 启动守护线程，每 PRESENCE_CLEANUP_INTERVAL 秒扫描清理过期用户。
"""
import threading
import time

from config import Config
from redis_db import get_redis

# 后台清理线程的停止信号（Event）：set() 后线程在下一轮循环退出
_stop_event = threading.Event()


def heartbeat(nickname):
    """心跳 / 活跃刷新：SADD online（幂等）+ HSET active，MULTI 原子提交。

    前端每 30 秒调用一次，维持用户在线状态不被超时清理。
    SADD 幂等：用户已在集合中时重复调用无副作用；HSET 更新最近活跃时间。

    :param nickname: 在线昵称
    """
    r = get_redis()
    now = int(time.time())  # 当前秒级时间戳，写入 active 哈希作为最近活跃时刻
    pipe = r.pipeline(transaction=True)
    pipe.sadd(Config.KEY_ONLINE, nickname)  # 加入在线集合 chat:online；SADD 幂等，重复心跳无副作用（A2 原子）
    pipe.hset(Config.KEY_ACTIVE, nickname, now)  # 刷新 chat:active 中该昵称的最近活跃时间，供超时清理判定离线（F5）
    pipe.execute()


def touch(nickname):
    """仅刷新活跃时间（不操作在线集合）。

    每次已认证请求都会调用（before_request 中间件），保持用户"活跃"状态，
    避免正常操作的用户被超时清理线程误判为离线。

    :param nickname: 当前请求的昵称
    """
    get_redis().hset(Config.KEY_ACTIVE, nickname, int(time.time()))  # 仅刷新活跃时间不触碰在线集合；每次已认证请求调用，避免正常操作被超时清理误判离线（F5）


def get_online():
    """返回在线昵称列表（排序后展示，保证前端显示顺序稳定）。

    :return: 排序后的昵称字符串列表
    """
    members = get_redis().smembers(Config.KEY_ONLINE)  # 取出在线集合全部成员；Redis Set 取出无序，故下方 sorted 保证前端展示顺序稳定
    return sorted(members)


def logout(nickname):
    """登出：从在线集合与活跃映射移除（MULTI 原子，幂等）。

    :param nickname: 登出昵称
    """
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.srem(Config.KEY_ONLINE, nickname)  # 从在线集合移除
    pipe.hdel(Config.KEY_ACTIVE, nickname)  # 删除活跃时间记录
    pipe.execute()


def cleanup_once():
    """执行一次超时清理：移除超过 ONLINE_TIMEOUT 未活动的用户（F5：10 分钟无活动离线）。

    判定逻辑：遍历 chat:active 中所有昵称的最近活跃时间戳，若 now - ts > ONLINE_TIMEOUT
    则视为离线，从 chat:online 与 chat:active 中移除（MULTI 事务批量移除）。

    :return: 被清理的昵称列表（用于日志 / 调试）
    """
    r = get_redis()
    now = int(time.time())
    active = r.hgetall(Config.KEY_ACTIVE) or {}  # {昵称: 最近活跃时间戳}
    # 筛选出超时未活动的昵称
    expired = [
        nick for nick, ts in active.items()
        if now - int(ts) > Config.ONLINE_TIMEOUT
    ]
    if expired:
        # MULTI 事务批量移除：保证 online 集合与 active 哈希同时清理，状态一致
        pipe = r.pipeline(transaction=True)
        for nick in expired:
            pipe.srem(Config.KEY_ONLINE, nick)
            pipe.hdel(Config.KEY_ACTIVE, nick)
        pipe.execute()
    return expired


def start_cleanup():
    """启动后台在线清理线程（守护线程，随主进程退出而终止）。

    线程每 PRESENCE_CLEANUP_INTERVAL 秒执行一次 cleanup_once()；
    捕获单次异常避免 Redis 抖动导致线程死亡；通过 _stop_event.wait() 实现可中断的定时等待。

    :return: 启动的线程对象
    """
    def _loop():
        while not _stop_event.is_set():  # 未收到停止信号则持续循环
            try:
                cleanup_once()
            except Exception:  # noqa: BLE001 —— Redis 抖动不中断清理线程，下一轮继续
                pass
            # 可中断的定时等待：既等待扫描间隔，又能在 stop 时立即唤醒
            _stop_event.wait(Config.PRESENCE_CLEANUP_INTERVAL)

    t = threading.Thread(target=_loop, daemon=True, name='presence-cleanup')
    t.start()
    return t


def stop_cleanup():
    """停止后台清理线程（设置停止信号，线程在下一轮循环退出）。"""
    _stop_event.set()
