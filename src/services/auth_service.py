# -*- coding: utf-8 -*-
"""实时服务层：昵称占位、令牌签发与校验、登出。
职责（架构 4.2）：昵称占位、令牌签发与校验；不落库、不做历史分页。
原子性（A2）：昵称在线占位用 SADD 单命令完成“判断+写入”。
"""
import time
import uuid

from config import Config
from mysql_db import MySQLUnavailable
from redis_db import get_redis
from services import history_service, presence_service

COOKIE_NAME = 'chat_token'


def login(nickname, source_ip):
    """登录：原子占位在线席位 -> 签发令牌 -> 账号落库/审计（MySQL 失败则降级放行）。
    返回 dict：{ok, token?, degraded?, error?}
    """
    nickname = (nickname or '').strip()
    if not nickname or len(nickname) > 32:  # F1：1~32 位字符
        return {'ok': False, 'error': '昵称需为 1~32 位字符'}

    r = get_redis()
    # 1. 原子占位在线席位：SADD 返回 1=成功，0=已在线（A2 判断+写入合一，禁止先查再写）
    added = r.sadd(Config.KEY_ONLINE, nickname)
    if added == 0:
        return {'ok': False, 'error': '该昵称已在线，请更换昵称或等待对方下线'}

    token = uuid.uuid4().hex
    try:
        # 2. 签发令牌 + 占位昵称集合 + 记录活跃时间（MULTI 原子）
        now = int(time.time())
        pipe = r.pipeline(transaction=True)
        pipe.set(Config.token_key(token), nickname, ex=Config.SESSION_TTL)
        pipe.sadd(Config.KEY_NICK_OCCUPIED, nickname)
        pipe.hset(Config.KEY_ACTIVE, nickname, now)
        pipe.execute()
    except Exception as exc:  # noqa: BLE001
        # Redis 后续步骤失败，回滚已占的在线席位
        r.srem(Config.KEY_ONLINE, nickname)
        return {'ok': False, 'error': f'登录失败：{exc}'}

    # 3. 持久层：账号落库 + 登录审计；MySQL 不可用则降级放行（5.4 故障分支）
    degraded = False
    try:
        history_service.upsert_account(nickname)
    except MySQLUnavailable:
        degraded = True
    history_service.write_audit(nickname, 'login', source_ip)  # 内部已吞掉 MySQL 异常

    return {'ok': True, 'token': token, 'degraded': degraded}


def verify(token):
    """校验令牌并滑动续期（F2：30 分钟无操作需重新登录）。返回昵称或 None。"""
    if not token:
        return None
    r = get_redis()
    key = Config.token_key(token)
    nickname = r.get(key)
    if not nickname:
        return None
    # 滑动续期：每次有效操作刷新过期时间
    r.expire(key, Config.SESSION_TTL)
    return nickname


def logout(token, nickname, source_ip):
    """登出：删令牌 + 清理在线状态 + 写审计。"""
    r = get_redis()
    if token:
        r.delete(Config.token_key(token))
    presence_service.logout(nickname)
    history_service.write_audit(nickname, 'logout', source_ip)
