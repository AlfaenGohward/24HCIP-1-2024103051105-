# -*- coding: utf-8 -*-
"""
实时服务层：认证服务（昵称占位、令牌签发与校验、登出）。

所属分层：实时服务层（走 Redis，毫秒级响应，不落库）。
对应架构：4.2 节"昵称占位、令牌签发与校验"。
对应需求：F1（昵称 1~32 位）、F2（30 分钟无操作重登）。

原子性约束（A2）：
- 昵称在线占位用 SADD 单命令完成"判断 + 写入"（返回 0 表示已在线，禁止先 SISMEMBER 再 SADD）；
- 令牌签发 + 昵称集合占位 + 活跃时间记录用 MULTI 事务合并为原子操作。

降级策略：账号落库 / 审计走 MySQL，MySQL 不可用时标记 degraded=True 并放行，
不阻塞登录主流程（对应架构文档 5.4 故障分支）。
"""
import time
import uuid

from config import Config
from mysql_db import MySQLUnavailable
from redis_db import get_redis
from services import history_service, presence_service

# Cookie 中存储会话令牌的字段名；视图层通过它从请求 Cookie 取 token
COOKIE_NAME = 'chat_token'


def login(nickname, source_ip):
    """登录主流程：原子占位在线席位 -> 签发令牌 -> 账号落库 / 审计（MySQL 失败则降级放行）。

    数据流向（架构文档 5.1）：
    1. Redis SADD 占位在线席位（原子判断+写入）；
    2. Redis MULTI：签发令牌（SET EX）+ 占位昵称集合（SADD）+ 记录活跃时间（HSET）；
    3. MySQL 账号落库（upsert）+ 写审计日志；MySQL 不可用时降级放行。

    :param nickname: 用户输入的昵称
    :param source_ip: 客户端来源 IP，用于审计
    :return: dict
        - 成功：{'ok': True, 'token': <令牌>, 'degraded': <bool MySQL 是否降级>}
        - 失败：{'ok': False, 'error': <错误信息>}
    """
    nickname = (nickname or '').strip()  # 兜底 None 并去除首尾空白；空串由下方长度校验拦截
    # F1：昵称长度校验，1~32 位字符
    if not nickname or len(nickname) > 32:
        return {'ok': False, 'error': '昵称需为 1~32 位字符'}

    r = get_redis()  # 取 Redis 客户端；后续 SADD 占位与 MULTI 事务均走此连接

    # 1. 原子占位在线席位：SADD 返回 1=新加入成功，0=已存在（昵称已在线）
    #    A2 约束：判断+写入合一，禁止先 SISMEMBER 再 SADD（否则并发下会重复占位）
    added = r.sadd(Config.KEY_ONLINE, nickname)
    if added == 0:
        return {'ok': False, 'error': '该昵称已在线，请更换昵称或等待对方下线'}

    # 生成随机令牌（32 位十六进制），作为会话凭证存入 Cookie
    token = uuid.uuid4().hex
    try:
        # 2. MULTI 事务：签发令牌 + 占位昵称集合 + 记录活跃时间，三者原子提交
        #    若其中任意一步失败，整个事务不生效，由 except 分支回滚在线席位
        now = int(time.time())  # 当前秒级时间戳，写入 active 哈希记录登录时刻
        pipe = r.pipeline(transaction=True)
        pipe.set(Config.token_key(token), nickname, ex=Config.SESSION_TTL)  # 签发会话令牌 chat:token:<token>，value=昵称，EX=SESSION_TTL（F2：30 分钟无操作过期）
        pipe.sadd(Config.KEY_NICK_OCCUPIED, nickname)  # 记录已占用昵称（供重建时对账）
        pipe.hset(Config.KEY_ACTIVE, nickname, now)     # 写入 chat:active 记录登录活跃时刻，供心跳续期与超时清理判定离线（F5）
        pipe.execute()
    except Exception as exc:  # noqa: BLE001 —— Redis 故障时回滚已占的席位，避免死占位
        r.srem(Config.KEY_ONLINE, nickname)
        return {'ok': False, 'error': f'登录失败：{exc}'}

    # 3. 持久层操作：账号落库 + 登录审计
    #    MySQL 不可用时 degraded=True，前端显示降级横幅，但登录本身仍成功（实时链路靠 Redis）
    degraded = False
    try:
        history_service.upsert_account(nickname)  # 账号落库（ON DUPLICATE KEY UPDATE 刷新登录时间）
    except MySQLUnavailable:
        degraded = True  # MySQL 挂了：标记降级，放行登录
    # 审计日志：write_audit 内部已吞掉 MySQLUnavailable，不会抛异常影响主流程
    history_service.write_audit(nickname, 'login', source_ip)

    return {'ok': True, 'token': token, 'degraded': degraded}


def verify(token):
    """校验会话令牌并滑动续期（F2：30 分钟无操作需重新登录）。

    滑动续期：每次有效请求都刷新令牌过期时间，只要用户持续操作就不会掉线；
    超过 SESSION_TTL 无任何操作，令牌自动过期，需重新登录。

    :param token: 请求 Cookie 中的会话令牌
    :return: 令牌有效则返回对应昵称（str）；无效或过期返回 None
    """
    if not token:
        return None
    r = get_redis()
    key = Config.token_key(token)
    nickname = r.get(key)  # 读取令牌映射的昵称；key 不存在或已过期返回 None，视为未登录
    if not nickname:
        return None  # 令牌不存在或已过期
    # 滑动续期：刷新过期时间为 SESSION_TTL（从现在起再算 30 分钟）
    r.expire(key, Config.SESSION_TTL)
    return nickname


def logout(token, nickname, source_ip):
    """登出：删除令牌 + 清理在线状态 + 写审计日志。

    :param token: 当前会话令牌（可能为空，空则跳过删令牌）
    :param nickname: 当前登录昵称
    :param source_ip: 客户端来源 IP，用于审计
    """
    r = get_redis()
    if token:
        r.delete(Config.token_key(token))  # 删除会话令牌 key 使其立即失效；后续 verify 取不到昵称即判定未登录，需重新登录
    # 清理在线集合与活跃时间映射（MULTI 原子，幂等）
    presence_service.logout(nickname)
    # 写登出审计（内部已吞掉 MySQL 异常，失败不影响主流程）
    history_service.write_audit(nickname, 'logout', source_ip)
