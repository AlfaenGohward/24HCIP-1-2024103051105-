# -*- coding: utf-8 -*-
"""
实时服务层：消息服务（刷屏限流、热消息窗口读写、回源、历史翻查入口）。

所属分层：实时服务层（走 Redis，毫秒级响应，不落库）。
对应架构：4.2 节"热消息窗口读写、刷屏判定"。
对应需求：F3（首屏最近消息）、F4（刷屏限制）、F6（历史翻查）、F7（热窗口 200 条）。

原子性约束（A2）：
- 限流用 SET key value NX EX 单命令完成"判断 + 写入 + 过期"（禁止先 EXISTS 再 SET）；
- 热窗口写入用 MULTI 事务把 LPUSH + LTRIM + RPUSH 合并为原子操作，
  保证热窗口截断与入归档队列要么都成功要么都失败。

写后异步落库（Write-Behind）：send() 只写 Redis（热窗口 + pending 队列）后立即返回，
MySQL 落库由后台归档线程（archive_task）异步完成，降低发送链路时延（N2）。
"""
import hashlib
import json
import time
import uuid

from config import Config
from redis_db import get_redis
from services import history_service


def _fmt_dt(value):
    """把 pymysql 返回的 datetime 对象统一序列化为字符串，便于 JSON 序列化与前端展示。

    :param value: datetime 对象 / 字符串 / None
    :return: 格式化后的时间字符串，None 返回空串
    """
    if value is None:
        return ''  # 空值兜底：created_at 为 None（如回填字段缺失）时返回空串，避免前端显示 "None"
    if hasattr(value, 'strftime'):
        return value.strftime('%Y-%m-%d %H:%M:%S')  # pymysql 查回的是 datetime 对象，统一格式化为 "YYYY-MM-DD HH:MM:SS" 字符串以便 JSON 序列化
    return str(value)  # 其余类型（已是字符串等）统一转 str，保证函数输出类型恒为 str


def send(nickname, content):
    """发送消息：限流判定 -> 写热窗口 -> 入待归档队列，立即返回（写后异步落库）。

    数据流向（架构文档 5.2 发送消息）：
    1. Redis SET NX EX 原子限流（相同内容 120 秒内重复发送被拒）；
    2. 生成全局唯一 idem_key（Redis 消息体与 MySQL 唯一索引共用，保证幂等）；
    3. Redis MULTI 事务：LPUSH 热窗口 + LTRIM 截断 + RPUSH 入归档队列（原子）；
    4. 立即返回成功，MySQL 落库由归档线程异步完成。

    :param nickname: 发送者昵称
    :param content: 消息内容
    :return: dict
        - 成功：{'ok': True, 'idem_key': <幂等键>}
        - 失败：{'ok': False, 'error': <信息>, 'remaining': <限流剩余秒数，可选>}
    """
    content = (content or '').strip()  # 兜底 None 并去除首尾空白；空内容由下方判空拦截
    if not content:
        return {'ok': False, 'error': '消息不能为空'}
    if len(content) > 500:  # F4：单条消息不超过 500 字
        return {'ok': False, 'error': '单条消息不能超过 500 字'}

    r = get_redis()
    # 对消息内容做 md5，作为限流 key 的一部分：相同内容才会触发限流，不同内容不受影响
    content_hash = hashlib.md5(content.encode('utf-8')).hexdigest()
    limit_key = Config.limit_key(nickname, content_hash)
    now_ms = int(time.time() * 1000)  # 毫秒级时间戳：作为限流 key 的值记录首次发送时刻，同时参与生成 idem_key 保证全局唯一

    # 单原子命令：SET NX EX —— 不存在才设置，同时带过期时间
    # A2 约束：判断（是否已存在）+ 写入 + 过期 一步完成，禁止先 EXISTS 再 SET
    placed = r.set(limit_key, now_ms, nx=True, ex=Config.LIMIT_TTL)
    if not placed:
        # 已存在：说明 LIMIT_TTL 秒内发过相同内容，读取剩余 TTL 提示用户
        ttl = r.ttl(limit_key)
        remaining = ttl if isinstance(ttl, int) and ttl > 0 else Config.LIMIT_TTL
        return {
            'ok': False,
            'error': f'{Config.LIMIT_TTL} 秒内已发送过相同内容，请 {remaining} 秒后再试',
            'remaining': remaining,
        }

    # 生成全局唯一幂等键：昵称 + 内容 + 毫秒时间戳 + 随机 uuid，取 md5
    # Redis 消息体与 MySQL message 表的 uk_idem 唯一索引共用此键，保证归档幂等（5.3-4）
    idem_key = hashlib.md5(
        f'{nickname}|{content}|{now_ms}|{uuid.uuid4().hex}'.encode('utf-8')
    ).hexdigest()
    # 把毫秒时间戳转成 MySQL datetime 格式字符串，归档时直接写入
    created_at = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now_ms / 1000))
    msg = {
        'idem_key': idem_key,
        'nickname': nickname,
        'content': content,
        'ts': now_ms,
        'created_at': created_at,
    }
    # ensure_ascii=False 保留中文原文，不转义为 \uXXXX
    payload = json.dumps(msg, ensure_ascii=False)

    # MULTI 事务：三步原子提交
    #   LPUSH 热窗口（队首插入，最新在左）-> LTRIM 截断保留最近 HOT_WINDOW_SIZE 条（F7）
    #   -> RPUSH 入待归档队列（归档线程消费落库）
    # 三者在同一事务内，保证热窗口与归档队列状态一致
    pipe = r.pipeline(transaction=True)
    pipe.lpush(Config.KEY_MSG_HOT, payload)  # 热窗口队首入队，最新消息落在左端 index 0
    pipe.ltrim(Config.KEY_MSG_HOT, 0, Config.HOT_WINDOW_SIZE - 1)  # F7：窗口不超过 200 条
    pipe.rpush(Config.KEY_MSG_PENDING, payload)  # 入待归档队列 chat:msg:pending，归档线程消费后异步落 MySQL
    pipe.execute()
    return {'ok': True, 'idem_key': idem_key}


def _backfill_hot():
    """旁路缓存回源：热窗口为空时，从 MySQL 取最近 HOT_WINDOW_SIZE 条回填。

    触发场景：Redis 重启 / 热窗口 key 过期被清空后，首次读取热消息时回源。
    约束（5.3-1）：只回填最近 200 条，绝不把全量历史灌回内存（热冷分层，冷数据留 MySQL）。

    回填顺序：先 DEL 清空旧窗口，再按 id 升序逐条 LPUSH，保证最新消息落在 index 0。
    MySQL 不可用时回源失败，保持空窗口，由页面降级横幅提示。
    """
    try:
        # 从 MySQL 取最近 HOT_WINDOW_SIZE 条（已按 id 升序排列：最旧在前）
        rows = history_service.get_recent_for_backfill(Config.HOT_WINDOW_SIZE)
    except Exception:  # noqa: BLE001 —— MySQL 不可用时回源失败，保持空窗口
        return
    if not rows:
        return
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.delete(Config.KEY_MSG_HOT)  # 先清空，避免回填时与残留数据交错
    for row in rows:  # rows 已按 id 升序，逐条 LPUSH 后最新落在左端 index 0
        pipe.lpush(
            Config.KEY_MSG_HOT,
            json.dumps(
                {
                    'idem_key': row['idem_key'],
                    'nickname': row['nickname'],
                    'content': row['content'],
                    'created_at': _fmt_dt(row['created_at']),
                },
                ensure_ascii=False,
            ),
        )
    pipe.execute()


def get_hot():
    """读取最近 HOT_DISPLAY_SIZE 条热消息（F3 首屏展示）；窗口为空则触发回源。

    Cache-Aside 读路径：先查 Redis 热窗口，未命中（空）则回源 MySQL 回填，再读一次。

    :return: 消息字典列表（最新在前），每条含 idem_key / nickname / content / created_at
    """
    r = get_redis()
    # 取热窗口左端前 HOT_DISPLAY_SIZE 条（最新的 20 条）
    items = r.lrange(Config.KEY_MSG_HOT, 0, Config.HOT_DISPLAY_SIZE - 1)
    if not items:
        # 缓存未命中：回源 MySQL 回填热窗口
        _backfill_hot()
        items = r.lrange(Config.KEY_MSG_HOT, 0, Config.HOT_DISPLAY_SIZE - 1)
    # 把 JSON 字符串反序列化为 dict 列表返回前端
    return [json.loads(x) for x in items]


def get_history(before_id, size=None):
    """历史翻查：直接走 MySQL 冷区查询（F6，不走缓存）。

    冷数据查询不经过 Redis 缓存，避免缓存膨胀；通过游标分页（before_id）实现向前翻页。

    :param before_id: 游标锚点（当前页最早消息 id），None 取最新页
    :param size: 每页条数，默认 Config.PAGE_SIZE
    :return: (messages_list, has_earlier_bool)
    """
    size = size or Config.PAGE_SIZE
    rows, has_earlier = history_service.get_history_page(before_id, size)
    # 统一格式化时间字段，返回给前端
    msgs = [
        {
            'id': row['id'],
            'idem_key': row['idem_key'],
            'nickname': row['nickname'],
            'content': row['content'],
            'created_at': _fmt_dt(row['created_at']),
        }
        for row in rows
    ]
    return msgs, has_earlier
