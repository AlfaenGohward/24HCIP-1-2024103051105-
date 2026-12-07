# -*- coding: utf-8 -*-
"""实时服务层：消息限流、热消息窗口读写、回源。
职责（架构 4.2）：热消息窗口读写、刷屏判定；不落库、不做历史分页。
原子性（A2）：
  - 限流用 SET key value NX EX 单命令完成“判断+写入+过期”
  - 热窗口写入用 MULTI 事务把 LPUSH + LTRIM 合并为原子操作
"""
import hashlib
import json
import time
import uuid

from config import Config
from redis_db import get_redis
from services import history_service


def _fmt_dt(value):
    """pymysql 返回 datetime，统一序列化为字符串。"""
    if value is None:
        return ''
    if hasattr(value, 'strftime'):
        return value.strftime('%Y-%m-%d %H:%M:%S')
    return str(value)


def send(nickname, content):
    """发送消息：限流判定 -> 写热窗口 -> 入待归档队列，立即返回（写后异步落库）。"""
    content = (content or '').strip()
    if not content:
        return {'ok': False, 'error': '消息不能为空'}
    if len(content) > 500:  # F4：单条不超过 500 字
        return {'ok': False, 'error': '单条消息不能超过 500 字'}

    r = get_redis()
    content_hash = hashlib.md5(content.encode('utf-8')).hexdigest()
    limit_key = Config.limit_key(nickname, content_hash)
    now_ms = int(time.time() * 1000)

    # 单原子命令：存在性判定 + 写入 + 过期 一步完成（A2，禁止先查再写）
    placed = r.set(limit_key, now_ms, nx=True, ex=Config.LIMIT_TTL)
    if not placed:
        # 已存在：读 TTL 计算剩余秒数（F4 提示剩余秒数）
        ttl = r.ttl(limit_key)
        remaining = ttl if isinstance(ttl, int) and ttl > 0 else Config.LIMIT_TTL
        return {
            'ok': False,
            'error': f'{Config.LIMIT_TTL} 秒内已发送过相同内容，请 {remaining} 秒后再试',
            'remaining': remaining,
        }

    # 生成全局唯一幂等键（Redis 消息体与 MySQL 唯一索引共用，5.3-4）
    idem_key = hashlib.md5(
        f'{nickname}|{content}|{now_ms}|{uuid.uuid4().hex}'.encode('utf-8')
    ).hexdigest()
    created_at = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now_ms / 1000))
    msg = {
        'idem_key': idem_key,
        'nickname': nickname,
        'content': content,
        'ts': now_ms,
        'created_at': created_at,
    }
    payload = json.dumps(msg, ensure_ascii=False)

    # MULTI 事务：LPUSH + LTRIM 控长 + RPUSH 入归档队列，三者原子（不修改热窗口内容之外的状态）
    pipe = r.pipeline(transaction=True)
    pipe.lpush(Config.KEY_MSG_HOT, payload)
    pipe.ltrim(Config.KEY_MSG_HOT, 0, Config.HOT_WINDOW_SIZE - 1)  # F7：窗口不超过 200 条
    pipe.rpush(Config.KEY_MSG_PENDING, payload)
    pipe.execute()
    return {'ok': True, 'idem_key': idem_key}


def _backfill_hot():
    """旁路缓存回源：热窗口为空时，从 MySQL 取最近 HOT_WINDOW_SIZE 条回填。
    约束（5.3-1）：只回填最近 200 条，绝不把全量历史灌回内存。
    """
    try:
        rows = history_service.get_recent_for_backfill(Config.HOT_WINDOW_SIZE)
    except Exception:  # noqa: BLE001  MySQL 不可用时回源失败，保持空窗口，由页面降级提示
        return
    if not rows:
        return
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.delete(Config.KEY_MSG_HOT)  # 先清空再按升序 LPUSH，保证最新在 index 0
    for row in rows:  # rows 已按 id 升序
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
    """读最近 HOT_DISPLAY_SIZE 条热消息；为空则回源 MySQL（路径 3）。"""
    r = get_redis()
    items = r.lrange(Config.KEY_MSG_HOT, 0, Config.HOT_DISPLAY_SIZE - 1)
    if not items:
        _backfill_hot()
        items = r.lrange(Config.KEY_MSG_HOT, 0, Config.HOT_DISPLAY_SIZE - 1)
    return [json.loads(x) for x in items]


def get_history(before_id, size=None):
    """历史分页：直接走 MySQL 冷区（路径 4，不走缓存）。"""
    size = size or Config.PAGE_SIZE
    rows, has_earlier = history_service.get_history_page(before_id, size)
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
