# -*- coding: utf-8 -*-
"""归档机制（写后异步落库 + 幂等补写）。
职责（架构 4.2）：把 Redis 中新增消息批量、幂等地写入 MySQL；不修改热窗口内容。
- 主通道：消费 chat:msg:pending 队列，批量 INSERT IGNORE（idem_key 唯一约束兜底幂等）。
- 补写通道：周期性把热窗口 chat:msg:hot 全量重新入队，覆盖 pending 丢失（如 Redis 重启）
  造成的归档中断；重复消息由 MySQL 唯一索引丢弃，保证“重启后总条数与发送数一致”。
- N3：ARCHIVE_INTERVAL=1s，消息从发送到出现在 MySQL 不超过 3 秒。
"""
import json
import threading
import time

from config import Config
from mysql_db import MySQLUnavailable
from redis_db import get_redis
from services import history_service

_stop_event = threading.Event()
_requeue_counter = 0
_REQUEUE_EVERY = 30  # 每 30 轮（约 30 秒）做一次热窗口补写


def _parse(payload):
    try:
        return json.loads(payload)
    except Exception:  # noqa: BLE001
        return None


def _drain_pending(r):
    """从 pending 队列取一批，归档成功后才从队列移除；失败则保留以便重试。"""
    items = r.lrange(Config.KEY_MSG_PENDING, 0, Config.ARCHIVE_BATCH_SIZE - 1)
    if not items:
        return 0
    rows = [m for m in (_parse(x) for x in items) if m]
    try:
        inserted = history_service.archive_messages(rows) if rows else 0
    except MySQLUnavailable:
        # MySQL 不可用：不移除 pending，下一轮重试（归档中断补写机制）
        return 0
    except Exception:  # noqa: BLE001  其它异常也保留重试
        return 0
    # 归档成功：移除本批取出的全部 len(items) 条（含解析失败的毒消息，避免阻塞队列）
    r.ltrim(Config.KEY_MSG_PENDING, len(items), -1)
    return inserted


def _requeue_hot(r):
    """补写：把热窗口全量消息重新入 pending 队尾。
    重复消息由 MySQL idem_key 唯一约束丢弃，保证不重复、不丢失。
    """
    items = r.lrange(Config.KEY_MSG_HOT, 0, -1)
    if not items:
        return
    # 从最旧到最新入队，保持归档顺序
    for payload in reversed(items):
        r.rpush(Config.KEY_MSG_PENDING, payload)


def archive_once():
    """执行一次归档：主通道消费 pending，周期性补写热窗口。返回本轮回 MySQL 的条数。"""
    global _requeue_counter
    r = get_redis()
    inserted = _drain_pending(r)
    _requeue_counter += 1
    if _requeue_counter >= _REQUEUE_EVERY:
        _requeue_counter = 0
        try:
            _requeue_hot(r)
        except Exception:  # noqa: BLE001
            pass
    return inserted


def _loop():
    while not _stop_event.is_set():
        try:
            archive_once()
        except Exception:  # noqa: BLE001  Redis/MySQL 抖动不终止归档线程
            pass
        _stop_event.wait(Config.ARCHIVE_INTERVAL)


def start_archiver():
    """启动归档后台守护线程（由 app.py 在启动时调用）。"""
    t = threading.Thread(target=_loop, daemon=True, name='archive-worker')
    t.start()
    return t


def stop_archiver():
    _stop_event.set()


if __name__ == '__main__':
    # 手动运行：前台执行一次归档并打印结果，便于调试 / 对账
    sys_path = __import__('os').path.dirname(__import__('os').path.abspath(__file__))
    import sys
    sys.path.insert(0, sys_path)
    n = archive_once()
    print(f'[archive] 本轮写入 MySQL {n} 条')
