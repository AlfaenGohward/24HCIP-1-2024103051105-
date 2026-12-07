# -*- coding: utf-8 -*-
"""Redis 被清空后的重建脚本（N4 可恢复性）。
用法：
    python src/restore_script.py
功能：
    1. 从 MySQL account 全量重建昵称占用集合 chat:nick:occupied（可重建）
    2. 从 MySQL message 最近 200 条重建热窗口 chat:msg:hot（可重建）
    3. 对账输出：重建后与 MySQL 比对，差异必须为 0
说明：在线集合 / 活跃映射 / 会话令牌 / 刷屏标记属易失状态，不重建（用户重新登录即可）。
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import Config
from redis_db import get_redis
from services import history_service


def rebuild_nick_occupied(r):
    """重建昵称占用集合：从账号表全量读取后 SADD。"""
    nicknames = history_service.get_all_nicknames()
    r.delete(Config.KEY_NICK_OCCUPIED)
    if nicknames:
        pipe = r.pipeline(transaction=True)
        for nick in nicknames:
            pipe.sadd(Config.KEY_NICK_OCCUPIED, nick)
        pipe.execute()
    return nicknames


def rebuild_hot_window(r):
    """重建热消息窗口：从消息表取最近 200 条，按升序 LPUSH 使最新在 index 0。"""
    rows = history_service.get_recent_for_backfill(Config.HOT_WINDOW_SIZE)
    r.delete(Config.KEY_MSG_HOT)
    pipe = r.pipeline(transaction=True)
    for row in rows:  # rows 已按 id 升序
        pipe.lpush(
            Config.KEY_MSG_HOT,
            json.dumps(
                {
                    'idem_key': row['idem_key'],
                    'nickname': row['nickname'],
                    'content': row['content'],
                    'created_at': row['created_at'].strftime('%Y-%m-%d %H:%M:%S')
                    if hasattr(row['created_at'], 'strftime') else str(row['created_at']),
                },
                ensure_ascii=False,
            ),
        )
    pipe.execute()
    return rows


def reconcile(r, nicknames, rows):
    """对账：重建结果与 MySQL 比对，输出差异。"""
    # 1) 昵称集合对账
    redis_nicks = r.smembers(Config.KEY_NICK_OCCUPIED)
    mysql_nicks = set(nicknames)
    nick_diff = redis_nicks.symmetric_difference(mysql_nicks)

    # 2) 热窗口幂等键对账（与 MySQL 最近 200 条比对）
    hot_items = r.lrange(Config.KEY_MSG_HOT, 0, -1)
    redis_keys = set()
    for it in hot_items:
        try:
            redis_keys.add(json.loads(it)['idem_key'])
        except Exception:  # noqa: BLE001
            pass
    mysql_keys = {row['idem_key'] for row in rows}
    msg_diff = redis_keys.symmetric_difference(mysql_keys)

    hot_len = r.llen(Config.KEY_MSG_HOT)
    mysql_total = history_service.count_messages()
    return {
        'nick_redis': len(redis_nicks),
        'nick_mysql': len(mysql_nicks),
        'nick_diff': sorted(nick_diff),
        'hot_len': hot_len,
        'hot_window_cap': Config.HOT_WINDOW_SIZE,
        'mysql_recent': len(mysql_keys),
        'msg_diff': sorted(msg_diff),
        'mysql_total': mysql_total,
    }


def main():
    print('=' * 60)
    print('Redis 重建脚本：从 MySQL 恢复可重建数据')
    print('=' * 60)
    r = get_redis()
    print('[1/3] 重建昵称占用集合 chat:nick:occupied ...')
    nicknames = rebuild_nick_occupied(r)
    print(f'      已重建 {len(nicknames)} 个昵称')

    print('[2/3] 重建热消息窗口 chat:msg:hot（最近 200 条）...')
    rows = rebuild_hot_window(r)
    print(f'      已重建 {len(rows)} 条热消息')

    print('[3/3] 对账（差异必须为 0）...')
    report = reconcile(r, nicknames, rows)
    print('-' * 60)
    print(f"昵称集合  Redis={report['nick_redis']}  MySQL={report['nick_mysql']}  "
          f"差异={len(report['nick_diff'])}")
    print(f"热窗口长度={report['hot_len']}（上限 {report['hot_window_cap']}）  "
          f"MySQL 最近 {report['hot_window_cap']} 条={report['mysql_recent']}  "
          f"差异={len(report['msg_diff'])}")
    print(f"MySQL 历史消息总数={report['mysql_total']}")
    if report['nick_diff']:
        print('  昵称差异明细:', report['nick_diff'])
    if report['msg_diff']:
        print('  消息幂等键差异明细:', report['msg_diff'])
    print('-' * 60)
    ok = (len(report['nick_diff']) == 0) and (len(report['msg_diff']) == 0)
    print('结论：', '✅ 重建成功，与 MySQL 差异为 0' if ok else '❌ 存在差异，请排查')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
