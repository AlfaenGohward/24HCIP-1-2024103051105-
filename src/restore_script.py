# -*- coding: utf-8 -*-
"""
Redis 被清空后的重建脚本（N4 可恢复性）。

用法：
    python src/restore_script.py

功能（对应架构 5.3-3 / N4）：
    1. 从 MySQL account 全量重建昵称占用集合 chat:nick:occupied（可重建）
    2. 从 MySQL message 最近 200 条重建热窗口 chat:msg:hot（可重建）
    3. 对账输出：重建后与 MySQL 比对，差异必须为 0

说明：在线集合 chat:online / 活跃映射 chat:active / 会话令牌 / 刷屏标记属易失状态，
不重建（用户重新登录即可恢复，这些是运行时临时状态，非权威数据）。
热冷分层约束：只重建最近 200 条热窗口，绝不把全量历史灌回内存（冷数据留 MySQL）。
"""
import json
import os
import sys

# 保证以 `python src/restore_script.py` 运行时能 import 到同目录模块
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import Config
from redis_db import get_redis
from services import history_service


def rebuild_nick_occupied(r):
    """重建昵称占用集合 chat:nick:occupied：从账号表全量读取后 SADD。

    昵称占用集合用于登录时 SADD 占位判断；Redis 清空后该集合丢失，需从 MySQL account
    表全量重建（账号是权威数据，可重建）。先 DEL 清空再批量 SADD，保证幂等。

    :param r: redis 客户端
    :return: 重建的昵称列表
    """
    nicknames = history_service.get_all_nicknames()  # 从 MySQL 取全部账号昵称
    r.delete(Config.KEY_NICK_OCCUPIED)  # 先清空旧集合，避免与残留数据交错
    if nicknames:
        # MULTI 事务批量 SADD，提升重建效率
        pipe = r.pipeline(transaction=True)
        for nick in nicknames:
            pipe.sadd(Config.KEY_NICK_OCCUPIED, nick)
        pipe.execute()
    return nicknames


def rebuild_hot_window(r):
    """重建热消息窗口 chat:msg:hot：从消息表取最近 200 条，按升序 LPUSH 使最新在 index 0。

    热窗口是 Redis List（最新在左端 index 0）；从 MySQL 取最近 HOT_WINDOW_SIZE 条
    （已按 id 升序：最旧在前），逐条 LPUSH 后最新自然落在左端。先 DEL 清空保证幂等。

    :param r: redis 客户端
    :return: 重建的消息行列表（来自 MySQL）
    """
    rows = history_service.get_recent_for_backfill(Config.HOT_WINDOW_SIZE)  # 最近 200 条，升序
    r.delete(Config.KEY_MSG_HOT)  # 先清空旧窗口
    pipe = r.pipeline(transaction=True)
    for row in rows:  # rows 已按 id 升序（最旧在前），逐条 LPUSH 后最新落在左端 index 0
        pipe.lpush(
            Config.KEY_MSG_HOT,
            json.dumps(
                {
                    'idem_key': row['idem_key'],
                    'nickname': row['nickname'],
                    'content': row['content'],
                    # 统一时间格式：datetime 对象转字符串，便于前端展示与 JSON 序列化
                    'created_at': row['created_at'].strftime('%Y-%m-%d %H:%M:%S')
                    if hasattr(row['created_at'], 'strftime') else str(row['created_at']),
                },
                ensure_ascii=False,  # 保留中文原文
            ),
        )
    pipe.execute()
    return rows


def reconcile(r, nicknames, rows):
    """对账：重建结果与 MySQL 比对，输出差异（N4 验收：差异必须为 0）。

    对账维度：
    1. 昵称集合：Redis chat:nick:occupied vs MySQL account 全量；
       symmetric_difference 取对称差集（任何一方多出的都算差异）。
    2. 热窗口幂等键：Redis chat:msg:hot 的 idem_key 集合 vs MySQL 最近 200 条；
       同样取对称差集。

    :param r: redis 客户端
    :param nicknames: 重建时从 MySQL 取的昵称列表
    :param rows: 重建时从 MySQL 取的最近 200 条消息行
    :return: 对账报告 dict
    """
    # 1) 昵称集合对账：Redis 重建结果 vs MySQL 账号全量
    redis_nicks = r.smembers(Config.KEY_NICK_OCCUPIED)  # 重建后的 Redis 昵称集合
    mysql_nicks = set(nicknames)  # MySQL 账号全量（转 set 便于集合运算）
    nick_diff = redis_nicks.symmetric_difference(mysql_nicks)  # 对称差：任一方多出都算异常

    # 2) 热窗口幂等键对账：Redis 热窗口 vs MySQL 最近 200 条
    hot_items = r.lrange(Config.KEY_MSG_HOT, 0, -1)  # 取热窗口全部消息（最新在左）
    redis_keys = set()  # 收集 Redis 热窗口中每条消息的 idem_key，转为集合便于与 MySQL 做对称差集对账
    for it in hot_items:
        try:
            redis_keys.add(json.loads(it)['idem_key'])
        except Exception:  # noqa: BLE001 —— 解析失败的项不计入对账
            pass
    mysql_keys = {row['idem_key'] for row in rows}  # MySQL 最近 200 条消息的 idem_key 集合（对账基准，来自权威数据源）
    msg_diff = redis_keys.symmetric_difference(mysql_keys)  # 对称差：任一方多出都算异常

    hot_len = r.llen(Config.KEY_MSG_HOT)  # 热窗口实际长度
    mysql_total = history_service.count_messages()  # MySQL 历史消息总数
    return {
        'nick_redis': len(redis_nicks),
        'nick_mysql': len(mysql_nicks),
        'nick_diff': sorted(nick_diff),
        'hot_len': hot_len,
        'hot_window_cap': Config.HOT_WINDOW_SIZE,  # 热窗口上限 200
        'mysql_recent': len(mysql_keys),
        'msg_diff': sorted(msg_diff),
        'mysql_total': mysql_total,
    }


def main():
    """重建主流程：重建昵称集合 -> 重建热窗口 -> 对账，退出码 0=成功 1=有差异。"""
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
    raise SystemExit(main())  # 退出码 0=成功，1=有差异（便于 CI / 脚本判断）
