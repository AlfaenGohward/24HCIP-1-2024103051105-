# -*- coding: utf-8 -*-
"""持久服务层：账号落库、消息归档、审计日志、历史分页查询。
职责（来自架构 4.2）：
  - 账号落库、消息归档、登录审计、历史分页查询
  - 不参与毫秒级限流判定（限流在 message_service 用 Redis 原子命令完成）
"""
import time

from mysql_db import MySQLUnavailable, get_cursor


# ------------------------------------------------------------------
# 账号
# ------------------------------------------------------------------
def upsert_account(nickname):
    """账号落库：昵称唯一约束由 MySQL 裁决（A3）。
    已存在则刷新最近登录时间，不新增行。
    MySQL 不可用时抛 MySQLUnavailable，由上层降级放行。
    """
    sql = (
        "INSERT INTO account (nickname) VALUES (%s) "
        "ON DUPLICATE KEY UPDATE last_login_at = CURRENT_TIMESTAMP, status = 1"
    )
    with get_cursor(commit=True) as cur:
        cur.execute(sql, (nickname,))


# ------------------------------------------------------------------
# 审计
# ------------------------------------------------------------------
def write_audit(nickname, action, source_ip):
    """写登录/登出审计流水。失败不影响主流程（降级）。"""
    sql = "INSERT INTO audit_log (nickname, action, source_ip) VALUES (%s, %s, %s)"
    try:
        with get_cursor(commit=True) as cur:
            cur.execute(sql, (nickname, action, source_ip))
    except MySQLUnavailable:
        # MySQL 不可用：审计可丢，主流程降级放行
        return False
    return True


# ------------------------------------------------------------------
# 消息归档（写后异步落库）
# ------------------------------------------------------------------
def archive_messages(rows):
    """批量幂等归档：INSERT IGNORE 依赖 idem_key 唯一约束丢弃重复。
    rows: list of dict {idem_key, nickname, content, created_at(可选)}
    返回成功写入条数。MySQL 不可用时抛 MySQLUnavailable，调用方保留 pending 重试。
    """
    if not rows:
        return 0
    sql = (
        "INSERT IGNORE INTO message (idem_key, nickname, content, created_at) "
        "VALUES (%s, %s, %s, %s)"
    )
    # 消息体在发送时已写入 created_at（毫秒时间字符串）；缺失则用当前时间兜底
    params = [
        (
            r['idem_key'],
            r['nickname'],
            r['content'],
            r.get('created_at') or time.strftime('%Y-%m-%d %H:%M:%S'),
        )
        for r in rows
    ]
    with get_cursor(commit=True) as cur:
        cur.executemany(sql, params)
        return cur.rowcount  # INSERT IGNORE 实际插入行数


# ------------------------------------------------------------------
# 历史分页查询（走 MySQL 冷区，不走缓存）
# ------------------------------------------------------------------
def get_history_page(before_id, size):
    """游标分页：返回 (messages, has_earlier)。
    before_id 为 None 表示取最新一页；向前翻（更早）传当前页最早消息的 id。
    用 size+1 探测是否还有更早一页，避免 COUNT。
    """
    if before_id is None:
        sql = "SELECT id, idem_key, nickname, content, created_at FROM message ORDER BY id DESC LIMIT %s"
        args = (size + 1,)
    else:
        sql = (
            "SELECT id, idem_key, nickname, content, created_at FROM message "
            "WHERE id < %s ORDER BY id DESC LIMIT %s"
        )
        args = (before_id, size + 1)
    try:
        with get_cursor() as cur:
            cur.execute(sql, args)
            rows = cur.fetchall()
    except MySQLUnavailable:
        return [], False
    has_earlier = len(rows) > size
    return rows[:size], has_earlier


# ------------------------------------------------------------------
# 回源 / 对账辅助
# ------------------------------------------------------------------
def get_recent_for_backfill(limit):
    """取最近 limit 条消息（按 id 升序返回，便于 LPUSH 回填热窗口时最新在左）。"""
    sql = (
        "SELECT idem_key, nickname, content, created_at FROM message "
        "ORDER BY id DESC LIMIT %s"
    )
    with get_cursor() as cur:
        cur.execute(sql, (limit,))
        rows = cur.fetchall()
    rows.reverse()  # 变为升序：最旧在前，LPUSH 后最新落在 index 0
    return rows


def get_all_nicknames():
    """取账号表全部昵称（用于重建昵称占用集合）。"""
    with get_cursor() as cur:
        cur.execute("SELECT nickname FROM account")
        return [r['nickname'] for r in cur.fetchall()]


def count_messages():
    with get_cursor() as cur:
        cur.execute("SELECT COUNT(*) AS c FROM message")
        return cur.fetchone()['c']


def get_idem_keys(limit=10000):
    """取最近 limit 条消息的幂等键集合（用于对账）。"""
    with get_cursor() as cur:
        cur.execute("SELECT idem_key FROM message ORDER BY id DESC LIMIT %s", (limit,))
        return {r['idem_key'] for r in cur.fetchall()}
