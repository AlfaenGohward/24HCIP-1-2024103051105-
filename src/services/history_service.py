# -*- coding: utf-8 -*-
"""
持久服务层：历史服务（账号落库、消息归档、审计日志、历史分页、回源对账）。

所属分层：持久服务层（走 MySQL，权威数据源）。
对应架构：4.2 节"账号落库、消息归档、登录审计、历史分页查询"。

设计原则：
- 本层不参与毫秒级限流判定（限流在 message_service 用 Redis 原子命令完成），
  仅负责持久化与冷数据查询，保证 MySQL 是唯一权威数据源（A3）；
- 所有写操作通过 get_cursor(commit=True) 控制事务，异常自动回滚；
- MySQL 不可用时：账号 / 归档操作抛 MySQLUnavailable 由上层降级；
  审计 / 历史查询内部吞掉异常返回空结果，保证实时链路不阻塞。
"""
import time

from mysql_db import MySQLUnavailable, get_cursor


# ------------------------------------------------------------------
# 账号
# ------------------------------------------------------------------
def upsert_account(nickname):
    """账号落库：昵称唯一性由 MySQL 唯一约束裁决（A3：MySQL 是权威数据源）。

    若昵称已存在，则刷新最近登录时间与状态，不新增行（ON DUPLICATE KEY UPDATE）；
    若不存在，则插入新行。依赖 account 表的 uk_nickname 唯一索引。

    :param nickname: 登录昵称
    :raises MySQLUnavailable: MySQL 不可用时抛出，由上层（auth_service）降级放行
    """
    sql = (
        "INSERT INTO account (nickname) VALUES (%s) "
        "ON DUPLICATE KEY UPDATE last_login_at = CURRENT_TIMESTAMP, status = 1"
    )
    with get_cursor(commit=True) as cur:
        cur.execute(sql, (nickname,))  # 执行 upsert：uk_nickname 冲突时刷新登录时间不新增行（A3：MySQL 唯一约束裁决昵称唯一性）


# ------------------------------------------------------------------
# 审计
# ------------------------------------------------------------------
def write_audit(nickname, action, source_ip):
    """写登录 / 登出审计流水。审计属于旁路功能，失败不影响主流程（降级可丢）。

    :param nickname: 操作昵称
    :param action: 动作类型，如 'login' / 'logout'
    :param source_ip: 客户端来源 IP
    :return: True 写入成功；False MySQL 不可用（降级，审计丢失但主流程不受影响）
    """
    sql = "INSERT INTO audit_log (nickname, action, source_ip) VALUES (%s, %s, %s)"
    try:
        with get_cursor(commit=True) as cur:
            cur.execute(sql, (nickname, action, source_ip))  # 写入审计流水；失败由下方 except 捕获返回 False，不影响登录主流程（审计可丢）
    except MySQLUnavailable:
        # MySQL 不可用：审计可丢，主流程降级放行
        return False
    return True


# ------------------------------------------------------------------
# 消息归档（写后异步落库，Write-Behind）
# ------------------------------------------------------------------
def archive_messages(rows):
    """批量幂等归档：INSERT IGNORE 依赖 idem_key 唯一约束丢弃重复行。

    幂等性（A3 / 5.3-4）：消息体在发送时生成全局唯一 idem_key，message 表对 idem_key
    建唯一索引 uk_idem；归档线程可能因重试重复写入同一批消息，INSERT IGNORE 会自动
    跳过已存在的 idem_key，保证 MySQL 端不产生重复数据。

    :param rows: 消息字典列表，每项含 {idem_key, nickname, content, created_at(可选)}
    :return: 实际成功写入的行数（INSERT IGNORE 会跳过重复行）
    :raises MySQLUnavailable: MySQL 不可用时抛出，调用方（archive_task）保留 pending 队列重试
    """
    if not rows:
        return 0
    sql = (
        "INSERT IGNORE INTO message (idem_key, nickname, content, created_at) "
        "VALUES (%s, %s, %s, %s)"
    )
    # 构造批量参数：created_at 在发送时已写入（毫秒时间字符串）；缺失则用当前时间兜底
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
        cur.executemany(sql, params)  # 批量执行归档插入，减少往返次数提升吞吐；INSERT IGNORE 自动跳过重复 idem_key
        return cur.rowcount  # 实际新增行数；被 IGNORE 跳过的重复行不计入，用于统计本轮归档写入量


# ------------------------------------------------------------------
# 历史分页查询（走 MySQL 冷区，不走缓存）
# ------------------------------------------------------------------
def get_history_page(before_id, size):
    """游标分页查询历史消息，返回 (messages, has_earlier)。

    游标分页（避免 OFFSET 深翻页性能问题）：
    - before_id 为 None：取最新一页（ORDER BY id DESC LIMIT size+1）；
    - before_id 为某消息 id：取比该 id 更早的一页（WHERE id < before_id）。
    - 用 LIMIT size+1 探测是否还有更早一页：若返回行数 > size，说明 has_earlier=True，
      实际只返回前 size 条。这种"取 size+1 丢 1 条"的技巧避免了额外的 COUNT 查询。

    :param before_id: 游标锚点（当前页最早消息的 id），None 表示取最新页
    :param size: 每页条数
    :return: (rows_list, has_earlier_bool)；MySQL 不可用时返回 ([], False) 降级
    """
    if before_id is None:
        # 最新一页：按 id 倒序取前 size+1 条
        sql = "SELECT id, idem_key, nickname, content, created_at FROM message ORDER BY id DESC LIMIT %s"
        args = (size + 1,)
    else:
        # 向前翻（更早）：取 id < before_id 的消息
        sql = (
            "SELECT id, idem_key, nickname, content, created_at FROM message "
            "WHERE id < %s ORDER BY id DESC LIMIT %s"
        )
        args = (before_id, size + 1)
    try:
        with get_cursor() as cur:  # 读操作不需要 commit
            cur.execute(sql, args)
            rows = cur.fetchall()
    except MySQLUnavailable:
        # MySQL 不可用：降级返回空列表，前端提示"历史消息暂不可查"
        return [], False
    # 探测：若取到 size+1 条，说明还有更早一页
    has_earlier = len(rows) > size
    return rows[:size], has_earlier  # 只返回前 size 条，多出的 1 条仅用于探测


# ------------------------------------------------------------------
# 回源 / 对账辅助（供 Redis 清空重建与一致性校验使用）
# ------------------------------------------------------------------
def get_recent_for_backfill(limit):
    """取最近 limit 条消息，按 id 升序返回（便于 LPUSH 回填热窗口时最新落在 index 0）。

    旁路缓存回源（Cache-Aside）：当 Redis 热窗口为空（如 Redis 重启清空）时，
    从 MySQL 取最近 HOT_WINDOW_SIZE 条回填。只回填最近 200 条，绝不把全量历史灌回内存。

    :param limit: 取最近多少条
    :return: 消息字典列表，按 id 升序（最旧在前）
    """
    sql = (
        "SELECT idem_key, nickname, content, created_at FROM message "
        "ORDER BY id DESC LIMIT %s"
    )
    with get_cursor() as cur:
        cur.execute(sql, (limit,))
        rows = cur.fetchall()
    # 倒序查出来是"最新在前"，reverse 后变为"最旧在前"；
    # 回填时按升序 LPUSH，最终最新的消息落在 List 左端 index 0
    rows.reverse()
    return rows


def get_all_nicknames():
    """取账号表全部昵称，用于重建 Redis 昵称占用集合（chat:nick:occupied）。

    :return: 昵称字符串列表
    """
    with get_cursor() as cur:
        cur.execute("SELECT nickname FROM account")
        return [r['nickname'] for r in cur.fetchall()]  # 取账号表全部昵称，供 restore_script 重建 chat:nick:occupied 集合


def count_messages():
    """统计消息总条数，用于探活（_mysql_alive）与对账。

    :return: message 表行数
    :raises MySQLUnavailable: MySQL 不可用时抛出，由上层判定为未连接
    """
    with get_cursor() as cur:
        cur.execute("SELECT COUNT(*) AS c FROM message")
        return cur.fetchone()['c']  # 返回 message 表总行数，用于 MySQL 探活与对账基准


def get_idem_keys(limit=10000):
    """取最近 limit 条消息的幂等键集合，用于 Redis 热窗口与 MySQL 的一致性对账。

    :param limit: 取最近多少条（默认 10000，覆盖热窗口 200 条足够）
    :return: idem_key 的 set 集合
    """
    with get_cursor() as cur:
        cur.execute("SELECT idem_key FROM message ORDER BY id DESC LIMIT %s", (limit,))
        return {r['idem_key'] for r in cur.fetchall()}  # 取最近 limit 条的幂等键集合，与 Redis 热窗口做对称差集对账（N4 差异=0）
