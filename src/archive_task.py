# -*- coding: utf-8 -*-
"""
归档机制（写后异步落库 Write-Behind + 幂等补写）。

职责（架构 4.2 节"消息归档"）：把 Redis 中新增消息批量、幂等地写入 MySQL；不修改热窗口内容。
对应需求：N3（消息从发送到出现在 MySQL 不超过 3 秒）、5.3-4（归档幂等，重启后总条数与发送数一致）。

双通道设计：
- 主通道：消费 chat:msg:pending 队列，批量 INSERT IGNORE（idem_key 唯一约束兜底幂等），
  1 秒周期（ARCHIVE_INTERVAL），保证消息 1~3 秒内落地；
- 补写通道：每 30 轮（约 30 秒）把热窗口 chat:msg:hot 全量重新入 pending 队尾，
  覆盖 pending 丢失（如 Redis 重启丢队列）造成的归档中断；重复消息由 MySQL 唯一索引丢弃，
  保证"重启后总条数与发送数一致"，不丢不重。

幂等保证：每条消息在发送时生成全局唯一 idem_key，message 表对 idem_key 建唯一索引 uk_idem，
INSERT IGNORE 自动跳过重复行；因此补写通道重复入队不会产生重复数据。
"""
import json
import threading
import time

from config import Config
from mysql_db import MySQLUnavailable
from redis_db import get_redis
from services import history_service

# 后台线程停止信号（Event）：set() 后线程在下一轮循环退出
_stop_event = threading.Event()
# 补写计数器：每 _REQUEUE_EVERY 轮触发一次热窗口全量补写
_requeue_counter = 0
_REQUEUE_EVERY = 30  # 每 30 轮（ARCHIVE_INTERVAL=1s，约 30 秒）做一次热窗口补写


def _parse(payload):
    """安全解析 pending / hot 队列中的 JSON 消息体；解析失败返回 None（毒消息隔离）。

    :param payload: JSON 字符串
    :return: 解析后的 dict；失败返回 None（不抛异常，避免单条毒消息阻塞整个队列）
    """
    try:
        return json.loads(payload)
    except Exception:  # noqa: BLE001 —— 解析失败视为毒消息，返回 None 由调用方过滤
        return None


def _drain_pending(r):
    """从 pending 队列取一批，归档成功后才从队列移除；失败则保留以便重试。

    关键语义：先取数据 -> 尝试归档 -> 成功才 ltrim 移除。
    这样 MySQL 不可用时消息留在 pending 队列，下一轮重试，保证不丢（N3 可恢复）。
    解析失败的毒消息会随成功批次一起被 ltrim 移除，避免阻塞队列（毒消息不入库但也不堆积）。

    :param r: redis 客户端
    :return: 本轮成功写入 MySQL 的条数；失败 / 空队列返回 0
    """
    # 取队首前 ARCHIVE_BATCH_SIZE 条（默认 100），批量归档提升吞吐
    items = r.lrange(Config.KEY_MSG_PENDING, 0, Config.ARCHIVE_BATCH_SIZE - 1)
    if not items:
        return 0  # 队列空，无需归档
    # 过滤掉解析失败的毒消息（保留在 items 中用于 ltrim 计数，但不入库）
    rows = [m for m in (_parse(x) for x in items) if m]
    try:
        # 批量幂等归档：INSERT IGNORE 依赖 idem_key 唯一索引丢弃重复行
        inserted = history_service.archive_messages(rows) if rows else 0
    except MySQLUnavailable:
        # MySQL 不可用：不移除 pending，下一轮重试（归档中断补写机制，保证不丢）
        return 0
    except Exception:  # noqa: BLE001  其它异常（如网络抖动）也保留重试
        return 0
    # 归档成功：移除本批取出的全部 len(items) 条
    # 用 len(items) 而非 len(rows)：含解析失败的毒消息一并移除，避免毒消息反复阻塞队首
    r.ltrim(Config.KEY_MSG_PENDING, len(items), -1)
    return inserted


def _requeue_hot(r):
    """补写：把热窗口全量消息重新入 pending 队尾（覆盖 pending 丢失场景）。

    触发场景：Redis 重启导致 pending 队列丢失，或归档线程异常中断。
    重复消息由 MySQL idem_key 唯一约束丢弃，保证不重复、不丢失（5.3-4）。
    入队顺序：热窗口左端是最新，reversed 后从最旧到最新入队，保持归档时间顺序。
    """
    items = r.lrange(Config.KEY_MSG_HOT, 0, -1)  # 热窗口全部消息（最新在左）
    if not items:
        return
    # 从最旧到最新入队（reversed），保持归档顺序与发送顺序一致
    for payload in reversed(items):
        r.rpush(Config.KEY_MSG_PENDING, payload)


def archive_once():
    """执行一次归档：主通道消费 pending，周期性补写热窗口。返回本轮回 MySQL 的条数。

    由后台线程每 ARCHIVE_INTERVAL 秒调用一次；也可手动 `python archive_task.py` 前台执行调试。
    """
    global _requeue_counter
    r = get_redis()
    inserted = _drain_pending(r)  # 主通道：消费 pending 落库
    _requeue_counter += 1
    if _requeue_counter >= _REQUEUE_EVERY:
        # 每 30 轮触发一次补写：把热窗口全量重新入队，兜底 pending 丢失
        _requeue_counter = 0
        try:
            _requeue_hot(r)
        except Exception:  # noqa: BLE001 —— 补写失败不影响主通道，下轮再试
            pass
    return inserted


def _loop():
    """归档线程主循环：每 ARCHIVE_INTERVAL 秒执行一次 archive_once()。

    捕获单次异常避免 Redis/MySQL 抖动导致线程死亡；通过 _stop_event.wait() 实现
    可中断的定时等待（既能等 1 秒，又能在 stop 时立即唤醒退出）。
    """
    while not _stop_event.is_set():  # 未收到停止信号则持续循环
        try:
            archive_once()
        except Exception:  # noqa: BLE001  Redis/MySQL 抖动不终止归档线程
            pass
        _stop_event.wait(Config.ARCHIVE_INTERVAL)  # 可中断的定时等待


def start_archiver():
    """启动归档后台守护线程（由 app.py 在启动时调用，随主进程退出而终止）。

    :return: 启动的线程对象
    """
    t = threading.Thread(target=_loop, daemon=True, name='archive-worker')
    t.start()
    return t


def stop_archiver():
    """停止归档线程（设置停止信号，线程在下一轮循环退出）。"""
    _stop_event.set()


if __name__ == '__main__':
    # 手动运行入口：前台执行一次归档并打印写入条数，便于人工调试 / 核对归档是否正常
    # 直接 `python archive_task.py` 运行时，cwd 可能不是 src，故需手动把本文件目录加入 sys.path
    sys_path = __import__('os').path.dirname(__import__('os').path.abspath(__file__))  # 取本脚本所在绝对目录（即 src/）
    import sys  # 本模块顶部未 import sys，此处按需导入，用于调整模块搜索路径
    sys.path.insert(0, sys_path)  # 把 src/ 插入 sys.path 首位，使直接运行脚本能正确 import config / services 等同目录模块
    n = archive_once()
    print(f'[archive] 本轮写入 MySQL {n} 条')
