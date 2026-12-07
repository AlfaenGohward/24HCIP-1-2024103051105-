# -*- coding: utf-8 -*-
"""MySQL 连接池：权威持久层的唯一访问入口。
服务层通过 get_cursor() 上下文管理器操作数据库，视图层禁止直接调用本模块。
"""
import queue
import threading
from contextlib import contextmanager

import pymysql

from config import Config


class MySQLUnavailable(Exception):
    """MySQL 不可用异常，用于触发降级放行（5.4 故障分支）。"""


class _MySQLPool:
    """基于 queue.Queue 的轻量连接池（单例），演示连接池的获取/归还与健康检查。"""

    _instance = None
    _singleton_lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._singleton_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._init()
        return cls._instance

    def _init(self):
        self._pool = queue.Queue(maxsize=Config.MYSQL_POOL_SIZE)
        self._created = 0
        self._created_lock = threading.Lock()

    def _create_conn(self):
        """新建一条连接；失败时抛 MySQLUnavailable，由上层决定降级。"""
        try:
            return pymysql.connect(
                host=Config.MYSQL_HOST,
                port=Config.MYSQL_PORT,
                user=Config.MYSQL_USER,
                password=Config.MYSQL_PASSWORD,
                database=Config.MYSQL_DB,
                charset=Config.MYSQL_CHARSET,
                cursorclass=pymysql.cursors.DictCursor,
                autocommit=False,
            )
        except Exception as exc:  # noqa: BLE001
            raise MySQLUnavailable(str(exc)) from exc

    def get_conn(self):
        """获取连接：优先复用池中连接，池空则新建（受上限约束），已满则阻塞等待。"""
        try:
            conn = self._pool.get_nowait()
            conn.ping(reconnect=True)  # 健康检查，断线自动重连
            return conn
        except queue.Empty:
            pass
        except Exception:  # noqa: BLE001
            # 池中连接已失效，丢弃后继续走新建逻辑
            with self._created_lock:
                self._created -= 1
        with self._created_lock:
            if self._created < Config.MYSQL_POOL_SIZE:
                self._created += 1
                try:
                    return self._create_conn()
                except Exception:
                    self._created -= 1
                    raise
        # 已达上限，阻塞等待空闲连接
        return self._pool.get()

    def release(self, conn):
        """归还连接；池满则关闭并减少计数。"""
        try:
            self._pool.put_nowait(conn)
        except queue.Full:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
            with self._created_lock:
                if self._created > 0:
                    self._created -= 1


@contextmanager
def get_cursor(commit=False):
    """游标语义上下文管理器：
    - commit=True 时，正常结束自动提交；异常自动回滚。
    - 最终归还连接到连接池。
    """
    pool = _MySQLPool()
    conn = pool.get_conn()
    cur = None
    try:
        cur = conn.cursor()
        yield cur
        if commit:
            conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001
            pass
        raise
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:  # noqa: BLE001
                pass
        pool.release(conn)
