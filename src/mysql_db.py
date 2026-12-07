# -*- coding: utf-8 -*-
"""
MySQL 连接池模块：权威持久层的唯一访问入口。

架构约束（A1）：视图层（app.py）禁止直接 import 本模块，所有数据库访问必须封装在
services 包内，通过 get_cursor() 上下文管理器间接操作。

设计要点：
1. 单例连接池：基于 queue.Queue 实现轻量连接池，演示连接的获取 / 归还与健康检查；
2. 健康检查：复用连接前调用 conn.ping(reconnect=True)，断线自动重连，失效连接丢弃并新建；
3. 降级放行：连接失败统一抛 MySQLUnavailable，由服务层捕获后触发降级（实时链路不阻塞）；
4. 事务安全：get_cursor(commit=True) 正常结束自动提交，异常自动回滚，最终归还连接。
"""
import queue
import threading
from contextlib import contextmanager

import pymysql

from config import Config


class MySQLUnavailable(Exception):
    """MySQL 不可用异常。

    当连接创建失败 / 连接全部失效时抛出，服务层捕获后返回降级结果（如历史消息为空），
    保证实时聊天链路（Redis）不受 MySQL 故障影响（对应架构文档 5.4 故障分支）。
    """


class _MySQLPool:
    """基于 queue.Queue 的轻量连接池（线程安全单例）。

    队列里存放空闲连接；池空时新建连接（受 MYSQL_POOL_SIZE 上限约束），池满时阻塞等待。
    单例通过双重检查锁（double-checked locking）保证多线程下只初始化一次。
    """

    _instance = None            # 单例实例引用：首次实例化前为 None，创建后缓存唯一实例，避免重复建池
    _singleton_lock = threading.Lock()  # 单例创建锁

    def __new__(cls):
        """双重检查锁实现单例：避免每次实例化都加锁，仅在首次创建时加锁。"""
        if cls._instance is None:
            with cls._singleton_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._init()  # 初始化实例属性（替代 __init__，保证单例只初始化一次）
        return cls._instance

    def _init(self):
        """初始化连接池内部状态（只在单例首次创建时调用一次）。"""
        self._pool = queue.Queue(maxsize=Config.MYSQL_POOL_SIZE)  # 空闲连接队列（有界）
        self._created = 0              # 已创建的连接总数（含在用 + 空闲）
        self._created_lock = threading.Lock()  # 保护 _created 计数的锁

    def _create_conn(self):
        """新建一条 MySQL 连接；失败时包装为 MySQLUnavailable 抛出，由上层决定降级。

        :return: pymysql 连接对象（DictCursor，autocommit=False 手动控制事务）
        :raises MySQLUnavailable: 连接创建失败（主机不可达 / 认证失败 / 库不存在等）
        """
        try:
            return pymysql.connect(
                host=Config.MYSQL_HOST,
                port=Config.MYSQL_PORT,
                user=Config.MYSQL_USER,
                password=Config.MYSQL_PASSWORD,
                database=Config.MYSQL_DB,
                charset=Config.MYSQL_CHARSET,
                cursorclass=pymysql.cursors.DictCursor,  # 查询结果以 dict 返回，便于按列名取值
                autocommit=False,  # 关闭自动提交，由 get_cursor 显式 commit/rollback 控制事务
            )
        except Exception as exc:  # noqa: BLE001 —— 任何连接异常都统一包装为降级信号
            raise MySQLUnavailable(str(exc)) from exc

    def get_conn(self):
        """获取一条连接。

        优先级：复用池中连接（并做健康检查） > 新建连接（未达上限时） > 阻塞等待空闲连接。

        :return: 可用的 pymysql 连接
        :raises MySQLUnavailable: 新建连接失败时抛出
        """
        # 1) 尝试从池中取一条空闲连接
        try:
            conn = self._pool.get_nowait()
            conn.ping(reconnect=True)  # 健康检查：连接若已断开则自动重连，避免拿到死连接
            return conn
        except queue.Empty:
            pass  # 池空（无空闲连接可复用）：不返回，继续走下方"新建连接"分支
        except Exception:  # noqa: BLE001 —— 池中连接已失效（ping 失败），丢弃后新建
            try:
                conn.close()  # 关闭失效连接，避免句柄泄漏
            except Exception:  # noqa: BLE001 —— 关闭失败忽略，不影响后续新建连接
                pass
            with self._created_lock:
                self._created -= 1  # 失效连接不再使用，退还它占用的连接名额，允许后续新建连接补位

        # 2) 池空或连接失效：未达上限则新建
        with self._created_lock:
            if self._created < Config.MYSQL_POOL_SIZE:
                self._created += 1
                try:
                    return self._create_conn()
                except Exception:
                    self._created -= 1  # 新建连接失败：回退之前自增的计数，保持 _created 与实际存活连接数一致
                    raise

        # 3) 已达上限：阻塞等待其他线程归还连接
        return self._pool.get()

    def release(self, conn):
        """归还连接到连接池；池满则直接关闭连接并减少计数。

        :param conn: 待归还的连接对象
        """
        try:
            self._pool.put_nowait(conn)  # 放回空闲队列
        except queue.Full:
            # 队列已满（异常场景，说明计数与队列状态不一致）：直接关闭连接
            try:
                conn.close()
            except Exception:  # noqa: BLE001 —— 关闭失败忽略，避免影响主流程
                pass
            with self._created_lock:
                if self._created > 0:
                    self._created -= 1  # 连接已关闭销毁：同步减少已创建计数，维持计数与真实连接数一致


@contextmanager
def get_cursor(commit=False):
    """游标语义上下文管理器：服务层操作 MySQL 的唯一入口。

    用法::

        with get_cursor(commit=True) as cur:
            cur.execute("INSERT INTO ...")

    行为：
    - commit=True 时，with 块正常结束自动 conn.commit()；发生异常自动 conn.rollback()；
    - 无论是否异常，最终都会关闭游标并归还连接到池（finally 保证）；
    - 连接获取失败会抛 MySQLUnavailable，由调用方（服务层）捕获处理。

    :param commit: 是否在正常结束时提交事务（写操作传 True，读操作传 False）
    :yield: pymysql DictCursor 游标
    """
    pool = _MySQLPool()      # 获取连接池单例（首次调用触发池初始化，后续复用同一实例）
    conn = pool.get_conn()   # 从池中取一条连接；连接全部失效且新建失败时会抛 MySQLUnavailable
    cur = None
    try:
        cur = conn.cursor()
        yield cur  # 把游标交给 with 块内的业务代码
        if commit:
            conn.commit()  # with 块未抛异常：提交事务，把本次写操作持久化到 MySQL
        else:
            conn.rollback()  # 只读操作结束事务：避免连接归还池后残留旧快照，复用时读到过期数据
    except Exception:
        # 发生异常：回滚事务，保证数据一致性
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001 —— 回滚失败忽略，原始异常继续向上抛
            pass
        raise
    finally:
        # 最终：关闭游标 + 归还连接（无论成功失败都执行）
        if cur is not None:
            try:
                cur.close()
            except Exception:  # noqa: BLE001
                pass
        pool.release(conn)
