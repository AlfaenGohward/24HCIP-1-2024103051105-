# -*- coding: utf-8 -*-
"""集中配置模块：所有配置从环境变量读取，.env 文件提供默认占位。"""
import os

from dotenv import load_dotenv

# 加载项目根目录下的 .env（若存在）；不存在则使用系统环境变量 / 默认值
load_dotenv()


def _int(key, default):
    """安全读取整型环境变量，失败时回退默认值。"""
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


def _bool(key, default=False):
    val = os.getenv(key)
    if val is None:
        return default
    return val.strip().lower() in ('1', 'true', 'yes', 'on')


class Config:
    # ---------- Flask ----------
    FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
    FLASK_PORT = _int('FLASK_PORT', 5000)
    SECRET_KEY = os.getenv('SECRET_KEY', 'dev-secret-change-me')
    FLASK_ENV = os.getenv('FLASK_ENV', 'development')

    # ---------- MySQL 8.0（权威持久层）----------
    MYSQL_HOST = os.getenv('MYSQL_HOST', '127.0.0.1')
    MYSQL_PORT = _int('MYSQL_PORT', 3306)
    MYSQL_USER = os.getenv('MYSQL_USER', 'root')
    MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', '')
    MYSQL_DB = os.getenv('MYSQL_DB', 'chatroom')
    MYSQL_CHARSET = os.getenv('MYSQL_CHARSET', 'utf8mb4')
    MYSQL_POOL_SIZE = _int('MYSQL_POOL_SIZE', 5)

    # ---------- Redis 5.0（实时缓存与状态层）----------
    REDIS_HOST = os.getenv('REDIS_HOST', '127.0.0.1')
    REDIS_PORT = _int('REDIS_PORT', 6379)
    REDIS_DB = _int('REDIS_DB', 0)
    REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', '') or None
    REDIS_DECODE_RESPONSES = _bool('REDIS_DECODE_RESPONSES', True)

    # ---------- 业务参数 ----------
    HOT_WINDOW_SIZE = _int('HOT_WINDOW_SIZE', 200)        # 热消息窗口上限（F7）
    HOT_DISPLAY_SIZE = _int('HOT_DISPLAY_SIZE', 20)       # 首屏展示条数（F3）
    PAGE_SIZE = _int('PAGE_SIZE', 20)                     # 历史分页每页条数（F6）
    SESSION_TTL = _int('SESSION_TTL', 1800)               # 会话令牌过期：30 分钟（F2）
    LIMIT_TTL = _int('LIMIT_TTL', 120)                    # 刷屏限制窗口：120 秒（F4）
    ONLINE_TIMEOUT = _int('ONLINE_TIMEOUT', 600)          # 在线无活动超时：10 分钟（F5）
    ARCHIVE_INTERVAL = _int('ARCHIVE_INTERVAL', 1)        # 归档扫描间隔：1 秒（N3）
    ARCHIVE_BATCH_SIZE = _int('ARCHIVE_BATCH_SIZE', 500)  # 归档每批最大条数
    PRESENCE_CLEANUP_INTERVAL = _int('PRESENCE_CLEANUP_INTERVAL', 30)  # 在线清理间隔

    # ---------- Redis key 统一前缀（架构文档登记，改动需同步 docs/architecture.md）----------
    KEY_PREFIX = 'chat:'
    KEY_NICK_OCCUPIED = 'chat:nick:occupied'   # Set  昵称占用集合
    KEY_TOKEN = 'chat:token:'                  # String 会话令牌前缀 -> chat:token:<token>
    KEY_MSG_HOT = 'chat:msg:hot'               # List 热消息窗口
    KEY_MSG_PENDING = 'chat:msg:pending'       # List 待归档队列
    KEY_ONLINE = 'chat:online'                 # Set  在线集合
    KEY_ACTIVE = 'chat:active'                 # Hash 昵称 -> 最近活跃时间戳
    KEY_LIMIT = 'chat:limit:'                  # String 刷屏标记前缀 -> chat:limit:<nick>:<hash>

    @classmethod
    def token_key(cls, token):
        return cls.KEY_TOKEN + token

    @classmethod
    def limit_key(cls, nickname, content_hash):
        return f'{cls.KEY_LIMIT}{nickname}:{content_hash}'
