# -*- coding: utf-8 -*-
"""
集中配置模块（唯一配置源）。

设计要点：
1. 所有运行参数统一从环境变量读取，.env 文件提供本地开发默认值（见 .env.example）；
2. python-dotenv 的 load_dotenv() 只在进程启动时执行一次，因此修改 .env 后必须重启服务才能生效；
3. 视图层 / 服务层 / 连接层全部通过本模块的 Config 类取配置，禁止在业务代码里硬编码参数；
4. Redis key 命名在此集中登记，改动需同步 docs/architecture.md，保证架构文档与代码一致。
"""
import os

from dotenv import load_dotenv

# 从当前工作目录（cwd）加载 .env；若不存在则回退到系统环境变量 / Config 默认值
# 注意：不带 dotenv_path 参数时默认查找 cwd 下的 .env，因此启动服务时 cwd 应为项目根目录
load_dotenv()


def _int(key, default):
    """安全读取整型环境变量。

    当环境变量未设置、为空或无法解析为整数时，回退到 default，避免启动时因配置缺失直接崩溃。

    :param key: 环境变量名
    :param default: 解析失败时的默认值
    :return: 解析成功的整数，或 default
    """
    try:
        return int(os.getenv(key, default))  # 读取环境变量并尝试转为整数
    except (TypeError, ValueError):
        return default  # 未设置或无法解析时回退默认值，避免启动崩溃


def _bool(key, default=False):
    """安全读取布尔型环境变量。

    支持的真值写法（不区分大小写、忽略首尾空白）：1 / true / yes / on；
    未设置时返回 default，其余任意值视为 False。

    :param key: 环境变量名
    :param default: 变量未设置时的默认值
    :return: 布尔值
    """
    val = os.getenv(key)  # 读取环境变量原始字符串（不预先套默认值），None 表示该变量未设置
    if val is None:
        return default  # 变量未设置：返回调用方指定默认值，避免把"未配置"误判为 False 造成语义混淆
    return val.strip().lower() in ('1', 'true', 'yes', 'on')  # 匹配真值集合返回 True，其余任意写法一律视为 False


class Config:
    """全局配置容器。所有字段在类加载时一次性从环境变量读入，进程生命周期内不变。"""

    # ---------- Flask 应用 ----------
    FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')  # 监听地址：0.0.0.0 允许外部访问
    FLASK_PORT = _int('FLASK_PORT', 5000)            # 监听端口
    SECRET_KEY = os.getenv('SECRET_KEY', 'dev-secret-change-me')  # Flask 会话签名密钥，生产环境务必替换
    FLASK_ENV = os.getenv('FLASK_ENV', 'development')  # 运行环境标记

    # ---------- MySQL 8.0（权威持久层）----------
    # MySQL 是消息 / 账号 / 审计的唯一权威数据源；Redis 只是可重建的加速层
    MYSQL_HOST = os.getenv('MYSQL_HOST', '127.0.0.1')      # 数据库主机
    MYSQL_PORT = _int('MYSQL_PORT', 3306)                  # 数据库端口
    MYSQL_USER = os.getenv('MYSQL_USER', 'root')           # 数据库用户名
    MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', '')       # 数据库密码（从 .env 读取，禁止硬编码）
    MYSQL_DB = os.getenv('MYSQL_DB', 'chatroom')           # 数据库名
    MYSQL_CHARSET = os.getenv('MYSQL_CHARSET', 'utf8mb4')  # 字符集：utf8mb4 支持完整 Unicode（含 emoji）
    MYSQL_POOL_SIZE = _int('MYSQL_POOL_SIZE', 5)           # 连接池最大连接数

    # ---------- Redis 5.0（实时缓存与状态层）----------
    # Redis 承担：在线状态、会话令牌、热消息窗口、待归档队列、刷屏限流；全部可由 MySQL 重建
    REDIS_HOST = os.getenv('REDIS_HOST', '127.0.0.1')          # Redis 主机
    REDIS_PORT = _int('REDIS_PORT', 6379)                      # Redis 端口
    REDIS_DB = _int('REDIS_DB', 0)                             # Redis 逻辑库编号
    REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', '') or None   # Redis 密码：空串视为无密码（None）
    REDIS_DECODE_RESPONSES = _bool('REDIS_DECODE_RESPONSES', True)  # 自动把返回值从 bytes 解码为 str

    # ---------- 业务参数（对应实训指导书 F1-F7 / N1-N4 需求）----------
    HOT_WINDOW_SIZE = _int('HOT_WINDOW_SIZE', 200)        # F7 热消息窗口最大条数（List 截断上限）
    HOT_DISPLAY_SIZE = _int('HOT_DISPLAY_SIZE', 20)       # F3 首屏展示最近消息条数
    PAGE_SIZE = _int('PAGE_SIZE', 20)                     # F6 历史消息分页每页条数
    SESSION_TTL = _int('SESSION_TTL', 1800)               # F2 会话令牌过期秒数：30 分钟无操作需重登
    LIMIT_TTL = _int('LIMIT_TTL', 120)                    # F4 刷屏限流窗口：同一昵称 120 秒内重复内容被拒
    ONLINE_TIMEOUT = _int('ONLINE_TIMEOUT', 600)          # F5 在线用户无活动视为离线的秒数：10 分钟
    ARCHIVE_INTERVAL = _int('ARCHIVE_INTERVAL', 1)        # N3 归档线程扫描间隔秒数（保证落地时延 <= 3 秒）
    ARCHIVE_BATCH_SIZE = _int('ARCHIVE_BATCH_SIZE', 500)  # 归档每批最大条数（批量 INSERT 提升吞吐）
    PRESENCE_CLEANUP_INTERVAL = _int('PRESENCE_CLEANUP_INTERVAL', 30)  # 在线超时清理线程扫描间隔秒数

    # ---------- Redis key 统一前缀（架构文档登记，改动需同步 docs/architecture.md）----------
    KEY_PREFIX = 'chat:'                  # 所有 key 的公共前缀，用于与同实例其他业务隔离
    KEY_NICK_OCCUPIED = 'chat:nick:occupied'   # Set：已占用昵称集合（登录占位用，SADD 原子判断+写入）
    KEY_TOKEN = 'chat:token:'                  # String：会话令牌前缀 -> chat:token:<token>，值为昵称
    KEY_MSG_HOT = 'chat:msg:hot'               # List：热消息窗口（LPUSH 队首插入，LTRIM 截断）
    KEY_MSG_PENDING = 'chat:msg:pending'       # List：待归档队列（RPUSH 入队，归档线程批量消费）
    KEY_ONLINE = 'chat:online'                 # Set：当前在线昵称集合
    KEY_ACTIVE = 'chat:active'                 # Hash：昵称 -> 最近活跃时间戳（毫秒），用于超时清理
    KEY_LIMIT = 'chat:limit:'                  # String：刷屏限流标记前缀 -> chat:limit:<nick>:<hash>

    @classmethod
    def token_key(cls, token):
        """拼接会话令牌的完整 Redis key。

        :param token: 登录成功后下发的随机令牌
        :return: chat:token:<token>
        """
        return cls.KEY_TOKEN + token

    @classmethod
    def limit_key(cls, nickname, content_hash):
        """拼接刷屏限流标记的完整 Redis key。

        :param nickname: 发送者昵称
        :param content_hash: 消息内容的哈希（相同内容 120 秒内重复发送被拒）
        :return: chat:limit:<nickname>:<content_hash>
        """
        return f'{cls.KEY_LIMIT}{nickname}:{content_hash}'
