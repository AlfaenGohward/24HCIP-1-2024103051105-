-- ============================================================
-- 项目一：用 Redis 开发一个聊天室网站 —— MySQL 8.0 初始化脚本
-- 可直接在 MySQL 8.0 命令行 / Workbench 中执行：
--   source /path/to/init_schema.sql;
-- 字符集统一 utf8mb4（支持中文与 emoji），引擎 InnoDB（支持事务与行锁）。
--
-- 架构定位（A3 约束）：
--   MySQL 是权威持久层；Redis 只是可重建的加速层。
--   两库用昵称做逻辑关联，不建外键、不做跨库 JOIN（NoSQL+MySQL 混合架构）。
--   所有唯一性约束（昵称唯一、幂等键唯一）必须落在 MySQL，由数据库裁决。
-- ============================================================

-- 创建数据库 chatroom（若不存在），统一 utf8mb4 字符集
CREATE DATABASE IF NOT EXISTS chatroom
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE chatroom;

-- ------------------------------------------------------------
-- 账号表：昵称唯一性的最终裁决（A3：唯一性约束必须落在 MySQL）
-- 对应需求：F1（昵称 1~32 位）、F2（登录状态记录）。
-- 并发登录同一昵称时，Redis SADD 先占位放行 1 个，MySQL 唯一约束 uk_nickname 兜底，
-- 保证 account 表每个昵称仅 1 行（ON DUPLICATE KEY UPDATE 刷新登录时间而非新增）。
-- ------------------------------------------------------------
DROP TABLE IF EXISTS account;
CREATE TABLE account (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键，兼作账号序号',
    nickname      VARCHAR(32)     NOT NULL                COMMENT '昵称，1~32 位字符',
    created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    last_login_at DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最近登录时间',
    status        TINYINT         NOT NULL DEFAULT 1      COMMENT '状态：1=正常，0=禁用',
    PRIMARY KEY (id),
    UNIQUE KEY uk_nickname (nickname)                       -- 昵称唯一约束（F1 并发登录仅 1 行）
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='账号表';

-- ------------------------------------------------------------
-- 消息表：幂等键唯一 + 时间索引 + 昵称加序号复合索引
-- 对应需求：F4（单条 ≤500 字）、F6（历史翻查）、F7（热窗口 200 条）、5.3-4（归档幂等）。
-- 这是冷区：所有历史消息权威存储在此；Redis 热窗口只缓存最近 200 条，可重建。
-- idem_key 是消息在 Redis 与 MySQL 之间的关联纽带：发送时生成，归档时写入，
-- 唯一索引 uk_idem 保证归档线程重复写入（补写通道）不会产生重复数据。
-- ------------------------------------------------------------
DROP TABLE IF EXISTS message;
CREATE TABLE message (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键，兼作消息序号（用于游标分页）',
    idem_key   VARCHAR(64)     NOT NULL                COMMENT '幂等键：与 Redis 消息体共用同一值',
    nickname   VARCHAR(32)     NOT NULL                COMMENT '发送者昵称（冗余存储，读历史不关联账号表）',
    content    VARCHAR(500)    NOT NULL                COMMENT '消息内容，单条不超过 500 字（F4）',
    created_at DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '发送时间，毫秒精度',
    PRIMARY KEY (id),
    UNIQUE KEY uk_idem (idem_key),                      -- 幂等键唯一约束：重复归档被丢弃（5.3-4）
    KEY idx_created_at (created_at),                    -- 时间索引：按时间范围查询
    KEY idx_nick_seq (nickname, id)                     -- 昵称加序号复合索引（5.2 要求）
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消息表（冷区）';

-- ------------------------------------------------------------
-- 审计表：登录 / 登出流水，昵称加时间复合索引
-- 对应需求：可追溯性（登录登出审计）。
-- 旁路功能：MySQL 不可用时审计可丢，不影响主流程（降级放行）。
-- idx_nick_time 复合索引支持"按昵称查最近登录记录"这类查询。
-- ------------------------------------------------------------
DROP TABLE IF EXISTS audit_log;
CREATE TABLE audit_log (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '主键',
    nickname   VARCHAR(32)     NOT NULL                COMMENT '操作昵称',
    action     VARCHAR(16)     NOT NULL                COMMENT '动作：login / logout',
    source_ip  VARCHAR(64)     NOT NULL                COMMENT '来源 IP',
    created_at DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '发生时间，毫秒精度',
    PRIMARY KEY (id),
    KEY idx_nick_time (nickname, created_at)           -- 昵称加时间复合索引（5.2 要求）
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='审计表';
