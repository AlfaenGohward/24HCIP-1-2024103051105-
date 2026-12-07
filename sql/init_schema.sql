-- ============================================================
-- 项目一：用 Redis 开发一个聊天室网站 —— MySQL 8.0 初始化脚本
-- 可直接在 MySQL 8.0 命令行 / Workbench 中执行：
--   source /path/to/init_schema.sql;
-- 字符集统一 utf8mb4，引擎 InnoDB。
-- 说明：MySQL 是权威持久层；Redis 只是可重建的加速层。
--      两库用昵称做逻辑关联，不建外键、不做跨库 JOIN。
-- ============================================================

CREATE DATABASE IF NOT EXISTS chatroom
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE chatroom;

-- ------------------------------------------------------------
-- 账号表：昵称唯一性的最终裁决（A3：唯一性约束必须落在 MySQL）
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
