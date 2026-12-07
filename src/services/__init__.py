# -*- coding: utf-8 -*-
"""
服务层包（services）：视图层与数据层之间的唯一中间层。

分层职责（架构约束 A1）：
- 视图层（app.py）只允许 import 本包下的服务模块，禁止直接 import mysql_db / redis_db；
- 服务层负责把"业务语义"翻译成对 MySQL / Redis 的具体调用，并处理降级与异常。

本包按数据流向分为两类服务：

1. 实时服务层（走 Redis，毫秒级响应，不落库）：
   - auth_service      ：登录 / 登出 / 会话令牌校验（昵称占位 SADD、令牌 SET EX、滑动续期）
   - message_service   ：发消息 / 取热消息 / 历史翻查入口（限流 SET NX EX、热窗口 LPUSH+LTRIM 事务）
   - presence_service  ：在线心跳 / 在线列表 / 超时清理（MULTI 事务维护 Set + Hash）

2. 持久服务层（走 MySQL，权威数据源）：
   - history_service   ：账号落库 / 消息归档 / 审计日志 / 历史分页 / 对账回源
     不参与毫秒级限流判定（限流由 Redis 原子命令完成），仅负责持久化与冷数据查询。
"""
