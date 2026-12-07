# -*- coding: utf-8 -*-
"""服务层包：
- 实时服务层：auth_service / message_service / presence_service（不落库、不做历史分页）
- 持久服务层：history_service（账号落库、消息归档、审计、历史分页；不参与毫秒级限流判定）
视图层（app.py）只允许调用本包，禁止直接 import mysql_db / redis_db。
"""
