# 架构与数据架构说明 —— 项目一：用 Redis 开发一个聊天室网站

## 1. 架构总览

架构类型：**分层单体（Layered Monolith）+ 旁路缓存（Cache-Aside）+ 热冷分层存储（Hot-Cold Tiering）**。

- **MySQL 8.0**：权威持久层（冷区），保存历史消息、账号、审计日志，承担唯一性约束的最终裁决。
- **Redis 5.0**：实时缓存与状态层（热区），保存当前会话、最近 200 条消息、在线状态、限流标记，是**可从 MySQL 重建的加速层**，不作唯一数据源。
- **Flask**：视图层，只做页面渲染、Cookie 下发/读取、表单校验，**禁止直接连接任何存储**，全部经由服务层。

### 1.1 分层与职责

| 层 / 组件 | 必须承担的职责 | 禁止事项 |
|---|---|---|
| 视图层（app.py / templates） | 页面渲染、Cookie 下发与读取、表单校验提示 | 不得直接连接 Redis 或 MySQL |
| 实时服务层（auth / message / presence） | 昵称占位、令牌签发与校验、热消息窗口读写、刷屏判定、在线集合与心跳 | 不落库，不做历史分页 |
| 持久服务层（history） | 账号落库、消息归档、登录审计、历史分页查询 | 不参与毫秒级限流判定 |
| 归档机制（archive_task） | 把 Redis 中新增消息批量、幂等地写入 MySQL | 不修改热窗口内容 |
| Redis 热区 | 当前会话、最近 200 条消息、在线状态、限流标记 | 不作唯一数据源 |
| MySQL 冷区 | 历史消息、账号、审计日志 | 不承担实时判定 |

### 1.2 架构图

```
                        ┌──────────────────────────────────────┐
                        │            浏览器（templates）         │
                        │  login.html / chat.html（轮询 + 提交） │
                        └───────────────┬──────────────────────┘
                                        │ HTTP / Cookie
                                        ▼
        ┌──────────────────────────────────────────────────────────┐
        │  视图层 app.py（Flask）                                    │
        │  路由 + before_request 会话中间件 + 降级提示                │
        │  【约束 A1：本层零存储客户端调用，只 import services】      │
        └───────────────┬───────────────────────────┬──────────────┘
                        │                           │
            ┌───────────▼───────────┐   ┌───────────▼────────────┐
            │   实时服务层（Redis）   │   │   持久服务层（MySQL）    │
            │ auth_service           │   │ history_service         │
            │ message_service        │   │  - upsert_account       │
            │ presence_service       │   │  - archive_messages     │
            │ （不落库、不做历史分页） │   │  - write_audit          │
            └───────────┬───────────┘   │  - get_history_page      │
                        │               └───────────┬────────────┘
                        │  旁路读（未命中回源）        │  归档线程批量写
                        ▼                           ▼
            ┌───────────────────┐       ┌─────────────────────────┐
            │  Redis 5.0（热区） │       │   MySQL 8.0（冷区/权威） │
            │  • nick 占用集合    │◄──────│  account（账号）         │
            │  • token 会话      │ 重建  │  message（历史消息）      │
            │  • msg:hot 热窗口  │◄──────│  audit_log（审计）       │
            │  • msg:pending 队列│       └─────────────────────────┘
            │  • online 在线集合 │               ▲
            │  • active 活跃哈希 │               │
            │  • limit 刷屏标记  │               │
            └─────────┬─────────┘               │
                      │ 写后异步归档              │
                      ▼                          │
            ┌─────────────────────┐              │
            │ archive_task 后台线程│──────────────┘
            │ 消费 pending → INSERT IGNORE（幂等）│
            │ 周期性补写热窗口（防归档中断）       │
            └─────────────────────┘
```

## 2. 六条数据流向（每条含：触发动作 / 组件流转 / 读写存储 / 失败分支）

### 路径 1：登录

- **触发动作**：用户在 login.html 输入昵称（1~32 位）提交 `POST /login`。
- **组件流转**：app.py → `auth_service.login(nick, ip)`。
- **读写存储**：
  1. `SADD chat:online <nick>`（单原子命令）：返回 1 = 占位成功，返回 0 = 该昵称已在线 → 直接拒绝（判断+写入合一，A2）。
  2. 生成 token（uuid4），`MULTI` 原子：`SET chat:token:<token> <nick> EX 1800` + `SADD chat:nick:occupied <nick>` + `HSET chat:active <nick> <now>`。
  3. 持久层：`INSERT INTO account ... ON DUPLICATE KEY UPDATE last_login_at`（昵称唯一约束由 MySQL 裁决）+ 写 `audit_log`（action=login）。
  4. Cookie 只下发 token（不存昵称）。
- **失败分支**：
  - 昵称已在线（SADD=0）→ 拒绝并提示，不写任何库。
  - Redis 后续步骤异常 → 回滚 `SREM chat:online`，返回登录失败。
  - MySQL 不可用 → 捕获 `MySQLUnavailable`，**降级放行**：在线席位与令牌已生效，聊天可用；页面提示"历史暂不可查"；恢复后账号由补写/重建补齐。

### 路径 2：发送消息

- **触发动作**：chat.html 回车/点击发送，`POST /send {content}`。
- **组件流转**：app.py（会话中间件已校验 token 并刷新活跃）→ `message_service.send(nick, content)`。
- **读写存储**：
  1. 校验内容非空且 ≤500 字。
  2. 限流：`SET chat:limit:<nick>:<md5(content)> <ts> NX EX 120`（单原子命令：判定+写入+过期合一）。返回 `None` = 120 秒内重复 → 读 `TTL` 算剩余秒数，拒绝并提示。
  3. 通过限流：生成全局唯一 `idem_key = md5(nick|content|ts_ms|uuid)`；构造消息体。
  4. `MULTI` 原子：`LPUSH chat:msg:hot` + `LTRIM chat:msg:hot 0 199`（控长 200，F7）+ `RPUSH chat:msg:pending`（入归档队列）。
  5. 立即返回成功（写后异步落库，不等 MySQL）。
- **失败分支**：
  - 重复内容 → 拒绝，返回 `remaining` 秒数（F4）。
  - Redis 不可写 → 返回 503，消息不入队。
  - pending 消费失败（MySQL 挂）→ 消息保留在 pending，下一轮重试（归档中断补写）。

### 路径 3：读热消息

- **触发动作**：进入聊天室首屏 / 每 3 秒轮询 `GET /messages/hot`。
- **组件流转**：app.py → `message_service.get_hot()`。
- **读写存储**：
  1. `LRANGE chat:msg:hot 0 19` 取最近 20 条（F3）。
  2. 若为空 → 旁路回源：`history_service.get_recent_for_backfill(200)` 查 MySQL 最近 200 条 → `DELETE hot` 后按升序 `LPUSH` 回填（只灌最近 200 条，绝不灌全量历史，5.3-1）→ 再 `LRANGE 0 19`。
- **失败分支**：回源时 MySQL 不可用 → 捕获异常，保持空窗口，页面提示降级（消息列表为空 + 顶部横幅）。

### 路径 4：读历史消息

- **触发动作**：点击"向前翻页"，`GET /messages/history?before_id=<当前最早消息id>`。
- **组件流转**：app.py → `message_service.get_history(before_id)` → `history_service.get_history_page`。
- **读写存储**：直接走 MySQL 冷区，游标分页：
  - `before_id` 为空 → `SELECT ... ORDER BY id DESC LIMIT 21`（取 21 条探测是否有更早页）。
  - 非空 → `WHERE id < before_id ORDER BY id DESC LIMIT 21`。
  - 返回 20 条 + `has_earlier` 标记；返回 <20 或无更早页 → 前端显示"已是最早一页"（F6）。
- **为什么不能走缓存**：缓存只保留最近 200 条，历史可能远超 200 条；且旁路缓存回填规则禁止把全量历史灌回内存。消息表冗余存昵称，读历史不关联账号表、不跨库 JOIN（5.3-3）。
- **失败分支**：MySQL 不可用 → 返回空列表，前端提示"历史消息加载失败"。

### 路径 5：在线用户与登出

- **触发动作**：每次已认证请求（中间件 `touch`）/ 每 30 秒心跳 `GET /heartbeat` / 点击退出 `POST /logout`；后台清理线程每 30 秒扫描。
- **组件流转**：`presence_service`。
- **读写存储**：
  - 活跃刷新：`HSET chat:active <nick> <now>`；心跳额外 `SADD chat:online`（幂等）。
  - 在线列表：`SMEMBERS chat:online`，前端展示人数与昵称。
  - 超时清理（每 30s）：`HGETALL chat:active`，对 `now - ts > 600`（10 分钟，F5）的成员，`MULTI` 执行 `SREM online` + `HDEL active`。
  - 登出：`DEL chat:token:<token>` + `SREM online` + `HDEL active` + 写 `audit_log`（action=logout）+ 清 Cookie。
- **失败分支**：清理时成员已被移除 → 幂等跳过；Redis 抖动 → 清理线程捕获异常不中断。

### 路径 6：故障分支

- **触发动作**：人为停掉 MySQL / 清空 Redis（`FLUSHALL`）。
- **停 MySQL**：
  - 现象：登录/发消息**降级放行**（Redis 实时链路正常），页面顶部出现降级横幅；历史翻页返回空并提示；归档线程 catch 异常，pending 保留重试。
  - 恢复：MySQL 恢复后，归档线程自动追平 pending；启动暖机回源；运行 `restore_script.py` 对账确认差异为 0。
- **清空 Redis**：
  - 现象：所有用户会话失效（需重新登录，属可丢弃易失状态）；在线列表清空；热窗口为空 → 首次读触发回源 MySQL 回填最近 200 条。
  - 恢复：运行 `python src/restore_script.py` → 从 account 重建 `chat:nick:occupied`、从 message 最近 200 条重建 `chat:msg:hot`，并对账输出（昵称差异=0、消息幂等键差异=0，N4）。
  - 不重建项：`chat:online` / `chat:active` / `chat:token:*` / `chat:limit:*` 为易失状态，用户重新登录即恢复，不需要也无法从 MySQL 重建。

## 3. MySQL 表清单

库：`chatroom`，字符集 `utf8mb4`，引擎 `InnoDB`。建表脚本见 [sql/init_schema.sql](../sql/init_schema.sql)。

| 表 | 必须字段 | 必须建立的约束 | 说明 |
|---|---|---|---|
| `account` | id, nickname, created_at, last_login_at, status | `UNIQUE KEY uk_nickname (nickname)` | 昵称唯一性的最终裁决（A3）；`ON DUPLICATE KEY UPDATE` 实现幂等落库 |
| `message` | id, idem_key, nickname, content, created_at | `UNIQUE KEY uk_idem (idem_key)`、`KEY idx_created_at (created_at)`、`KEY idx_nick_seq (nickname, id)` | 冷区历史消息；idem_key 唯一索引保证归档幂等；id 兼作游标分页序号 |
| `audit_log` | id, nickname, action, source_ip, created_at | `KEY idx_nick_time (nickname, created_at)` | 登录/登出审计流水 |

> 关联方式：两库用昵称做逻辑关联，**不建外键、不做跨库 JOIN**；message 表冗余存 nickname，读历史不关联 account（5.3-3）。

## 4. Redis key 清单（统一前缀 `chat:`）

| key | 类型 | 用途 | 过期策略 | 能否重建 | 重建来源 |
|---|---|---|---|---|---|
| `chat:nick:occupied` | Set | 昵称原子去重（SADD 判断+写入） | 不过期 | 能 | account 全量 |
| `chat:token:<token>` | String | 会话令牌 → 昵称 | EX 1800（滑动续期） | 不能（需重新登录） | — |
| `chat:msg:hot` | List | 最近消息顺序读写，index0=最新 | LTRIM 控长 ≤200，不设过期 | 能 | message 最近 200 条 |
| `chat:msg:pending` | List | 待归档队列 | 消费即删，不设过期 | 能（补写时从 hot 重入队） | hot 全量 |
| `chat:online` | Set | 在线人数与成员判断 | 定时清理超时成员 | 不能（易失状态） | — |
| `chat:active` | Hash | 昵称 → 最近活跃时间戳 | 定时清理超时成员 | 不能（易失状态） | — |
| `chat:limit:<nick>:<md5>` | String | 刷屏重复内容判定 | SET NX EX 120 | 不需要 | — |

**原子命令对照（A2 / 硬约束）**：
- 昵称在线占位：`SADD chat:online <nick>`（返回 1/0 即判定结果）。
- 限流：`SET chat:limit:... <ts> NX EX 120`（判定+写入+过期合一）。
- 热窗口写入：`MULTI` → `LPUSH` + `LTRIM` + `RPUSH` → `EXEC`。
- 在线+活跃：`MULTI` → `SADD` + `HSET` → `EXEC`。

## 5. 一致性策略与丢失窗口量化

### 5.1 缓存与关联（5.3）

1. **读用旁路缓存（Cache-Aside）**：先读 Redis，未命中或为空才回源 MySQL；回填**只写最近 200 条**，不灌全量历史。
2. **写用写后异步落库（Write-Behind）**：请求只写 Redis（hot + pending），归档线程批量落 MySQL。
   - **收益**：发送接口不等待磁盘 fsync，P95 稳定 ≤100ms，且不随历史量增长（N2）。
   - **允许丢失窗口**：消息从 `RPUSH pending` 到归档 `INSERT` 完成之间 ≈ 归档周期（1s）+ 批处理时间。若进程在此窗口被杀且 Redis 未持久化，最多丢失最近 ~1s 内未归档的消息；归档线程重启后从 pending / 扫描 hot 补写，MySQL 唯一约束兜底幂等，最终总条数一致。
3. **关联**：昵称做逻辑关联，不建外键、不跨库 JOIN；message 冗余 nickname。
4. **幂等**：idem_key 在 Redis 消息体与 MySQL 唯一索引共用同一值，归档用 `INSERT IGNORE`，重复归档被丢弃。

### 5.2 旁路缓存 / 写后异步各自读到旧数据的条件与量化结论

- **旁路缓存（读）**：本项目热消息为**追加写**（LPUSH，不更新、不删除单条），读未命中回源不会读到旧值；唯一空窗是 hot 被清空瞬间到回源完成前（毫秒级），页面表现为短暂空列表，回源后即正确。**结论：不存在读到旧数据的问题**，只有短暂空窗。
- **写后异步（写）**：消息写入 Redis 成功即返回成功，但此刻 MySQL 尚未落库。若在归档完成前读 MySQL 历史（路径 4），会**暂时读不到这条最新消息**，延迟 ≤ 归档周期 + 批处理 ≈ 1~3 秒（N3 实测 P95 ≤3s）。**结论：历史查询存在 ≤3 秒的可见性延迟**，热消息列表（读 Redis）则实时可见。

### 5.3 一致性与恢复验收（5.4）

| 场景 | 处理 | 验收判据 |
|---|---|---|
| Redis 被清空 | `restore_script.py` 重建昵称集合 + 最近 200 条消息 | 重建后与 MySQL 比对差异为 0 |
| 归档中断 | pending 保留重试 + 周期性补写热窗口 | 重启后总条数与发送数一致 |
| 发送后进程被杀 | 丢失窗口量化（见 5.1） | 报告给出丢失条数与时间窗（≤最近 1s 未归档） |
| MySQL 不可用 | 降级放行 + 页面横幅提示 | 现场演示降级提示，恢复自动补写 |

## 6. 故障降级与恢复方案（汇总）

| 故障 | 现象 | 降级策略 | 恢复操作 | 验证 |
|---|---|---|---|---|
| MySQL 宕机 | 登录/发消息仍可用；历史翻页空；归档暂停 | Redis 实时链路不阻塞；pending 保留 | 启动 MySQL → 归档线程自动追平 → `restore_script.py` 对账 | 差异=0 |
| Redis 被清空 | 会话失效需重登；热窗口空；在线列表空 | 首次读触发回源 MySQL 回填 hot | 运行 `python src/restore_script.py` 重建 nick 集合 + hot | 对账差异=0 |
| 归档线程中断 | pending 积压，MySQL 延迟增长 | 发消息不受影响（仍写 Redis） | 重启 app（归档线程随 app 启动） | pending 清零，总条数一致 |
| 进程被杀（发送后） | 最近 ≤1s 未归档消息可能丢（若 Redis 也未持久化） | — | 重启后 pending/hot 补写；无法恢复的仅限进程+Redis 同时丢失的极短窗口 | 报告量化 |
| 单个消息毒数据 | pending 阻塞 | 解析失败的条目随成功批一并 LTRIM 移除 | 自动 | 队列不阻塞 |
