# 项目一：用 Redis 开发一个聊天室网站

> 数据存储组合：**MySQL 8.0（权威持久层）+ Redis 5.0（实时缓存与状态层）**
> 架构类型：**分层单体 + 旁路缓存（Cache-Aside）+ 热冷分层存储（Hot-Cold Tiering）**
> 场景：50 人以内内部聊天室 —— 输入昵称即进入，显示最近消息与在线人数；同昵称短时间不能重复发相同内容；内存数据量可控，更早消息可翻查；服务/缓存重启后历史不丢。

## 一、项目简介

实时与持久两种需求压在同一条功能路径上，这是引入双库的原因：

- **Redis** 擅长毫秒级读写，但不保证持久与唯一 —— 适合做实时状态与热数据加速。
- **MySQL** 保证持久与唯一，但每次落盘 —— 适合做历史事实与约束裁决。

本项目划清边界：**实时状态进 Redis，持久事实进 MySQL；Redis 是可从 MySQL 重建的加速层，MySQL 是不可替代的权威层。**

## 二、采用的架构

- **分层单体**：视图层（Flask/templates）→ 服务层（实时服务 + 持久服务）→ 存储层（Redis / MySQL）。视图层禁止直接操作数据库（约束 A1）。
- **旁路缓存（Cache-Aside）**：读先查 Redis，未命中回源 MySQL，回填只写最近 200 条。
- **热冷分层存储**：Redis 热区存会话/最近 200 条消息/在线状态/限流；MySQL 冷区存历史消息/账号/审计。
- **写后异步落库**：发送只写 Redis，归档线程批量幂等写入 MySQL。

完整架构图、六条数据流向、表与 key 清单、故障降级恢复方案见 [docs/architecture.md](docs/architecture.md)。

### 目录结构

```
.
├── README.md
├── .gitignore
├── .env.example
├── requirements.txt
├── sql/
│   └── init_schema.sql        # 建库建表 + 约束，MySQL8.0 可直接执行
├── docs/
│   └── architecture.md         # 架构图 / 6条数据流向 / 表与key清单 / 故障降级恢复
└── src/
    ├── app.py                  # 视图层：路由 + Cookie（零存储调用）
    ├── config.py               # 集中配置
    ├── mysql_db.py             # MySQL 连接池（权威层唯一入口）
    ├── redis_db.py             # Redis 连接池（加速层唯一入口）
    ├── archive_task.py         # 归档后台线程：写后异步落库 + 幂等补写
    ├── restore_script.py       # Redis 清空后重建脚本 + 对账（差异=0）
    ├── concurrency_test.py     # N1 并发 / N2 P95 / N3 落地时延 测试
    ├── services/
    │   ├── auth_service.py     # 实时：昵称占位(SADD)、令牌签发校验
    │   ├── message_service.py  # 实时：限流(SET NX)、热窗口读写、回源
    │   ├── presence_service.py # 实时：在线集合、活跃哈希、超时清理
    │   └── history_service.py  # 持久：账号落库、归档、审计、历史分页
    └── templates/
        ├── login.html
        └── chat.html
```

## 三、运行步骤

### 1. 环境准备
- Python 3.8+、MySQL 8.0、Redis 5.0+ 已安装并启动。
- Trae 内置终端执行（PowerShell）：

```powershell
# 进入项目根目录
cd "项目根目录"

# 创建并激活虚拟环境
python -m venv .venv
.\.venv\Scripts\Activate.ps1      # PowerShell
# 若提示执行策略受限，可改用： .\.venv\Scripts\activate.bat

# 安装依赖
pip install -r requirements.txt
```

### 2. 配置
复制 `.env.example` 为 `.env`，按本地实际填写 MySQL / Redis 连接信息（`.env` 不会被提交）：

```powershell
Copy-Item .env.example .env
# 用编辑器打开 .env，填写 MYSQL_PASSWORD 等
```

### 3. 初始化数据库
在 MySQL 8.0 中执行建表脚本（命令行或 Workbench 均可）：

```sql
source /你的路径/sql/init_schema.sql;
```

### 4. 启动服务
```powershell
python src/app.py
```
浏览器打开 `http://127.0.0.1:5000`，输入昵称即可进入聊天室。

### 5. 运行测试（先保持 app 运行，另开一个终端）
```powershell
python src/concurrency_test.py            # 跑 N1/N2/N3 全部
python src/concurrency_test.py --n1       # 只测并发正确性
```

### 6. 故障恢复验证
```powershell
# 先在 redis-cli 执行 FLUSHALL 清空 Redis，再运行：
python src/restore_script.py
# 预期输出：昵称差异=0、消息幂等键差异=0
```

## 四、Trae 使用说明

1. **环境搭建**：在 Trae 中打开项目根目录，用内置终端创建虚拟环境、安装依赖（命令见上）。
2. **编码**：所有源文件在 Trae 编辑器内编写；可借助 AI 对话与 CUE 补全，但生成代码须能由本人解释（答辩随机抽查）。
3. **运行与调试**：在 Trae 内置终端启动 `python src/app.py`、运行 `concurrency_test.py`，报错交给 AI 分析的过程需**截图留痕**。
4. **版本管理**：用 Trae 左侧「源代码管理（Source Control）」面板完成暂存、提交、推送；提交信息带 `feat:` / `fix:` / `docs:` / `refactor:` 前缀，不少于 6 次有意义提交。
5. **GitHub 交付**：仓库命名 `班级-学号-姓名-chatroom`，默认公开；HTTPS 推送使用**个人访问令牌（PAT）**，令牌不得写入仓库。

## 五、验收对照表

### 功能需求 F1–F7

| 编号 | 需求 | 验收判据 | 实现位置 |
|---|---|---|---|
| F1 | 昵称登录 1~32 位，重复拒绝 | 并发 10 次登录同一昵称仅 1 次成功，账号表仅 1 行 | `auth_service.login`：`SADD chat:online` 原子占位 + MySQL `uk_nickname` |
| F2 | 会话保持 30 分钟无操作重登 | 删除令牌后访问聊天室跳回登录页 | `auth_service.verify`：`GET` + `EXPIRE` 滑动续期；中间件未登录重定向 |
| F3 | 进入聊天室显示最近 20 条 | 造 30 条后检查首屏 | `message_service.get_hot`：`LRANGE hot 0 19` |
| F4 | 单条 ≤500 字；同昵称 120s 内重复内容被拒并提示剩余秒数 | 重复发两次，第二次被拒且秒数正确 | `message_service.send`：`SET ... NX EX 120` + `TTL` |
| F5 | 在线人数与昵称列表，登出消失，10 分钟无活动离线 | 双窗口验证进出与超时清理 | `presence_service`：`online` Set + `active` Hash + 清理线程 |
| F6 | 历史翻页每页 20 条，可向前翻，到最早一页有提示 | 连翻 3 页不重不漏 | `history_service.get_history_page`：MySQL 游标分页 `id < before_id` |
| F7 | 热窗口 ≤200 条，更早只能查 MySQL | 发 300 条后窗口 ≤200 且历史可查 | `LTRIM hot 0 199` 硬控长 |

### 非功能需求 N1–N4

| 编号 | 需求 | 验收判据 | 实现位置 |
|---|---|---|---|
| N1 | 并发下昵称唯一、限流准确 | 10 线程 × 10 轮脚本 | `concurrency_test.py --n1`（SADD / SET NX 原子性保证） |
| N2 | 发送 P95 ≤100ms，不随历史量增长 | 累计 1000 条后复测对比 | 发送只写 Redis（O(1) LPUSH）；`concurrency_test.py --n2` |
| N3 | 消息发送到出现在 MySQL ≤3s | 对账查询记录时延 | 归档线程 1s 周期；`concurrency_test.py --n3` |
| N4 | 清空 Redis 后脚本重建，数据一致 | 重建脚本加对账输出，差异为 0 | `restore_script.py` |

### 架构约束 A1–A4

| 编号 | 约束 | 落实 |
|---|---|---|
| A1 | 视图层不得出现任何存储客户端调用 | `app.py` 只 import `services.*`，不 import `mysql_db`/`redis_db`（grep 可验证） |
| A2 | 判断+写入必须单条命令，不得先读后写 | 昵称占位 `SADD`、限流 `SET NX EX`、批量写用 `MULTI` 事务 |
| A3 | Redis 不得作为唯一数据源 | 账号/消息/审计权威在 MySQL；nick 集合与 hot 窗口可从 MySQL 重建 |
| A4 | 报告给出"为什么不能只用 Redis" | 见下文第六节 |

## 六、为什么不能只用 Redis？（A4 对比结论）

| 维度 | 只用 Redis | MySQL + Redis（本项目） |
|---|---|---|
| **唯一性约束** | Redis 的 Set/SADD 能做"占位去重"，但**无法在崩溃恢复后保证不重号**：一旦内存丢失，集合为空，并发注册会重复。且 Redis 无事务级唯一约束，跨命令竞态需自行加锁。 | MySQL 的 `UNIQUE KEY` 是**唯一性的最终裁决**，落盘即永久不重复；Redis 只做毫秒级加速占位，丢了可从 MySQL 重建（A3）。 |
| **历史翻查** | Redis 内存成本高，不可能把全部历史常驻内存；若用 List 存全部消息，`LRANGE` 会随数据量线性变慢，且淘汰策略（maxmemory-policy）可能把旧消息淘汰掉，导致历史丢失。 | 热窗口只留最近 200 条在 Redis（毫秒读取），更早消息走 MySQL 磁盘游标分页（走索引，翻页不重不漏，F6/F7）。 |
| **内存成本** | 50 人聊天室若累计 10 万条消息全放 Redis，每条 ~200 字节即 ~20MB 且只增不减；规模放大后内存不可控，且 Redis 重启若未开 AOF 会全丢。 | 内存只承载"热"数据（≤200 条消息 + 在线状态），有界可控；冷数据落 MySQL 磁盘，成本低且持久。 |
| **持久化** | Redis 持久化（RDB/AOF）是"尽力而为"，宕机仍可能丢失最后一个写入窗口，且不保证强一致。 | MySQL InnoDB 事务 + 唯一索引保证落库即持久、不重复；Redis 仅作加速层，丢了可重建。 |

**结论**：Redis 解决"快"，MySQL 解决"准"和"持久"。两者边界是：**实时状态与热数据在 Redis（可丢、可重建），持久事实与唯一约束在 MySQL（不可丢、不可替代）**。这正是项目一要回答的"Redis 丢了怎么办"——丢了就从 MySQL 重建，且重建后差异为 0（N4）。

## 七、关键命令速查

```powershell
# 启动
python src/app.py

# 测试
python src/concurrency_test.py --n1
python src/concurrency_test.py --n2
python src/concurrency_test.py --n3

# Redis 故障恢复（先 FLUSHALL）
python src/restore_script.py

# 手动触发一次归档（调试用）
python src/archive_task.py
```
