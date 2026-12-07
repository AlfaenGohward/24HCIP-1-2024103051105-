# -*- coding: utf-8 -*-
"""
并发与性能测试脚本（验收 N1 / N2 / N3 非功能需求）。

用法（先启动 app：python src/app.py）：
    python src/concurrency_test.py                 # 跑全部 N1/N2/N3
    python src/concurrency_test.py --n1            # 只跑并发正确性
    python src/concurrency_test.py --n2            # 只跑发送 P95
    python src/concurrency_test.py --n3            # 只跑落地时延
    python src/concurrency_test.py --base-url http://127.0.0.1:5000

测试项：
- N1：10 线程 × 10 轮，并发登录同一昵称仅 1 次成功（A2 原子占位）；同昵称重复发相同消息被限流（A2 SET NX EX）。
- N2：发送接口 P95 ≤ 100ms，且累计 1000 条后不退化（热冷分层，发送只走 Redis 不查历史）。
- N3：消息从发送到出现在 MySQL 不超过 3 秒（写后异步落库，1 秒归档周期）。

说明：本脚本是测试工具，不受 A1 视图层约束限制，可直接用 pymysql 连 MySQL 做断言验证。
"""
import argparse
import os
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

# 把当前目录加入 sys.path，便于 import 同目录的 config
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import Config  # noqa: E402 —— sys.path 已在上方调整，忽略导入位置警告

# 可选：用 pymysql 直连 MySQL 做断言验证（测试脚本不受 A1 视图层约束限制）
# 若环境未装 pymysql 则降级为不做 DB 断言，仅靠 HTTP 响应判定
try:
    import pymysql
except Exception:  # noqa: BLE001
    pymysql = None


def _mysql_conn():
    """建立一个 pymysql 直连（测试断言用）；连接失败返回 None。

    复用 Config 中的 MySQL 配置，与应用层连接池独立，避免干扰线上连接池。
    :return: pymysql 连接对象或 None
    """
    if pymysql is None:
        return None  # 环境未安装 pymysql：返回 None 让调用方降级，仅靠 HTTP 响应判定，不做 DB 断言
    try:
        return pymysql.connect(
            host=Config.MYSQL_HOST, port=Config.MYSQL_PORT,
            user=Config.MYSQL_USER, password=Config.MYSQL_PASSWORD,
            database=Config.MYSQL_DB, charset=Config.MYSQL_CHARSET,
            cursorclass=pymysql.cursors.DictCursor,  # 查询结果以 dict 返回，便于按列名取值
        )
    except Exception:  # noqa: BLE001 —— 连接失败返回 None，测试降级不做 DB 断言
        return None


def _login(base_url, nickname):
    """登录并返回带 cookie 的 session；失败返回 None。

    成功判定：POST /login 返回 302 且 Location 以 /chat 结尾（登录成功种 Cookie 后跳转）。
    requests.Session 会自动携带 Set-Cookie 下发的令牌，后续请求保持登录态。
    """
    s = requests.Session()  # 创建会话，自动携带 Set-Cookie 下发的令牌
    try:
        r = s.post(f'{base_url}/login', data={'nickname': nickname},
                   allow_redirects=False, timeout=5)  # 不跟随重定向，自行判断 302
    except Exception as exc:  # noqa: BLE001 —— 网络异常打印后返回 None
        print(f'  [login] 网络异常: {exc}')
        return None
    loc = r.headers.get('Location', '')  # 取重定向目标，登录成功应为 /chat
    if r.status_code == 302 and loc.endswith('/chat'):
        return s  # 登录成功，返回带 cookie 的 session
    return None


# ------------------------------------------------------------------
# N1：并发正确性
# ------------------------------------------------------------------
def _login_once(base_url, nickname):
    """单次登录：返回 (是否成功, session)。成功判定为 302 跳转到 /chat。

    供 ThreadPoolExecutor 并发调用，验证 SADD 原子占位在高并发下仅放行 1 个。
    """
    s = requests.Session()  # 每个线程独立会话，避免 cookie 串号
    try:
        r = s.post(f'{base_url}/login', data={'nickname': nickname},
                   allow_redirects=False, timeout=5)
        ok = r.status_code == 302 and r.headers.get('Location', '').endswith('/chat')  # 302 跳 /chat 即成功
        return ok, s
    except Exception:  # noqa: BLE001 —— 异常视为登录失败
        return False, None


def _logout(s, base_url):
    """登出指定 session（释放在线席位，供下一轮测试复用）。"""
    try:
        s.post(f'{base_url}/logout', allow_redirects=False, timeout=5)
    except Exception:  # noqa: BLE001
        pass


def test_n1(base_url):
    """N1 并发正确性测试：原子占位 + 限流判定。

    子项 1：10 轮，每轮 10 线程并发登录同一昵称，验证仅 1 次成功（A2 SADD 原子性）；
            并断言 account 表每个测试昵称仅 1 行（A3 MySQL 唯一约束兜底）。
    子项 2：10 轮，同昵称重复发相同内容，验证第二次必被拒并提示剩余秒数（A2 SET NX EX 限流）。
    """
    print('\n===== N1 并发正确性（10 线程 × 10 轮）=====')

    # ---- 子项 1：10 轮，每轮 10 线程并发登录同一昵称，仅 1 次成功 ----
    rounds = 10
    uniqueness_ok = True  # 原子占位是否全部通过的总标记
    tested_nicknames = []  # 记录测试昵称，供后续查 account 表断言唯一性
    for rd in range(rounds):
        # 每轮用唯一昵称（带时间戳+轮次），避免跨轮干扰
        nickname = f'n1_concurrent_{int(time.time() * 1000)}_{rd}'
        tested_nicknames.append(nickname)
        # 10 个线程并发登录同一昵称，模拟并发抢占
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = [pool.submit(_login_once, base_url, nickname) for _ in range(10)]
            results = [f.result() for f in as_completed(futures)]
        succ = sum(1 for ok, _ in results if ok)  # 统计本 10 个并发线程中登录成功的次数，期望恰好为 1（A2 原子占位）
        sessions = [s for ok, s in results if ok and s]  # 收集成功登录的会话，用于本轮结束后登出释放昵称席位
        print(f'  第 {rd + 1}/{rounds} 轮 昵称[{nickname}]：成功 {succ}/10（期望 1）')
        if succ != 1:
            uniqueness_ok = False  # 成功次数不等于 1：说明 SADD 原子占位失效（并发下出现重复登录或全部失败）
        # 登出本轮成功会话，释放在线席位（否则下一轮同昵称无法登录）
        for s in sessions:
            _logout(s, base_url)

    # 账号表断言：每个测试昵称仅 1 行（验证 ON DUPLICATE KEY UPDATE 不产生重复行）
    db_ok = True  # MySQL 唯一性断言标记：任一昵称在 account 表行数 != 1 即置 False（A3 唯一约束兜底验证）
    conn = _mysql_conn()  # 建立测试用直连，与应用层连接池相互独立，避免测试连接干扰线上连接池状态
    if conn:
        try:
            with conn.cursor() as cur:
                for nick in tested_nicknames:
                    cur.execute("SELECT COUNT(*) AS c FROM account WHERE nickname=%s", (nick,))
                    cnt = cur.fetchone()['c']  # 该昵称在 account 表的实际行数，期望为 1（ON DUPLICATE KEY 不新增行）
                    if cnt != 1:
                        db_ok = False
                    print(f'  account[{nick}] = {cnt} 行（期望 1）')
        finally:
            conn.close()
    else:
        print('  （未连接 MySQL，跳过账号表断言，可手动核对）')

    # ---- 子项 2：10 轮，同昵称重复发相同内容，第二次必被拒并提示剩余秒数 ----
    limit_ok = True  # 限流判定总标记：只要任意一轮第二次发送未被拒（或缺 remaining 字段），即置 False 标记 N1 失败
    for rd in range(rounds):
        nick = f'n1_limit_{int(time.time() * 1000)}_{rd}'
        s = _login(base_url, nick)
        if not s:
            print(f'  限流第 {rd + 1} 轮：登录失败，跳过')
            limit_ok = False
            continue
        content = f'n1-repeat-{rd}-{int(time.time())}'  # 每轮内容唯一，避免跨轮限流干扰
        # 连续发两次相同内容：第一次应成功，第二次应被限流拒绝并返回 remaining
        r1 = s.post(f'{base_url}/send', json={'content': content}, timeout=5).json()
        r2 = s.post(f'{base_url}/send', json={'content': content}, timeout=5).json()
        # 判定：第一次成功 + 第二次被拒 + 第二次返回剩余秒数（int）
        ok = (r1.get('ok') is True) and (r2.get('ok') is False) and isinstance(r2.get('remaining'), int)
        if rd == 0:  # 只打印第 1 轮样例，避免日志过多
            print(f'  样例：第一次 ok={r1.get("ok")}；第二次 ok={r2.get("ok")} '
                  f'剩余={r2.get("remaining")}s（期望第二次被拒且提示秒数）')
        if not ok:
            limit_ok = False
        _logout(s, base_url)
    print(f'  限流 10 轮全部通过：{limit_ok}')

    passed = uniqueness_ok and db_ok and limit_ok
    print(f'  N1 结果：{"PASS" if passed else "FAIL"}')
    return passed


# ------------------------------------------------------------------
# N2：发送接口 P95
# ------------------------------------------------------------------
def _send_timed(s, base_url, content):
    """发送一条消息并计时，返回 (耗时毫秒, 是否成功)。

    用 time.perf_counter() 高精度计时（比 time.time() 更适合测短耗时）。
    """
    t0 = time.perf_counter()
    try:
        r = s.post(f'{base_url}/send', json={'content': content}, timeout=5)
        dt = (time.perf_counter() - t0) * 1000
        return dt, r.json().get('ok') is True
    except Exception:  # noqa: BLE001
        return (time.perf_counter() - t0) * 1000, False


def _p95(values):
    """计算 P95 分位数（第 95 百分位）：95% 的请求耗时低于该值。

    :param values: 耗时列表（毫秒）
    :return: P95 值；空列表返回 0
    """
    if not values:
        return 0
    s = sorted(values)
    idx = max(0, int(len(s) * 0.95) - 1)  # 取第 95 百分位位置的索引（向下取整），-1 是让结果落在"95% 请求不超过"的阈值上
    return s[idx]


def test_n2(base_url):
    """N2 发送接口 P95 测试：≤100ms，且累计 1000 条后不退化。

    分两阶段测 P95：
    - 阶段 1：累计约 200 条时测 P95；
    - 阶段 2：填充到累计约 1200 条后再测 P95，对比退化量。
    判据：两阶段 P95 均 ≤ 100ms（发送只走 Redis，不应随历史量增长而退化）。
    """
    print('\n===== N2 发送接口 P95（≤100ms，累计1000条不退化）=====')
    nickname = f'n2_latency_{int(time.time() * 1000)}'
    s = _login(base_url, nickname)
    if not s:
        print('  登录失败，跳过 N2')
        return False

    # 第一阶段：发送 200 条，测 P95
    lat1 = []  # 阶段 1 耗时样本集合（毫秒）：累计约 200 条历史时的发送延迟分布
    for i in range(200):
        dt, ok = _send_timed(s, base_url, f'n2-msg-A-{i}-{time.time()}')
        if ok:
            lat1.append(dt)
    p95_1 = _p95(lat1)  # 计算阶段 1 的 P95（95% 请求耗时低于该值），用于与阶段 2 对比退化量
    print(f'  阶段1（累计约 200 条）：P95={p95_1:.1f}ms  样本={len(lat1)}')

    # 累计到 1000 条：填充 800 条（不测耗时，仅制造历史量）
    for i in range(200, 1000):
        _send_timed(s, base_url, f'n2-msg-fill-{i}-{time.time()}')

    # 第二阶段：再发 200 条，测 P95（验证不随历史量退化）
    lat2 = []  # 阶段 2 耗时样本集合（毫秒）：累计约 1200 条历史时的发送延迟分布
    for i in range(200):
        dt, ok = _send_timed(s, base_url, f'n2-msg-B-{i}-{time.time()}')
        if ok:
            lat2.append(dt)
    p95_2 = _p95(lat2)  # 计算阶段 2 的 P95，与阶段 1 对比：发送只走 Redis，不应随历史量增长而退化
    print(f'  阶段2（累计约 1200 条）：P95={p95_2:.1f}ms  样本={len(lat2)}')
    print(f'  退化量：{p95_2 - p95_1:.1f}ms（不应随历史量显著增长）')

    try:
        s.post(f'{base_url}/logout', allow_redirects=False, timeout=5)
    except Exception:  # noqa: BLE001
        pass

    passed = (p95_1 <= 100) and (p95_2 <= 100)  # N2 判据：两阶段 P95 均须 ≤ 100ms，否则判定退化 / 超标
    print(f'  N2 结果：{"PASS" if passed else "FAIL"}（判据 P95≤100ms）')
    return passed


# ------------------------------------------------------------------
# N3：落地时延（发送 -> 出现在 MySQL）
# ------------------------------------------------------------------
def test_n3(base_url):
    """N3 落地时延测试：消息从发送到出现在 MySQL 不超过 3 秒。

    流程：登录 -> 发送消息拿到 idem_key -> 轮询 MySQL 查该 idem_key 是否已落库
    -> 记录从发送到落库的耗时 -> 计算 P50/P95/max。
    判据：P95 ≤ 3000ms（归档线程 1 秒周期，正常应在 1~2 秒内落地）。
    """
    print('\n===== N3 落地时延（发送到出现在 MySQL ≤ 3s）=====')
    nickname = f'n3_land_{int(time.time() * 1000)}'
    s = _login(base_url, nickname)
    if not s:
        print('  登录失败，跳过 N3')
        return False
    conn = _mysql_conn()
    if not conn:
        print('  未连接 MySQL，无法断言落地时延，跳过')
        return False

    delays = []  # 落地时延样本集合（毫秒）：每条消息从发送到出现在 MySQL 的耗时
    samples = 10  # 采样条数：测 10 条消息的落地时延，足以统计 P50 / P95 / max
    for i in range(samples):
        content = f'n3-land-{i}-{time.time()}'
        t0 = time.time()  # 发送前打点
        r = s.post(f'{base_url}/send', json={'content': content}, timeout=5).json()
        if not r.get('ok'):
            continue  # 发送失败（如限流）跳过该样本
        idem = r.get('idem_key')  # 用幂等键精确匹配 MySQL 中的同一条消息
        landed = None  # 落地时间标记，None 表示尚未落库
        # 轮询 MySQL，最多等 5 秒（每 0.1 秒查一次，共 50 次）
        for _ in range(50):
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT id FROM message WHERE idem_key=%s", (idem,))
                    if cur.fetchone():
                        landed = time.time()  # 已落库，记录落地时间
                        break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.1)
        if landed:
            delays.append((landed - t0) * 1000)  # 落地耗时 = 落库时刻 - 发送时刻，转毫秒存入样本集合
        else:
            print(f'  样本 {i}：5 秒内未落库（idem={idem}）')
    conn.close()
    try:
        s.post(f'{base_url}/logout', allow_redirects=False, timeout=5)
    except Exception:  # noqa: BLE001
        pass

    if delays:
        p50 = statistics.median(delays)  # P50 中位数：一半消息的落地时延低于该值，反映典型落地速度
        p95 = _p95(delays)               # P95：95% 的消息落地时延低于该值，是 N3 验收的关键判据
        print(f'  落地时延 ms：样本={len(delays)}  P50={p50:.0f}  P95={p95:.0f}  max={max(delays):.0f}')
        passed = p95 <= 3000  # N3 判据：P95 ≤ 3000ms
    else:
        passed = False
        print('  无成功落地样本')
    print(f'  N3 结果：{"PASS" if passed else "FAIL"}（判据 P95≤3000ms）')
    return passed


def main():
    """解析命令行参数，按需运行 N1/N2/N3，输出汇总结果。"""
    parser = argparse.ArgumentParser(description='聊天室并发与性能测试')
    parser.add_argument('--base-url', default='http://127.0.0.1:5000')  # 被测聊天室服务的根地址，默认本机 5000 端口
    parser.add_argument('--n1', action='store_true')  # 开关：仅运行 N1 并发正确性测试（原子占位 + 限流）
    parser.add_argument('--n2', action='store_true')  # 开关：仅运行 N2 发送接口 P95 性能测试
    parser.add_argument('--n3', action='store_true')  # 开关：仅运行 N3 消息落地时延测试
    args = parser.parse_args()
    # 未指定 --n1/--n2/--n3 任何单项时，默认三项全部运行；指定了则只跑指定项
    run_all = not (args.n1 or args.n2 or args.n3)

    results = {}
    if run_all or args.n1:
        results['N1'] = test_n1(args.base_url)
    if run_all or args.n2:
        results['N2'] = test_n2(args.base_url)
    if run_all or args.n3:
        results['N3'] = test_n3(args.base_url)

    print('\n===== 汇总 =====')
    for k, v in results.items():
        print(f'  {k}: {"PASS" if v else "FAIL"}')
    # 全部通过返回 0，任一失败返回 1（便于 CI / 脚本判断）
    return 0 if all(results.values()) else 1


if __name__ == '__main__':
    raise SystemExit(main())
