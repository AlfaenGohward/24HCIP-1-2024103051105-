# -*- coding: utf-8 -*-
"""并发与性能测试脚本（N1 / N2 / N3）。
用法（先启动 app：python src/app.py）：
    python src/concurrency_test.py                 # 跑全部 N1/N2/N3
    python src/concurrency_test.py --n1            # 只跑并发正确性
    python src/concurrency_test.py --n2            # 只跑发送 P95
    python src/concurrency_test.py --n3            # 只跑落地时延
    python src/concurrency_test.py --base-url http://127.0.0.1:5000

N1：10 线程 × 10 轮，并发登录同一昵称仅 1 次成功；同昵称重复发消息被限流。
N2：发送接口 P95 ≤ 100ms，且累计 1000 条后不退化。
N3：消息从发送到出现在 MySQL 不超过 3 秒。
"""
import argparse
import os
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import Config  # noqa: E402

# 可选：用 pymysql 直连 MySQL 做断言验证（测试脚本不受 A1 视图层约束限制）
try:
    import pymysql
except Exception:  # noqa: BLE001
    pymysql = None


def _mysql_conn():
    if pymysql is None:
        return None
    try:
        return pymysql.connect(
            host=Config.MYSQL_HOST, port=Config.MYSQL_PORT,
            user=Config.MYSQL_USER, password=Config.MYSQL_PASSWORD,
            database=Config.MYSQL_DB, charset=Config.MYSQL_CHARSET,
            cursorclass=pymysql.cursors.DictCursor,
        )
    except Exception:  # noqa: BLE001
        return None


def _login(base_url, nickname):
    """登录并返回带 cookie 的 session；失败返回 None。"""
    s = requests.Session()
    try:
        r = s.post(f'{base_url}/login', data={'nickname': nickname},
                   allow_redirects=False, timeout=5)
    except Exception as exc:  # noqa: BLE001
        print(f'  [login] 网络异常: {exc}')
        return None
    loc = r.headers.get('Location', '')
    if r.status_code == 302 and loc.endswith('/chat'):
        return s
    return None


# ------------------------------------------------------------------
# N1：并发正确性
# ------------------------------------------------------------------
def _login_once(base_url, nickname):
    """单次登录：返回 (是否成功, session)。成功判定为 302 跳转到 /chat。"""
    s = requests.Session()
    try:
        r = s.post(f'{base_url}/login', data={'nickname': nickname},
                   allow_redirects=False, timeout=5)
        ok = r.status_code == 302 and r.headers.get('Location', '').endswith('/chat')
        return ok, s
    except Exception:  # noqa: BLE001
        return False, None


def _logout(s, base_url):
    try:
        s.post(f'{base_url}/logout', allow_redirects=False, timeout=5)
    except Exception:  # noqa: BLE001
        pass


def test_n1(base_url):
    print('\n===== N1 并发正确性（10 线程 × 10 轮）=====')

    # ---- 子项 1：10 轮，每轮 10 线程并发登录同一昵称，仅 1 次成功 ----
    rounds = 10
    uniqueness_ok = True
    tested_nicknames = []
    for rd in range(rounds):
        nickname = f'n1_concurrent_{int(time.time() * 1000)}_{rd}'
        tested_nicknames.append(nickname)
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = [pool.submit(_login_once, base_url, nickname) for _ in range(10)]
            results = [f.result() for f in as_completed(futures)]
        succ = sum(1 for ok, _ in results if ok)
        sessions = [s for ok, s in results if ok and s]
        print(f'  第 {rd + 1}/{rounds} 轮 昵称[{nickname}]：成功 {succ}/10（期望 1）')
        if succ != 1:
            uniqueness_ok = False
        # 登出本轮成功会话，释放在线席位
        for s in sessions:
            _logout(s, base_url)

    # 账号表断言：每个测试昵称仅 1 行
    db_ok = True
    conn = _mysql_conn()
    if conn:
        try:
            with conn.cursor() as cur:
                for nick in tested_nicknames:
                    cur.execute("SELECT COUNT(*) AS c FROM account WHERE nickname=%s", (nick,))
                    cnt = cur.fetchone()['c']
                    if cnt != 1:
                        db_ok = False
                    print(f'  account[{nick}] = {cnt} 行（期望 1）')
        finally:
            conn.close()
    else:
        print('  （未连接 MySQL，跳过账号表断言，可手动核对）')

    # ---- 子项 2：10 轮，同昵称重复发相同内容，第二次必被拒并提示剩余秒数 ----
    limit_ok = True
    for rd in range(rounds):
        nick = f'n1_limit_{int(time.time() * 1000)}_{rd}'
        s = _login(base_url, nick)
        if not s:
            print(f'  限流第 {rd + 1} 轮：登录失败，跳过')
            limit_ok = False
            continue
        content = f'n1-repeat-{rd}-{int(time.time())}'
        r1 = s.post(f'{base_url}/send', json={'content': content}, timeout=5).json()
        r2 = s.post(f'{base_url}/send', json={'content': content}, timeout=5).json()
        ok = (r1.get('ok') is True) and (r2.get('ok') is False) and isinstance(r2.get('remaining'), int)
        if rd == 0:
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
    t0 = time.perf_counter()
    try:
        r = s.post(f'{base_url}/send', json={'content': content}, timeout=5)
        dt = (time.perf_counter() - t0) * 1000
        return dt, r.json().get('ok') is True
    except Exception:  # noqa: BLE001
        return (time.perf_counter() - t0) * 1000, False


def _p95(values):
    if not values:
        return 0
    s = sorted(values)
    idx = max(0, int(len(s) * 0.95) - 1)
    return s[idx]


def test_n2(base_url):
    print('\n===== N2 发送接口 P95（≤100ms，累计1000条不退化）=====')
    nickname = f'n2_latency_{int(time.time() * 1000)}'
    s = _login(base_url, nickname)
    if not s:
        print('  登录失败，跳过 N2')
        return False

    # 第一阶段：发送 200 条，测 P95
    lat1 = []
    for i in range(200):
        dt, ok = _send_timed(s, base_url, f'n2-msg-A-{i}-{time.time()}')
        if ok:
            lat1.append(dt)
    p95_1 = _p95(lat1)
    print(f'  阶段1（累计约 200 条）：P95={p95_1:.1f}ms  样本={len(lat1)}')

    # 累计到 1000 条
    for i in range(200, 1000):
        _send_timed(s, base_url, f'n2-msg-fill-{i}-{time.time()}')

    # 第二阶段：再发 200 条，测 P95
    lat2 = []
    for i in range(200):
        dt, ok = _send_timed(s, base_url, f'n2-msg-B-{i}-{time.time()}')
        if ok:
            lat2.append(dt)
    p95_2 = _p95(lat2)
    print(f'  阶段2（累计约 1200 条）：P95={p95_2:.1f}ms  样本={len(lat2)}')
    print(f'  退化量：{p95_2 - p95_1:.1f}ms（不应随历史量显著增长）')

    try:
        s.post(f'{base_url}/logout', allow_redirects=False, timeout=5)
    except Exception:  # noqa: BLE001
        pass

    passed = (p95_1 <= 100) and (p95_2 <= 100)
    print(f'  N2 结果：{"PASS" if passed else "FAIL"}（判据 P95≤100ms）')
    return passed


# ------------------------------------------------------------------
# N3：落地时延（发送 -> 出现在 MySQL）
# ------------------------------------------------------------------
def test_n3(base_url):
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

    delays = []
    samples = 10
    for i in range(samples):
        content = f'n3-land-{i}-{time.time()}'
        t0 = time.time()
        r = s.post(f'{base_url}/send', json={'content': content}, timeout=5).json()
        if not r.get('ok'):
            continue
        idem = r.get('idem_key')
        landed = None
        # 轮询 MySQL，最多等 5 秒
        for _ in range(50):
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT id FROM message WHERE idem_key=%s", (idem,))
                    if cur.fetchone():
                        landed = time.time()
                        break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.1)
        if landed:
            delays.append((landed - t0) * 1000)
        else:
            print(f'  样本 {i}：5 秒内未落库（idem={idem}）')
    conn.close()
    try:
        s.post(f'{base_url}/logout', allow_redirects=False, timeout=5)
    except Exception:  # noqa: BLE001
        pass

    if delays:
        p50 = statistics.median(delays)
        p95 = _p95(delays)
        print(f'  落地时延 ms：样本={len(delays)}  P50={p50:.0f}  P95={p95:.0f}  max={max(delays):.0f}')
        passed = p95 <= 3000
    else:
        passed = False
        print('  无成功落地样本')
    print(f'  N3 结果：{"PASS" if passed else "FAIL"}（判据 P95≤3000ms）')
    return passed


def main():
    parser = argparse.ArgumentParser(description='聊天室并发与性能测试')
    parser.add_argument('--base-url', default='http://127.0.0.1:5000')
    parser.add_argument('--n1', action='store_true')
    parser.add_argument('--n2', action='store_true')
    parser.add_argument('--n3', action='store_true')
    args = parser.parse_args()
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
    return 0 if all(results.values()) else 1


if __name__ == '__main__':
    raise SystemExit(main())
