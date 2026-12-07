# -*- coding: utf-8 -*-
"""
视图层（Flask）：页面渲染、Cookie 下发与读取、表单校验提示。

所属分层：视图层（A1 约束最外层）。
对应架构：4.1 节"视图层职责（页面渲染、Cookie 下发与读取、表单校验提示）"。

硬性约束 A1：本文件禁止直接 import mysql_db / redis_db，所有数据读写经由 services 包，
保证视图层不感知底层存储，便于后续替换存储引擎而不改视图代码。

会话安全：Cookie 只存令牌（token），不存昵称；昵称由服务端令牌映射裁决，
避免客户端篡改身份。令牌设 HttpOnly 防 XSS 窃取。
"""
import os
import sys

# 保证以 `python src/app.py` 或 `python app.py` 运行时都能 import 到同目录模块
# （把当前文件所在目录加入 sys.path 首位，优先加载本地 config / services）
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from flask import (Flask, g, jsonify, redirect, render_template, request,
                   url_for)

from services import auth_service, message_service, presence_service
from services.auth_service import COOKIE_NAME

app = Flask(__name__, template_folder='templates')  # 创建 Flask 应用实例；__name__ 让框架定位资源根，template_folder 指定模板查找目录为 src/templates
# Flask session 签名密钥（本项目未用 session，主要供框架内部使用；取自 Config 统一配置源）
app.config['SECRET_KEY'] = __import__('config').Config.SECRET_KEY

# 需要登录才能访问的路由前缀 / 路径集合：未登录访问这些路由会被中间件拦截
_AUTH_REQUIRED = {'/chat', '/send', '/messages/hot', '/messages/history',
                  '/online', '/logout', '/heartbeat'}


def _current_ip():
    """取客户端来源 IP，用于审计日志（login / logout 记录来源）。"""
    return request.remote_addr or 'unknown'


def _mysql_alive():
    """轻量探活 MySQL，用于页面降级提示（MySQL 不可用时返回 False）。

    通过执行一次 count_messages() 判断 MySQL 是否可达：
    - 成功 -> True，页面正常渲染，无降级横幅；
    - 抛异常 -> False，chat.html 顶部显示"MySQL 暂不可用"横幅，
      但实时聊天（靠 Redis）不受影响（架构 5.4 故障分支）。
    """
    try:
        from services import history_service
        history_service.count_messages()  # 一次轻量查询即可探活
        return True
    except Exception:  # noqa: BLE001 —— 任何异常都视为 MySQL 不可用
        return False


@app.before_request
def _auth_middleware():
    """会话校验中间件：校验令牌 + 滑动续期 + 刷新活跃时间（F2 会话管理）。

    每个请求进入路由前执行：
    1. 从 Cookie 取令牌，调用 auth_service.verify 校验并滑动续期；
    2. 校验通过则把昵称挂到 g.nickname，并刷新活跃时间（presence_service.touch），
       避免正常操作的用户被超时清理线程误判离线；
    3. 未登录且访问需认证路由：
       - 异步 JSON 接口（/messages/*、/online、/heartbeat）返回 401 JSON；
       - 页面路由跳转到登录页（F2：删令牌后访问聊天室跳回登录页）。

    g 是 Flask 的请求上下文对象，生命周期仅限本次请求，用于在中间件与路由间传递昵称。
    """
    g.nickname = None  # 先置空，未登录时路由可据此判断
    token = request.cookies.get(COOKIE_NAME)  # 从本次请求 Cookie 中读取会话令牌 chat_token；未携带则为 None，视为未登录
    nickname = auth_service.verify(token) if token else None  # verify 内部做滑动续期
    if nickname:
        g.nickname = nickname  # 令牌有效：把昵称挂到请求上下文，供路由使用
        presence_service.touch(nickname)  # 刷新活跃时间，避免被 10 分钟超时清理
        return None  # 放行到实际路由
    # 未登录：访问需认证路由则拦截
    if request.path in _AUTH_REQUIRED:
        if request.path.startswith('/messages') or request.path in ('/online', '/heartbeat'):
            # 前端 JS 轮询接口：返回 401，由前端处理跳转
            return jsonify({'ok': False, 'error': '未登录或会话已过期'}), 401
        # 页面请求：直接 302 跳登录页
        return redirect(url_for('login'))
    return None  # 公开路由（/、/login）放行


# ------------------------------------------------------------------
# 页面路由
# ------------------------------------------------------------------
@app.route('/')
def index():
    """根路径：已登录跳聊天室，未登录跳登录页。"""
    if g.nickname:
        return redirect(url_for('chat'))
    return redirect(url_for('login'))


@app.route('/login', methods=['GET'])
def login():
    """GET /login：渲染登录页；已登录则直接进聊天室。"""
    if g.nickname:
        return redirect(url_for('chat'))
    # error 来自 do_login 重定向携带的查询参数，用于在页面顶部显示登录失败原因
    return render_template('login.html', error=request.args.get('error'))


@app.route('/login', methods=['POST'])
def do_login():
    """POST /login：处理登录表单提交。

    流程：取表单昵称 -> 调 auth_service.login（原子占位+签发令牌+落库）
    -> 成功则种 Cookie 跳聊天室；失败则带错误信息跳回登录页。
    """
    nickname = request.form.get('nickname', '')  # 从登录表单取 nickname 字段；缺失时用空串兜底，交由 service 层做 1~32 位长度校验
    result = auth_service.login(nickname, _current_ip())  # 原子占位+签发令牌+账号落库（MySQL 失败则降级）
    if not result['ok']:
        # 登录失败（昵称超长 / 已在线 / Redis 故障）：带错误信息回登录页
        return redirect(url_for('login', error=result['error']))
    resp = redirect(url_for('chat'))
    # Cookie 只存令牌，不存昵称（昵称由服务端令牌映射裁决，防篡改）
    # HttpOnly：禁止 JS 读取，防 XSS 窃取令牌；samesite='Lax'：防 CSRF
    resp.set_cookie(COOKIE_NAME, result['token'], max_age=__import__('config').Config.SESSION_TTL,
                    httponly=True, samesite='Lax')
    return resp


@app.route('/chat')
def chat():
    """聊天室页面（F3 首屏）：渲染最近 20 条热消息 + 在线列表 + MySQL 健康状态。"""
    messages = message_service.get_hot()  # 最近 20 条热消息（F3），空则自动回源
    online = presence_service.get_online()  # 当前在线昵称列表
    mysql_ok = _mysql_alive()  # MySQL 探活，用于降级横幅显示
    return render_template(
        'chat.html',
        nickname=g.nickname,
        messages=messages,
        online=online,
        mysql_ok=mysql_ok,  # False 时 chat.html 顶部显示降级提示横幅
    )


@app.route('/logout', methods=['POST'])
def do_logout():
    """登出：清理服务端会话（令牌+在线状态+审计）+ 删除客户端 Cookie，跳登录页。"""
    auth_service.logout(request.cookies.get(COOKIE_NAME), g.nickname, _current_ip())  # 清服务端令牌+在线状态+写审计
    resp = redirect(url_for('login'))  # 构造 302 跳转到登录页的响应对象，登出后回到登录入口
    resp.delete_cookie(COOKIE_NAME)  # 在响应头下发过期 Cookie 指令，清除浏览器端会话令牌使其立即失效，防止令牌被复用
    return resp


# ------------------------------------------------------------------
# JSON 接口（供页面 JS 轮询 / 提交，均需先经过 _auth_middleware 校验）
# ------------------------------------------------------------------
@app.route('/messages/hot')
def api_hot():
    """GET /messages/hot：轮询最近热消息（前端每 3 秒拉取，F3 实时刷新）。"""
    return jsonify({'ok': True, 'messages': message_service.get_hot()})  # 返回最近 20 条热消息（空则自动回源）


@app.route('/messages/history')
def api_history():
    """GET /messages/history?before_id=<id>：游标分页翻查历史（F6，走 MySQL 冷区）。"""
    before_id = request.args.get('before_id', type=int)  # 游标锚点，None 取最新页
    messages, has_earlier = message_service.get_history(before_id)
    return jsonify({'ok': True, 'messages': messages, 'has_earlier': has_earlier})


@app.route('/online')
def api_online():
    """GET /online：轮询在线用户列表（前端每 5 秒拉取，F5）。"""
    online = presence_service.get_online()  # 取在线昵称列表（已排序，保证显示顺序稳定）
    return jsonify({'ok': True, 'online': online, 'count': len(online)})  # 返回排序后的在线昵称列表与在线总人数，供前端右侧侧栏渲染


@app.route('/heartbeat')
def api_heartbeat():
    """GET /heartbeat：心跳（前端每 30 秒调用，维持在线状态不被超时清理，F5）。"""
    presence_service.heartbeat(g.nickname)  # SADD 在线集合+HSET 活跃时间（MULTI 原子），防止被超时清理
    return jsonify({'ok': True})


@app.route('/send', methods=['POST'])
def api_send():
    """POST /send：发送消息（F4 限流在 message_service 内用 Redis 原子命令判定）。

    兼容两种提交方式：JSON body（前端 fetch）或 form 表单。
    """
    # 优先取 JSON body，非 JSON 请求则取 form 字段
    content = (request.get_json(silent=True) or {}).get('content') \
        if request.is_json else request.form.get('content')
    result = message_service.send(g.nickname, content)  # 限流+写热窗口+入队，立即返回
    return jsonify(result)


# ------------------------------------------------------------------
# 启动后台线程 + 入口
# ------------------------------------------------------------------
def _start_background():
    """启动两个后台守护线程 + 启动暖机（由 __main__ 入口调用一次）。

    1. archive_task.start_archiver()：写后异步归档线程，1 秒周期消费 pending 落 MySQL（N3）；
    2. presence_service.start_cleanup()：在线超时清理线程，30 秒周期扫描清理过期用户（F5）；
    3. message_service.get_hot()：启动暖机，若热窗口为空则立即回源 MySQL 回填最近 200 条，
       避免首个用户请求时才触发回源导致首屏延迟。
    """
    import archive_task
    archive_task.start_archiver()      # 写后异步归档线程
    presence_service.start_cleanup()   # 在线超时清理线程
    # 启动时暖机：若热窗口为空则回源 MySQL 回填最近 200 条
    message_service.get_hot()


if __name__ == '__main__':
    _start_background()
    from config import Config
    # threaded=True：多线程处理并发请求（N1 并发测试要求 10 并发不串号）
    # debug=False：关闭调试模式（debug 会启用重载器，干扰后台线程与生产运行）
    app.run(host=Config.FLASK_HOST, port=Config.FLASK_PORT, debug=False, threaded=True)
