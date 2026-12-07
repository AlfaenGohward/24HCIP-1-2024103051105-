# -*- coding: utf-8 -*-
"""视图层（Flask）：页面渲染、Cookie 下发与读取、表单校验提示。
硬性约束 A1：本文件禁止直接 import mysql_db / redis_db，所有读写经由 services 包。
"""
import os
import sys

# 保证以 `python src/app.py` 或 `python app.py` 运行时都能 import 到同目录模块
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from flask import (Flask, g, jsonify, redirect, render_template, request,
                   url_for)

from services import auth_service, message_service, presence_service
from services.auth_service import COOKIE_NAME

app = Flask(__name__, template_folder='templates')
app.config['SECRET_KEY'] = __import__('config').Config.SECRET_KEY

# 需要登录才能访问的路由前缀
_AUTH_REQUIRED = {'/chat', '/send', '/messages/hot', '/messages/history',
                  '/online', '/logout', '/heartbeat'}


def _current_ip():
    return request.remote_addr or 'unknown'


def _mysql_alive():
    """轻量探活 MySQL，用于页面降级提示（MySQL 不可用时返回 False）。"""
    try:
        from services import history_service
        history_service.count_messages()
        return True
    except Exception:  # noqa: BLE001
        return False


@app.before_request
def _auth_middleware():
    """会话校验中间件：校验令牌 + 滑动续期 + 刷新活跃时间。"""
    g.nickname = None
    token = request.cookies.get(COOKIE_NAME)
    nickname = auth_service.verify(token) if token else None
    if nickname:
        g.nickname = nickname
        presence_service.touch(nickname)  # 刷新活跃，避免被超时清理
        return None
    # 未登录且访问需认证路由 -> 跳登录页（F2：删令牌后访问聊天室跳回登录页）
    if request.path in _AUTH_REQUIRED:
        if request.path.startswith('/messages') or request.path in ('/online', '/heartbeat'):
            return jsonify({'ok': False, 'error': '未登录或会话已过期'}), 401
        return redirect(url_for('login'))
    return None


# ------------------------------------------------------------------
# 页面路由
# ------------------------------------------------------------------
@app.route('/')
def index():
    if g.nickname:
        return redirect(url_for('chat'))
    return redirect(url_for('login'))


@app.route('/login', methods=['GET'])
def login():
    if g.nickname:
        return redirect(url_for('chat'))
    return render_template('login.html', error=request.args.get('error'))


@app.route('/login', methods=['POST'])
def do_login():
    nickname = request.form.get('nickname', '')
    result = auth_service.login(nickname, _current_ip())
    if not result['ok']:
        return redirect(url_for('login', error=result['error']))
    resp = redirect(url_for('chat'))
    # Cookie 只存令牌，不存昵称（昵称由服务端令牌映射裁决）
    resp.set_cookie(COOKIE_NAME, result['token'], max_age=__import__('config').Config.SESSION_TTL,
                    httponly=True, samesite='Lax')
    return resp


@app.route('/chat')
def chat():
    messages = message_service.get_hot()  # 最近 20 条（F3）
    online = presence_service.get_online()
    mysql_ok = _mysql_alive()
    return render_template(
        'chat.html',
        nickname=g.nickname,
        messages=messages,
        online=online,
        mysql_ok=mysql_ok,
    )


@app.route('/logout', methods=['POST'])
def do_logout():
    auth_service.logout(request.cookies.get(COOKIE_NAME), g.nickname, _current_ip())
    resp = redirect(url_for('login'))
    resp.delete_cookie(COOKIE_NAME)
    return resp


# ------------------------------------------------------------------
# JSON 接口（供页面 JS 轮询 / 提交）
# ------------------------------------------------------------------
@app.route('/messages/hot')
def api_hot():
    return jsonify({'ok': True, 'messages': message_service.get_hot()})


@app.route('/messages/history')
def api_history():
    before_id = request.args.get('before_id', type=int)
    messages, has_earlier = message_service.get_history(before_id)
    return jsonify({'ok': True, 'messages': messages, 'has_earlier': has_earlier})


@app.route('/online')
def api_online():
    online = presence_service.get_online()
    return jsonify({'ok': True, 'online': online, 'count': len(online)})


@app.route('/heartbeat')
def api_heartbeat():
    presence_service.heartbeat(g.nickname)
    return jsonify({'ok': True})


@app.route('/send', methods=['POST'])
def api_send():
    content = (request.get_json(silent=True) or {}).get('content') \
        if request.is_json else request.form.get('content')
    result = message_service.send(g.nickname, content)
    return jsonify(result)


# ------------------------------------------------------------------
# 启动后台线程 + 入口
# ------------------------------------------------------------------
def _start_background():
    import archive_task
    archive_task.start_archiver()      # 写后异步归档线程
    presence_service.start_cleanup()   # 在线超时清理线程
    # 启动时暖机：若热窗口为空则回源 MySQL 回填最近 200 条
    message_service.get_hot()


if __name__ == '__main__':
    _start_background()
    from config import Config
    app.run(host=Config.FLASK_HOST, port=Config.FLASK_PORT, debug=False, threaded=True)
