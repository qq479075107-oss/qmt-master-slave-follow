#coding:utf-8
"""
================================================================================
        子母账号跟单系统 · 信号中转服务器 (Relay Server)  v3.2
================================================================================
运行位置 : 云电脑 Windows (公网 IP)，监听端口 6688
作用     : 母账号 POST 推送成交信号 -> 中转缓存 -> 子账号 GET 增量拉取

v3.3 新增(就是你要的“双击弹出控制菜单”)：
  · 现在默认【后台运行】——关掉 CMD 窗口，中转服务照常在后台跑、不断连。
  · 再次运行本程序(双击/命令行)会弹出【控制菜单】：
        [1] 启动/停止后台服务
        [2] 查看实时日志(相当于把 cmd 重新接上，Ctrl+C 返回菜单)
        [3] 重启服务
        [4] 开机自启 开/关(并显示当前状态)
        [5] 重新做一次连接诊断
        [0] 退出(服务保持后台运行)
  · 首次运行会自动:环境自检 -> 注册开机自启 -> 后台启动 -> 进入菜单。

v3.2: 端口换 6688(6666被浏览器拦 ERR_UNSAFE_PORT);首次运行打印连接诊断。
v3.1: 前台横幅+浏览器状态页;显式环境/依赖自检;防火墙服务未开自动判断。

【最重要】脚本只能开本机 Windows 防火墙；外网要连上，必须去云服务器
          【安全组/防火墙】放行 入站 TCP 6688 —— 这一步脚本代替不了。

用法：
    python 信号中转服务器.txt              # 默认:首次后台启动并弹出【控制菜单】;再次运行=直接进菜单
    python 信号中转服务器.txt --foreground  # 前台运行(调试用,看实时日志,Ctrl+C停)
    python 信号中转服务器.txt --serve       # 仅启动服务(开机自启任务/后台进程用这个)
    python 信号中转服务器.txt --status      # 命令行查看状态
    python 信号中转服务器.txt --uninstall   # 卸载自启任务与防火墙规则
================================================================================
"""

import sys
import os
import json
import time
import threading
import subprocess
import socket
from collections import deque
from datetime import datetime

# ============================== 配置区 ==============================
PUBLIC_IP          = "YOUR_RELAY_PUBLIC_IP"   # ★你服务器的公网IP(仅用于打印访问地址;改成你自己的)
LISTEN_HOST        = "0.0.0.0"          # 监听所有网卡(外网可访问)
LISTEN_PORT        = 6688               # ★端口(与母/子一致)。注意:别用6666/6667/6668/6669,
                                        #   这些是浏览器(Chrome/Firefox)硬性拦截的端口,会报 ERR_UNSAFE_PORT!
MAX_SIGNALS_PER_TAG = 2000              # 每个 tag 内存中最多保留多少条信号
SIGNAL_TTL_SEC      = 600               # 信号最长保留 10 分钟(超时自动清理,省内存)
STATE_DIR           = os.path.join(os.environ.get("ProgramData", os.path.expanduser("~")),
                                   "SVW_Relay")          # 持久化目录
SEQ_FILE            = os.path.join(STATE_DIR, "seq.txt")  # 持久化单调游标
TASK_NAME           = "SVW_Relay_Server"                 # 计划任务名
FIREWALL_RULE       = "SVW_Relay_%d" % LISTEN_PORT      # 防火墙规则名(随端口)

# 浏览器(Chrome/Firefox)硬性拦截的端口黑名单(连这些端口会报 ERR_UNSAFE_PORT)
BROWSER_UNSAFE_PORTS = {1,7,9,11,13,15,17,19,20,21,22,23,25,37,42,43,53,69,77,79,87,95,
    101,102,103,104,109,110,111,113,115,117,119,123,135,137,139,143,161,179,389,427,
    465,512,513,514,515,526,530,531,532,540,548,554,556,563,587,601,636,989,990,993,
    995,1719,1720,1723,2049,3659,4045,5060,5061,6000,6566,6665,6666,6667,6668,6669,
    6697,10080}

# 可选依赖(本中转仅用标准库 -> 默认为空;如需扩展在此填包名即可自动装)
REQUIRED_PACKAGES   = []   # 例如 ["requests"]

# 多镜像源(自动装依赖时按顺序重试,任意一个成功即可)
PIP_MIRRORS = [
    "https://pypi.tuna.tsinghua.edu.cn/simple",   # 清华
    "https://mirrors.aliyun.com/pypi/simple",      # 阿里
    "https://pypi.mirrors.ustc.edu.cn/simple",     # 中科大
    "https://mirrors.cloud.tencent.com/pypi/simple",  # 腾讯
    "https://pypi.douban.com/simple",              # 豆瓣
    "https://pypi.org/simple",                      # 官方(兜底)
]

# ============================== 工具/日志 ==============================
def log(msg):
    line = "[Relay][%s] %s" % (datetime.now().strftime("%H:%M:%S"), msg)
    try:
        print(line, flush=True)
    except Exception:
        pass
    # 同时落盘一份(后台无窗口时便于排查)
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(os.path.join(STATE_DIR, "relay.log"), "a", encoding="gbk") as f:
            f.write(line + "\n")
    except Exception:
        pass


def is_windows():
    return os.name == "nt"


def _script_path():
    """安全获取本脚本绝对路径(__file__ 缺失时回退 argv[0])，避免极端情况下崩溃。"""
    try:
        return os.path.abspath(__file__)
    except Exception:
        return os.path.abspath(sys.argv[0] if sys.argv and sys.argv[0] else "relay_server.txt")


# ============================== 1) 自动提权 ==============================
def is_admin():
    if not is_windows():
        return True
    try:
        import ctypes
        return ctypes.windll.shell32.IsUserAnAdmin() != 0
    except Exception:
        return False


def elevate_and_exit():
    """以管理员身份重新启动自己(弹 UAC)，原进程退出。"""
    if not is_windows():
        return
    import ctypes
    params = " ".join('"%s"' % a for a in sys.argv)
    log("当前非管理员，正在请求提权(请在弹窗点[是])...")
    try:
        ret = ctypes.windll.shell32.ShellExecuteW(
            None, "runas", sys.executable, params, None, 1)
        if int(ret) <= 32:
            log("提权失败(返回码 %s)。请右键脚本[以管理员身份运行]。" % ret)
    except Exception as e:
        log("提权异常: %s" % e)
    sys.exit(0)


# ============================== 2) 环境与依赖自检(显式打印) ==============================
def detect_environment():
    """像 1688 那样把环境检测显式打印出来，让你看得见,而不是悄悄跳过。"""
    log("-" * 56)
    log("环境自检:")
    import platform
    log("  Python 版本 : %s" % platform.python_version())
    log("  操作系统    : %s" % platform.platform())
    log("  管理员权限  : %s" % ("是" if is_admin() else "否"))
    ok_std = True
    for m in ("http.server", "json", "threading", "socket"):
        try:
            __import__(m)
        except Exception as e:
            ok_std = False
            log("  标准库 %s 不可用: %s" % (m, e))
    if ok_std:
        log("  标准库      : http.server / json / threading / socket  全部可用 [OK]")
    if not REQUIRED_PACKAGES:
        log("  第三方依赖  : 本中转【零三方依赖】，无需联网装库 [OK]")
    else:
        log("  第三方依赖  : 需要 %s ，开始检测/安装..." % REQUIRED_PACKAGES)
        ensure_deps(REQUIRED_PACKAGES)
    log("-" * 56)


def ensure_deps(packages):
    if not packages:
        return
    for pkg in packages:
        mod = pkg.split("==")[0].replace("-", "_")
        try:
            __import__(mod)
            log("  依赖 %s 已存在 [OK]" % pkg)
            continue
        except Exception:
            pass
        installed = False
        for mirror in PIP_MIRRORS:
            host = mirror.split("//")[-1].split("/")[0]
            log("  安装依赖 %s (镜像 %s) ..." % (pkg, host))
            try:
                r = subprocess.run(
                    [sys.executable, "-m", "pip", "install", pkg,
                     "-i", mirror, "--trusted-host", host,
                     "--disable-pip-version-check", "--no-input"],
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=180)
                if r.returncode == 0:
                    log("    -> %s 安装成功" % pkg)
                    installed = True
                    break
                else:
                    log("    -> 该镜像失败，换下一个")
            except Exception as e:
                log("    -> 异常 %s，换下一个" % e)
        if not installed:
            log("  !! 依赖 %s 所有镜像均失败，请手动安装。" % pkg)


# ============================== 3) 防火墙放行(本机) ==============================
def _firewall_service_running():
    """查 Windows 防火墙服务(MpsSvc)是否在运行。返回 True/False/None(查不到)。"""
    if not is_windows():
        return None
    try:
        r = subprocess.run('sc query MpsSvc', shell=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=15)
        out = (r.stdout.decode("gbk", "ignore") if r.stdout else "").upper()
        if "RUNNING" in out:
            return True
        if "STOPPED" in out:
            return False
        return None
    except Exception:
        return None


def open_firewall(port):
    if not is_windows():
        return
    try:
        subprocess.run('netsh advfirewall firewall delete rule name="%s"' % FIREWALL_RULE,
                       shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception:
        pass
    cmd = ('netsh advfirewall firewall add rule name="%s" dir=in action=allow '
           'protocol=TCP localport=%d' % (FIREWALL_RULE, port))
    ok = False
    try:
        r = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=30)
        out = (r.stdout.decode("gbk", "ignore") if r.stdout else "")
        if r.returncode == 0:
            log("本机防火墙已放行 TCP %d (规则名 %s)" % (port, FIREWALL_RULE))
            ok = True
        else:
            log("netsh 放行未成功: %s" % out.strip()[:160])
    except Exception as e:
        log("netsh 放行异常: %s" % e)

    if not ok:
        svc = _firewall_service_running()
        if svc is False:
            log("检测到 Windows 防火墙服务(MpsSvc)未运行 -> 本机【不会拦截】任何端口，")
            log("  也就无需在本机开端口。只要云服务器【安全组】放行了 %d，外网就能连。" % port)
        else:
            ps = ("New-NetFirewallRule -DisplayName '%s' -Direction Inbound "
                  "-Action Allow -Protocol TCP -LocalPort %d -ErrorAction Stop"
                  % (FIREWALL_RULE, port))
            try:
                r2 = subprocess.run(['powershell', '-NoProfile', '-Command', ps],
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
                if r2.returncode == 0:
                    log("PowerShell 已放行 TCP %d" % port)
                    ok = True
                else:
                    log("PowerShell 放行也未成功(不影响启动)。")
            except Exception as e:
                log("PowerShell 放行异常: %s (不影响启动)" % e)
    log("★提醒：外网能否连上，取决于云服务器【安全组】是否放行 入站 TCP %d(脚本管不了这步)。" % port)


# ============================== 4) 注册开机自启动(计划任务·SYSTEM·隐藏) ==============================
def get_pythonw():
    """优先用 pythonw.exe(无控制台窗口)运行。"""
    exe = sys.executable
    base = os.path.dirname(exe)
    pw = os.path.join(base, "pythonw.exe")
    return pw if os.path.exists(pw) else exe


def install_autostart():
    if not is_windows():
        return
    script = _script_path()
    pyw = get_pythonw()
    tr = '"%s" "%s" --serve' % (pyw, script)
    subprocess.run('schtasks /delete /tn "%s" /f' % TASK_NAME, shell=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    cmd = ('schtasks /create /tn "%s" /tr "%s" /sc ONSTART /ru SYSTEM /rl HIGHEST /f'
           % (TASK_NAME, tr.replace('"', '\\"')))
    try:
        r = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=30)
        out = r.stdout.decode("gbk", "ignore") if r.stdout else ""
        if r.returncode == 0:
            log("开机自启动任务已注册: %s (重启电脑会自动后台拉起)" % TASK_NAME)
        else:
            log("注册自启任务失败: %s" % out)
    except Exception as e:
        log("注册自启任务异常: %s" % e)


def uninstall():
    if is_windows():
        subprocess.run('schtasks /delete /tn "%s" /f' % TASK_NAME, shell=True)
        subprocess.run('netsh advfirewall firewall delete rule name="%s"' % FIREWALL_RULE, shell=True)
    log("已卸载自启任务与防火墙规则。")


# ============================== 5) 后台隐藏启动(可选 --background) ==============================
def launch_hidden_serve():
    """启动一个隐藏的 pythonw 进程持续 serve，然后当前进程退出(关窗也继续跑)。"""
    if not is_windows():
        return
    pyw = get_pythonw()
    script = _script_path()
    CREATE_NO_WINDOW = 0x08000000
    DETACHED_PROCESS = 0x00000008
    try:
        subprocess.Popen([pyw, script, "--serve"],
                         creationflags=CREATE_NO_WINDOW | DETACHED_PROCESS,
                         close_fds=True)
        log("已在后台(无窗口)启动中转服务。本窗口可关闭，服务继续运行。")
    except Exception as e:
        log("后台启动失败: %s" % e)


# ============================== 信号存储(线程安全·单调游标·自动过期) ==============================
class SignalStore:
    def __init__(self):
        self._lock = threading.Lock()
        self._by_tag = {}                  # tag -> deque[ signal_dict ]
        self._seen = {}                    # tag -> set(trade_id)   去重
        self._seq = self._load_seq()       # 全局单调游标(跨重启持久)

    def _load_seq(self):
        try:
            with open(SEQ_FILE, "r") as f:
                return int(f.read().strip() or "0")
        except Exception:
            return 0

    def _save_seq(self):
        try:
            os.makedirs(STATE_DIR, exist_ok=True)
            with open(SEQ_FILE, "w") as f:
                f.write(str(self._seq))
        except Exception:
            pass

    def push(self, tag, payload):
        """返回 (seq, is_new)。重复 trade_id 不再入库(幂等)。"""
        trade_id = str(payload.get("trade_id", "") or "")
        with self._lock:
            seen = self._seen.setdefault(tag, set())
            if trade_id and trade_id in seen:
                return None, False          # 已存在 -> 幂等忽略
            self._seq += 1
            seq = self._seq
            rec = dict(payload)
            rec["seq"] = seq
            rec["recv_ts"] = time.time()
            self._by_tag.setdefault(tag, deque()).append(rec)
            if trade_id:
                seen.add(trade_id)
            self._gc(tag)
            self._save_seq()
            return seq, True

    def _gc(self, tag):
        dq = self._by_tag.get(tag)
        if not dq:
            return
        now = time.time()
        while dq and (len(dq) > MAX_SIGNALS_PER_TAG or now - dq[0]["recv_ts"] > SIGNAL_TTL_SEC):
            old = dq.popleft()
            tid = str(old.get("trade_id", "") or "")
            if tid:
                self._seen.get(tag, set()).discard(tid)

    def pull(self, tag, after, limit):
        """拉取 seq > after 的信号(增量)。"""
        with self._lock:
            dq = self._by_tag.get(tag, deque())
            items = [r for r in dq if r["seq"] > after]
            items = items[:limit] if limit > 0 else items
            last_seq = self._seq
            return items, last_seq

    def head_seq(self):
        with self._lock:
            return self._seq

    def stats(self):
        with self._lock:
            return {t: len(dq) for t, dq in self._by_tag.items()}


STORE = SignalStore()

# ============================== HTTP 服务 ==============================
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs


def _status_html():
    """浏览器打开根路径时显示的人性化状态页(用于一眼确认服务活着)。"""
    tags = STORE.stats()
    rows = "".join("<tr><td>" + str(k) + "</td><td>" + str(v) + "</td></tr>"
                   for k, v in tags.items()) \
        or "<tr><td colspan=2 style='color:#888'>(暂无信号)</td></tr>"
    tpl = """<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>SVW 信号中转 · 运行中</title>
<style>body{font-family:-apple-system,"Microsoft YaHei",sans-serif;background:#0d1117;color:#e6edf3;
max-width:560px;margin:0 auto;padding:18px}.ok{color:#3fb950;font-size:22px;font-weight:700}
.card{background:#161b22;border:1px solid #30363d;border-radius:12px;padding:16px;margin:12px 0}
code{background:#1c2230;padding:2px 6px;border-radius:6px}table{width:100%;border-collapse:collapse}
td{padding:6px;border-bottom:1px solid #21262d}.mut{color:#8b949e;font-size:13px}</style></head>
<body><div class="ok">&#9679; 中转服务运行中</div>
<div class="card"><div class="mut">服务器时间</div><div>__TIME__</div>
<div class="mut" style="margin-top:8px">全局序号 head_seq</div><div>__SEQ__</div></div>
<div class="card"><div class="mut">各组(tag)缓存信号数</div>
<table>__ROWS__</table></div>
<div class="card mut">接口： <code>GET /pull?tag=组名&amp;after=序号</code> ，
<code>POST /push</code> ，<code>GET /health</code>(返回JSON)</div>
</body></html>"""
    return (tpl.replace("__TIME__", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
               .replace("__SEQ__", str(STORE.head_seq()))
               .replace("__ROWS__", rows))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        return   # 关闭逐请求日志，避免刷屏/拖慢

    def _send_json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def _send_html(self, code, html):
        body = html.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        path = u.path.rstrip("/")
        if path == "":
            self._send_html(200, _status_html())          # 浏览器看的状态页
            return
        if path in ("/health", "/ping"):
            self._send_json(200, {"ok": True, "service": "SVW-Relay",
                             "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                             "head_seq": STORE.head_seq(), "tags": STORE.stats()})
            return
        if path == "/pull":
            tag = (q.get("tag", [""])[0]) or ""
            try:
                after = int(q.get("after", ["0"])[0])
            except Exception:
                after = 0
            try:
                limit = int(q.get("limit", ["100"])[0])
            except Exception:
                limit = 100
            if not tag:
                self._send_json(400, {"ok": False, "err": "missing tag"})
                return
            items, last_seq = STORE.pull(tag, after, limit)
            self._send_json(200, {"ok": True, "items": items, "last_seq": last_seq,
                             "head_seq": STORE.head_seq()})
            return
        self._send_json(404, {"ok": False, "err": "not found"})

    def do_POST(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/")
        try:
            length = int(self.headers.get("Content-Length", 0))
        except Exception:
            length = 0
        raw = self.rfile.read(length) if length > 0 else b""
        try:
            data = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception as e:
            self._send_json(400, {"ok": False, "err": "bad json: %s" % e})
            return

        if path in ("/push", "/webhook"):
            tag = str(data.get("tag", "") or data.get("title", "") or "")
            payload = data.get("payload") or data.get("raw") or data
            if not tag:
                self._send_json(400, {"ok": False, "err": "missing tag"})
                return
            seq, is_new = STORE.push(tag, payload)
            if is_new:
                log("收到信号 tag=%s seq=%s %s %s %sx%s" % (
                    tag, seq, payload.get("action", ""), payload.get("code", ""),
                    payload.get("price", ""), payload.get("volume", "")))
            self._send_json(200, {"ok": True, "seq": seq, "is_new": is_new,
                             "head_seq": STORE.head_seq()})
            return
        self._send_json(404, {"ok": False, "err": "not found"})


# ============================== 运行/横幅/探活 ==============================
def local_ips():
    ips = set()
    try:
        ips.add(socket.gethostbyname(socket.gethostname()))
    except Exception:
        pass
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ips.add(s.getsockname()[0])
        s.close()
    except Exception:
        pass
    ips.discard("127.0.0.1")
    return sorted(ips)


def already_running():
    """探测端口是否已被(另一个本服务实例)占用并在监听。"""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(1.0)
    try:
        s.connect(("127.0.0.1", LISTEN_PORT))
        return True
    except Exception:
        return False
    finally:
        s.close()


def port_browser_safe(port):
    return port not in BROWSER_UNSAFE_PORTS


def loopback_selftest():
    """本机回环请求 /health，确认服务确实在本机响应。返回 (ok, info)。"""
    import urllib.request
    url = "http://127.0.0.1:%d/health" % LISTEN_PORT
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            d = json.loads(r.read().decode("utf-8", "ignore"))
        return True, "head_seq=%s" % d.get("head_seq")
    except Exception as e:
        return False, str(e)


def print_diagnostics():
    """把“为什么别的电脑连不上”的诊断，逐条打印到首次运行日志里。"""
    log("=" * 60)
    log("  连接诊断 (照着逐条看，就知道卡在哪一步)")
    log("=" * 60)

    # 诊断1：本机回环自测——服务到底有没有在响应
    ok, info = loopback_selftest()
    if ok:
        log("  [诊断1] 本机自测 GET http://127.0.0.1:%d/health" % LISTEN_PORT)
        log("          -> 成功 (%s)。说明【程序本身没问题，服务确实在跑】。 [OK]" % info)
    else:
        log("  [诊断1] 本机自测 GET http://127.0.0.1:%d/health" % LISTEN_PORT)
        log("          -> 失败：%s" % info)
        log("          说明服务【没起来】，先看上面有没有报错(端口被占/被杀软拦)。 [!!]")

    # 诊断2：端口是否被浏览器拦截
    if port_browser_safe(LISTEN_PORT):
        log("  [诊断2] 端口 %d 浏览器安全性 -> 安全，Chrome/Firefox 可正常打开。 [OK]" % LISTEN_PORT)
    else:
        log("  [诊断2] 端口 %d 是【浏览器黑名单端口】！浏览器会报 ERR_UNSAFE_PORT，" % LISTEN_PORT)
        log("          无论服务器/安全组怎么配，浏览器都打不开。请换 6688/8000/9000 等端口。 [!!]")
        log("          (6666/6667/6668/6669/6697 都在黑名单里)")

    # 诊断3：本机防火墙
    svc = _firewall_service_running()
    if svc is False:
        log("  [诊断3] 本机 Windows 防火墙服务未运行 -> 本机不拦端口，无需在本机开。 [OK]")
    elif svc is True:
        log("  [诊断3] 本机防火墙服务在运行 -> 已尝试放行规则 %s。" % FIREWALL_RULE)
    else:
        log("  [诊断3] 本机防火墙状态未知(不影响，云安全组才是关键)。")

    # 诊断4：公网访问地址
    log("  [诊断4] 在【别的电脑/手机】浏览器打开下面地址，看到“运行中”页面=全通：")
    log("          http://%s:%d" % (PUBLIC_IP, LISTEN_PORT))
    for ip in local_ips():
        log("          (同局域网可用) http://%s:%d" % (ip, LISTEN_PORT))

    # 诊断5：安全组 + 命令行验证(不受浏览器端口限制)
    log("  [诊断5] 若别的电脑【打不开】，99%% 是云服务器【安全组】没放行 入站 TCP %d：" % LISTEN_PORT)
    log("          腾讯云: 控制台 -> 该服务器 -> 防火墙/安全组 -> 添加规则 -> 协议TCP 端口%d 来源0.0.0.0/0 允许" % LISTEN_PORT)
    log("          验证安全组通没通(命令行，不受浏览器端口限制)，在【别的电脑】PowerShell 里跑：")
    log("              Test-NetConnection %s -Port %d" % (PUBLIC_IP, LISTEN_PORT))
    log("          返回 TcpTestSucceeded : True  =  安全组已放行、链路已通。")
    log("=" * 60)


def print_banner():
    line = "=" * 60
    log(line)
    log("  [OK] 信号中转服务已启动 (端口 %d) —— 本窗口保持打开=运行中" % LISTEN_PORT)
    log(line)
    log("  浏览器/手机打开这个地址，能看到“运行中”页面就说明通了：")
    log("      http://%s:%d" % (PUBLIC_IP, LISTEN_PORT))
    log("  程序探活(返回JSON)： http://%s:%d/health" % (PUBLIC_IP, LISTEN_PORT))
    log("-" * 60)
    log("  母账号推送 -> POST http://%s:%d/push" % (PUBLIC_IP, LISTEN_PORT))
    log("  子账号拉取 -> GET  http://%s:%d/pull?tag=组名&after=序号" % (PUBLIC_IP, LISTEN_PORT))
    log("-" * 60)
    log("  关闭：本窗口按 Ctrl+C 即停。已注册开机自启，重启电脑会自动后台拉起。")
    log("  想关掉窗口也继续跑：改用  python %s --background" %
        os.path.basename(_script_path()))


def run_server(foreground=False):
    os.makedirs(STATE_DIR, exist_ok=True)
    write_pid_file()                 # 记录本服务进程PID,供控制菜单停止/重启使用
    if foreground:
        try:
            httpd = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
        except OSError as e:
            log("端口 %d 绑定失败：%s" % (LISTEN_PORT, e))
            log("  多半是已有一个中转实例在跑(开机自启/后台)。可先 --status 查看，")
            log("  或 --uninstall 关掉自启任务后再前台运行。")
            return
        httpd.daemon_threads = True
        # 服务放后台线程跑，主线程先打印横幅+做回环诊断，再阻塞等待 Ctrl+C
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        time.sleep(0.6)
        print_banner()
        print_diagnostics()           # ★把诊断直接打到首次运行日志
        log("  下面实时打印收到的信号(母账号一成交这里就会出现一行)：")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            log("已收到 Ctrl+C，停止服务。")
            try:
                httpd.shutdown()
            except Exception:
                pass
        return
    # 后台/自启：守护式重启，异常退出后自动重建
    while True:
        try:
            httpd = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
            httpd.daemon_threads = True
            log("中转服务已启动(后台): http://%s:%d  (head_seq=%s)" %
                (LISTEN_HOST, LISTEN_PORT, STORE.head_seq()))
            httpd.serve_forever()
        except OSError as e:
            log("端口绑定失败(可能已在运行或被占用): %s" % e)
            time.sleep(5)
        except Exception as e:
            log("服务异常，5 秒后自动重启: %s" % e)
            time.sleep(5)


# ============================== 状态查看 ==============================
def show_status():
    listening = already_running()
    log("端口 %d 监听: %s" % (LISTEN_PORT, "是(服务在跑)" if listening else "否(没在跑)"))
    if listening:
        log("  浏览器打开 http://%s:%d 可看运行状态。" % (PUBLIC_IP, LISTEN_PORT))
    if is_windows():
        r = subprocess.run('schtasks /query /tn "%s"' % TASK_NAME, shell=True,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        log("开机自启任务: %s" % ("已注册" if r.returncode == 0 else "未注册"))


# ============================== PID / 进程管理 ==============================
PID_FILE = os.path.join(STATE_DIR, "relay.pid")


def write_pid_file():
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(PID_FILE, "w") as f:
            f.write(str(os.getpid()))
    except Exception:
        pass


def read_pid_file():
    try:
        with open(PID_FILE, "r") as f:
            return int(f.read().strip() or "0")
    except Exception:
        return 0


def clear_pid_file():
    try:
        os.remove(PID_FILE)
    except Exception:
        pass


def pids_on_port(port):
    """用 netstat 找出正在 LISTENING 该端口的进程PID集合(Windows)。"""
    pids = set()
    if not is_windows():
        return pids
    try:
        r = subprocess.run('netstat -ano -p tcp', shell=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=15)
        out = r.stdout.decode("gbk", "ignore") if r.stdout else ""
        for line in out.splitlines():
            if (":%d " % port) in line and "LISTEN" in line.upper():
                parts = line.split()
                if parts and parts[-1].isdigit():
                    pids.add(parts[-1])
    except Exception:
        pass
    return pids


def stop_service():
    """停止后台中转服务:杀掉 PID文件记录的进程 + 占用端口的进程。"""
    if not already_running() and not read_pid_file():
        print("  服务当前未在运行,无需停止。")
        return
    targets = pids_on_port(LISTEN_PORT)
    pid = read_pid_file()
    if pid:
        targets.add(str(pid))
    if not targets:
        print("  没找到可停止的进程(可能已停止)。")
        clear_pid_file()
        return
    for p in targets:
        try:
            subprocess.run('taskkill /PID %s /F /T' % p, shell=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            print("  已结束进程 PID=%s" % p)
        except Exception as e:
            print("  结束 PID=%s 失败: %s" % (p, e))
    clear_pid_file()
    time.sleep(1.0)
    print("  服务已停止。" if not already_running() else "  [!] 端口仍被占用,可能需重启电脑。")


def start_background(do_setup=True):
    """后台(无窗口)启动中转服务,关掉本窗口也继续运行。"""
    if already_running():
        print("  服务已在运行,无需重复启动。")
        return
    if do_setup:
        try:
            open_firewall(LISTEN_PORT)
        except Exception:
            pass
    launch_hidden_serve()
    # 等待并确认起来了
    for _ in range(10):
        time.sleep(0.5)
        if already_running():
            ok, info = loopback_selftest()
            print("  [OK] 已在后台启动 (端口 %d, %s)。关掉本窗口也会继续运行。" %
                  (LISTEN_PORT, info if ok else "启动中"))
            return
    print("  [!] 启动后未检测到端口监听,请查看日志 %s" % os.path.join(STATE_DIR, "relay.log"))


def tail_log():
    """跟随打印后台服务的实时日志(相当于把cmd重新接上),Ctrl+C 返回菜单。"""
    path = os.path.join(STATE_DIR, "relay.log")
    print("=" * 60)
    print("  实时日志 (后台服务的输出)。按 Ctrl+C 返回菜单。")
    print("  日志文件: %s" % path)
    print("=" * 60)
    try:
        f = open(path, "r", encoding="gbk", errors="ignore")
    except Exception as e:
        print("  打开日志失败: %s" % e)
        input("  按回车返回菜单...")
        return
    try:
        # 先显示最近30行,再持续跟随新内容
        lines = f.readlines()
        for L in lines[-30:]:
            print(L, end="")
        while True:
            line = f.readline()
            if line:
                print(line, end="")
            else:
                time.sleep(0.3)
    except KeyboardInterrupt:
        print("\n  (返回菜单)")
    finally:
        try:
            f.close()
        except Exception:
            pass


def autostart_state():
    """返回 (是否已注册, 是否启用)。
    本程序的自启开关用“创建/删除任务”实现,从不使用 /disable,
    所以“已注册”就等于“启用”。不再解析 schtasks 详细输出(那里别的字段含“禁用”
    二字会造成误判,例如把正常任务显示成‘已禁用’)。"""
    if not is_windows():
        return (False, False)
    try:
        r = subprocess.run('schtasks /query /tn "%s"' % TASK_NAME, shell=True,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
        registered = (r.returncode == 0)
        return (registered, registered)
    except Exception:
        return (False, False)


def set_autostart(enable):
    if not is_windows():
        print("  非 Windows,跳过。")
        return
    if enable:
        install_autostart()
    else:
        subprocess.run('schtasks /delete /tn "%s" /f' % TASK_NAME, shell=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("  已关闭开机自启(删除计划任务 %s)。" % TASK_NAME)


# ============================== 交互式控制菜单 ==============================
def control_menu():
    """双击/运行本程序时弹出的控制台:启动/停止/重启/看日志/自启开关/状态。"""
    # 首次:若没在跑,先做一次环境自检(只打印,不强制启动)
    first = True
    while True:
        running = already_running()
        pid = read_pid_file() if running else 0
        reg, enabled = autostart_state()
        autostr = ("已启用" if (reg and enabled) else ("已注册但禁用" if reg else "未启用"))

        print("")
        print("=" * 60)
        print("  子母跟单 · 信号中转服务器  控制台")
        print("=" * 60)
        if running:
            ok, info = loopback_selftest()
            print("  当前状态 : ● 运行中 (后台, 端口 %d%s)" %
                  (LISTEN_PORT, (", PID %s" % pid) if pid else ""))
            print("  本机自测 : %s" % ("正常 (%s)" % info if ok else "端口在听但/health无响应"))
            print("  访问地址 : http://%s:%d   (浏览器打开看“运行中”页面)" % (PUBLIC_IP, LISTEN_PORT))
        else:
            print("  当前状态 : ○ 未运行")
            print("  访问地址 : http://%s:%d (启动后可访问)" % (PUBLIC_IP, LISTEN_PORT))
        print("  开机自启 : %s" % autostr)
        print("-" * 60)
        if running:
            print("    [1] 停止后台服务")
            print("    [2] 查看实时日志 (相当于把cmd重新接上, Ctrl+C 返回)")
            print("    [3] 重启服务")
        else:
            print("    [1] 启动服务 (后台运行, 关窗口也不停)")
            print("    [2] 查看历史日志")
            print("    [3] 启动服务 (同 [1])")
        print("    [4] 开机自启 开/关   (当前: %s)" % autostr)
        print("    [5] 重新做一次连接诊断")
        print("    [0] 退出 (服务保持当前状态)")
        print("-" * 60)
        try:
            choice = input("  请输入数字后回车: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\n  退出控制台。")
            return

        if choice == "1":
            if running:
                stop_service()
            else:
                start_background(do_setup=True)
        elif choice == "2":
            tail_log()
        elif choice == "3":
            if running:
                print("  正在重启...")
                stop_service()
                time.sleep(1.0)
                start_background(do_setup=True)
            else:
                start_background(do_setup=True)
        elif choice == "4":
            if reg and enabled:
                yn = input("  当前已启用开机自启,是否【关闭】?(y/n): ").strip().lower()
                if yn == "y":
                    set_autostart(False)
            else:
                yn = input("  当前未启用开机自启,是否【开启】?(y/n): ").strip().lower()
                if yn == "y":
                    set_autostart(True)
        elif choice == "5":
            if already_running():
                print_diagnostics()
            else:
                print("  服务未运行,先用 [1] 启动后再诊断。")
        elif choice == "0":
            print("  已退出控制台。服务当前状态:%s" %
                  ("● 运行中(后台,关窗口也继续跑)" if already_running() else "○ 未运行"))
            return
        else:
            print("  无效输入,请输入 0-5 的数字。")
        first = False


# ============================== 入口 ==============================
def main():
    args = sys.argv[1:]

    if "--uninstall" in args:
        if is_windows() and not is_admin():
            elevate_and_exit()
        uninstall()
        return

    if "--status" in args:
        show_status()
        return

    if "--serve" in args:
        # 由计划任务/隐藏进程调用：只管 serve(守护式),开防火墙best-effort
        try:
            open_firewall(LISTEN_PORT)
        except Exception:
            pass
        ensure_deps(REQUIRED_PACKAGES)
        run_server(foreground=False)
        return

    if "--foreground" in args or "--fg" in args:
        # 前台运行(调试用):横幅+诊断+实时日志,Ctrl+C停止
        if is_windows() and not is_admin():
            elevate_and_exit()
        if already_running():
            print("服务已在后台运行,前台不再抢占。直接做诊断:")
            print_diagnostics()
            return
        detect_environment()
        open_firewall(LISTEN_PORT)
        install_autostart()
        run_server(foreground=True)
        return

    # —— 默认(双击/直接运行)：需要管理员,然后进入控制菜单 ——
    if is_windows() and not is_admin():
        elevate_and_exit()          # 提权后带原参数重进 main()

    # 首次运行若没在跑:做一次环境自检 + 注册自启 + 后台启动 + 连接诊断,然后进菜单
    if not already_running():
        log("=" * 60)
        log("子母跟单 · 信号中转服务器 — 首次启动")
        log("=" * 60)
        detect_environment()
        install_autostart()
        print("")
        print("  正在后台启动服务...")
        start_background(do_setup=False)   # 防火墙由后台 --serve 进程统一处理,避免重复
        if already_running():
            print_diagnostics()            # ★把连接诊断直接打到首次运行日志

    if "--background" in args:
        # 兼容旧用法:只后台启动,不进菜单
        print("已在后台运行。再次运行本程序可打开控制菜单。")
        return

    control_menu()


if __name__ == "__main__":
    main()