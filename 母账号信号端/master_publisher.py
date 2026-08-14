#coding:gbk
"""
================================================================================
        子母账号跟单系统 · 母账号端 (信号发送)  v3.1
================================================================================
平台   : 国信 iQuant (QMT 内核) Python 策略
作用   : 100ms 轮询【自己的成交记录(DEAL)】，识别到新成交后，
         按"目标权重(买)/卖出比例(卖)"计算并推送信号到云端中转，供子账号跟单。

本次修复 v3.1：
  [1] 修正企业微信 webhook 地址被写重复(send?key=...send?key=...)导致告警发不出,
      已改回单段正确地址(只保留你的 key)。
  [2] 分笔成交目标权重兜底优化：母账号委托后若【部分成交】(如委托1万股先成7千),
      每笔成交都是独立 DEAL(各有唯一 m_strTradeID),会各推一条信号。每条推送的是
      【累计目标权重】(= 该股累计市值/总资产),不是本笔增量股数,因此:
        · 两次推送 trade_id 不同 -> 子账号委托号(userOrderId)不同 -> 不会"同号跟两次";
        · 子账号按"目标市值-现持市值"差额下单 -> 重复信号是空操作,不会多买。
      并新增【累计买入金额兜底】:持仓市值瞬时未刷新时,用累计成本额折算,保证分笔
      场景下推送的目标是"累计值"而非单笔值(既不少跟也不重复跟)。

核心修复(相对旧版"断信号")：
  1. 用 ContextInfo.run_time('100nMilliSecond') 定时器驱动，
     不再依赖 handlebar/is_last_bar()(后者只有行情 tick 来才触发，冷门时段会卡死)。
  2. 网络发送放到【后台线程】+ 失败重试，绝不阻塞检测循环。
  3. 按成交编号 m_strTradeID 去重；启动时先把历史成交记下来"不补发"，
     只发实时新成交。
  4. 买卖方向用 m_nOffsetFlag 判断(48=买 49=卖)——股票 m_nDirection 恒为 48 不可用！

【与子账号配对】SIGNAL_TAG 必须与子账号完全一致。
================================================================================
"""

import json
import time
import threading
import urllib.request
import urllib.error
from datetime import datetime

try:
    import Queue as _queue          # py2 兼容
except Exception:
    import queue as _queue

# ============================== 配置区(改这里) ==============================
ACCOUNT_ID   = "YOUR_MASTER_ACCOUNT_ID"               # ★母账号资金账号
ACCOUNT_TYPE = "STOCK"                       # STOCK=普通  CREDIT=信用

RELAY_URL    = "http://YOUR_RELAY_PUBLIC_IP:6688"  # ★云端中转地址(IP:端口)
PUSH_PATH    = "/push"                        # 推送端点

SIGNAL_TAG   = "SVW子母跟单_01组"            # ★配对标签(子母必须一致!)
STRATEGY_NAME = "母账号01"                    # 策略名(日志用)

POLL_INTERVAL_MS = 100                        # 轮询/检测间隔(毫秒)
SEND_TIMEOUT_SEC = 3                          # 单次发送超时
SEND_RETRY       = 3                          # 发送失败重试次数
DEBUG = True                                  # 调试日志开关

# ============================== 企业微信告警配置(改这里) ==============================
WECOM_ENABLE        = True
# 企业微信【群机器人】webhook：在企业微信群里添加一个机器人后会得到一个地址，把 key 换成你的：
WECOM_WEBHOOK       = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=YOUR-WECOM-WEBHOOK-KEY"
WECOM_CHECK_HHMM    = "09:15"      # 每个交易日此刻做一次登录自检(建议设成你必定已登录的时间)
WECOM_RECHECK_MIN   = 10           # 若离线，每隔多少分钟再提醒一次(直到恢复)
WECOM_PUSH_ON_OK    = False        # True=在线也推一条心跳(便于确认告警系统本身活着); False=仅异常才推
WECOM_SKIP_WEEKEND  = True         # 周六/周日不检测
WECOM_ACCOUNT_LABEL = "母账号01"   # 告警里显示的账号别名(便于区分多个账户)

# ============================== 全局状态 ==============================
g_ctx          = None
g_seen_trades  = set()        # 已处理成交编号(去重 + 启动基线)
g_send_q       = _queue.Queue()
g_stop         = False
g_inited       = False
g_last_hb      = 0
g_last_drive   = 0            # handlebar 备用驱动节流
g_buy_value    = {}           # 各股累计已买入金额{code:成本额}; 持仓市值未刷新时兜底算"累计"目标

# ============================== 日志 ==============================
def log(msg, lv="INFO"):
    print("[母][%s][%s] %s" % (lv, datetime.now().strftime("%H:%M:%S"), msg))

def dbg(msg):
    if DEBUG:
        log(msg, "DBG")

def safe(obj, attr, default=None):
    try:
        v = getattr(obj, attr)
        return v if v is not None else default
    except Exception:
        return default

# ============================== 代码/市场归一 ==============================
def norm_market(exch, code):
    """把交易所字段归一成 SH/SZ；取不到就按代码首位猜。"""
    e = str(exch or "").upper()
    if e in ("SH", "SSE", "SHSE"):
        return "SH"
    if e in ("SZ", "SZSE"):
        return "SZ"
    c = str(code or "")
    if c[:1] in ("6", "5", "9"):
        return "SH"
    if c[:1] in ("0", "3", "1", "2"):
        return "SZ"
    return e or "SH"

def full_code(exch, code):
    return "%s.%s" % (str(code), norm_market(exch, code))

# ============================== 账户/持仓查询 ==============================
def get_total_asset():
    try:
        acc = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "ACCOUNT")
        if acc:
            return float(safe(acc[0], "m_dBalance", 0) or 0)
    except Exception as e:
        dbg("查总资产异常 %s" % e)
    return 0.0

def get_position(stock_full):
    """返回该股(持仓量, 可用量, 市值)。code 用裸代码匹配。"""
    bare = stock_full.split(".")[0]
    try:
        plist = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "POSITION")
        for p in (plist or []):
            if str(safe(p, "m_strInstrumentID", "")) == bare:
                vol = int(safe(p, "m_nVolume", 0) or 0)
                avail = int(safe(p, "m_nCanUseVolume", 0) or 0)
                mv = float(safe(p, "m_dMarketValue", 0) or 0)
                return vol, avail, mv
    except Exception as e:
        dbg("查持仓异常 %s" % e)
    return 0, 0, 0.0

# ============================== 发送(后台线程) ==============================
def enqueue_signal(payload):
    g_send_q.put(payload)

def _post_once(payload):
    body = json.dumps({"tag": SIGNAL_TAG, "payload": payload},
                      ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(RELAY_URL + PUSH_PATH, data=body,
                                 headers={"Content-Type": "application/json; charset=utf-8"},
                                 method="POST")
    with urllib.request.urlopen(req, timeout=SEND_TIMEOUT_SEC) as resp:
        return resp.read().decode("utf-8", "ignore")

def _sender_loop():
    """后台线程：从队列取信号，带重试 POST 到中转。不做任何 iQuant API 调用。"""
    while not g_stop:
        try:
            payload = g_send_q.get(timeout=0.5)
        except Exception:
            continue
        ok = False
        for i in range(SEND_RETRY):
            try:
                _post_once(payload)
                ok = True
                break
            except Exception as e:
                if i == SEND_RETRY - 1:
                    log("发送失败(已重试%d次): %s" % (SEND_RETRY, e), "ERR")
                else:
                    time.sleep(0.15)
        if ok:
            log("已推送 %s %s 权重/比例=%s 量=%s" % (
                payload.get("action"), payload.get("code"),
                payload.get("weight", payload.get("sell_fraction")), payload.get("volume")))

# ============================== 成交检测(策略线程) ==============================
def _deal_time_str(d):
    raw = str(safe(d, "m_strTradeTime", "") or "")
    date = str(safe(d, "m_strTradeDate", "") or "")
    import re
    hms = re.sub(r"\D", "", raw)
    today = datetime.now().strftime("%Y-%m-%d")
    if len(hms) >= 6:
        hms = hms[-6:]
        return "%s %s:%s:%s" % (today, hms[0:2], hms[2:4], hms[4:6])
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def scan_new_deals():
    """轮询成交，识别新成交并生成信号入队。"""
    global g_ctx, g_buy_value
    try:
        deals = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "DEAL")
    except Exception as e:
        dbg("查成交异常 %s" % e)
        return
    for d in (deals or []):
        tid = str(safe(d, "m_strTradeID", "") or "")
        if not tid or tid in g_seen_trades:
            continue
        g_seen_trades.add(tid)                # 先标记，防重复

        code = str(safe(d, "m_strInstrumentID", ""))
        exch = safe(d, "m_strExchangeID", "")
        name = str(safe(d, "m_strInstrumentName", ""))
        fcode = full_code(exch, code)
        offset = safe(d, "m_nOffsetFlag", None)   # 48=买 49=卖(股票看这个!)
        price = float(safe(d, "m_dPrice", 0) or 0)
        volume = int(safe(d, "m_nVolume", 0) or 0)

        if volume <= 0:
            continue
        is_buy = (offset == 48 or offset == "48")
        is_sell = (offset == 49 or offset == "49")
        if not (is_buy or is_sell):
            # 兜底：极少数情况下用 m_strOptName 中文判断
            opn = str(safe(d, "m_strOptName", ""))
            if "买" in opn:
                is_buy = True
            elif "卖" in opn:
                is_sell = True
            else:
                dbg("方向无法判断，跳过 tid=%s offset=%s" % (tid, offset))
                continue

        total = get_total_asset()
        pos_vol, pos_avail, pos_mv = get_position(fcode)
        sig_time = _deal_time_str(d)

        if is_buy:
            # 累计该股已买入金额(成本口径)。分笔成交时每笔都累加,得到"到目前为止买了多少"。
            g_buy_value[fcode] = g_buy_value.get(fcode, 0.0) + volume * price
            # 目标权重 = 该股市值 / 总资产。优先用券商持仓市值(成交后口径)；
            # 持仓市值还没刷新(<=0)时,用【累计买入金额】兜底——这样分笔成交也能给出正确的
            # "累计目标"(而不是只反映本笔的量),子账号按差额补到位,既不少跟也不会重复跟。
            stock_mv = pos_mv if pos_mv > 0 else g_buy_value[fcode]
            weight = round(stock_mv / total, 6) if total > 0 else 0.0
            payload = {
                "trade_id": tid, "action": "BUY", "code": fcode, "name": name,
                "weight": weight, "price": price, "volume": volume,
                "signal_time": sig_time, "mother_total": round(total, 2),
                "mother_stock_mv": round(stock_mv, 2),
            }
            log("新成交[买] %s(%s) 价%.3f 量%d → 目标权重%.4f" %
                (fcode, name, price, volume, weight))
            enqueue_signal(payload)
        else:
            # 卖出比例 = 本次卖量 / 卖出前持仓 = vol / (剩余 + vol)
            pre = pos_vol + volume
            frac = round(volume / float(pre), 6) if pre > 0 else 1.0
            if pos_vol <= 0:
                frac = 1.0    # 已清空 → 全清
                g_buy_value[fcode] = 0.0   # 清仓后重置累计买入额,避免影响下一轮建仓的兜底
            payload = {
                "trade_id": tid, "action": "SELL", "code": fcode, "name": name,
                "sell_fraction": frac, "price": price, "volume": volume,
                "signal_time": sig_time, "mother_left": pos_vol,
            }
            log("新成交[卖] %s(%s) 价%.3f 量%d → 卖出比例%.4f" %
                (fcode, name, price, volume, frac))
            enqueue_signal(payload)

# ============================== 企业微信告警(登录自检) ==============================
ROLE_NAME = "母账号(信号发送端)"
g_login_checked_date = ""     # 今日已自检通过的日期(YYYY-MM-DD)，避免重复
g_login_last_alert   = 0.0    # 上次离线告警时间戳(用于按间隔再提醒)

def _wecom_post(text):
    """向企业微信群机器人发一条文本。纯网络操作，放后台线程里调用。"""
    if not WECOM_ENABLE:
        return
    if (not WECOM_WEBHOOK) or ("改成你的KEY" in WECOM_WEBHOOK):
        log("企业微信未配置 webhook(WECOM_WEBHOOK)，跳过推送", "WARN")
        return
    try:
        body = json.dumps({"msgtype": "text", "text": {"content": text}},
                          ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            WECOM_WEBHOOK, data=body,
            headers={"Content-Type": "application/json; charset=utf-8"},
            method="POST")
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
    except Exception as e:
        log("企业微信推送失败: %s" % e, "ERR")

def wecom_notify(text):
    """异步推送(不阻塞策略线程)。"""
    try:
        threading.Thread(target=_wecom_post, args=(text,), daemon=True).start()
    except Exception as e:
        log("企业微信线程启动失败: %s" % e, "ERR")

def _login_msg(status, ts):
    return ("【%s|%s】\n资金账号: %s\n状态: %s\n时间: %s"
            % (ROLE_NAME, WECOM_ACCOUNT_LABEL, ACCOUNT_ID, status, ts))

def _account_online():
    """查询账户资金以判断 QMT 是否已登录。返回 (online, detail)。
    需在策略线程调用(用到 get_trade_detail_data)。"""
    try:
        acc = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "ACCOUNT")
    except Exception as e:
        return False, "查询异常:%s" % e
    if not acc:
        return False, "账户查询为空(未登录/未连接柜台)"
    bal = safe(acc[0], "m_dBalance", None)
    avail = safe(acc[0], "m_dAvailable", None)
    if bal is None and avail is None:
        return False, "账户字段为空(未就绪)"
    return True, "总资产%.2f 可用%.2f" % (float(bal or 0), float(avail or 0))

def _maybe_daily_login_check():
    """每个交易日 WECOM_CHECK_HHMM 起做一次登录自检；
    离线则按 WECOM_RECHECK_MIN 间隔重复提醒，恢复后再报一次。"""
    if not WECOM_ENABLE:
        return
    global g_login_checked_date, g_login_last_alert
    now = datetime.now()
    if WECOM_SKIP_WEEKEND and now.weekday() >= 5:     # 5=周六 6=周日
        return
    if now.strftime("%H:%M") < WECOM_CHECK_HHMM:       # 没到点不查
        return
    today = now.strftime("%Y-%m-%d")
    ts = now.strftime("%Y-%m-%d %H:%M:%S")
    online, detail = _account_online()
    if online:
        if g_login_checked_date != today:
            g_login_checked_date = today               # 今日通过，置位(当天不再查)
            g_login_last_alert = 0.0
            log("登录自检通过: %s" % detail)
            if WECOM_PUSH_ON_OK:
                wecom_notify(_login_msg("已登录(正常) " + detail, ts))
        elif g_login_last_alert > 0:
            g_login_last_alert = 0.0                    # 今天曾离线，现在恢复 -> 通知一次
            wecom_notify(_login_msg("已恢复登录 " + detail, ts))
            log("账户已恢复登录: %s" % detail)
        return
    # 离线分支：今日尚未判为通过，按间隔重复提醒
    if g_login_checked_date == today:
        return
    t = time.time()
    if t - g_login_last_alert >= WECOM_RECHECK_MIN * 60:
        g_login_last_alert = t
        log("登录自检失败(离线): %s" % detail, "ERR")
        wecom_notify(_login_msg("未登录/异常! " + detail + " (母账号信号无法发出)", ts))

# ============================== 主驱动 ==============================
def _dispatch():
    if not g_inited:
        return
    scan_new_deals()
    _maybe_daily_login_check()      # 每交易日 09:15 起做一次登录自检(企业微信告警)
    # 心跳
    global g_last_hb
    now = time.time()
    if now - g_last_hb >= 1800:
        g_last_hb = now
        log("心跳: 运行正常, 已记成交 %d 笔" % len(g_seen_trades))

def on_timer(ContextInfo):
    """run_time 100ms 定时回调(主驱动)。"""
    global g_ctx
    g_ctx = ContextInfo
    try:
        _dispatch()
    except Exception as e:
        log("定时器异常 %s" % e, "ERR")

# ============================== iQuant 框架函数 ==============================
def init(ContextInfo):
    global g_ctx, g_inited, g_last_hb
    g_ctx = ContextInfo
    log("=" * 50)
    log("母账号信号端启动")
    log("账号=%s 标签=%s 中转=%s" % (ACCOUNT_ID, SIGNAL_TAG, RELAY_URL))
    try:
        ContextInfo.set_account(ACCOUNT_ID)
    except Exception as e:
        log("set_account 异常 %s" % e, "ERR")

    # 启动基线：把现有成交全部记为"已见"，避免重启补发历史单
    try:
        deals = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "DEAL")
        for d in (deals or []):
            tid = str(safe(d, "m_strTradeID", "") or "")
            if tid:
                g_seen_trades.add(tid)
        log("启动基线: 已忽略历史成交 %d 笔(只发实时新单)" % len(g_seen_trades))
    except Exception as e:
        log("读取历史成交异常 %s" % e, "ERR")

    # 后台发送线程
    t = threading.Thread(target=_sender_loop)
    t.setDaemon(True)
    t.start()

    # 100ms 定时器(根治断信号的关键)
    try:
        ContextInfo.run_time("on_timer", "%dnMilliSecond" % POLL_INTERVAL_MS,
                             "2000-01-01 00:00:00")
        log("已注册 %dms 定时器" % POLL_INTERVAL_MS)
    except Exception as e:
        log("run_time 注册失败(将仅靠 handlebar 驱动): %s" % e, "ERR")

    g_last_hb = time.time()
    g_inited = True
    log("初始化完成，开始监听成交...")

def handlebar(ContextInfo):
    """备用驱动：若 run_time 不可用，靠行情 tick 也能跑(节流到~100ms)。"""
    global g_ctx, g_last_drive
    g_ctx = ContextInfo
    try:
        if not ContextInfo.is_last_bar():
            return
    except Exception:
        pass
    now = time.time()
    if now - g_last_drive < POLL_INTERVAL_MS / 1000.0:
        return
    g_last_drive = now
    try:
        _dispatch()
    except Exception as e:
        log("handlebar 异常 %s" % e, "ERR")

def stop(ContextInfo):
    global g_stop
    g_stop = True
    log("策略停止")
