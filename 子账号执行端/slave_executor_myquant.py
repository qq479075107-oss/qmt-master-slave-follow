# coding=utf-8
"""
================================================================================
        子母账号跟单系统 · 子账号端 (跟单执行) · 掘金量化(MyQuant/gm3) 版  v3.4-gm
================================================================================
平台   : 掘金量化 gm3 (myquant.cn) Python 策略, 实盘/仿真运行
作用   : 后台线程 50ms 轮询云端中转拉母账号信号 -> 策略线程(timer)按"跟单比例"折算
         本账号下单量。买入采用【分层下单】(对手一价先吃 -> 撤残 -> 市价/限价补缺口 ->
         限时重试), 买入前复查本账号持仓, 按"目标-现持"差额下单防多买。

★本文件是 QMT(国信 iQuant) 子端 v3.4 的【掘金完整复刻】。业务逻辑(跟单比例/权重微调/
  差额下单/分层下单/就近取整卖出/新鲜度/防重复/企业微信登录自检/增量游标不丢单)全部一致,
  只把"交易/行情/账户"这一层从 QMT API 换成掘金 gm3 API。中转协议(/pull /health)不变,
  所以【母账号端和信号中转服务器都不用改】, 母端仍跑 QMT。

--------------------------------------------------------------------------------
QMT -> 掘金 接口映射(均在掘金官方文档中核对):
  下单      passorder(23/24,1101,...,prType,price,vol,...)
            -> order_volume(symbol, volume, side, order_type, position_effect, price)
  撤单      cancel(orderSysID,...)
            -> order_cancel([{'cl_ord_id':..,'account_id':..}])
  账户资金  get_trade_detail_data(acc,'STOCK','ACCOUNT')  (m_dBalance/m_dAvailable)
            -> get_cash()                                  (nav/available)
  持仓      get_trade_detail_data(...,'POSITION')
            -> get_positions()   (symbol/volume/available/market_value/vwap)
  委托      get_trade_detail_data(...,'ORDER')   -> get_orders()
  成交      get_trade_detail_data(...,'DEAL')    -> get_execution_reports()
  实时行情  ContextInfo.get_full_tick([code])
            -> current([symbol])  (price / quotes.ask_p/bid_p / upper_limit / lower_limit)
  涨跌停    get_instrumentdetail 的 UpStopPrice/DownStopPrice
            -> current() 的 upper_limit / lower_limit
  100ms驱动 ContextInfo.run_time('100nMilliSecond', ...)
            -> timer(timer_func, period=100, start_delay=0)   (period 单位=毫秒)

三处必须做的平台差异适配(不是照抄, 见下详解):
  [G1] 代码格式转换: 母端信号里的 code 是 QMT 格式(600000.SH / 000001.SZ),
       掘金所有 API 用 SHSE.600000 / SZSE.000001。全程内部转成掘金格式, 见 to_gm()。
  [G2] 防重复机制适配: 掘金 order_volume 【不支持自设委托号】(cl_ord_id 由系统生成、
       下单后返回), 没有 QMT 的 m_strRemark(投资备注) 可回流。所以复刻为:
         (1) 进程内 g_seen_tid 按 trade_id 去重(与 QMT 同, 主防线);
         (2) 下单时【捕获 order_volume 返回的 cl_ord_id】存入 g_tid_clord 映射,
             用于进程内精确复查 + 分层撤单(替代 QMT 按 m_strRemark 找 sysid);
         (3) 跨重启防重复靠【游标基线对齐 head_seq + 60s 信号 TTL】—— 这本就是原系统
             "盘中重启不重发历史"的既有设计, 掘金侧天然继承;
         (4) 可选的"代码+方向+时间窗"近似复查(DUP_LOOKBACK_SEC>0 时启用), 正是原
             说明文档第 10 节所述的"券商不回流 uoid 时的降级方案"。默认关(避免误杀母
             账号对同一只票的合法多次买入)。
  [G3] 保护价/即成剩撤: 掘金市价单 price 传 0 即可(不存在 QMT 传 -1 的废单坑)。
       "把滑点关进笼子"改用【限价单挂在 参考价±IOC_PROTECT_PCT, 夹涨跌停】实现, 语义
       等价; IOC_PROTECT_PCT=0 则买入侧用市价单(即时成交剩余撤销、吃光可成交档、最不漏单)。
       分层的对手价腿用限价挂当前卖一(与 QMT 同)。

四道防线(与 QMT 版一致, 确保不丢单):
  (1) 时间驱动 timer(period=100ms) 每 100ms 必触发, 与行情 tick 无关, 冷门时段照跑。
  (2) 缓存+单调游标: 增量拉取(after=seq), 漏拉/超时/重启下次自动补齐, 不丢。
  (3) 幂等去重: 按 trade_id 去重, 重复信号不重复下单。
  (4) 收发分离: HTTP 在后台线程, 交易在策略线程(timer 回调), 互不阻塞。
       ★掘金铁律同 QMT: 交易 API(order_volume/order_cancel) 只能在策略线程调用,
         后台拉取线程绝不碰交易 API, 只做 HTTP 入队。

【跟单比例 FOLLOW_RATIO】买入目标市值 = 母账号该股目标权重 × (本账号总资产 × FOLLOW_RATIO)
【权重微调 FOLLOW_WEIGHT_MULT】实际买入目标权重 = 母权重 × 本系数(默认1.0), 仅影响买入。
【与母账号配对】SIGNAL_TAG 必须与母账号完全一致。

【运行方式】把本文件放到掘金终端的策略里以【实盘/仿真】运行(不是回测! timer/current 在
  回测里行为不对或无效, 与 QMT 的 run_time 同理)。交易账户在掘金终端"交易账户"里绑定,
  ACCOUNT_ID 可留空用终端默认账户; 多账户时填掘金账户ID做区分。
================================================================================
"""

from __future__ import print_function, absolute_import

import json
import time
import threading
import urllib.request
import urllib.error
import urllib.parse
from datetime import datetime

try:
    import queue as _queue
except Exception:            # py2 兜底(掘金一般是 py3)
    import Queue as _queue

# 掘金 API: enums/交易函数用 *, 另用 _gm 做"函数名可能因版本不同"的稳健取用
from gm.api import *          # noqa: F401,F403  (order_volume/current/get_cash/timer/run/set_token 等)
import gm.api as _gm          # 通过 getattr 兼容 get_execution_reports / get_trades 等命名差异

# ============================== 配置区(改这里) ==============================
# --- 掘金运行必需(在掘金终端里运行时, strategy_id/token 由终端注入, 本地IDE运行才需要填) ---
STRATEGY_ID  = ""                            # 掘金策略ID(终端运行可留空; 本地IDE运行须填)
GM_TOKEN     = ""                            # 掘金 token(终端运行可留空; 本地IDE运行须填)
GM_SERV_ADDR = ""                            # 终端服务地址, 一般留空用默认(如需: "127.0.0.1:7001")

# --- 账户 ---
ACCOUNT_ID   = ""                            # ★掘金交易账户ID。留空=用终端绑定的默认账户(推荐单账户)
                                             #   多账户终端里想指定某个账户时填其账户ID。

# --- 中转(与 QMT 版完全一致, 母端不用改) ---
RELAY_URL    = "http://YOUR_RELAY_PUBLIC_IP:6688"  # ★云端中转地址(IP:端口)
PULL_PATH    = "/pull"                        # 拉取端点
HEALTH_PATH  = "/health"                      # 健康/取 head_seq

SIGNAL_TAG   = "SVW子母跟单_01组"            # ★配对标签(子母必须一字不差一致!)
STRATEGY_NAME = "子账号01_掘金"               # 策略名(仅用于日志/告警显示)

FOLLOW_RATIO = 1.0          # ★跟单比例: 1.0=满仓基准  0.5=半仓基准
FOLLOW_WEIGHT_MULT = 1.0    # ★跟单权重微调系数(默认 1.0=不调整)。仅作用于【买入】目标权重:
                            #   实际目标权重 = 母权重 × FOLLOW_WEIGHT_MULT。卖出按持仓数量比例, 不受影响。
ORDER_MODE   = "BEST_5"     # ★下单方式, 见 SUPPORTED_MODES

POLL_INTERVAL_MS = 100      # 执行驱动(timer)间隔(毫秒)。策略线程节奏, 不建议更快。
PULL_INTERVAL_MS = 50       # ★网络拉取线程间隔(毫秒), 比执行驱动更快抓信号, 降低跟单延迟。
PULL_LIMIT       = 200      # 单次最多拉取条数
PULL_TIMEOUT_SEC = 3        # 拉取超时
PULL_FAIL_WARN_AT = 20      # ★连续失败多少次才提示一次(默认不打超时日志, 持续异常才报一次)
SIGNAL_TTL_SEC   = 60       # 只执行 N 秒内的新信号
MIN_BUY_AMOUNT   = 0        # 最小买入金额阈值(0=不限; 可设如 1000 过滤碎单)
DEBUG = True

# ---- 分层下单(对手一价先吃 -> 撤残 -> 市价/限价补缺口 -> 限时重试), 仅对 BEST_5/MARKET_IOC 生效 ----
LAYERED_BUY        = True   # True=分层下单(推荐); False=退回"一次性市价即成"
LIMIT_WAIT_SEC     = 1      # 对手价挂单后等几秒再撤("1秒内没成就撤")
CANCEL_SETTLE_SEC  = 0.6    # 撤单后等几秒确认撤掉再补缺口(防两单并存重复买)
IOC_SETTLE_SEC     = 1      # 补缺口腿发出后等几秒看成交, 再决定是否重试
COOLDOWN_SEC       = 3      # 两轮之间冷却
MAX_ROUNDS         = 2      # 最多几轮(每轮=对手价->撤->补缺口)
REBUY_DEADLINE_SEC = 30     # 总超时: 距首次下单超过这么久彻底放弃(兜底)
REBUY_ALERT        = True   # "补满/放弃"时发一条企业微信
# 补缺口腿的【价格上限/滑点笼子】。>0: 用限价单挂在 参考价×(1±pct) 并夹涨跌停(把滑点关进笼子);
#   实际按盘口逐档成交, 残量由状态机撤掉(等价 QMT 的"即成剩撤+保护价")。
# =0: 买入侧用市价单(即时成交剩余撤销、吃光可成交档、最不漏单)。
IOC_PROTECT_PCT    = 0.02   # 默认 2%
INSTR_CACHE_TTL    = 5      # 行情(涨跌停/盘口)本地缓存秒数, 降低 current() 调用频率

# 下单方式表(掘金实现)。市价类走 order_type=市价(price=0); 限价类走 order_type=限价(price=计算值)。
#   BEST_5         最优五档即成(市价即成剩撤/或限价夹保护价, 立即成交, 推荐)
#   OPPONENT_PRICE 对手价(买用卖一/卖用买一) 限价
#   OWN_PRICE      己方一档挂单                限价
#   LATEST_PRICE   最新价                      限价
#   MARKET_IOC     市价即成剩撤(等同 BEST_5)
#   FIXED_PLUS     固定加价  买+0.01 卖-0.01   限价
#   PERCENT_PLUS   百分比加价 买+0.1% 卖-0.1%  限价
SUPPORTED_MODES = ("BEST_5", "OPPONENT_PRICE", "OWN_PRICE", "LATEST_PRICE",
                   "MARKET_IOC", "FIXED_PLUS", "PERCENT_PLUS")

# ============================== 企业微信告警配置(改这里) ==============================
WECOM_ENABLE        = True
WECOM_WEBHOOK       = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=改成你的KEY"  # ★换成你群机器人的key
WECOM_CHECK_HHMM    = "09:15"      # 每个交易日此刻做一次登录自检(建议设成你必定已登录的时间)
WECOM_RECHECK_MIN   = 10           # 若离线, 每隔多少分钟再提醒一次(直到恢复)
WECOM_PUSH_ON_OK    = False        # True=在线也推一条心跳; False=仅异常才推
WECOM_SKIP_WEEKEND  = True         # 周六/周日不检测
WECOM_ACCOUNT_LABEL = "子账号01"   # 告警里显示的账号别名

# ============================== 下单前防重复配置(改这里) ==============================
DUP_CHECK_BROKER    = True         # 下单前查"自己的委托+成交"再确认这条信号没下过
DUP_LOOKBACK_SEC    = 0            # 0=仅用进程内 cl_ord_id 映射精确匹配(推荐, 不会误杀);
                                   # >0=额外启用"代码+方向"在最近N秒内的近似匹配(跨重启多一层保险,
                                   #     但可能误杀母账号对同一只票的合法快速多次买入, 谨慎开启)
# 掘金委托状态: 1已报 2部成 3全成 5已撤 8已拒。QMT 里只有"57废单"不算下过 -> 掘金对应"8已拒"。
DEAD_ORDER_STATUS   = (8,)         # 这些委托状态不算"已下过"(8=已拒/废单)。想让"已撤"也允许补单可加 5。

# ============================== 掘金枚举常量(用数值, 避免版本命名差异; 文档已核对) ==============================
GM_SIDE_BUY   = 1          # 买
GM_SIDE_SELL  = 2          # 卖
GM_OT_LIMIT   = 1          # 限价单
GM_OT_MARKET  = 2          # 市价单
GM_PE_OPEN    = 1          # 开仓(A股买入)
GM_PE_CLOSE   = 2          # 平仓(A股卖出)
# 委托状态(用于复查/撤单判断)
GM_OS_NEW        = 1
GM_OS_PART       = 2
GM_OS_FILLED     = 3
GM_OS_CANCELED   = 5
GM_OS_REJECTED   = 8
GM_TERMINAL_ST   = (GM_OS_FILLED, GM_OS_CANCELED, GM_OS_REJECTED)   # 终态, 不用撤

# ============================== 全局状态 ==============================
g_ctx        = None
g_cursor     = 0             # 增量拉取游标(seq)
g_cursor_set = False
g_recv_q     = _queue.Queue()
g_seen_tid   = set()         # 已处理成交编号(进程内幂等, 主防线)
g_tid_clord  = {}            # trade_id -> [cl_ord_id, ...]  下单时捕获, 用于精确复查+撤单
g_stop       = False
g_inited     = False
g_last_hb    = 0
g_pull_fail_streak = 0
g_followups  = []            # 分层下单状态机待办
g_quote_cache = {}           # gm_symbol -> (ts, quote_dict)

# ============================== 日志 ==============================
def log(msg, lv="INFO"):
    # 同时打印到控制台与掘金日志系统(gm 的 log 是对象, 用其方法; 失败则仅 print)
    line = "[子-掘金][%s][%s] %s" % (lv, datetime.now().strftime("%H:%M:%S"), msg)
    print(line)
    try:
        m = {"INFO": "info", "DBG": "info", "WARN": "warning", "ERR": "error"}.get(lv, "info")
        getattr(_gm.log, m)(line)      # gm.api.log.info(...) 之类; 不存在则忽略
    except Exception:
        pass

def dbg(msg):
    if DEBUG:
        log(msg, "DBG")

def _field(obj, names, default=None):
    """从 dict 或对象里按候选字段名列表取第一个非 None 值(兼容掘金不同版本返回 dict 或对象)。"""
    if obj is None:
        return default
    if isinstance(names, str):
        names = [names]
    for nm in names:
        v = None
        try:
            if isinstance(obj, dict):
                v = obj.get(nm, None)
            else:
                v = getattr(obj, nm, None)
        except Exception:
            v = None
        if v is not None:
            return v
    return default

# ============================== 代码/市场(QMT<->掘金 格式转换) ==============================
def market_of(code):
    """从任意格式代码判交易所后缀 SH/SZ。支持 600000.SH / SHSE.600000 / 600000。"""
    s = str(code or "").upper()
    if "." in s:
        a, b = s.split(".", 1)
        if b in ("SH", "SZ"):
            return b
        if a in ("SHSE", "SSE"):
            return "SH"
        if a == "SZSE":
            return "SZ"
        # 形如 SHSE.600000 已在上面处理; 其它按裸代码首位
        s = b
    c = s[:1]
    if c in ("6", "5", "9"):
        return "SH"
    return "SZ"

def bare_of(code):
    """取 6 位裸代码。支持 600000.SH / SHSE.600000 / 600000。"""
    s = str(code or "")
    if "." in s:
        a, b = s.split(".", 1)
        # QMT 格式裸代码在前(600000.SH); 掘金格式裸代码在后(SHSE.600000)
        if a.isalpha():          # SHSE / SZSE 在前
            return b
        return a
    return s

def to_gm(code):
    """★[G1] 统一转成掘金格式 SHSE.600000 / SZSE.000001。母端推的是 QMT 格式 600000.SH。"""
    if not code:
        return ""
    s = str(code).upper()
    if s.startswith("SHSE.") or s.startswith("SZSE."):
        return s
    bare = bare_of(s)
    return ("SHSE." if market_of(s) == "SH" else "SZSE.") + bare

# ============================== 掘金查询封装(稳健取用, 兼容命名/签名差异) ==============================
def _call_maybe_account(func_names, **base_kw):
    """按候选函数名依次尝试; 先带 account/account_id 参数, 失败(TypeError)再不带。
       func_names: 候选函数名列表(如 ['get_execution_reports','get_trades'])。"""
    for nm in func_names:
        f = getattr(_gm, nm, None)
        if f is None:
            continue
        # 先尝试带账户参数(两种常见参数名)
        if ACCOUNT_ID:
            for kwname in ("account", "account_id"):
                try:
                    return f(account=ACCOUNT_ID, **base_kw) if kwname == "account" \
                        else f(account_id=ACCOUNT_ID, **base_kw)
                except TypeError:
                    continue
                except Exception as e:
                    dbg("%s 调用异常(带账户): %s" % (nm, e))
                    break
        # 不带账户参数
        try:
            return f(**base_kw)
        except Exception as e:
            dbg("%s 调用异常: %s" % (nm, e))
            continue
    return None

def _q_cash():
    return _call_maybe_account(["get_cash"])

def _q_positions():
    res = _call_maybe_account(["get_positions"])
    if res is not None:
        return res
    # 兜底: context.account().positions()
    try:
        if g_ctx is not None:
            acc = g_ctx.account(ACCOUNT_ID) if ACCOUNT_ID else g_ctx.account()
            return acc.positions()
    except Exception as e:
        dbg("context.account().positions() 兜底异常: %s" % e)
    return None

def _q_orders():
    return _call_maybe_account(["get_orders"])

def _q_execrpts():
    # 掘金实测符号是 get_execution_reports; 文档 prose 又写 get_trades, 两者都试
    return _call_maybe_account(["get_execution_reports", "get_trades"])

# ============================== 账户/持仓/行情 ==============================
def get_total_asset():
    """总资产/净值。掘金 get_cash: nav(净值/总资产) 优先, 兜底 total_asset。"""
    try:
        c = _q_cash()
        if c is None:
            return 0.0
        if isinstance(c, (list, tuple)) and c:
            c = c[0]
        return float(_field(c, ["nav", "total_asset"], 0) or 0)
    except Exception as e:
        dbg("查总资产异常 %s" % e)
    return 0.0

def get_avail_cash():
    """可用资金。掘金 get_cash: available 优先, 兜底 available_cash。"""
    try:
        c = _q_cash()
        if c is None:
            return 0.0
        if isinstance(c, (list, tuple)) and c:
            c = c[0]
        return float(_field(c, ["available", "available_cash"], 0) or 0)
    except Exception as e:
        dbg("查可用资金异常 %s" % e)
    return 0.0

def get_position(gm_symbol):
    """返回 (持仓量, 可用量, 市值, 成本价)。gm_symbol 为掘金格式 SHSE.600000。
       掘金持仓字段: volume / available(或available_volume) / market_value / vwap(或average_price/cost)。
       只取多头(side=1); 忽略空头。"""
    try:
        plist = _q_positions()
        for p in (plist or []):
            sym = str(_field(p, ["symbol"], ""))
            if sym != gm_symbol:
                continue
            side = _field(p, ["side"], 1)
            try:
                if int(side) == 2:   # 空头跳过(股票一般无)
                    continue
            except Exception:
                pass
            vol = int(_field(p, ["volume"], 0) or 0)
            avail = int(_field(p, ["available", "available_volume", "available_now"], 0) or 0)
            mv = float(_field(p, ["market_value"], 0) or 0)
            cost = float(_field(p, ["vwap", "average_price", "price"], 0) or 0)
            return vol, avail, mv, cost
    except Exception as e:
        dbg("查持仓异常 %s" % e)
    return 0, 0, 0.0, 0.0

def _parse_quotes(q):
    """把掘金 quotes 解析成 (asks[], bids[]) 两个价格列表。兼容两种结构:
       A) dict-of-lists: {'ask_p':[...], 'bid_p':[...], ...}
       B) list-of-levels: [{'ask_p':..,'bid_p':..}, {...}, ...]
    """
    asks, bids = [], []
    if not q:
        return asks, bids
    try:
        if isinstance(q, dict):
            asks = [float(x or 0) for x in (q.get("ask_p") or [])]
            bids = [float(x or 0) for x in (q.get("bid_p") or [])]
        elif isinstance(q, (list, tuple)):
            for lvl in q:
                ap = _field(lvl, ["ask_p"], None)
                bp = _field(lvl, ["bid_p"], None)
                if ap is not None:
                    asks.append(float(ap or 0))
                if bp is not None:
                    bids.append(float(bp or 0))
    except Exception:
        pass
    return asks, bids

def get_quote(gm_symbol):
    """取实时快照(带短缓存)。返回 {'last','ask':[..],'bid':[..],'up','down'}; 失败返回空 dict。
       ★掘金用 current([symbol]) 拿最新价/五档/涨跌停(实时模式全字段有效)。"""
    now = time.time()
    c = g_quote_cache.get(gm_symbol)
    if c and now - c[0] < INSTR_CACHE_TTL:
        return c[1]
    out = {}
    try:
        data = current(symbols=[gm_symbol])
        d = None
        if isinstance(data, (list, tuple)):
            for it in data:
                if str(_field(it, ["symbol"], "")) == gm_symbol:
                    d = it
                    break
            if d is None and data:
                d = data[0]
        elif isinstance(data, dict):
            d = data
        if d is not None:
            out["last"] = float(_field(d, ["price"], 0) or 0)
            out["up"] = float(_field(d, ["upper_limit"], 0) or 0)
            out["down"] = float(_field(d, ["lower_limit"], 0) or 0)
            asks, bids = _parse_quotes(_field(d, ["quotes"], None))
            out["ask"] = asks
            out["bid"] = bids
    except Exception as e:
        dbg("取行情异常 %s" % e)
    g_quote_cache[gm_symbol] = (now, out)
    return out

def get_ref_price(gm_symbol, fallback):
    """取参考价: 最新价 -> 卖一 -> 信号价。用于折算股数。"""
    q = get_quote(gm_symbol)
    last = q.get("last", 0)
    if last and last > 0:
        return last
    asks = [p for p in (q.get("ask") or []) if p and p > 0]
    if asks:
        return asks[0]
    return float(fallback or 0)

def get_instrument_info(gm_symbol):
    """涨停价/跌停价/最小变价单位/是否可交易。
       ★掘金无 QMT 那种干净的 IsTrading 字段, 停牌判断用最佳努力启发式:
         交易时段内 current() 拿不到有效价且无买卖盘 -> 判可能停牌(tradable=False);
         其余情况(能拿到价或盘口)-> 可交易(True); 完全查不到 -> None(从宽放行, 绝不漏跟)。
       tick: A股股票最小变价单位固定 0.01。"""
    q = get_quote(gm_symbol)
    up = q.get("up", 0.0) or 0.0
    down = q.get("down", 0.0) or 0.0
    last = q.get("last", 0.0) or 0.0
    asks = [p for p in (q.get("ask") or []) if p and p > 0]
    bids = [p for p in (q.get("bid") or []) if p and p > 0]
    tradable = None
    if last > 0 or asks or bids:
        tradable = True
    elif q:                      # 拿到了快照但价和盘口都空 -> 交易时段大概率停牌
        if _in_trading_session():
            tradable = False
    return {"tradable": tradable, "up": float(up), "down": float(down), "tick": 0.01}

def _in_trading_session():
    """粗略判断当前是否在 A 股连续竞价时段(仅用于停牌启发式, 不必精确)。"""
    hm = datetime.now().strftime("%H:%M")
    return ("09:30" <= hm <= "11:30") or ("13:00" <= hm <= "15:00")

def _round_to_tick(px, tick):
    if tick and tick > 0:
        return round(round(px / tick) * tick, 2)
    return round(px, 2)

def _protect_price(gm_symbol, is_buy, ref):
    """补缺口腿的【价格上限/下限】(限价单用)。只是价格上限, 实际按盘口逐档成交。
       IOC_PROTECT_PCT>0: 用 参考价×(1±pct) 当上限, 再夹涨跌停、对齐最小变价单位(把滑点关进笼子)。
       IOC_PROTECT_PCT=0 或无参考价: 用涨停价(买)/跌停价(卖); 取不到再用盘口/参考价兜底。"""
    info = get_instrument_info(gm_symbol)
    up, down, tick = info["up"], info["down"], info["tick"]
    if IOC_PROTECT_PCT and ref and ref > 0:
        px = ref * (1 + IOC_PROTECT_PCT) if is_buy else ref * (1 - IOC_PROTECT_PCT)
    else:
        px = up if is_buy else down
        if px <= 0:
            q = get_quote(gm_symbol)
            if is_buy:
                asks = [p for p in (q.get("ask") or []) if p and p > 0]
                px = max(asks) if asks else (ref * 1.02 if ref > 0 else 0)
            else:
                bids = [p for p in (q.get("bid") or []) if p and p > 0]
                px = min(bids) if bids else (ref * 0.98 if ref > 0 else 0)
    if is_buy and up > 0:
        px = min(px, up)
    if (not is_buy) and down > 0:
        px = max(px, down)
    px = _round_to_tick(px, tick)
    return max(px, 0.01)

# ============================== 下单参数构造(掘金) ==============================
def build_order_args(gm_symbol, is_buy, ref_price):
    """返回 (order_type, price)。
       市价即成(BEST_5/MARKET_IOC 且 IOC_PROTECT_PCT=0) -> (市价, 0)。
       其余 -> (限价, 计算后的限价)。"""
    mode = ORDER_MODE if ORDER_MODE in SUPPORTED_MODES else "BEST_5"
    if mode in ("BEST_5", "MARKET_IOC"):
        if IOC_PROTECT_PCT and IOC_PROTECT_PCT > 0:
            return GM_OT_LIMIT, _protect_price(gm_symbol, is_buy, ref_price)   # 限价夹保护价
        return GM_OT_MARKET, 0                                                  # 市价即成剩撤
    if mode == "OPPONENT_PRICE":
        q = get_quote(gm_symbol)
        if is_buy:
            asks = [p for p in (q.get("ask") or []) if p and p > 0]
            px = asks[0] if asks else ref_price
        else:
            bids = [p for p in (q.get("bid") or []) if p and p > 0]
            px = bids[0] if bids else ref_price
        return GM_OT_LIMIT, _round_to_tick(px, 0.01)
    if mode == "OWN_PRICE":
        q = get_quote(gm_symbol)
        if is_buy:
            bids = [p for p in (q.get("bid") or []) if p and p > 0]
            px = bids[0] if bids else ref_price
        else:
            asks = [p for p in (q.get("ask") or []) if p and p > 0]
            px = asks[0] if asks else ref_price
        return GM_OT_LIMIT, _round_to_tick(px, 0.01)
    if mode == "LATEST_PRICE":
        return GM_OT_LIMIT, _round_to_tick(ref_price, 0.01)
    if mode == "FIXED_PLUS":
        px = ref_price + 0.01 if is_buy else ref_price - 0.01
        return GM_OT_LIMIT, round(max(px, 0.01), 2)
    if mode == "PERCENT_PLUS":
        px = ref_price * (1.001 if is_buy else 0.999)
        return GM_OT_LIMIT, _round_to_tick(max(px, 0.01), 0.01)
    # 兜底市价即成
    return GM_OT_MARKET, 0

# ============================== 掘金下单/撤单原子操作 ==============================
def _extract_clords(ret):
    """从 order_volume 返回值里抽出 cl_ord_id 列表(返回可能是 dict 或 list[dict])。"""
    out = []
    try:
        seq = ret if isinstance(ret, (list, tuple)) else [ret]
        for o in seq:
            cid = _field(o, ["cl_ord_id", "clOrdId"], None)
            if cid:
                out.append(str(cid))
    except Exception:
        pass
    return out

def _remember_clords(tid, clords):
    if not tid or not clords:
        return
    lst = g_tid_clord.setdefault(tid, [])
    for c in clords:
        if c not in lst:
            lst.append(c)

def _gm_order(gm_symbol, side, volume, order_type, price, tid, tag):
    """统一掘金下单。返回 (ok, [cl_ord_id...])。捕获 cl_ord_id 存 g_tid_clord[tid]。"""
    if volume <= 0:
        return False, []
    pe = GM_PE_OPEN if side == GM_SIDE_BUY else GM_PE_CLOSE
    kw = {}
    if ACCOUNT_ID:
        kw["account"] = ACCOUNT_ID
    try:
        ret = order_volume(symbol=gm_symbol, volume=int(volume), side=side,
                           order_type=order_type,
                           position_effect=pe,
                           price=float(price or 0), **kw)
        clords = _extract_clords(ret)
        _remember_clords(tid, clords)
        return True, clords
    except TypeError:
        # 某些版本不接受 account 关键字 -> 去掉重试
        try:
            ret = order_volume(symbol=gm_symbol, volume=int(volume), side=side,
                               order_type=order_type, position_effect=pe,
                               price=float(price or 0))
            clords = _extract_clords(ret)
            _remember_clords(tid, clords)
            return True, clords
        except Exception as e:
            log("order_volume 失败 %s(%s): %s" % (gm_symbol, tag, e), "ERR")
            return False, []
    except Exception as e:
        log("order_volume 失败 %s(%s): %s" % (gm_symbol, tag, e), "ERR")
        return False, []

def _cancel_by_clord(cl_ord_id):
    """按 cl_ord_id 撤单。掘金 order_cancel 接受 dict 或 list[dict]。"""
    if not cl_ord_id:
        return False
    wait = {"cl_ord_id": cl_ord_id}
    if ACCOUNT_ID:
        wait["account_id"] = ACCOUNT_ID
    try:
        order_cancel([wait])
        return True
    except Exception as e:
        # 兼容文档 prose 的 cancel_order(cl_ord_id) 命名
        try:
            f = getattr(_gm, "cancel_order", None)
            if f:
                f(cl_ord_id)
                return True
        except Exception:
            pass
        log("撤单失败 cl_ord_id=%s: %s" % (cl_ord_id, e), "ERR")
    return False

def _order_left_by_clord(cl_ord_id):
    """查某 cl_ord_id 委托的 (剩余量, 状态)。查不到返回 (0, None)。"""
    try:
        orders = _q_orders()
    except Exception as e:
        dbg("查委托(撤单用)异常 %s" % e)
        return 0, None
    for o in (orders or []):
        if str(_field(o, ["cl_ord_id", "clOrdId"], "")) == cl_ord_id:
            vol = int(_field(o, ["volume"], 0) or 0)
            filled = int(_field(o, ["filled_volume"], 0) or 0)
            st = _field(o, ["status"], None)
            try:
                st = int(st)
            except Exception:
                st = None
            return max(vol - filled, 0), st
    return 0, None

def _cancel_leg(fu):
    """撤掉分层某腿(fu['order_cl_ord_id'])里没成交的剩余。返回是否发出撤单。"""
    cid = fu.get("order_cl_ord_id", "")
    if not cid:
        return False
    left, st = _order_left_by_clord(cid)
    if st in GM_TERMINAL_ST:      # 已终态(全成/已撤/已拒), 不用撤
        return False
    if left <= 0 and st is not None:
        return False
    ok = _cancel_by_clord(cid)
    if ok:
        log("撤单 cl_ord_id=%s 剩余约%d" % (cid, left))
    return ok

# ============================== 防重复(复查委托/成交) ==============================
def _uoid_of(tid):
    """由 trade_id 生成稳定内部标识(掘金无投资备注可回流, 此处仅作日志/映射键用)。"""
    return "F%s" % (str(tid or "")[:24])

def _side_of_order(o):
    try:
        return int(_field(o, ["side"], 0) or 0)
    except Exception:
        return 0

def _rec_age_sec(o):
    """委托/成交距今秒数(用 created_at)。解析失败返回 0。"""
    try:
        t = _field(o, ["created_at", "updated_at"], None)
        if t is None:
            return 0.0
        if isinstance(t, datetime):
            return (datetime.now() - t).total_seconds()
        s = str(t)[:19].replace("T", " ")
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
        return (datetime.now() - dt).total_seconds()
    except Exception:
        return 0.0

def _broker_snapshot():
    """取本账号【当日委托 + 成交】各一份快照。某项失败则该项为 None(不参与判断)。"""
    orders, deals = None, None
    try:
        orders = _q_orders()
    except Exception as e:
        dbg("查委托异常 %s" % e)
    try:
        deals = _q_execrpts()
    except Exception as e:
        dbg("查成交异常 %s" % e)
    return orders, deals

def already_submitted(sig, snap, gm_symbol):
    """这条信号是否已在本账号下过单。
       (A) 精确: 用进程内记录的 cl_ord_id(g_tid_clord[tid]) 在委托/成交里找到且非废单 -> 已下过。
       (B) 近似(可选, DUP_LOOKBACK_SEC>0): 同裸代码+同方向且在时间窗内 -> 判已下过
           (跨重启多一层保险, 但可能误杀母账号对同股的合法多次买入, 默认关)。
       查询失败 -> 一律放行(g_seen_tid 才是首道幂等防线)。"""
    if not DUP_CHECK_BROKER or not snap:
        return False
    tid = str(sig.get("trade_id", "") or "")
    orders, deals = snap
    want_side = GM_SIDE_BUY if str(sig.get("action", "")).upper() == "BUY" else GM_SIDE_SELL

    # (A) 精确: 本进程下过单 -> 有 cl_ord_id 记录, 在委托/成交里核对是否仍有效(非废单)
    my_clords = set(g_tid_clord.get(tid, []))
    if my_clords:
        for o in (orders or []):
            if str(_field(o, ["cl_ord_id", "clOrdId"], "")) in my_clords:
                st = _field(o, ["status"], None)
                try:
                    st = int(st)
                except Exception:
                    st = None
                if st in DEAD_ORDER_STATUS:
                    continue
                return True
        for dd in (deals or []):
            if str(_field(dd, ["cl_ord_id", "clOrdId"], "")) in my_clords:
                return True
        # 有记录但快照里查不到(可能刚下、回报未到) -> 也视为已下过, 防抖动重复
        return True

    # (B) 近似(可选): 代码+方向+时间窗
    win = DUP_LOOKBACK_SEC
    if win and win > 0:
        for o in (orders or []):
            if str(_field(o, ["symbol"], "")) != gm_symbol:
                continue
            if _side_of_order(o) != want_side:
                continue
            st = _field(o, ["status"], None)
            try:
                st = int(st)
            except Exception:
                st = None
            if st in DEAD_ORDER_STATUS:
                continue
            if _rec_age_sec(o) <= win:
                return True
        for dd in (deals or []):
            if str(_field(dd, ["symbol"], "")) != gm_symbol:
                continue
            if _side_of_order(dd) != want_side:
                continue
            if _rec_age_sec(dd) <= win:
                return True
    return False

# ============================== 信号执行(策略线程) ==============================
def _is_ioc_mode():
    return (ORDER_MODE if ORDER_MODE in SUPPORTED_MODES else "BEST_5") in ("BEST_5", "MARKET_IOC")

def _compute_buy_shares(gm_symbol, delta, ref):
    """把"还差的市值 delta"换成可下的整百股数(受可用资金约束)。返回 0 表示买不了。"""
    one_lot_val = ref * 100
    if delta <= one_lot_val:
        return 0
    avail_cash = get_avail_cash()
    spend = min(delta, avail_cash)
    if spend < one_lot_val:
        log("可用资金不足1手(可用%.0f 需%.0f) %s" % (avail_cash, one_lot_val, gm_symbol))
        return 0
    return int(spend / ref / 100) * 100

def exec_buy(sig):
    gm_symbol = to_gm(sig["code"])
    tid = str(sig.get("trade_id", "") or "")
    weight = float(sig.get("weight", 0) or 0)
    if weight <= 0:
        dbg("买入权重<=0, 跳过 %s" % gm_symbol)
        return
    if FOLLOW_WEIGHT_MULT != 1.0:
        eff = weight * FOLLOW_WEIGHT_MULT
        dbg("权重微调 %s: 母权重%.4f × %.3f = %.4f" % (gm_symbol, weight, FOLLOW_WEIGHT_MULT, eff))
        weight = eff
    total = get_total_asset()
    if total <= 0:
        log("子账号总资产=0, 无法买入 %s" % gm_symbol, "ERR")
        return

    info = get_instrument_info(gm_symbol)
    if info.get("tradable") is False:      # 明确停牌才拦; 查不到(None)从宽放行
        log("标的停牌/不可交易, 跳过买 %s" % gm_symbol, "WARN")
        return

    base = total * FOLLOW_RATIO
    target_value = weight * base
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(gm_symbol)
    ref = get_ref_price(gm_symbol, sig.get("price"))
    if ref <= 0:
        log("取不到有效价格, 跳过买入 %s" % gm_symbol, "ERR")
        return
    cur_value = cur_mv if cur_mv > 0 else cur_vol * ref
    delta = target_value - cur_value

    one_lot_val = ref * 100
    if delta <= one_lot_val:
        log("已达/超目标(目标%.0f 现值%.0f 差额%.0f<1手) 跳过买 %s" %
            (target_value, cur_value, delta, gm_symbol))
        return
    if MIN_BUY_AMOUNT > 0 and delta < MIN_BUY_AMOUNT:
        dbg("差额%.0f<最小买入额%.0f, 跳过 %s" % (delta, MIN_BUY_AMOUNT, gm_symbol))
        return

    if LAYERED_BUY and _is_ioc_mode():
        _start_layered_buy(gm_symbol, target_value, ref, sig.get("price"), tid)
    else:
        shares = _compute_buy_shares(gm_symbol, delta, ref)
        if shares <= 0:
            return
        ot, px = build_order_args(gm_symbol, True, ref)
        ok, _ = _gm_order(gm_symbol, GM_SIDE_BUY, shares, ot, px, tid, "跟买")
        if ok:
            log("跟买 %s 量%d (目标权重%.4f 目标市值%.0f 差额%.0f 参考价%.3f 委托价%.3f 方式%s)" %
                (gm_symbol, shares, weight, target_value, delta, ref, px, ORDER_MODE))

def exec_sell(sig):
    gm_symbol = to_gm(sig["code"])
    tid = str(sig.get("trade_id", "") or "")
    frac = float(sig.get("sell_fraction", 0) or 0)
    if frac <= 0:
        dbg("卖出比例<=0, 跳过 %s" % gm_symbol)
        return
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(gm_symbol)
    if cur_vol <= 0:
        dbg("本账号无持仓, 跳过卖 %s" % gm_symbol)
        return
    if cur_avail <= 0:
        log("持仓不可卖(T+1冻结) 跳过卖 %s" % gm_symbol, "WARN")
        return

    if frac >= 0.99:
        sell_shares = cur_avail                             # 清仓: 卖出全部可用(可含零股)
    else:
        # ★卖出按"持仓【数量】比例"折算(与市值无关), 就近取整到 100 股的倍数(v3.4 四舍五入)。
        #   旧版向下取整会系统性少卖; 现 int(比例×持仓/100 + 0.5)×100 就近取整。
        raw_f = frac * cur_vol
        sell_shares = int((raw_f / 100.0) + 0.5) * 100
        if sell_shares > cur_avail:                         # 封顶到可用, 封顶后向下取整保证整百
            sell_shares = (cur_avail // 100) * 100
        if sell_shares == 0 and raw_f >= 1.0 and cur_avail > 0 and (cur_avail % 100) != 0:
            sell_shares = cur_avail                          # 可用本身是零股 -> 直接清掉, 不留碎股
    if sell_shares <= 0:
        dbg("折算卖出量不足1手(比例%.4f 现持%d 可用%d) 跳过 %s" %
            (frac, cur_vol, cur_avail, gm_symbol))
        return
    remain_after = cur_avail - sell_shares
    if 0 < remain_after < 100 and frac < 0.99:
        sell_shares = cur_avail                              # 连零股尾巴一起卖, 避免新碎股

    ref = get_ref_price(gm_symbol, sig.get("price"))
    ot, px = build_order_args(gm_symbol, False, ref)
    ok, _ = _gm_order(gm_symbol, GM_SIDE_SELL, sell_shares, ot, px, tid, "跟卖")
    if ok:
        log("跟卖 %s 量%d (卖出比例%.4f 现持%d 可用%d 参考价%.3f 委托价%.3f 方式%s)" %
            (gm_symbol, sell_shares, frac, cur_vol, cur_avail, ref, px, ORDER_MODE))

# ============================== 分层下单状态机(对手价->撤->补缺口->重试) ==============================
def _layer_delta_shares(fu):
    """按"目标市值 - 当前持仓市值"算还要买的整百股数。每次用实时持仓重算, 已成交的不会重复买。"""
    ref = fu["ref"] or get_ref_price(fu["symbol"], fu["sig_price"]) or 0
    fu["ref"] = ref
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(fu["symbol"])
    cur_value = cur_mv if cur_mv > 0 else cur_vol * ref
    delta = fu["target_value"] - cur_value
    if ref <= 0 or delta <= ref * 100:
        return delta, 0
    return delta, _compute_buy_shares(fu["symbol"], delta, ref)

def _place_limit_leg(fu, tag):
    """本轮【对手一价限价腿】: 限价买在当前卖一。取不到卖一 -> 改走补缺口腿。"""
    delta, shares = _layer_delta_shares(fu)
    if shares <= 0:
        return False
    q = get_quote(fu["symbol"])
    asks = [p for p in (q.get("ask") or []) if p and p > 0]
    ask1 = asks[0] if asks else 0.0
    if ask1 > 0:
        ok, clords = _gm_order(fu["symbol"], GM_SIDE_BUY, shares, GM_OT_LIMIT,
                               _round_to_tick(ask1, 0.01), fu["tid"], tag)
        if ok:
            fu["order_cl_ord_id"] = clords[0] if clords else ""
            fu["stage"] = "limit_wait"
            fu["t_next"] = time.time() + LIMIT_WAIT_SEC
            log("%s %s 量%d 对手价(限价)%.3f (目标市值%.0f)" %
                (tag, fu["symbol"], shares, ask1, fu["target_value"]))
            return True
    return _place_ioc_leg(fu, tag.replace("对手价", "补缺口"))

def _place_ioc_leg(fu, tag):
    """本轮【补缺口腿】: 市价即成 或 限价夹保护价, 只补缺口。"""
    delta, shares = _layer_delta_shares(fu)
    if shares <= 0:
        return False
    ot, px = build_order_args(fu["symbol"], True, fu["ref"])
    ok, clords = _gm_order(fu["symbol"], GM_SIDE_BUY, shares, ot, px, fu["tid"], tag)
    if ok:
        fu["order_cl_ord_id"] = clords[0] if clords else ""
        fu["stage"] = "ioc_wait"
        fu["t_next"] = time.time() + IOC_SETTLE_SEC
        kind = "市价" if ot == GM_OT_MARKET else ("限价%.3f" % px)
        log("%s %s 量%d %s (目标市值%.0f 差额%.0f 参考价%.3f)" %
            (tag, fu["symbol"], shares, kind, fu["target_value"], delta, fu["ref"]))
        return True
    return False

def _layer_alert(gm_symbol, reason, ok, cur_mv, target_value, gap):
    head = "已补满" if ok else "未补满/已放弃"
    txt = ("【%s|%s】跟单补买%s\n股票: %s\n原因: %s\n当前市值: %.0f\n目标市值: %.0f\n缺口: %.0f"
           % (ROLE_NAME, WECOM_ACCOUNT_LABEL, head, gm_symbol, reason, cur_mv, target_value, gap))
    wecom_notify(txt)

def _finish_layer(fu, reason, ok):
    gm_symbol = fu["symbol"]
    _cancel_leg(fu)              # 收尾前撤掉本腿可能残留的挂单(限价补缺口腿会留残)
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(gm_symbol)
    lv = "INFO" if ok else "WARN"
    log("分层下单%s %s (%s 现持%d 市值%.0f 目标%.0f)" %
        ("完成" if ok else "结束", gm_symbol, reason, cur_vol, cur_mv, fu["target_value"]), lv)
    if REBUY_ALERT:
        gap = max(fu["target_value"] - (cur_mv if cur_mv > 0 else 0), 0.0)
        _layer_alert(gm_symbol, reason, ok, cur_mv, fu["target_value"], gap)

def _start_layered_buy(gm_symbol, target_value, ref, sig_price, tid):
    """开一只票的分层下单。同票已有在跑的待办则只抬高目标、不另起一套。"""
    for old in g_followups:
        if old["symbol"] == gm_symbol:
            old["target_value"] = max(old["target_value"], target_value)
            old["deadline"] = max(old["deadline"], time.time() + REBUY_DEADLINE_SEC)
            return
    fu = {"symbol": gm_symbol, "target_value": target_value, "ref": ref, "sig_price": sig_price,
          "tid": tid, "round": 1, "stage": "init", "t_next": 0.0,
          "order_cl_ord_id": "", "deadline": time.time() + REBUY_DEADLINE_SEC}
    if _place_limit_leg(fu, "跟买-对手价#1"):
        g_followups.append(fu)

def _process_followups():
    """状态机主循环(每个 dispatch tick 调一次)。缺口用实时持仓重算, deadline 兜底总超时。"""
    if not g_followups:
        return
    now = time.time()
    keep = []
    for fu in g_followups:
        if now < fu["t_next"]:
            keep.append(fu)
            continue
        gm_symbol = fu["symbol"]
        if now > fu["deadline"]:
            _finish_layer(fu, "总超时(%ds)未补满" % REBUY_DEADLINE_SEC, ok=False)
            continue
        if get_instrument_info(gm_symbol).get("tradable") is False:
            fu["t_next"] = now + 1.0
            keep.append(fu)
            continue
        st = fu["stage"]
        if st == "limit_wait":
            _cancel_leg(fu)                          # 撤掉对手价腿没成交的剩余
            fu["stage"] = "cancel_wait"
            fu["t_next"] = now + CANCEL_SETTLE_SEC
            keep.append(fu)
        elif st == "cancel_wait":
            delta, shares = _layer_delta_shares(fu)
            if shares <= 0:
                if delta <= (fu["ref"] or 0) * 100:
                    _finish_layer(fu, "对手价腿已买满", ok=True)
                else:
                    fu["t_next"] = now + 0.5
                    keep.append(fu)
            elif _place_ioc_leg(fu, "跟买-补缺口#%d" % fu["round"]):
                keep.append(fu)
            else:
                fu["t_next"] = now + 0.5
                keep.append(fu)
        elif st == "ioc_wait":
            delta, shares = _layer_delta_shares(fu)
            if delta <= (fu["ref"] or 0) * 100:
                _finish_layer(fu, "已买到目标权重", ok=True)
            elif fu["round"] < MAX_ROUNDS:
                _cancel_leg(fu)                      # 进下一轮前撤掉补缺口限价腿的残量
                fu["stage"] = "cooldown"
                fu["t_next"] = now + COOLDOWN_SEC
                keep.append(fu)
            else:
                _finish_layer(fu, "已达最大轮次(%d)仍差%.0f" % (MAX_ROUNDS, delta), ok=False)
        elif st == "cooldown":
            fu["round"] += 1
            if _place_limit_leg(fu, "跟买-对手价#%d" % fu["round"]):
                keep.append(fu)
            else:
                fu["t_next"] = now + 0.5
                keep.append(fu)
        else:
            pass
    g_followups[:] = keep

# ============================== 信号新鲜度 ==============================
def is_fresh(sig):
    st = str(sig.get("signal_time", "") or "")
    if not st:
        return True
    try:
        t = datetime.strptime(st, "%Y-%m-%d %H:%M:%S")
        age = (datetime.now() - t).total_seconds()
        if age > SIGNAL_TTL_SEC:
            log("信号过期(%.1fs>%ds) 丢弃 %s %s" %
                (age, SIGNAL_TTL_SEC, sig.get("action"), sig.get("code")), "WARN")
            return False
        return True
    except Exception:
        return True

# ============================== 拉取线程(后台, 只做 HTTP) ==============================
def _http_get_json(url):
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=PULL_TIMEOUT_SEC) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))

def _align_cursor():
    """启动基线: 游标对齐到当前 head_seq, 跳过历史积压信号(重启不重发历史 -> 也是跨重启防重复的一环)。"""
    global g_cursor, g_cursor_set
    try:
        data = _http_get_json(RELAY_URL + HEALTH_PATH)
        g_cursor = int(data.get("head_seq", 0) or 0)
        g_cursor_set = True
        log("游标基线对齐 head_seq=%d(跳过历史积压)" % g_cursor)
    except Exception as e:
        log("对齐 head_seq 失败(将从0拉取): %s" % e, "WARN")
        g_cursor = 0
        g_cursor_set = True

def _poll_loop():
    """后台线程: 增量拉取信号入队。只做 HTTP, 绝不碰交易 API。"""
    global g_cursor, g_pull_fail_streak
    if not g_cursor_set:
        _align_cursor()
    while not g_stop:
        try:
            qs = urllib.parse.urlencode({"tag": SIGNAL_TAG, "after": g_cursor, "limit": PULL_LIMIT})
            data = _http_get_json(RELAY_URL + PULL_PATH + "?" + qs)
            items = data.get("items", []) if isinstance(data, dict) else []
            for it in items:
                seq = int(it.get("seq", 0) or 0)
                if seq > g_cursor:
                    g_cursor = seq
                g_recv_q.put(it)
            if items:
                dbg("拉取到 %d 条, 游标->%d" % (len(items), g_cursor))
        except Exception as e:
            g_pull_fail_streak += 1
            if g_pull_fail_streak == PULL_FAIL_WARN_AT:
                log("连续 %d 次拉取失败(网络/中转异常?), 游标=%d 将自动补齐 (%s)"
                    % (g_pull_fail_streak, g_cursor, e), "WARN")
            time.sleep(PULL_INTERVAL_MS / 1000.0)
            continue
        else:
            if g_pull_fail_streak:
                if g_pull_fail_streak >= PULL_FAIL_WARN_AT:
                    log("拉取已恢复(此前连续失败 %d 次), 游标=%d" % (g_pull_fail_streak, g_cursor))
                g_pull_fail_streak = 0
        time.sleep(PULL_INTERVAL_MS / 1000.0)

# ============================== 企业微信告警(登录自检) ==============================
ROLE_NAME = "子账号(跟单执行端·掘金)"
g_login_checked_date = ""
g_login_last_alert   = 0.0

def _wecom_post(text):
    if not WECOM_ENABLE:
        return
    if (not WECOM_WEBHOOK) or ("改成你的KEY" in WECOM_WEBHOOK):
        log("企业微信未配置 webhook(WECOM_WEBHOOK), 跳过推送", "WARN")
        return
    try:
        body = json.dumps({"msgtype": "text", "text": {"content": text}},
                          ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            WECOM_WEBHOOK, data=body,
            headers={"Content-Type": "application/json; charset=utf-8"}, method="POST")
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
    except Exception as e:
        log("企业微信推送失败: %s" % e, "ERR")

def wecom_notify(text):
    try:
        threading.Thread(target=_wecom_post, args=(text,), daemon=True).start()
    except Exception as e:
        log("企业微信线程启动失败: %s" % e, "ERR")

def _login_msg(status, ts):
    return ("【%s|%s】\n资金账号: %s\n状态: %s\n时间: %s"
            % (ROLE_NAME, WECOM_ACCOUNT_LABEL, (ACCOUNT_ID or "(终端默认账户)"), status, ts))

def _account_online():
    """查资金判断掘金是否已登录/柜台已连。返回 (online, detail)。需在策略线程调用。"""
    try:
        c = _q_cash()
    except Exception as e:
        return False, "查询异常:%s" % e
    if c is None:
        return False, "账户查询为空(未登录/未连接柜台)"
    if isinstance(c, (list, tuple)):
        if not c:
            return False, "账户查询为空(未登录/未连接柜台)"
        c = c[0]
    nav = _field(c, ["nav", "total_asset"], None)
    avail = _field(c, ["available", "available_cash"], None)
    if nav is None and avail is None:
        return False, "账户字段为空(未就绪)"
    return True, "总资产%.2f 可用%.2f" % (float(nav or 0), float(avail or 0))

def _maybe_daily_login_check():
    if not WECOM_ENABLE:
        return
    global g_login_checked_date, g_login_last_alert
    now = datetime.now()
    if WECOM_SKIP_WEEKEND and now.weekday() >= 5:
        return
    if now.strftime("%H:%M") < WECOM_CHECK_HHMM:
        return
    today = now.strftime("%Y-%m-%d")
    ts = now.strftime("%Y-%m-%d %H:%M:%S")
    online, detail = _account_online()
    if online:
        if g_login_checked_date != today:
            g_login_checked_date = today
            g_login_last_alert = 0.0
            log("登录自检通过: %s" % detail)
            if WECOM_PUSH_ON_OK:
                wecom_notify(_login_msg("已登录(正常) " + detail, ts))
        elif g_login_last_alert > 0:
            g_login_last_alert = 0.0
            wecom_notify(_login_msg("已恢复登录 " + detail, ts))
            log("账户已恢复登录: %s" % detail)
        return
    if g_login_checked_date == today:
        return
    t = time.time()
    if t - g_login_last_alert >= WECOM_RECHECK_MIN * 60:
        g_login_last_alert = t
        log("登录自检失败(离线): %s" % detail, "ERR")
        wecom_notify(_login_msg("未登录/异常! " + detail + " (子账号无法跟单)", ts))

# ============================== 主驱动(策略线程) ==============================
def _drain_and_exec():
    """从队列取信号 -> 去重 -> 新鲜度 -> 下单前复查(防重复) -> 执行。"""
    sigs = []
    while True:
        try:
            sigs.append(g_recv_q.get_nowait())
        except Exception:
            break
    if not sigs:
        return 0
    snap = _broker_snapshot() if DUP_CHECK_BROKER else None
    n = 0
    for sig in sigs:
        n += 1
        tid = str(sig.get("trade_id", "") or "")
        if tid and tid in g_seen_tid:
            continue
        if not is_fresh(sig):
            continue
        gm_symbol = to_gm(sig.get("code", ""))
        if already_submitted(sig, snap, gm_symbol):
            log("已存在委托/成交, 判为重复, 跳过 %s %s tid=%s" %
                (sig.get("action"), gm_symbol, tid), "WARN")
            if tid:
                g_seen_tid.add(tid)
            continue
        if tid:
            g_seen_tid.add(tid)
        action = str(sig.get("action", "")).upper()
        try:
            if action == "BUY":
                exec_buy(sig)
            elif action == "SELL":
                exec_sell(sig)
            else:
                dbg("未知动作 %s" % action)
        except Exception as e:
            log("执行信号异常 %s: %s" % (sig.get("code"), e), "ERR")
    return n

def _dispatch():
    if not g_inited:
        return
    _drain_and_exec()
    _process_followups()
    _maybe_daily_login_check()
    global g_last_hb
    now = time.time()
    if now - g_last_hb >= 1800:
        g_last_hb = now
        log("心跳: 运行正常, 游标=%d 已处理 %d 笔" % (g_cursor, len(g_seen_tid)))

# ============================== 掘金框架事件函数 ==============================
def on_timer_100ms(context):
    """timer 100ms 回调(主驱动, 等价 QMT 的 run_time)。"""
    global g_ctx
    g_ctx = context
    try:
        _dispatch()
    except Exception as e:
        log("定时器异常 %s" % e, "ERR")

def on_tick(context, tick):
    """备用驱动: 若用户额外订阅了 tick, 也能驱动一次(节流~100ms)。不订阅则永不触发, 无影响。"""
    global g_ctx
    g_ctx = context
    # timer 已是可靠驱动, 这里仅作冗余; 直接复用 _dispatch(内部有各自闸门)
    try:
        _dispatch()
    except Exception as e:
        log("on_tick 驱动异常 %s" % e, "ERR")

def init(context):
    """掘金策略入口。掘金终端以【实盘/仿真】加载本策略时自动调用。"""
    global g_ctx, g_inited, g_last_hb
    g_ctx = context
    log("=" * 50)
    log("子账号跟单端(掘金版)启动")
    log("账号=%s 标签=%s 跟单比例=%.2f 权重微调=%.3f 下单方式=%s" %
        ((ACCOUNT_ID or "终端默认"), SIGNAL_TAG, FOLLOW_RATIO, FOLLOW_WEIGHT_MULT, ORDER_MODE))
    log("中转=%s" % RELAY_URL)

    if ACCOUNT_ID:
        try:
            set_account_id(ACCOUNT_ID)     # 多账户时显式绑定; 单账户可留空用终端默认
        except Exception as e:
            dbg("set_account_id 跳过(%s)" % e)

    # 后台拉取线程(先对齐 head_seq 再增量拉)
    t = threading.Thread(target=_poll_loop)
    t.setDaemon(True)
    t.start()

    # 100ms 定时器(执行驱动) —— 掘金 timer, period 单位=毫秒
    try:
        timer(timer_func=on_timer_100ms, period=POLL_INTERVAL_MS, start_delay=0)
        log("已注册 %dms 定时器(timer)" % POLL_INTERVAL_MS)
    except Exception as e:
        log("timer 注册失败: %s (请确认以实盘/仿真运行, 回测下 timer 无效)" % e, "ERR")

    g_last_hb = time.time()
    g_inited = True
    log("初始化完成, 开始跟单...")

def on_order_status(context, order):
    """委托状态回报(可选): 补记 cl_ord_id 映射, 增强复查/撤单可靠性。"""
    try:
        cid = _field(order, ["cl_ord_id", "clOrdId"], "")
        # 无法从 order 反查 trade_id(掘金无自设备注), 此处仅打调试日志
        if DEBUG and cid:
            st = _field(order, ["status"], "")
            dbg("委托回报 cl_ord_id=%s status=%s %s" %
                (cid, st, _field(order, ["symbol"], "")))
    except Exception:
        pass

def on_error(context, code, info):
    log("掘金错误事件 code=%s info=%s" % (code, info), "ERR")

def stop_strategy():
    global g_stop
    g_stop = True
    log("策略停止")

# ============================== 本地IDE运行入口(掘金终端运行时忽略) ==============================
if __name__ == "__main__":
    # 在掘金【终端】里点"实盘/仿真运行"时, 由终端注入 strategy_id/token, 无需下面这段。
    # 只有在外部 IDE(如 PyCharm)里直接运行本文件时, 才需要填 STRATEGY_ID / GM_TOKEN。
    if GM_TOKEN:
        set_token(GM_TOKEN)
    if GM_SERV_ADDR:
        try:
            set_serv_addr(GM_SERV_ADDR)
        except Exception:
            pass
    run(strategy_id=STRATEGY_ID,
        filename=__file__.split("/")[-1].split("\\")[-1],
        mode=MODE_LIVE,                 # ★实盘模式(仿真也用 MODE_LIVE; 切勿用 MODE_BACKTEST)
        token=GM_TOKEN)
