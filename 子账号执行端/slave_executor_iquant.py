#coding:gbk
"""
================================================================================
        子母账号跟单系统 · 子账号端 (跟单执行)  v3.3
================================================================================
平台   : 国信 iQuant (QMT 内核) Python 策略
作用   : 100ms 轮询云端中转，取到母账号信号后按"跟单比例"折算本账号下单量。
         买入采用【分层下单】(对手一价先吃->撤残->最优五档补缺口->限时重试),
         买入前复查本账号持仓，按"目标-现持"差额下单防多买。

本次更新 v3.3(修复碎股废单 + 静默拉取超时)：
  [F1] ★按比例卖出取整到 100 股:之前 sell_shares=int(比例×持仓) 可能得到非整百量
       (如 0.2254×1000=225),柜台直接判 [COUNTER][251150][委托数量非法,导致新碎股产生] 而废单。
       现改为向下取整到整百手;若卖完会留下<100 的零股尾巴,则连尾巴一起卖,绝不制造新碎股。
       仅"清仓(比例≥0.99)"或"可用本身就是零股"两种情形才允许卖非整百(都是为了清掉,不会新增碎股)。
       注:买入侧本来就用 int(spend/ref/100)*100 整百下单,无此问题,无需改。
  [F2] ★拉取超时不再刷屏:增量游标(after=seq)会在下次自动补齐、不丢单,故拉取超时/瞬断
       对系统无害。默认【不再打 "拉取异常 timed out" 日志】;仅当连续失败达 PULL_FAIL_WARN_AT
       (默认20次,约2秒)才提示一次"持续异常",恢复后再报一次,便于发现真断网。

沿用 v3.2(改买入执行方式 + 补买告警)：
  [A] 买入改为【分层下单】(对应你说的流程)：
      1) 先按【对手一价】限价买(prType 11,吃卖一、价最优、不扫盘);
      2) 等 LIMIT_WAIT_SEC 秒,没成/部成就用 cancel() 撤掉这笔剩余;
      3) 再用【最优五档即成剩撤】只补"目标-现持"缺口;
      4) 等 IOC_SETTLE_SEC 秒复查,没买到目标权重就冷却 COOLDOWN_SEC 秒再做一轮;
      5) 最多 MAX_ROUNDS 轮,仍没买到目标就放弃。全程缺口实时重算,不会重复买已成部分。
  [B] 最优五档保护价默认改为【参考价 ±IOC_PROTECT_PCT(默认2%)】并夹在涨跌停内,把滑点关进笼子;
      设 IOC_PROTECT_PCT=0 则退回用涨停/跌停价(吃光可成交档、最不漏单)。
      注:保护价只是"价格上限",实际仍按盘口逐档成交(你截图 000006 挂7.89实际成交7.34即此理)。
  [C] 新增【补买结果企业微信告警】(REBUY_ALERT):补满或放弃时各推一条,方便盘中盯。
  [D] 防重复改为"投资备注前缀匹配"(分层各腿备注是 base+L/I+轮次),复查照样能认出"已下过"。

沿用 v3.1 的修复:
  [1] get_full_tick 改为 ContextInfo 方法调用(修 name 'get_full_tick' is not defined)。
  [2] 最优五档买入不再传 price=-1(那会"无效的保护价格"废单——子账号之前一笔没成的真因);
      改用合法保护价(见 [B])。委托记录实证:000002/000006 带合法保护价"已成",600983 传-1"废单"。
  [4] 下单前防重复按 m_strRemark(投资备注)匹配,不是 m_strOrderRef(内部委托号)。
  [5] 买入前用 get_instrumentdetail 判停牌,停牌跳过,少一类废单。

核心要点：
  1. ContextInfo.run_time('100nMilliSecond') 定时驱动 + handlebar 备用，
     脱离行情 tick，不会"断信号"。
  2. 后台线程只做 HTTP 拉取；策略线程只做 iQuant 交易 API(passorder 等)。
     —— 交易类 API 必须在策略线程调用，切勿跨线程！
  3. 增量游标(after=seq)拉取：任何一次漏拉/失败，下次自动补齐，不丢单。
  4. 幂等：按 m_strTradeID 去重，重复信号不重复下单。
  5. 只执行 1 分钟内的新信号(signal_time)，过期信号丢弃。

【跟单比例 FOLLOW_RATIO】(沿用 SVW "按比例跟单"语义)
  1.0 = 用本账号 100% 总资产为基准；0.5 = 只用 50% 总资产为基准。
  买入目标市值 = 母账号该股目标权重 × (本账号总资产 × FOLLOW_RATIO)

【下单方式 ORDER_MODE】默认 BEST_5(最优五档即成剩撤)，确保立即成交。
  注意：最优五档报价类型【分交易所】——沪市(.SH)=42，深市(.SZ)=47，用错会被废单！

【与母账号配对】SIGNAL_TAG 必须与母账号完全一致。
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
ACCOUNT_ID   = "YOUR_SLAVE_ACCOUNT_ID"               # ★子账号资金账号(改成你自己的)
ACCOUNT_TYPE = "STOCK"                       # STOCK=普通  CREDIT=信用

RELAY_URL    = "http://YOUR_RELAY_PUBLIC_IP:6688"  # ★云端中转地址(IP:端口)
PULL_PATH    = "/pull"                        # 拉取端点
HEALTH_PATH  = "/health"                      # 健康/取head_seq

SIGNAL_TAG   = "SVW子母跟单_01组"            # ★配对标签(子母必须一致!)
STRATEGY_NAME = "子账号01"                    # 策略名(下单备注)

FOLLOW_RATIO = 1.0          # ★跟单比例：1.0=满仓基准  0.5=半仓基准
FOLLOW_WEIGHT_MULT = 1.0    # ★跟单权重微调系数(默认 1.0=不调整,可不用)。
                            #   仅作用于【买入】目标权重: 实际目标权重 = 母权重 × FOLLOW_WEIGHT_MULT。
                            #   例: 母账号该股权重 0.2,本系数设 1.2 -> 子账号按 0.2×1.2=0.24 建仓。
                            #   设 <1 则跟得更轻(如 0.8 -> 0.16)。卖出是按持仓数量比例,与本系数无关。
ORDER_MODE   = "BEST_5"     # ★下单方式：见下方 ORDER_MODE_MAP

POLL_INTERVAL_MS = 100      # 执行驱动(on_timer)间隔(毫秒)。这是策略线程节奏,不建议再快。
PULL_INTERVAL_MS = 50       # ★网络拉取线程间隔(毫秒)。比执行驱动更快地从中转抓信号,
                            #   把"信号到中转 -> 子端拿到"的平均等待从~50ms降到~25ms。
                            #   纯HTTP、在后台线程,对策略线程无影响;中转很轻,50ms 压力可忽略。
                            #   想更省网络可调回 100;想更快可降到 30(不建议<20)。
PULL_LIMIT       = 200      # 单次最多拉取条数
PULL_TIMEOUT_SEC = 3        # 拉取超时
PULL_FAIL_WARN_AT = 20      # ★连续失败多少次才提示一次(默认不打超时日志,只在持续异常时报一次)
SIGNAL_TTL_SEC   = 60       # 只执行 N 秒内的新信号
MIN_BUY_AMOUNT   = 0        # 最小买入金额阈值(0=不限；可设如1000过滤碎单)
DEBUG = True

# ---- 分层下单(对手一价先吃 -> 撤残 -> 最优五档补缺口 -> 限时重试) ----
# 仅对 BEST_5/MARKET_IOC 生效。流程(就是你要的那套)：
#   1) 先按【对手一价】限价买(吃卖一,价最优、不扫盘);
#   2) 等 LIMIT_WAIT_SEC 秒,没成/只部成就撤掉剩余;
#   3) 用【最优五档即成剩撤】只补"目标-现持"缺口(带合法保护价);
#   4) 等 IOC_SETTLE_SEC 秒复查,没到目标权重就冷却 COOLDOWN_SEC 秒再做一轮;
#   5) 最多 MAX_ROUNDS 轮,仍没买到目标就放弃(可企业微信告警)。
LAYERED_BUY        = True   # True=分层下单(推荐); False=退回"一次性最优五档"
LIMIT_WAIT_SEC     = 1      # 对手价挂单后等几秒再撤("1秒内没成就撤")
CANCEL_SETTLE_SEC  = 0.6    # 撤单后等几秒确认撤掉再发五档(防两单并存重复买)
IOC_SETTLE_SEC     = 1      # 五档发出后等几秒看成交,再决定是否重试
COOLDOWN_SEC       = 3      # 两轮之间冷却("等3秒再尝试一次")
MAX_ROUNDS         = 2      # 最多几轮(每轮=对手价->撤->五档),到顶不再追
REBUY_DEADLINE_SEC = 30     # 总超时:距首次下单超过这么久彻底放弃(兜底)
REBUY_ALERT        = True   # "补满/放弃"时发一条企业微信(方便盘中盯)
# 最优五档补缺口时的【保护价上限】。重要:保护价只是"价格上限",不是成交价——
# 实际仍按盘口逐档成交(你截图里 000006 挂 7.89 实际成交 7.34 就是这个道理)。
#   >0 : 限制最优五档最多比参考价贵/便宜这个比例(把滑点关进笼子)
#    0 : 直接用涨停/跌停价(吃光可成交档、最不容易漏单)
IOC_PROTECT_PCT    = 0.02   # 默认 2%
INSTR_CACHE_TTL    = 30     # 合约详情(涨跌停价/停牌状态)本地缓存秒数

# 下单方式表：mode -> (prType说明)。实际 prType 在 build_order_args 里按交易所定。
#   BEST_5         最优五档即成剩撤(市价,立即成交)   沪42 / 深47
#   OPPONENT_PRICE 对手价(买用卖一/卖用买一)          14
#   OWN_PRICE      己方一档挂单                         13
#   LATEST_PRICE   最新价                               5
#   MARKET_IOC     市价即成剩撤(等同最优五档市价)       沪42 / 深47
#   FIXED_PLUS     固定加价  买+0.01 卖-0.01           11(限价)
#   PERCENT_PLUS   百分比加价 买+0.1% 卖-0.1%          11(限价)
SUPPORTED_MODES = ("BEST_5", "OPPONENT_PRICE", "OWN_PRICE", "LATEST_PRICE",
                   "MARKET_IOC", "FIXED_PLUS", "PERCENT_PLUS")

# ============================== 企业微信告警配置(改这里) ==============================
WECOM_ENABLE        = True
# 企业微信【群机器人】webhook：在企业微信群里添加一个机器人后会得到一个地址，把 key 换成你的：
WECOM_WEBHOOK       = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=YOUR-WECOM-WEBHOOK-KEY"
WECOM_CHECK_HHMM    = "09:15"      # 每个交易日此刻做一次登录自检(建议设成你必定已登录的时间)
WECOM_RECHECK_MIN   = 10           # 若离线，每隔多少分钟再提醒一次(直到恢复)
WECOM_PUSH_ON_OK    = False        # True=在线也推一条心跳(便于确认告警系统本身活着); False=仅异常才推
WECOM_SKIP_WEEKEND  = True         # 周六/周日不检测
WECOM_ACCOUNT_LABEL = "子账号01"   # 告警里显示的账号别名(便于区分多个账户)

# ============================== 下单前防重复配置(改这里) ==============================
DUP_CHECK_BROKER    = True         # 下单前查"自己的委托(ORDER)+成交(DEAL)"再确认这条信号没下过
DUP_LOOKBACK_SEC    = 0            # 0=按信号唯一ID全天匹配(更稳，推荐); >0=只在最近N秒的记录里匹配
DEAD_ORDER_STATUS   = (57,)        # 这些委托状态不算"已下过"(57=废单)。如想"已撤"也允许补单可加 54

# ============================== 全局状态 ==============================
g_ctx        = None
g_cursor     = 0             # 增量拉取游标(seq)
g_cursor_set = False         # 是否已基线对齐 head_seq
g_recv_q     = _queue.Queue()
g_seen_tid   = set()         # 已执行成交编号(幂等)
g_stop       = False
g_inited     = False
g_last_hb    = 0
g_last_drive = 0
g_pull_fail_streak = 0       # ★连续拉取失败计数(默认不打超时日志,持续失败到阈值才提示一次)
g_followups  = []            # 分层下单状态机待办: 每条 {code,target_value,ref,sig_price,base_uoid,round,stage,t_next,order_uoid,deadline}
g_instr_cache = {}           # 合约详情缓存: code -> (ts, {tradable,up,down,tick})

# ============================== 日志 ==============================
def log(msg, lv="INFO"):
    print("[子][%s][%s] %s" % (lv, datetime.now().strftime("%H:%M:%S"), msg))

def dbg(msg):
    if DEBUG:
        log(msg, "DBG")

def safe(obj, attr, default=None):
    try:
        v = getattr(obj, attr)
        return v if v is not None else default
    except Exception:
        return default

# ============================== 代码/市场 ==============================
def market_of(stock_full):
    """从 600000.SH 取交易所后缀(SH/SZ)。"""
    if "." in stock_full:
        return stock_full.split(".")[-1].upper()
    c = stock_full[:1]
    if c in ("6", "5", "9"):
        return "SH"
    return "SZ"

def bare_of(stock_full):
    return stock_full.split(".")[0]

# ============================== 账户/持仓/行情 ==============================
def get_total_asset():
    try:
        acc = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "ACCOUNT")
        if acc:
            return float(safe(acc[0], "m_dBalance", 0) or 0)
    except Exception as e:
        dbg("查总资产异常 %s" % e)
    return 0.0

def get_avail_cash():
    try:
        acc = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "ACCOUNT")
        if acc:
            return float(safe(acc[0], "m_dAvailable", 0) or 0)
    except Exception as e:
        dbg("查可用资金异常 %s" % e)
    return 0.0

def get_position(stock_full):
    """返回 (持仓量, 可用量, 市值, 成本价)。"""
    bare = bare_of(stock_full)
    try:
        plist = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "POSITION")
        for p in (plist or []):
            if str(safe(p, "m_strInstrumentID", "")) == bare:
                vol = int(safe(p, "m_nVolume", 0) or 0)
                avail = int(safe(p, "m_nCanUseVolume", 0) or 0)
                mv = float(safe(p, "m_dMarketValue", 0) or 0)
                cost = float(safe(p, "m_dOpenPrice", 0) or 0)
                return vol, avail, mv, cost
    except Exception as e:
        dbg("查持仓异常 %s" % e)
    return 0, 0, 0.0, 0.0

def get_quote(stock_full):
    """取实时分笔行情。返回 {'last':最新价,'ask':[卖五档],'bid':[买五档]}; 失败返回空dict。
    ★修复: get_full_tick 是 ContextInfo 的方法,必须 g_ctx.get_full_tick(...) 调用。"""
    out = {}
    try:
        tick = g_ctx.get_full_tick([stock_full])
        d = tick.get(stock_full) if isinstance(tick, dict) else None
        if d:
            out["last"] = float(d.get("lastPrice", 0) or 0)
            out["ask"] = [float(x or 0) for x in (d.get("askPrice") or [])]
            out["bid"] = [float(x or 0) for x in (d.get("bidPrice") or [])]
    except Exception as e:
        dbg("取行情异常 %s" % e)
    return out

def get_ref_price(stock_full, fallback):
    """取参考价：最新价 -> 卖一 -> 信号价。用于折算股数。"""
    q = get_quote(stock_full)
    last = q.get("last", 0)
    if last and last > 0:
        return last
    asks = [p for p in (q.get("ask") or []) if p and p > 0]
    if asks:
        return asks[0]
    return float(fallback or 0)

def get_instrument_info(stock_full):
    """取合约详情(带短缓存): 涨停价/跌停价/最小变价单位/是否可交易。
    用于(1)给最优五档即成剩撤算合法保护价 (2)停牌拦截。
    tradable: True=可交易 / False=停牌不可交易 / None=查不到(从宽放行)。"""
    now = time.time()
    c = g_instr_cache.get(stock_full)
    if c and now - c[0] < INSTR_CACHE_TTL:
        return c[1]
    info = {"tradable": None, "up": 0.0, "down": 0.0, "tick": 0.0}
    try:
        d = g_ctx.get_instrumentdetail(stock_full)
        if d:
            info["up"] = float(d.get("UpStopPrice", 0) or 0)      # 当日涨停价
            info["down"] = float(d.get("DownStopPrice", 0) or 0)  # 当日跌停价
            info["tick"] = float(d.get("PriceTick", 0) or 0)      # 最小变价单位
            it = d.get("IsTrading", None)
            if it is not None:
                try:
                    info["tradable"] = bool(it)
                except Exception:
                    info["tradable"] = None
            st = d.get("InstrumentStatus", None)   # 0未停牌 / n停牌n天 / -1复牌当天
            if st is not None:
                try:
                    s = int(st)
                    if s > 0:
                        info["tradable"] = False
                    elif info["tradable"] is None and s in (0, -1):
                        info["tradable"] = True
                except Exception:
                    pass
    except Exception as e:
        dbg("查合约详情异常 %s" % e)
    g_instr_cache[stock_full] = (now, info)
    return info

def _round_to_tick(px, tick):
    if tick and tick > 0:
        return round(round(px / tick) * tick, 4)
    return round(px, 2)

def _protect_price(stock_full, is_buy, ref):
    """最优五档即成剩撤的【保护限价】(柜台必须要,传 -1 会废单)。
    ★重要:这是"价格上限/下限",不是成交价——实际仍按盘口逐档成交。
      (你截图里 000006 挂 7.89 实际成交 7.34,就是因为 7.89 只是上限。)
    IOC_PROTECT_PCT>0: 用 参考价x(1±pct) 当上限,再夹在涨跌停内、对齐最小变价单位(把滑点关进笼子)。
    IOC_PROTECT_PCT=0 或无参考价: 用涨停价(买)/跌停价(卖),吃光可成交档、最不容易漏单。"""
    info = get_instrument_info(stock_full)
    up, down, tick = info["up"], info["down"], info["tick"]
    if IOC_PROTECT_PCT and ref and ref > 0:
        px = ref * (1 + IOC_PROTECT_PCT) if is_buy else ref * (1 - IOC_PROTECT_PCT)
    else:
        px = up if is_buy else down            # 0 或无参考价 -> 直接涨/跌停
        if px <= 0:                            # 连涨跌停也取不到 -> 用盘口/参考价兜底
            q = get_quote(stock_full)
            if is_buy:
                asks = [p for p in (q.get("ask") or []) if p and p > 0]
                px = max(asks) if asks else (ref * 1.02 if ref > 0 else 0)
            else:
                bids = [p for p in (q.get("bid") or []) if p and p > 0]
                px = min(bids) if bids else (ref * 0.98 if ref > 0 else 0)
    if is_buy and up > 0:                       # 夹在涨跌停内,防越界又废单
        px = min(px, up)
    if (not is_buy) and down > 0:
        px = max(px, down)
    px = _round_to_tick(px, tick)
    return max(px, 0.01)

# ============================== 下单参数构造 ==============================
def build_order_args(stock_full, is_buy, ref_price):
    """
    返回 (prType, price)。
    market：最优五档/市价 -> price 传 -1(系统忽略)。
    limit ：固定/百分比加价 -> price 传计算后的限价。
    """
    mkt = market_of(stock_full)
    mode = ORDER_MODE if ORDER_MODE in SUPPORTED_MODES else "BEST_5"

    if mode in ("BEST_5", "MARKET_IOC"):
        # 最优五档即成剩撤：沪 42 / 深 47(分交易所!)
        # ★关键修复：国信柜台对该单【必须给合法保护限价】，传 -1 会被判"无效的保护价格"而废单。
        #   买入用涨停价、卖出用跌停价作保护价(范围内、可吃光五档可成交量、自动适配涨跌幅)。
        prType = 42 if mkt == "SH" else 47
        return prType, _protect_price(stock_full, is_buy, ref_price)
    if mode == "OPPONENT_PRICE":
        return 14, -1          # 对手价
    if mode == "OWN_PRICE":
        return 13, -1          # 己方一档
    if mode == "LATEST_PRICE":
        return 5, -1           # 最新价
    if mode == "FIXED_PLUS":
        # 固定加价：买 +0.01，卖 -0.01；prType=11 限价
        px = ref_price + 0.01 if is_buy else ref_price - 0.01
        return 11, round(max(px, 0.01), 2)
    if mode == "PERCENT_PLUS":
        # 百分比加价：买 +0.1%，卖 -0.1%
        px = ref_price * (1.001 if is_buy else 0.999)
        return 11, round(max(px, 0.01), 2)
    # 兜底走最优五档(理论上到不了这里; 仍给合法保护价以防误废单)
    return (42 if mkt == "SH" else 47), _protect_price(stock_full, is_buy, ref_price)

# ============================== 信号执行(策略线程) ==============================
def _is_ioc_mode():
    """当前下单方式是否属于"即时成交剩余撤销"(会把未成交部分撤掉->才需要补买)。"""
    return (ORDER_MODE if ORDER_MODE in SUPPORTED_MODES else "BEST_5") in ("BEST_5", "MARKET_IOC")

def _compute_buy_shares(code, delta, ref):
    """把"还差的市值 delta"换成可下的整百股数(受可用资金约束)。返回 0 表示买不了。"""
    one_lot_val = ref * 100
    if delta <= one_lot_val:
        return 0
    avail_cash = get_avail_cash()
    spend = min(delta, avail_cash)
    if spend < one_lot_val:
        log("可用资金不足1手(可用%.0f 需%.0f) %s" % (avail_cash, one_lot_val, code))
        return 0
    return int(spend / ref / 100) * 100

def _place_buy_order(code, shares, ref, uoid, tag, weight=0.0, target_value=0.0, delta=0.0):
    """统一的买入下单(首次跟买 / 补买 都走这里)。"""
    if shares <= 0:
        return False
    prType, price = build_order_args(code, True, ref)
    try:
        passorder(23, 1101, ACCOUNT_ID, code, prType, price, shares,
                  STRATEGY_NAME, 2, uoid, g_ctx)
        log("%s %s 量%d (目标权重%.4f 目标市值%.0f 差额%.0f 参考价%.3f 保护价%.3f 方式%s)" %
            (tag, code, shares, weight, target_value, delta, ref, price, ORDER_MODE))
        return True
    except Exception as e:
        log("passorder 买入失败 %s: %s" % (code, e), "ERR")
        return False

# ---------- 分层下单用的下单/撤单原子操作 ----------
def _ask1(stock_full):
    """取当前【卖一价】(买入的对手一价)。取不到返回 0。"""
    q = get_quote(stock_full)
    asks = [p for p in (q.get("ask") or []) if p and p > 0]
    return asks[0] if asks else 0.0

def _round_uoid(base_uoid, rnd, leg):
    """分层下单每条腿的委托号: base + 腿标记(L=对手价/I=五档) + 轮次。
    与 base_uoid 不同,所以不会被"下单前防重复"误拦;每腿唯一,互不撞号。"""
    return "%s%s%d" % (base_uoid, leg, rnd)

def _place_limit_buy(code, shares, price, uoid, tag, target_value=0.0):
    """按指定限价买入(对手一价腿用 prType=11 限价)。"""
    if shares <= 0 or price <= 0:
        return False
    try:
        passorder(23, 1101, ACCOUNT_ID, code, 11, round(price, 3), shares,
                  STRATEGY_NAME, 2, uoid, g_ctx)
        log("%s %s 量%d 对手价(限价)%.3f (目标市值%.0f)" % (tag, code, shares, price, target_value))
        return True
    except Exception as e:
        log("passorder 限价买入失败 %s: %s" % (code, e), "ERR")
        return False

def _place_ioc_buy(code, shares, ref, uoid, tag, target_value=0.0, delta=0.0):
    """最优五档即成剩撤买入(沪42/深47, 带合法保护价)。"""
    if shares <= 0:
        return False
    prType = 42 if market_of(code) == "SH" else 47
    price = _protect_price(code, True, ref)
    try:
        passorder(23, 1101, ACCOUNT_ID, code, prType, price, shares,
                  STRATEGY_NAME, 2, uoid, g_ctx)
        log("%s %s 量%d 保护价%.3f (目标市值%.0f 差额%.0f 参考价%.3f)" %
            (tag, code, shares, price, target_value, delta, ref))
        return True
    except Exception as e:
        log("passorder 最优五档买入失败 %s: %s" % (code, e), "ERR")
        return False

def _find_order_by_uoid(uoid):
    """在当日委托里找 m_strRemark==uoid 那笔。返回 (合同编号, 委托剩余量, 委托状态) 或 None。"""
    try:
        orders = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "ORDER")
    except Exception as e:
        dbg("查委托(撤单用)异常 %s" % e)
        return None
    for o in (orders or []):
        if str(safe(o, "m_strRemark", "")) == uoid:
            sysid = str(safe(o, "m_strOrderSysID", "") or "")   # 合同编号=委托号(cancel 要用它)
            left = int(safe(o, "m_nVolumeTotal", 0) or 0)        # 委托剩余量=委托量-已成
            st = safe(o, "m_nOrderStatus", None)
            try:
                st = int(st)
            except Exception:
                st = None
            return sysid, left, st
    return None

def _cancel_order(uoid):
    """撤掉 m_strRemark==uoid 这笔委托里还没成交的剩余。返回估计撤掉的股数。"""
    found = _find_order_by_uoid(uoid)
    if not found:
        return 0
    sysid, left, st = found
    if not sysid or left <= 0 or st in (53, 54, 56, 57):   # 没剩余/已终态,不用撤
        return 0
    try:
        if can_cancel_order(sysid, ACCOUNT_ID, ACCOUNT_TYPE):
            cancel(sysid, ACCOUNT_ID, ACCOUNT_TYPE, g_ctx)
            log("撤单 合同号%s 剩余%d (%s)" % (sysid, left, uoid))
            return left
    except Exception as e:
        log("撤单失败 %s: %s" % (uoid, e), "ERR")
    return 0


def exec_buy(sig):
    code = sig["code"]
    weight = float(sig.get("weight", 0) or 0)
    if weight <= 0:
        dbg("买入权重<=0，跳过 %s" % code)
        return
    # ★跟单权重微调:实际目标权重 = 母权重 × FOLLOW_WEIGHT_MULT(默认1.0不变)。
    #   作用于目标市值 -> 自然影响差额下单(加仓也按这个调整后的目标走)。
    if FOLLOW_WEIGHT_MULT != 1.0:
        eff_weight = weight * FOLLOW_WEIGHT_MULT
        dbg("权重微调 %s: 母权重%.4f × %.3f = %.4f" % (code, weight, FOLLOW_WEIGHT_MULT, eff_weight))
        weight = eff_weight
    total = get_total_asset()
    if total <= 0:
        log("子账号总资产=0，无法买入 %s" % code, "ERR")
        return

    info = get_instrument_info(code)
    if info.get("tradable") is False:        # 明确停牌才拦;查不到(None)从宽放行,绝不漏跟单
        log("标的停牌/不可交易，跳过买 %s" % code, "WARN")
        return

    base = total * FOLLOW_RATIO
    target_value = weight * base                       # 目标持仓市值
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(code)
    ref = get_ref_price(code, sig.get("price"))
    if ref <= 0:
        log("取不到有效价格，跳过买入 %s" % code, "ERR")
        return
    cur_value = cur_mv if cur_mv > 0 else cur_vol * ref
    delta = target_value - cur_value                   # 还差多少市值(防多买的关键)

    one_lot_val = ref * 100
    if delta <= one_lot_val:
        log("已达/超目标(目标%.0f 现值%.0f 差额%.0f<1手) 跳过买 %s" %
            (target_value, cur_value, delta, code))
        return
    if MIN_BUY_AMOUNT > 0 and delta < MIN_BUY_AMOUNT:
        dbg("差额%.0f<最小买入额%.0f，跳过 %s" % (delta, MIN_BUY_AMOUNT, code))
        return

    uoid = _uoid_of(sig.get("trade_id", ""))
    if LAYERED_BUY and _is_ioc_mode():
        # 分层下单：对手一价先吃 -> 撤残 -> 五档补缺口 -> 限时重试(状态机驱动)
        _start_layered_buy(code, target_value, ref, sig.get("price"), uoid)
    else:
        shares = _compute_buy_shares(code, delta, ref)
        if shares <= 0:
            return
        _place_buy_order(code, shares, ref, uoid, "跟买",
                         weight=weight, target_value=target_value, delta=delta)

def exec_sell(sig):
    code = sig["code"]
    frac = float(sig.get("sell_fraction", 0) or 0)
    if frac <= 0:
        dbg("卖出比例<=0，跳过 %s" % code)
        return
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(code)
    if cur_vol <= 0:
        dbg("本账号无持仓，跳过卖 %s" % code)
        return
    if cur_avail <= 0:
        log("持仓不可卖(T+1冻结) 跳过卖 %s" % code, "WARN")
        return

    if frac >= 0.99:
        sell_shares = cur_avail                         # 清仓：卖出全部可用(可含零股,允许清仓)
    else:
        # ★卖出按"持仓【数量】比例"折算(frac=母账号本次卖量/卖出前持仓,是股数比例,与市值无关),
        #   再取整到 100 股的倍数——A股最小交易单位 100 股,非整百会被柜台判
        #   [COUNTER][251150][委托数量非法,导致新碎股产生] 而废单。
        # ★v3.4 修复(四舍五入,不再一律向下取整):
        #   旧版 (raw//100)*100 一律向下取整,会系统性少卖。实测 0.492537×600=295.5 -> 旧版得 200,
        #   少卖了 100 股(本该 300)。现改为【就近取整到整百】(四舍五入到最近的 100 手):
        #   295.5 -> 300。既消除碎股废单,又不会因取整方向固定而长期少卖/多卖。
        raw_f = frac * cur_vol                            # 原始折算(浮点,未取整)
        sell_shares = int((raw_f / 100.0) + 0.5) * 100   # ★就近取整到整百手(四舍五入)
        if sell_shares > cur_avail:                       # 不能超过可用(T+1 冻结封顶),封顶后向下取整保证整百
            sell_shares = (cur_avail // 100) * 100
        # 边界:若可用本身就是零股(如可用150,母账号要卖一部分),按比例又凑不满1手,
        #   则"卖光这部分零股"也比挂废单强——仅当目标确实想卖掉(raw>0)时清掉零股可用。
        if sell_shares == 0 and raw_f >= 1.0 and cur_avail > 0 and (cur_avail % 100) != 0:
            sell_shares = cur_avail                      # 可用是零股 -> 直接清掉,不留碎股
    if sell_shares <= 0:
        dbg("折算卖出量不足1手(比例%.4f 现持%d 可用%d) 跳过 %s" %
            (frac, cur_vol, cur_avail, code))
        return
    # 卖出后若把"整百持仓"打成零股残余,易再触发碎股规则:若卖完剩余<100且剩余可用足够,顺手清掉
    remain_after = cur_avail - sell_shares
    if 0 < remain_after < 100 and frac < 0.99:
        sell_shares = cur_avail                          # 连零股尾巴一起卖,避免制造新碎股

    ref = get_ref_price(code, sig.get("price"))
    prType, price = build_order_args(code, False, ref)
    uoid = _uoid_of(sig.get("trade_id", ""))
    try:
        passorder(24, 1101, ACCOUNT_ID, code, prType, price, sell_shares,
                  STRATEGY_NAME, 2, uoid, g_ctx)
        log("跟卖 %s 量%d (卖出比例%.4f 现持%d 可用%d 价%.3f 方式%s)" %
            (code, sell_shares, frac, cur_vol, cur_avail, ref, ORDER_MODE))
    except Exception as e:
        log("passorder 卖出失败 %s: %s" % (code, e), "ERR")

# ============================== 分层下单状态机(对手价->撤->五档->重试) ==============================
def _layer_delta_shares(fu):
    """按"目标市值 - 当前持仓市值"算还要买的整百股数(受可用资金约束)。
    每次都用实时持仓重算,所以已成交的绝不会被重复买。返回 (delta, shares)。"""
    ref = fu["ref"] or get_ref_price(fu["code"], fu["sig_price"]) or 0
    fu["ref"] = ref
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(fu["code"])
    cur_value = cur_mv if cur_mv > 0 else cur_vol * ref
    delta = fu["target_value"] - cur_value
    if ref <= 0 or delta <= ref * 100:                 # 缺口不足1手 = 视为已补满
        return delta, 0
    return delta, _compute_buy_shares(fu["code"], delta, ref)

def _place_limit_leg(fu, tag):
    """发起本轮【对手一价限价腿】。成功->stage=limit_wait;取不到卖一->自动改走五档腿。"""
    delta, shares = _layer_delta_shares(fu)
    if shares <= 0:
        return False
    ask1 = _ask1(fu["code"])
    if ask1 > 0:
        luoid = _round_uoid(fu["base_uoid"], fu["round"], "L")
        if _place_limit_buy(fu["code"], shares, ask1, luoid, tag, fu["target_value"]):
            fu["order_uoid"] = luoid
            fu["stage"] = "limit_wait"
            fu["t_next"] = time.time() + LIMIT_WAIT_SEC
            return True
    return _place_ioc_leg(fu, tag.replace("对手价", "五档"))   # 没盘口就直接五档

def _place_ioc_leg(fu, tag):
    """发起本轮【最优五档即成剩撤腿】,只补缺口。成功->stage=ioc_wait。"""
    delta, shares = _layer_delta_shares(fu)
    if shares <= 0:
        return False
    iuoid = _round_uoid(fu["base_uoid"], fu["round"], "I")
    if _place_ioc_buy(fu["code"], shares, fu["ref"], iuoid, tag, fu["target_value"], delta):
        fu["order_uoid"] = iuoid
        fu["stage"] = "ioc_wait"
        fu["t_next"] = time.time() + IOC_SETTLE_SEC
        return True
    return False

def _layer_alert(code, reason, ok, cur_mv, target_value, gap):
    head = "已补满" if ok else "未补满/已放弃"
    txt = ("【%s|%s】跟单补买%s\n股票: %s\n原因: %s\n当前市值: %.0f\n目标市值: %.0f\n缺口: %.0f"
           % (ROLE_NAME, WECOM_ACCOUNT_LABEL, head, code, reason, cur_mv, target_value, gap))
    wecom_notify(txt)

def _finish_layer(fu, reason, ok):
    """收尾一条分层下单待办(不再放回队列即丢弃),并按需企业微信告警。"""
    code = fu["code"]
    cur_vol, cur_avail, cur_mv, cur_cost = get_position(code)
    lv = "INFO" if ok else "WARN"
    log("分层下单%s %s (%s 现持%d 市值%.0f 目标%.0f)" %
        ("完成" if ok else "结束", code, reason, cur_vol, cur_mv, fu["target_value"]), lv)
    if REBUY_ALERT:
        gap = max(fu["target_value"] - (cur_mv if cur_mv > 0 else 0), 0.0)
        _layer_alert(code, reason, ok, cur_mv, fu["target_value"], gap)

def _start_layered_buy(code, target_value, ref, sig_price, base_uoid):
    """开一只票的分层下单。同票已有在跑的待办则只抬高目标、不另起一套(防重复堆叠)。"""
    for old in g_followups:
        if old["code"] == code:
            old["target_value"] = max(old["target_value"], target_value)
            old["deadline"] = max(old["deadline"], time.time() + REBUY_DEADLINE_SEC)
            return
    fu = {"code": code, "target_value": target_value, "ref": ref, "sig_price": sig_price,
          "base_uoid": base_uoid, "round": 1, "stage": "init",
          "t_next": 0.0, "order_uoid": "", "deadline": time.time() + REBUY_DEADLINE_SEC}
    if _place_limit_leg(fu, "跟买-对手价#1"):
        g_followups.append(fu)
    # 一上来就买不了(没钱/没量)则不登记,等下一个信号

def _process_followups():
    """状态机主循环(每个 dispatch tick 调一次):
       limit_wait  -> 到点撤掉对手价腿剩余,转 cancel_wait;
       cancel_wait -> 撤单落定后,只补缺口发五档腿,转 ioc_wait;(已补满则收尾)
       ioc_wait    -> 看是否到目标;没到且未达最大轮次 -> 冷却;到顶 -> 放弃收尾;
       cooldown    -> 冷却结束,进入下一轮对手价腿。
       全程缺口用实时持仓重算,已成交的不会重复买;deadline 兜底总超时。"""
    if not g_followups:
        return
    now = time.time()
    keep = []
    for fu in g_followups:
        if now < fu["t_next"]:
            keep.append(fu)
            continue
        code = fu["code"]
        if now > fu["deadline"]:
            _finish_layer(fu, "总超时(%ds)未补满" % REBUY_DEADLINE_SEC, ok=False)
            continue
        if get_instrument_info(code).get("tradable") is False:   # 临时停牌,稍后再看
            fu["t_next"] = now + 1.0
            keep.append(fu)
            continue
        st = fu["stage"]
        if st == "limit_wait":
            _cancel_order(fu["order_uoid"])                      # 撤掉对手价腿没成交的剩余
            fu["stage"] = "cancel_wait"
            fu["t_next"] = now + CANCEL_SETTLE_SEC
            keep.append(fu)
        elif st == "cancel_wait":
            delta, shares = _layer_delta_shares(fu)
            if shares <= 0:
                if delta <= (fu["ref"] or 0) * 100:
                    _finish_layer(fu, "对手价腿已买满", ok=True)
                else:
                    fu["t_next"] = now + 0.5                     # 没钱等等,deadline 兜底
                    keep.append(fu)
            elif _place_ioc_leg(fu, "跟买-五档#%d" % fu["round"]):
                keep.append(fu)
            else:
                fu["t_next"] = now + 0.5
                keep.append(fu)
        elif st == "ioc_wait":
            delta, shares = _layer_delta_shares(fu)
            if delta <= (fu["ref"] or 0) * 100:
                _finish_layer(fu, "已买到目标权重", ok=True)
            elif fu["round"] < MAX_ROUNDS:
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
            pass   # 未知状态,丢弃
    g_followups[:] = keep

# ============================== 信号新鲜度 ==============================
def is_fresh(sig):
    """signal_time 在 SIGNAL_TTL_SEC 内才执行。解析失败/时钟偏差从宽放行。"""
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
        return True     # 解析不了就放行，避免误丢

# ============================== 拉取线程(后台) ==============================
def _http_get_json(url):
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=PULL_TIMEOUT_SEC) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))

def _align_cursor():
    """启动基线：把游标对齐到当前 head_seq，跳过历史积压信号。"""
    global g_cursor, g_cursor_set
    import urllib.parse as _up
    url = RELAY_URL + HEALTH_PATH
    try:
        data = _http_get_json(url)
        g_cursor = int(data.get("head_seq", 0) or 0)
        g_cursor_set = True
        log("游标基线对齐 head_seq=%d(跳过历史积压)" % g_cursor)
    except Exception as e:
        log("对齐head_seq失败(将从0拉取): %s" % e, "WARN")
        g_cursor = 0
        g_cursor_set = True

def _poll_loop():
    """后台线程：增量拉取信号入队。只做 HTTP，不碰交易 API。"""
    global g_cursor, g_pull_fail_streak
    import urllib.parse as _up
    if not g_cursor_set:
        _align_cursor()
    while not g_stop:
        try:
            qs = _up.urlencode({"tag": SIGNAL_TAG, "after": g_cursor,
                                "limit": PULL_LIMIT})
            data = _http_get_json(RELAY_URL + PULL_PATH + "?" + qs)
            items = data.get("items", []) if isinstance(data, dict) else []
            for it in items:
                seq = int(it.get("seq", 0) or 0)
                if seq > g_cursor:
                    g_cursor = seq
                g_recv_q.put(it)
            if items:
                dbg("拉取到 %d 条，游标→%d" % (len(items), g_cursor))
        except Exception as e:
            # ★拉取超时/瞬断对系统无害:增量游标(after=seq)会在下次自动补齐,不丢单。
            #   因此默认【不打日志】,避免刷屏。仅在连续多次失败时提示一次(便于发现真断网)。
            g_pull_fail_streak += 1
            if g_pull_fail_streak == PULL_FAIL_WARN_AT:
                log("连续 %d 次拉取失败(网络/中转异常?),游标=%d 将自动补齐 (%s)"
                    % (g_pull_fail_streak, g_cursor, e), "WARN")
            time.sleep(PULL_INTERVAL_MS / 1000.0)
            continue
        else:
            if g_pull_fail_streak:
                if g_pull_fail_streak >= PULL_FAIL_WARN_AT:
                    log("拉取已恢复(此前连续失败 %d 次),游标=%d" % (g_pull_fail_streak, g_cursor))
                g_pull_fail_streak = 0
        time.sleep(PULL_INTERVAL_MS / 1000.0)

# ============================== 企业微信告警(登录自检) ==============================
ROLE_NAME = "子账号(跟单执行端)"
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
        wecom_notify(_login_msg("未登录/异常! " + detail + " (子账号无法跟单)", ts))

# ============================== 下单前防重复(复查委托/成交) ==============================
def _uoid_of(tid):
    """由信号 trade_id 生成稳定的自设委托号(passorder 的 userOrderId)。
    ★该 userOrderId 会回流到委托/成交对象的 m_strRemark(投资备注)字段,
      复查就按 m_strRemark==uoid 匹配(不是 m_strOrderRef,那是柜台内部委托号)。
    同一信号 -> 同一 uoid -> 复查可命中；
    不同信号(含母账号正常多次买同一只股) -> 不同 uoid -> 不会误拦。"""
    return "F%s" % (str(tid or "")[:24])

def _remark_matches(remark, base_uoid):
    """投资备注是否属于该信号。
    分层下单每条腿的备注是 base_uoid + 字母(L/I) + 轮次,所以用"前缀+下一位非数字"判断:
      - 完全相等(非分层路径)算命中;
      - 以 base_uoid 开头、且紧跟的是字母(腿标记)算命中;
      - 紧跟的是数字则不算(避免 F123 误命中更长编号 F1234... 的情况)。"""
    if not remark or not base_uoid:
        return False
    if remark == base_uoid:
        return True
    if remark.startswith(base_uoid):
        nxt = remark[len(base_uoid):len(base_uoid) + 1]
        return bool(nxt) and (not nxt.isdigit())
    return False

def _order_age_sec(o):
    """委托距今秒数(用 m_strInsertDate + m_strInsertTime)。解析失败返回 0。"""
    try:
        import re
        d = re.sub(r"\D", "", str(safe(o, "m_strInsertDate", "") or ""))
        t = re.sub(r"\D", "", str(safe(o, "m_strInsertTime", "") or ""))
        if len(d) >= 8 and len(t) >= 6:
            dt = datetime.strptime(d[:8] + t[:6], "%Y%m%d%H%M%S")
            return (datetime.now() - dt).total_seconds()
    except Exception:
        pass
    return 0.0

def _broker_snapshot():
    """取本账号【当日委托(ORDER)+成交(DEAL)】各一份快照。
    某项失败则返回 None(该项不参与判断)。每个 drain 批次只取一次，避免逐条查询拖慢。"""
    orders = None
    deals = None
    try:
        orders = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "ORDER")
    except Exception as e:
        dbg("查委托(ORDER)异常 %s" % e)
    try:
        deals = get_trade_detail_data(ACCOUNT_ID, ACCOUNT_TYPE, "DEAL")
    except Exception as e:
        dbg("查成交(DEAL)异常 %s" % e)
    return orders, deals

def already_submitted(sig, snap):
    """这条信号(按 uoid)是否已在本账号下过单。
    挂着/部成/已成/已撤 都算"下过"；只有废单(57)不算。
    查询失败 -> 一律放行(返回 False)，确保不漏跟单(g_seen_tid 才是首道幂等防线)。"""
    if not DUP_CHECK_BROKER or not snap:
        return False
    uoid = _uoid_of(sig.get("trade_id", ""))
    if not uoid or uoid == "F":
        return False
    orders, deals = snap
    win = DUP_LOOKBACK_SEC
    # 1) 委托(ORDER)里有同信号(投资备注 m_strRemark, 含分层各腿) 且状态不是废单 -> 已下过
    for o in (orders or []):
        if not _remark_matches(str(safe(o, "m_strRemark", "")), uoid):
            continue
        st = safe(o, "m_nOrderStatus", None)
        try:
            st = int(st)
        except Exception:
            st = None
        if st in DEAD_ORDER_STATUS:
            continue
        if win > 0 and _order_age_sec(o) > win:
            continue
        return True
    # 2) 成交(DEAL)里有同信号(投资备注 m_strRemark, 含分层各腿) -> 已成交过
    for dd in (deals or []):
        if _remark_matches(str(safe(dd, "m_strRemark", "")), uoid):
            if win > 0 and _order_age_sec(dd) > win:
                continue
            return True
    return False

# ============================== 主驱动(策略线程) ==============================
def _drain_and_exec():
    """从队列取信号 -> 去重 -> 新鲜度 -> 下单前复查(防重复) -> 执行。"""
    # 先把队列一次取空，便于整批只取一次券商快照(省时)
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
        if tid and tid in g_seen_tid:         # 本进程内幂等(首道防线)
            continue
        if tid:
            g_seen_tid.add(tid)
        if not is_fresh(sig):                  # 过期信号丢弃
            continue
        if already_submitted(sig, snap):       # 券商侧复查:已下过/已成交 -> 跳过
            log("已存在委托/成交，判为重复，跳过 %s %s tid=%s" %
                (sig.get("action"), sig.get("code"), tid), "WARN")
            continue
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
    _process_followups()            # 驱动分层下单状态机(对手价->撤->五档->重试,只买缺口)
    _maybe_daily_login_check()      # 每交易日 09:15 起做一次登录自检(企业微信告警)
    global g_last_hb
    now = time.time()
    if now - g_last_hb >= 1800:
        g_last_hb = now
        log("心跳: 运行正常, 游标=%d 已执行 %d 笔" % (g_cursor, len(g_seen_tid)))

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
    log("子账号跟单端启动")
    log("账号=%s 标签=%s 跟单比例=%.2f 权重微调=%.3f 下单方式=%s" %
        (ACCOUNT_ID, SIGNAL_TAG, FOLLOW_RATIO, FOLLOW_WEIGHT_MULT, ORDER_MODE))
    log("中转=%s" % RELAY_URL)
    try:
        ContextInfo.set_account(ACCOUNT_ID)
    except Exception as e:
        log("set_account 异常 %s" % e, "ERR")

    # 后台拉取线程(内部先对齐 head_seq 再增量拉)
    t = threading.Thread(target=_poll_loop)
    t.setDaemon(True)
    t.start()

    # 100ms 定时器(执行驱动)
    try:
        ContextInfo.run_time("on_timer", "%dnMilliSecond" % POLL_INTERVAL_MS,
                             "2000-01-01 00:00:00")
        log("已注册 %dms 定时器" % POLL_INTERVAL_MS)
    except Exception as e:
        log("run_time 注册失败(将仅靠 handlebar 驱动): %s" % e, "ERR")

    g_last_hb = time.time()
    g_inited = True
    log("初始化完成，开始跟单...")

def handlebar(ContextInfo):
    """备用驱动：run_time 不可用时靠行情 tick 也能执行(节流~100ms)。"""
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
