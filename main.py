"""Stock Radar backend: multi-market scanner + news archive + push alerts.
Screening aid only, not investment advice."""
import os, json, time, threading, html, datetime as dt, urllib.request
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
import numpy as np, pandas as pd, yfinance as yf
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
import intraday_scanner as sc   # reuses your original India logic

UA = {"User-Agent": "Mozilla/5.0"}
US = {s: [s.lower()] for s in "AAPL MSFT NVDA AMZN GOOGL META TSLA JPM XOM WMT NFLX AMD".split()}
US.update({"AAPL": ["apple"], "MSFT": ["microsoft"], "NVDA": ["nvidia"], "AMZN": ["amazon"],
           "GOOGL": ["google", "alphabet"], "META": ["meta "], "TSLA": ["tesla"], "JPM": ["jpmorgan"],
           "XOM": ["exxon"], "WMT": ["walmart"], "NFLX": ["netflix"], "AMD": ["amd "]})
UK = {"HSBA": ["hsbc"], "BP": ["bp "], "SHEL": ["shell"], "AZN": ["astrazeneca"], "ULVR": ["unilever"],
      "BARC": ["barclays"], "LLOY": ["lloyds"], "GSK": ["gsk"], "RIO": ["rio tinto"], "VOD": ["vodafone"]}
MK = {
 "IN": dict(sfx=".NS", tz="Asia/Kolkata", cur="Rs", syms=sc.STOCKS, feeds=sc.NEWS_FEEDS),
 "US": dict(sfx="", tz="America/New_York", cur="$", syms=US, feeds=[
     "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=15839069",
     "https://feeds.content.dowjones.io/public/rss/mw_marketpulse"]),
 "UK": dict(sfx=".L", tz="Europe/London", cur="GBp", syms=UK, feeds=[
     "https://feeds.bbci.co.uk/news/business/rss.xml", "https://www.theguardian.com/uk/business/rss"]),
}
ARCH = "news_archive.json"; lock = threading.Lock()


def load_arch():
    try: return json.load(open(ARCH))
    except Exception: return []


def fetch_news(m):
    cfg, items, arch = MK[m], [], load_arch()
    seen = {a["t"] for a in arch}
    for u in cfg["feeds"]:
        try:
            root = ET.fromstring(urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=10).read())
            for it in root.iter("item"):
                t = html.unescape((it.findtext("title") or "").strip())
                if not t or t in seen: continue
                try: ts = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
                except Exception: ts = time.time()
                low = t.lower() + " "
                hit = [s for s, k in cfg["syms"].items() if any(x in low for x in k)]
                items.append(dict(t=t, m=m, ts=ts, sc=sc.headline_score(t), syms=hit,
                                  link=it.findtext("link"), src=u.split("/")[2]))
                seen.add(t)
        except Exception: pass
    if items:
        cut = time.time() - 30 * 86400
        with lock: json.dump([a for a in arch + items if a["ts"] > cut], open(ARCH, "w"))
    return items


def news(m, days=1):
    fetch_news(m); cut = time.time() - days * 86400
    out = [a for a in load_arch() if a["m"] == m and a["ts"] > cut]
    out.sort(key=lambda a: -a["ts"])
    tone = int(np.sign(sum(a["sc"] for a in out))) if out else 0
    return out, tone


def analyse(m, sym, df, ns):
    cfg = MK[m]; df = df.copy(); idx = df.index
    if idx.tz is None: idx = idx.tz_localize("UTC")
    # trick: make wall-clock = local exchange time so the original analyse() splits days correctly
    df.index = idx.tz_convert(cfg["tz"]).tz_localize(None).tz_localize("Asia/Kolkata")
    r = sc.analyse(sym, df, ns)
    if not r: return None
    z = r["Price"] * 0.2 * r["AvgDayRange%"] / 100
    r.update(From=round(r["Price"] - z, 2), To=round(r["Price"] + z, 2), Market=m, Cur=cfg["cur"])
    return r


HRS = {"IN": ((9, 15), (15, 30)), "US": ((9, 30), (16, 0)), "UK": ((8, 0), (16, 30))}
def in_hours(m):
    from zoneinfo import ZoneInfo
    n = dt.datetime.now(ZoneInfo(MK[m]["tz"])); (a, b), (c, d) = HRS[m]
    return n.weekday() < 5 and dt.time(a, b) <= n.time() <= dt.time(c, d)

_cache = {}
def scan(m, extra=""):
    key = (m, extra)
    if key in _cache and time.time() - _cache[key][0] < _cache[key][2]: return _cache[key][1]
    cfg = MK[m]; syms = dict(cfg["syms"])
    for s in filter(None, extra.upper().split(",")): syms.setdefault(s.strip(), [s.strip().lower() + " "])
    items, tone = news(m, 2)
    per = {}
    for s, k in syms.items():
        sg = sum(a["sc"] for a in items if s in a["syms"] or any(x in a["t"].lower() + " " for x in k))
        per[s] = int(np.sign(sg))
    rows, latest = [], 0.0
    try:
        d = yf.download([s + cfg["sfx"] for s in syms], period="5d", interval="5m", group_by="ticker",
                        auto_adjust=False, progress=False, threads=True)
        for s in syms:
            try:
                df = d[s + cfg["sfx"]].dropna(subset=["Close", "Volume"])
                if len(df): latest = max(latest, df.index.max().timestamp())
                r = analyse(m, s, df, per[s]) if len(df) else None
                if r: r["News"] = [a["t"] for a in items if s in a["syms"]][:2]; rows.append(r)
            except Exception: pass
    except Exception: pass
    rows.sort(key=lambda r: -abs(r["Score"]))
    live = in_hours(m) and latest > 0 and time.time() - latest < 1800   # in session AND bars still arriving (false on holidays)
    res = dict(market=m, open=live, asof=latest or None, tone=tone, headlines=len(items), signals=rows, at=time.time())
    _cache[key] = (time.time(), res, 120 if live else 900); return res


def notify(r):
    topic = os.getenv("NTFY_TOPIC")
    if not topic: return
    lo, hi = float(os.getenv("ALERT_MIN_PRICE", 0)), float(os.getenv("ALERT_MAX_PRICE", 1e12))
    if not lo <= r["Price"] <= hi: return
    side = r["Signal"]
    body = (f"{side} {r['Stock']} ({r['Market']}) range {r['Cur']}{r['From']}-{r['To']}\n"
            f"Stop {r['StopLoss']} | Target {r['Target']}\n{r['Why']}")
    req = urllib.request.Request("https://ntfy.sh/" + topic, body.encode(), method="POST",
          headers={"Title": f"Stock Radar: {side} {r['Stock']}", "Tags": "chart_with_upwards_trend" if side == "BUY" else "chart_with_downwards_trend"})
    try: urllib.request.urlopen(req, timeout=10)
    except Exception: pass


def worker():
    sent = set(); mins = int(os.getenv("SCAN_MINUTES", 5)); mk = os.getenv("ALERT_MARKETS", "IN,US,UK").split(",")
    while True:
        for m in mk:
            try:
                res = scan(m)
                for r in (res["signals"] if res.get("open") else []):
                    k = (m, r["Stock"], r["Signal"], dt.date.today())
                    if r["Signal"] in ("BUY", "SELL") and abs(r["Score"]) >= int(os.getenv("ALERT_MIN_SCORE", 4)) and k not in sent:
                        sent.add(k); notify(r)
            except Exception: pass
        time.sleep(mins * 60)


app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
threading.Thread(target=worker, daemon=True).start()

@app.get("/api/scan")
def api_scan(market: str = "IN", extra: str = ""): return scan(market if market in MK else "IN", extra)

@app.get("/api/news")
def api_news(market: str = "IN", days: int = 1):
    out, tone = news(market if market in MK else "IN", min(days, 30)); return dict(tone=tone, items=out[:150])

for _p, _f in [("/", "index.html"), ("/manifest.json", "manifest.json"), ("/sw.js", "sw.js"), ("/icon.svg", "icon.svg")]:
    app.add_api_route(_p, (lambda f=_f: FileResponse(f)), methods=["GET"], include_in_schema=False)


# ================= v2: charts, search, live quotes, long-term picks =================
import io, urllib.parse
from concurrent.futures import ThreadPoolExecutor
UNIV = []; LT = dict(rows=[], done=0, total=0)
RNG = {"1d": ("1d", "1m"), "5d": ("5d", "5m"), "1mo": ("1mo", "30m"), "6mo": ("6mo", "1d"), "1y": ("1y", "1d"), "5y": ("5y", "1wk")}


def load_universe():
    global UNIV
    try:   # every NSE-listed equity; falls back to the built-in list if NSE blocks the server
        raw = urllib.request.urlopen(urllib.request.Request(
            "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv", headers=UA), timeout=25).read().decode()
        df = pd.read_csv(io.StringIO(raw)); df.columns = [c.strip() for c in df.columns]
        UNIV = [s.strip() for s in df[df["SERIES"].str.strip() == "EQ"]["SYMBOL"]]
    except Exception:
        UNIV = list(sc.STOCKS)


def rsi(c, n=14):
    d = c.diff(); up = d.clip(lower=0).rolling(n).mean(); dn = (-d.clip(upper=0)).rolling(n).mean()
    return float(100 - 100 / (1 + (up / dn).iloc[-1]))


def lt_score(s, df):
    c, v = df["Close"].dropna(), df["Volume"].dropna()
    if len(c) < 200 or c.iloc[-1] < 20 or v.tail(20).mean() < 50000: return None
    p = float(c.iloc[-1]); m50, m200 = float(c.tail(50).mean()), float(c.tail(200).mean())
    r6, r12 = p / float(c.iloc[-126]) - 1, p / float(c.iloc[0]) - 1
    hi, vol, rs = float(c.tail(250).max()), float(c.pct_change().tail(120).std() * 16), rsi(c)
    n, why = 0, []
    if p > m200: n += 2; why.append("above 200-day average")
    if m50 > m200: n += 1; why.append("50-day above 200-day (uptrend)")
    if r6 > .10: n += 1; why.append(f"6-month +{r6*100:.0f}%")
    if r12 > .15: n += 1; why.append(f"1-year +{r12*100:.0f}%")
    if p > .85 * hi: n += 1; why.append("near 52-week high")
    if vol < .35: n += 1; why.append("steady, low volatility")
    if 40 <= rs <= 68: n += 1
    elif rs > 75: n -= 1; why.append("overbought, better to wait for a dip")
    return dict(Stock=s, Price=round(p, 2), Score=n, Why=", ".join(why), RSI=round(rs),
                Ret6m=round(r6 * 100, 1), Ret12m=round(r12 * 100, 1),
                Zone=[round(min(p, m50) * .99, 2), round(p * 1.01, 2)],
                Stop=round(max(m200 * .97, p * .8), 2), Review=round(p * 1.25, 2))


def lt_worker():
    load_universe()
    while True:
        rows = {}; LT["total"] = len(UNIV)
        for i in range(0, len(UNIV), 40):
            b = UNIV[i:i + 40]
            try:
                d = yf.download([s + ".NS" for s in b], period="1y", interval="1d", group_by="ticker",
                                progress=False, threads=True, auto_adjust=True)
                for s in b:
                    try:
                        r = lt_score(s, d[s + ".NS"])
                        if r and r["Score"] >= 5: rows[s] = r
                    except Exception: pass
            except Exception: pass
            LT["done"] = min(i + 40, len(UNIV))
            LT["rows"] = sorted(rows.values(), key=lambda r: (-r["Score"], -r["Ret6m"]))[:40]
            time.sleep(2)
        for r in LT["rows"][:15]:   # fundamentals check on the best candidates
            try:
                inf = yf.Ticker(r["Stock"] + ".NS").info
                pe, roe, de = inf.get("trailingPE"), inf.get("returnOnEquity"), inf.get("debtToEquity")
                if pe: r["PE"] = round(pe, 1); r["Score"] += 1 if pe < 40 else 0
                if roe: r["ROE"] = round(roe * 100, 1); r["Score"] += 1 if roe > .15 else 0
                if de is not None and de < 100: r["Score"] += 1; r["Why"] += ", low debt"
            except Exception: pass
        LT["rows"].sort(key=lambda r: (-r["Score"], -r["Ret6m"]))
        time.sleep(6 * 3600)


threading.Thread(target=lt_worker, daemon=True).start()


@app.get("/api/longterm")
def api_lt(): return LT


@app.get("/api/search")
def api_search(q: str):
    try: qs = yf.Search(q, max_results=12).quotes
    except Exception: qs = []
    return [dict(t=x["symbol"], n=x.get("shortname") or x.get("longname"), ex=x.get("exchDisp"))
            for x in qs if x.get("quoteType") == "EQUITY"]


_lv, _lvb = {}, {"until": 0}
def live_quote(t):
    """Latest price for one symbol, cached 1 s. .NS symbols come from NSE's own quote feed (near real-time); Yahoo is the fallback."""
    c = _lv.get(t)
    if c and time.time() - c[0] < 1: return c[1]
    r = None
    if t.endswith(".NS") and time.time() > _lvb["until"]:
        try:
            q = nse("quote-equity?symbol=" + urllib.parse.quote(t[:-3]), tries=1)["priceInfo"]
            r = dict(t=t, p=float(q["lastPrice"]), ch=round(float(q["pChange"]), 2), pc=q.get("previousClose"),
                     h=q["intraDayHighLow"].get("max"), l=q["intraDayHighLow"].get("min"), src="NSE live")
        except Exception: _lvb["until"] = time.time() + 20   # NSE refusing: Yahoo for 20 s, then try NSE again
    if not r:
        try:
            f = yf.Ticker(t).fast_info; p, pc = float(f["last_price"]), float(f["previous_close"])
            r = dict(t=t, p=round(p, 2), ch=round((p / pc - 1) * 100, 2), pc=pc, src="Yahoo (can lag)")
        except Exception: r = dict(t=t)
    _lv[t] = (time.time(), r); return r


@app.get("/api/tick")
def api_tick(t: str): return live_quote(t)


@app.get("/api/quotes")
def api_quotes(t: str):
    def one(s):
        r = live_quote(s); return dict(t=s, p=r.get("p"), ch=r.get("ch")) if r.get("p") is not None else dict(t=s)
    with ThreadPoolExecutor(8) as ex: return list(ex.map(one, t.split(",")[:30]))


@app.get("/api/chart")
def api_chart(t: str, range: str = "1d"):
    p, i = RNG.get(range, RNG["1d"])
    df = yf.Ticker(t).history(period=p, interval=i, auto_adjust=False).dropna(subset=["Close"])
    c, v = [], []
    for ix, r in df.iterrows():
        tm = ix.strftime("%Y-%m-%d") if i in ("1d", "1wk") and range != "1d" else int(ix.timestamp() + ix.utcoffset().total_seconds())
        c.append(dict(time=tm, open=round(r.Open, 2), high=round(r.High, 2), low=round(r.Low, 2), close=round(r.Close, 2)))
        v.append(dict(time=tm, value=float(r.Volume), color="#22c55e66" if r.Close >= r.Open else "#ef444466"))
    pc = None
    try: pc = float(yf.Ticker(t).fast_info["previous_close"])
    except Exception: pass
    cl, tms = df["Close"], [x["time"] for x in c]
    def sma(n): return [dict(time=tm, value=round(float(val), 2)) for tm, val in zip(tms, cl.rolling(n).mean()) if val == val]
    live = (len(df) > 0 and time.time() - df.index[-1].timestamp() < 1500) if i in ("1m", "5m", "30m") else None
    return dict(c=c, v=v, pc=pc, s20=sma(20), s50=sma(50), live=live, off=int(df.index[-1].utcoffset().total_seconds()) if len(df) else 0)


# ================= v3: 52-week range, bid/ask, IPOs + GMP, price alerts =================
_dc = {}


def _old_detail(t: str):   # shadowed the real /api/detail below
    if t in _dc and time.time() - _dc[t][0] < 10: return _dc[t][1]
    tk, out = yf.Ticker(t), {}
    try:
        h = tk.history(period="1y", auto_adjust=False)
        out.update(yh=round(float(h["High"].max()), 2), yl=round(float(h["Low"].min()), 2),
                   p=round(float(h["Close"].iloc[-1]), 2), rsi=round(rsi(h["Close"])))
    except Exception: pass
    try:
        f = tk.fast_info; out.update(dh=round(float(f["day_high"]), 2), dl=round(float(f["day_low"]), 2))
    except Exception: pass
    try:   # best bid/ask only; full 5-level depth needs a broker API
        i = tk.info; out.update(bid=i.get("bid") or None, ask=i.get("ask") or None, bq=i.get("bidSize"), aq=i.get("askSize"))
    except Exception: pass
    _dc[t] = (time.time(), out); return out


_ipo = [0, []]


def ipo_rows():
    rows = []
    for u, dflt in [("https://ipowatch.in/ipo-grey-market-premium-latest-ipo-gmp/", ""), ("https://ipowatch.in/upcoming-ipo-list/", "Upcoming")]:
        try:
            page = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=15).read().decode("utf-8", "ignore")
            for df in pd.read_html(io.StringIO(page)):
                cols = {str(c).lower(): c for c in df.columns}
                g = lambda *k: next((cols[c] for c in cols if any(x in c for x in k)), None)
                nm, gp, bd, pc, dc_, ty, st = g("name", "company", "ipo"), g("gmp"), g("price"), g("change"), g("date"), g("type"), g("status")
                if not nm or not (bd or dc_): continue
                for _, r in df.iterrows():
                    c = lambda k: "" if k is None or str(r[k]) == "nan" else str(r[k]).strip()
                    row = dict(name=c(nm), gmp=c(gp), band=c(bd), pct=c(pc), date=c(dc_), type=c(ty), status=c(st) or dflt)
                    if row["name"] and row["status"].lower() in ("open", "closed", "upcoming") and not any(x["name"] == row["name"] for x in rows):
                        rows.append(row)
        except Exception: pass
    return rows


def _old_ipo():   # old ipowatch-only route; now used as a fallback inside the real /api/ipo
    if time.time() - _ipo[0] > 600:
        r = ipo_rows()
        if r: _ipo[:] = [time.time(), r]
    return _ipo[1]


AL = "alerts.json"


def jl(p):
    try: return json.load(open(p))
    except Exception: return []


def push(title, body):
    topic = os.getenv("NTFY_TOPIC")
    if topic:
        try: urllib.request.urlopen(urllib.request.Request("https://ntfy.sh/" + topic, body.encode(), method="POST", headers={"Title": title}), timeout=10)
        except Exception: pass


@app.get("/api/alert/add")
def al_add(t: str, price: float, dir: str = "above"):
    a = jl(AL) + [dict(id=int(time.time() * 1000), t=t, price=price, dir=dir)]; json.dump(a, open(AL, "w")); return a


@app.get("/api/alert/list")
def al_list(): return jl(AL)


@app.get("/api/alert/del")
def al_del(id: int):
    a = [x for x in jl(AL) if x["id"] != id]; json.dump(a, open(AL, "w")); return a


def alert_worker():
    while True:
        time.sleep(60)
        a, keep = jl(AL), []
        for x in a:
            try:
                p = float(yf.Ticker(x["t"]).fast_info["last_price"])
                hit = p >= x["price"] if x["dir"] == "above" else p <= x["price"]
            except Exception: hit = False
            if hit: push("Stock Radar price alert", f"{x['t']} is {p:.2f}, crossed {x['dir']} {x['price']}")
            else: keep.append(x)
        if len(keep) != len(a): json.dump(keep, open(AL, "w"))


threading.Thread(target=alert_worker, daemon=True).start()


# ================= v3: market overview, details, IPOs (NSE data is best-effort) =================
import http.cookiejar
_mc = {}
def cached(k, ttl, fn):
    if k in _mc and time.time() - _mc[k][0] < ttl: return _mc[k][1]
    try: v = fn()
    except Exception: v = _mc.get(k, (0, None))[1]
    _mc[k] = (time.time(), v); return v

H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
     "Accept": "application/json, text/plain, */*", "Accept-Language": "en-US,en;q=0.9", "Referer": "https://www.nseindia.com/"}
try:   # same browser-like TLS fingerprint yfinance uses; NSE's Akamai firewall rejects plain urllib/requests far more often
    from curl_cffi import requests as _cr
    def _mk(): return _cr.Session(impersonate="chrome")
    TRANSPORT = "curl_cffi"
except Exception:
    import requests as _rq
    def _mk(): return _rq.Session()
    TRANSPORT = "requests"
_sess = {"op": None, "t": 0}

def nse(path, tries=2):   # reuses one NSE session, refreshes cookies and retries if NSE rejects it
    err = None
    for k in range(tries):
        try:
            if not _sess["op"] or k or time.time() - _sess["t"] > 300:
                op = _mk()
                for u in ("https://www.nseindia.com", "https://www.nseindia.com/market-data/live-equity-market"):
                    op.get(u, headers={**H, "Accept": "text/html"}, timeout=10)
                _sess.update(op=op, t=time.time())
            r = _sess["op"].get("https://www.nseindia.com/api/" + path, headers=H, timeout=10)
            r.raise_for_status()
            return r.json()
        except Exception as e: err = e
    raise err

_src, _nl = {}, {}
try: _nl = json.load(open("nse_last.json"))
except Exception: pass

def feed(key, ttl, fn):
    """Live NSE data while NSE answers; last good copy (saved on disk, survives restarts) when it does not. Retries every 30 s after a failure."""
    c = _mc.get(key)
    if c and time.time() - c[0] < ttl: return c[1]
    try:
        v = fn()
        if not v: raise ValueError("empty")
        _src[key] = dict(ts=time.time(), stale=False); _nl[key] = dict(ts=time.time(), v=v)
        try: json.dump(_nl, open("nse_last.json", "w"))
        except Exception: pass
        _mc[key] = (time.time(), v); return v
    except Exception:
        s = _nl.get(key); _src[key] = dict(ts=s["ts"] if s else None, stale=True)
        v = s["v"] if s else None; _mc[key] = (time.time() - ttl + 30, v); return v

def is_open():
    n = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30)))
    return n.weekday() < 5 and dt.time(9, 15) <= n.time() <= dt.time(15, 30)

def open_now():
    def f():
        for x in nse("marketStatus")["marketState"]:
            if x.get("market") == "Capital Market": return str(x.get("marketStatus", "")).lower() == "open"
    r = cached("ms", 60, f)
    return is_open() if r is None else bool(r)

IDX = "^NSEI,^BSESN,^NSEBANK,^GSPC,^IXIC,^FTSE"
def movers():
    d = yf.download([s + ".NS" for s in sc.STOCKS], period="5d", interval="1d", group_by="ticker", progress=False, threads=True)
    rows = []
    for s in sc.STOCKS:
        try:
            c = d[s + ".NS"]["Close"].dropna()
            rows.append(dict(t=s + ".NS", n=s, p=round(float(c.iloc[-1]), 2), ch=round(float(c.iloc[-1] / c.iloc[-2] - 1) * 100, 2), v=float(d[s + ".NS"]["Volume"].dropna().iloc[-1])))
        except Exception: pass
    va = sorted(rows, key=lambda r: -r["v"] * r["p"])[:8]
    rows.sort(key=lambda r: -r["ch"]); return dict(g=rows[:6], l=rows[-6:][::-1], va=va)

def _active():
    return [dict(n=x["symbol"], p=x.get("lastPrice"), ch=x.get("pChange"), v=x.get("totalTradedVolume"))
            for x in nse("live-analysis-most-active-securities?index=volume")["data"][:8]]

@app.get("/api/market")
def api_market():
    jobs = dict(open=open_now, idx=lambda: cached("idx", 20, lambda: api_quotes(IDX)), mv=lambda: cached("mv", 120, movers),
                fii=lambda: feed("fii", 600, lambda: nse("fiidiiTradeReact")), act=lambda: feed("act", 60, _active))
    with ThreadPoolExecutor(5) as ex:
        fut = {k: ex.submit(f) for k, f in jobs.items()}
        out = {k: f.result() for k, f in fut.items()}
    out["mv"] = out["mv"] or {}; out["src"] = _src; out["hrs"] = {k: in_hours(k) for k in HRS}; return out

@app.get("/api/detail")
def api_detail(t: str):
    i = yf.Ticker(t).info; g = i.get
    return dict(hi=g("fiftyTwoWeekHigh"), lo=g("fiftyTwoWeekLow"), bid=g("bid"), ask=g("ask"), bs=g("bidSize"), as_=g("askSize"),
                cap=g("marketCap"), pe=g("trailingPE"), ins=g("heldPercentInsiders"), inst=g("heldPercentInstitutions"),
                vol=g("volume"), dh=g("dayHigh"), dl=g("dayLow"))

@app.get("/api/ipo")
def api_ipo():
    def part(p):
        try: return nse(p)
        except Exception: return []
    def f():
        e, st = dt.date.today(), dt.date.today() - dt.timedelta(days=45)
        d = dict(cur=part("ipo-current-issue"), up=part("all-upcoming-issues?category=ipo"),
                 past=part(f"public-past-issues?from_date={st:%d-%m-%Y}&to_date={e:%d-%m-%Y}&security_type=all"))
        if not any(d.values()):   # NSE refused: use ipowatch (has GMP too) mapped to the same shape
            for r in ipo_rows():
                k = {"open": "cur", "upcoming": "up"}.get(r["status"].lower(), "past")
                d[k].append(dict(companyName=r["name"], issueStartDate=r["date"], priceBand=r["band"], gmp=r["gmp"], gmpPct=r["pct"]))
        return d if any(d.values()) else None
    return feed("ipo", 900, f) or dict(cur=[], up=[], past=[])


@app.get("/api/diag")   # open this link to see whether NSE is reachable from your server
def api_diag():
    out = {"transport": TRANSPORT, "market_open_by_clock": is_open(), "market_open_by_nse": open_now()}
    for k, p in [("fii_dii", "fiidiiTradeReact"), ("most_active", "live-analysis-most-active-securities?index=volume"), ("ipo_current", "ipo-current-issue"), ("market_status", "marketStatus")]:
        try: x = nse(p); out[k] = "OK (%d items)" % len(x if isinstance(x, list) else x.get("data", x))
        except Exception as e: out[k] = "FAILED: " + str(e)[:120]
    return out
