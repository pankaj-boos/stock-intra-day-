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


_cache = {}
def scan(m, extra=""):
    key = (m, extra)
    if key in _cache and time.time() - _cache[key][0] < 120: return _cache[key][1]
    cfg = MK[m]; syms = dict(cfg["syms"])
    for s in filter(None, extra.upper().split(",")): syms.setdefault(s.strip(), [s.strip().lower() + " "])
    items, tone = news(m, 2)
    per = {}
    for s, k in syms.items():
        sg = sum(a["sc"] for a in items if s in a["syms"] or any(x in a["t"].lower() + " " for x in k))
        per[s] = int(np.sign(sg))
    rows = []
    try:
        d = yf.download([s + cfg["sfx"] for s in syms], period="5d", interval="5m", group_by="ticker",
                        auto_adjust=False, progress=False, threads=True)
        for s in syms:
            try:
                df = d[s + cfg["sfx"]].dropna(subset=["Close", "Volume"])
                r = analyse(m, s, df, per[s]) if len(df) else None
                if r: r["News"] = [a["t"] for a in items if s in a["syms"]][:2]; rows.append(r)
            except Exception: pass
    except Exception: pass
    rows.sort(key=lambda r: -abs(r["Score"]))
    res = dict(market=m, tone=tone, headlines=len(items), signals=rows, at=time.time())
    _cache[key] = (time.time(), res); return res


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
                for r in scan(m)["signals"]:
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
import io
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


@app.get("/api/quotes")
def api_quotes(t: str):
    def one(s):
        try:
            f = yf.Ticker(s).fast_info; p, pc = float(f["last_price"]), float(f["previous_close"])
            return dict(t=s, p=round(p, 2), ch=round((p / pc - 1) * 100, 2))
        except Exception: return dict(t=s)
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
    return dict(c=c, v=v, pc=pc)
