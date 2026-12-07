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
