#!/usr/bin/env python3
"""
Intraday scanner for Indian stocks (NSE).

What it does
  1. Pulls the last ~4 sessions of 5-minute candles (yfinance, free).
  2. Looks for institutional-footprint proxies per stock:
       - price vs today's VWAP
       - breakout of previous-day high / low
       - opening-range (first 15 min) breakout
       - volume vs the same time of day on earlier sessions
       - 4-session trend
       - POC = price where the most volume traded over 4 sessions
  3. Reads market-news headlines (RSS) and scores them positive/negative,
     per stock and for the market overall.
  4. Tries to read the latest FII/DII net flow from NSE (best effort).
  5. Ranks stocks, prints BUY / SELL ideas with entry, stop-loss, target,
     and writes report.html.

Install:   pip install yfinance pandas numpy
Run once:  python intraday_scanner.py
Live loop: python intraday_scanner.py --loop 5      (refresh every 5 min)
Options:   --top 8   --min-score 3

IMPORTANT
  - FII/big-trader prices are NOT public in real time. This tool infers
    footprints from price, volume and news. It cannot see their orders.
  - Output is a screening aid, not investment advice. Always use the
    stop-loss, size positions small, and backtest before trusting it.
  - Free data can be delayed or have gaps; a broker API is better for
    real trading.
"""
import argparse
import datetime as dt
import html
import json
import sys
import time
import urllib.request

import numpy as np
import pandas as pd

try:
    import yfinance as yf
except ImportError:
    sys.exit("Missing package. Run: pip install yfinance pandas numpy")

# Edit this list freely. Key = NSE symbol, value = words to match in news.
STOCKS = {
    "RELIANCE": ["reliance"], "TCS": ["tcs", "tata consultancy"],
    "HDFCBANK": ["hdfc bank"], "ICICIBANK": ["icici bank"],
    "INFY": ["infosys"], "BHARTIARTL": ["airtel"], "ITC": ["itc "],
    "SBIN": ["sbi ", "state bank"], "LT": ["larsen", "l&t"],
    "HINDUNILVR": ["hindustan unilever", "hul "], "KOTAKBANK": ["kotak"],
    "AXISBANK": ["axis bank"], "BAJFINANCE": ["bajaj finance"],
    "MARUTI": ["maruti"], "SUNPHARMA": ["sun pharma"], "TITAN": ["titan"],
    "ASIANPAINT": ["asian paints"], "ULTRACEMCO": ["ultratech"],
    "NTPC": ["ntpc"], "ONGC": ["ongc"], "POWERGRID": ["power grid"],
    "TATASTEEL": ["tata steel"], "M&M": ["mahindra & mahindra", "m&m"],
    "HCLTECH": ["hcl tech"], "WIPRO": ["wipro"], "TECHM": ["tech mahindra"],
    "ADANIENT": ["adani enterprises"], "ADANIPORTS": ["adani ports"],
    "COALINDIA": ["coal india"], "JSWSTEEL": ["jsw steel"],
    "BAJAJFINSV": ["bajaj finserv"], "NESTLEIND": ["nestle"],
    "INDUSINDBK": ["indusind"], "GRASIM": ["grasim"], "CIPLA": ["cipla"],
    "DRREDDY": ["dr reddy"], "EICHERMOT": ["eicher"],
    "HEROMOTOCO": ["hero motocorp"], "BPCL": ["bpcl"],
    "HINDALCO": ["hindalco"], "APOLLOHOSP": ["apollo hospitals"],
    "BRITANNIA": ["britannia"], "SBILIFE": ["sbi life"],
    "HDFCLIFE": ["hdfc life"], "SHRIRAMFIN": ["shriram finance"],
    "BAJAJ-AUTO": ["bajaj auto"], "TRENT": ["trent"],
}

NEWS_FEEDS = [
    "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
    "https://www.moneycontrol.com/rss/marketreports.xml",
    "https://www.business-standard.com/rss/markets-106.rss",
]
POS = ["surge", "rally", "gain", "jump", "record high", "upgrade", "profit",
       "beat", "strong", "order win", "bullish", "rise", "soar", "outperform",
       "buy rating", "approval", "wins"]
NEG = ["fall", "slump", "plunge", "downgrade", "loss", "miss", "weak", "probe",
       "fraud", "penalty", "bearish", "drop", "cut", "tumble", "raid",
       "default", "selloff", "sell-off", "crash", "warning", "ban"]
UA = {"User-Agent": "Mozilla/5.0"}


# ---------------------------------------------------------------- news
def fetch_headlines():
    import xml.etree.ElementTree as ET
    out = []
    for url in NEWS_FEEDS:
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=10) as r:
                root = ET.fromstring(r.read())
            for it in root.iter("item"):
                t = it.findtext("title")
                if t:
                    out.append(html.unescape(t.strip()))
        except Exception as e:
            print(f"  [news] could not read {url.split('/')[2]}: {e}")
    return out


def headline_score(h):
    h = h.lower()
    return sum(w in h for w in POS) - sum(w in h for w in NEG)


def news_scores(headlines):
    market = int(np.sign(sum(headline_score(h) for h in headlines))) if headlines else 0
    per = {}
    for sym, keys in STOCKS.items():
        s, hits = 0, []
        for h in headlines:
            hl = h.lower() + " "
            if any(k in hl for k in keys):
                s += headline_score(h)
                hits.append(h)
        per[sym] = (int(np.sign(s)), hits[:2])
    return market, per


# ------------------------------------------------------------- FII/DII
def fii_dii():
    """Best effort: NSE blocks scripts at times. Returns list of dicts or None."""
    try:
        import http.cookiejar
        import urllib.request as ur
        jar = http.cookiejar.CookieJar()
        op = ur.build_opener(ur.HTTPCookieProcessor(jar))
        h = {"User-Agent": "Mozilla/5.0", "Accept": "application/json",
             "Referer": "https://www.nseindia.com/"}
        op.open(ur.Request("https://www.nseindia.com", headers=h), timeout=10)
        r = op.open(ur.Request("https://www.nseindia.com/api/fiidiiTradeReact",
                               headers=h), timeout=10)
        return json.loads(r.read())
    except Exception:
        return None


# ---------------------------------------------------------- price data
def download(symbols):
    tickers = [s + ".NS" for s in symbols]
    data = yf.download(tickers, period="5d", interval="5m", group_by="ticker",
                       auto_adjust=False, progress=False, threads=True)
    out = {}
    for s in symbols:
        t = s + ".NS"
        try:
            df = data[t].dropna(subset=["Close", "Volume"])
            if len(df):
                out[s] = df
        except Exception:
            pass
    return out


def analyse(sym, df, news_sign):
    df = df.copy()
    idx = df.index
    if idx.tz is None:
        idx = idx.tz_localize("UTC")
    df.index = idx.tz_convert("Asia/Kolkata")
    df["date"] = df.index.date
    days = sorted(df["date"].unique())[-4:]
    df = df[df["date"].isin(days)]
    if len(days) < 2:
        return None
    today, prev = df[df["date"] == days[-1]], df[df["date"] != days[-1]]
    pday = df[df["date"] == days[-2]]
    n = len(today)
    if n < 3:
        return None

    tp = (today.High + today.Low + today.Close) / 3
    vwap = float((tp * today.Volume).sum() / max(today.Volume.sum(), 1))
    last = float(today.Close.iloc[-1])
    pdh, pdl = float(pday.High.max()), float(pday.Low.min())
    orh, orl = float(today.iloc[:3].High.max()), float(today.iloc[:3].Low.min())

    prev_cum = [g.Volume.iloc[:n].sum() for _, g in prev.groupby("date")]
    vol_ratio = float(today.Volume.sum() / max(np.mean(prev_cum), 1))
    trend = float((last / df[df["date"] == days[0]].Open.iloc[0] - 1) * 100)
    rng = float(np.mean([(g.High.max() - g.Low.min()) / g.Close.iloc[-1] * 100
                         for _, g in df.groupby("date")]))

    tpa = (df.High + df.Low + df.Close) / 3
    hist, edges = np.histogram(tpa, bins=30, weights=df.Volume)
    i = int(hist.argmax())
    poc = float((edges[i] + edges[i + 1]) / 2)

    score, why = 0, []
    if last > vwap: score += 2; why.append("above VWAP")
    else: score -= 2; why.append("below VWAP")
    if last > pdh: score += 1; why.append("broke prev-day high")
    elif last < pdl: score -= 1; why.append("broke prev-day low")
    if last > orh: score += 1; why.append("opening-range breakout up")
    elif last < orl: score -= 1; why.append("opening-range breakdown")
    if vol_ratio >= 1.5:
        score += 1 if last > vwap else -1
        why.append(f"volume {vol_ratio:.1f}x normal")
    if trend > 1: score += 1; why.append(f"{trend:+.1f}% over {len(days)} sessions")
    elif trend < -1: score -= 1; why.append(f"{trend:+.1f}% over {len(days)} sessions")
    score += news_sign
    if news_sign: why.append("news positive" if news_sign > 0 else "news negative")

    side = "BUY" if score >= 3 else "SELL" if score <= -3 else "-"
    d = 1 if side == "BUY" else -1
    sl = last * (1 - d * 0.5 * rng / 100)
    tg = last * (1 + d * 1.0 * rng / 100)
    return {
        "Stock": sym, "Signal": side, "Score": score, "Price": round(last, 2),
        "Entry": round(last, 2), "StopLoss": round(sl, 2), "Target": round(tg, 2),
        "VWAP": round(vwap, 2), "BigVolPrice(POC)": round(poc, 2),
        "VolRatio": round(vol_ratio, 2), "AvgDayRange%": round(rng, 2),
        "Why": ", ".join(why),
    }


# --------------------------------------------------------------- report
def run(args):
    print(f"\n=== Scan at {dt.datetime.now():%d %b %Y %H:%M:%S} ===")
    heads = fetch_headlines()
    mkt, per_news = news_scores(heads)
    print(f"News: {len(heads)} headlines, market tone: "
          f"{'positive' if mkt > 0 else 'negative' if mkt < 0 else 'neutral'}")

    flows = fii_dii()
    if flows:
        print("FII/DII (NSE, net, Rs crore):")
        for r in flows:
            print(f"  {r.get('category')}: buy {r.get('buyValue')}, "
                  f"sell {r.get('sellValue')}, net {r.get('netValue')}")
    else:
        print("FII/DII: could not fetch from NSE (check nseindia.com manually).")

    print("Downloading price data ...")
    data = download(list(STOCKS))
    rows = []
    for s, df in data.items():
        r = analyse(s, df, per_news[s][0])
        if r:
            r["News"] = " | ".join(per_news[s][1])
            rows.append(r)
    if not rows:
        print("No data. Market may be closed or the data source is blocked.")
        return
    res = pd.DataFrame(rows)
    res["abs"] = res["Score"].abs()
    res = res.sort_values("abs", ascending=False).drop(columns="abs")
    picks = res[res["Score"].abs() >= args.min_score]
    buys = picks[picks.Signal == "BUY"].head(args.top)
    sells = picks[picks.Signal == "SELL"].head(args.top)
    cols = ["Stock", "Score", "Entry", "StopLoss", "Target", "BigVolPrice(POC)",
            "VolRatio", "Why"]
    pd.set_option("display.width", 250, "display.max_colwidth", 70)
    print("\nBUY ideas:\n", buys[cols].to_string(index=False) if len(buys) else "none")
    print("\nSELL ideas:\n", sells[cols].to_string(index=False) if len(sells) else "none")

    page = ["<html><head><meta charset='utf-8'><title>Intraday report</title>"
            "<style>body{font-family:sans-serif;margin:24px}table{border-collapse:"
            "collapse}td,th{border:1px solid #ccc;padding:4px 8px;font-size:13px}"
            "th{background:#eee}</style></head><body>"
            f"<h2>Intraday scan {dt.datetime.now():%d %b %Y %H:%M}</h2>"
            "<p>Screening aid only, not investment advice. Use stop-losses.</p>",
            "<h3>BUY</h3>", buys[cols].to_html(index=False),
            "<h3>SELL</h3>", sells[cols].to_html(index=False),
            "<h3>All stocks</h3>", res.to_html(index=False), "</body></html>"]
    with open("report.html", "w", encoding="utf-8") as f:
        f.write("".join(page))
    print("\nSaved report.html")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--loop", type=int, default=0, help="refresh every N minutes")
    ap.add_argument("--top", type=int, default=5)
    ap.add_argument("--min-score", type=int, default=3)
    a = ap.parse_args()
    while True:
        run(a)
        if not a.loop:
            break
        time.sleep(a.loop * 60)
