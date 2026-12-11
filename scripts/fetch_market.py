#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/fetch_market.py
-----------------------
Pobiera roczne notowania dzienne (OHLCV) dla wszystkich spółek WIG20 (20) i sWIG80 (80)
oraz nagłówki najnowszych raportów ESPI i wiadomości (ostatnie 30 dni), a następnie
zapisuje wynik do pliku data/market_data.json na potrzeby GitHub Pages.

Nie wymaga żadnych zewnętrznych bibliotek (tylko biblioteka standardowa Pythona 3).
Uruchomienie lokalne lub w GitHub Actions:
    python scripts/fetch_market.py
"""

from __future__ import annotations

import concurrent.futures
import csv
import datetime as dt
import email.utils
import gzip
import html
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

WARSAW_TZ = ZoneInfo("Europe/Warsaw")

# =============================================================================
# 1. KATALOG SPÓŁEK GPW: WIG20 (20) + sWIG80 (80)
# Format: "TICKER": ("Nazwa spółki", ["aliasy_tickerów"])
# =============================================================================

WIG20: Dict[str, Tuple[str, List[str]]] = {
    "ALE": ("Allegro", []),
    "ALR": ("Alior Bank", []),
    "BDX": ("Budimex", []),
    "CDR": ("CD Projekt", []),
    "DNP": ("Dino Polska", []),
    "EBP": ("Erste Group Bank Polska", ["SPL"]),
    "KGH": ("KGHM", []),
    "KRU": ("Kruk", []),
    "KTY": ("Grupa Kęty", []),
    "LPP": ("LPP", []),
    "MBK": ("mBank", []),
    "MDV": ("Modivo", ["CCC"]),
    "PCO": ("Pepco Group", []),
    "PEO": ("Bank Pekao", []),
    "PGE": ("PGE", []),
    "PKN": ("Orlen", []),
    "PKO": ("PKO BP", []),
    "PZU": ("PZU", []),
    "TPE": ("Tauron", []),
    "ZAB": ("Żabka", []),
}

SWIG80: Dict[str, Tuple[str, List[str]]] = {
    "11B": ("11 bit studios", []),
    "AGO": ("Agora", []),
    "AMB": ("Ambra", []),
    "AMC": ("Amica", []),
    "ANR": ("Answear", []),
    "APT": ("Apator", []),
    "ARH": ("Archicom", []),
    "ARL": ("Arlen", []),
    "AST": ("Astarta", []),
    "ATC": ("Arctic Paper", []),
    "1AT": ("Atal", []),
    "ATR": ("Atrem", []),
    "ABS": ("Asseco Business Solutions", []),
    "BCX": ("Bioceltix", []),
    "BIO": ("Bioton", []),
    "BLO": ("Bloober Team", []),
    "BOS": ("BOŚ Bank", []),
    "BRS": ("Boryszew", []),
    "CIG": ("CI Games", []),
    "CLN": ("Celon Pharma", []),
    "CMP": ("Comp", []),
    "COG": ("Cognor", []),
    "CRJ": ("Creepy Jar", []),
    "CRQ": ("Creotech Quantum", ["CRI"]),
    "CTX": ("Captor Therapeutics", []),
    "DAD": ("Dadelo", []),
    "DAT": ("DataWalk", []),
    "DCR": ("Decora", []),
    "DIG": ("Digital Network", []),
    "ECH": ("Echo Investment", []),
    "ELT": ("Elektrotim", []),
    "ENT": ("Enter Air", []),
    "EUR": ("Eurocash", []),
    "FRO": ("Ferro", []),
    "FTE": ("Forte", []),
    "GRX": ("GreenX Metals", []),
    "HUG": ("Huuuge", []),
    "IMC": ("IMC", []),
    "KGN": ("Kogeneracja", []),
    "LWB": ("Bogdanka", []),
    "MCI": ("MCI Capital", []),
    "MDG": ("Medicalgorithmics", []),
    "MDN": ("Medinice", []),
    "MLG": ("MLP Group", []),
    "MNC": ("Mennica Polska", []),
    "MRC": ("Mercator Medical", []),
    "MSZ": ("Mostostal Zabrze", []),
    "NWG": ("Niewiadów", ["VCP"]),
    "OND": ("Onde", []),
    "OPN": ("Oponeo.pl", []),
    "PAS": ("Passus", []),
    "PCR": ("PCC Rokita", []),
    "PLW": ("PlayWay", []),
    "QRS": ("Quercus TFI", []),
    "REX": ("Rex", []),
    "ROB": ("Robyg", []),
    "RVU": ("Ryvu Therapeutics", []),
    "SCW": ("Scanway", []),
    "SCP": ("SCPFL", []),
    "SEL": ("Selena FM", []),
    "SLV": ("Selvita", []),
    "SKA": ("Śnieżka", []),
    "SNB": ("Syn2Bio", []),
    "SNK": ("Sanok Rubber", []),
    "STX": ("Stalexport", []),
    "STP": ("Stalprodukt", []),
    "SVE": ("Syntaverse", []),
    "SGN": ("Sygnity", []),
    "TAR": ("Tarczyński", []),
    "TOR": ("Torpol", []),
    "TOA": ("Toya", []),
    "UNI": ("Unibep", []),
    "UNT": ("Unimot", []),
    "VGO": ("Vigo Photonics", []),
    "VOT": ("Votum", []),
    "VRG": ("VRG", []),
    "WLT": ("Wielton", []),
    "WWL": ("Wawel", []),
    "ZEP": ("ZE PAK", []),
    "ZRE": ("Zremb", []),
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, application/xml, text/xml, */*",
    "Accept-Language": "pl-PL,pl;q=0.9,en;q=0.8",
    "Accept-Encoding": "gzip",
}

NEWS_DAYS = 30
MAX_NEWS_PER_STOCK = 8
MAX_WORKERS = 8
OUT_PATH = Path("data") / "market_data.json"


# =============================================================================
# 2. WARSTWA HTTP (TYLKO STDLIB)
# =============================================================================

def http_get_text(url: str, timeout: int = 12, retries: int = 2) -> Optional[str]:
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            if e.code in (404, 400):
                return None
            if attempt < retries:
                time.sleep(0.6 * (attempt + 1))
        except Exception:
            if attempt < retries:
                time.sleep(0.5 * (attempt + 1))
    return None


# =============================================================================
# 3. POBIERANIE ŚWIEC DZIENNYCH 1R (YAHOO FINANCE -> STOOQ FALLBACK)
# =============================================================================

def fetch_yahoo_bars(symbol: str) -> Optional[List[Dict[str, Any]]]:
    url = (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}"
        "?range=1y&interval=1d&includePrePost=false"
    )
    txt = http_get_text(url, timeout=12, retries=2)
    if not txt:
        return None
    try:
        payload = json.loads(txt)
        results = payload.get("chart", {}).get("result")
        if not results:
            return None
        r0 = results[0]
        timestamps = r0.get("timestamp") or []
        quotes = (r0.get("indicators", {}).get("quote") or [{}])[0]
        opens = quotes.get("open") or []
        highs = quotes.get("high") or []
        lows = quotes.get("low") or []
        closes = quotes.get("close") or []
        vols = quotes.get("volume") or []

        by_date: Dict[str, Dict[str, Any]] = {}
        for i, ts in enumerate(timestamps):
            if i >= len(closes):
                break
            o = opens[i] if i < len(opens) else None
            h = highs[i] if i < len(highs) else None
            l = lows[i] if i < len(lows) else None
            c = closes[i]
            v = vols[i] if i < len(vols) else 0
            if None in (o, h, l, c) or c <= 0:
                continue
            day_str = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).astimezone(WARSAW_TZ).strftime("%Y-%m-%d")
            by_date[day_str] = {
                "d": day_str,
                "o": round(float(o), 4),
                "h": round(float(h), 4),
                "l": round(float(l), 4),
                "c": round(float(c), 4),
                "v": int(v or 0),
            }

        bars = [by_date[k] for k in sorted(by_date.keys())]
        return bars if len(bars) >= 30 else None
    except Exception:
        return None


def fetch_stooq_bars(ticker: str) -> Optional[List[Dict[str, Any]]]:
    cutoff = (dt.date.today() - dt.timedelta(days=370)).strftime("%Y-%m-%d")
    for sym in (ticker.lower(), f"{ticker.lower()}.pl"):
        url = f"https://stooq.pl/q/d/l/?s={urllib.parse.quote(sym)}&i=d"
        txt = http_get_text(url, timeout=12, retries=1)
        if not txt or "Exceeded" in txt or len(txt.splitlines()) < 35:
            continue
        try:
            reader = csv.DictReader(io.StringIO(txt))
            by_date: Dict[str, Dict[str, Any]] = {}
            for row in reader:
                d = (row.get("Data") or row.get("Date") or "").strip()
                if not d or d < cutoff:
                    continue
                o = float(row.get("Otwarcie") or row.get("Open") or 0)
                h = float(row.get("Najwyzszy") or row.get("High") or 0)
                l = float(row.get("Najnizszy") or row.get("Low") or 0)
                c = float(row.get("Zamkniecie") or row.get("Close") or 0)
                v_raw = row.get("Wolumen") or row.get("Volume") or "0"
                v = int(float(v_raw)) if v_raw else 0
                if c <= 0 or o <= 0:
                    continue
                by_date[d] = {
                    "d": d,
                    "o": round(o, 4),
                    "h": round(h, 4),
                    "l": round(l, 4),
                    "c": round(c, 4),
                    "v": v,
                }
            bars = [by_date[k] for k in sorted(by_date.keys())]
            if len(bars) >= 30:
                return bars
        except Exception:
            continue
    return None


def fetch_bars_with_fallback(ticker: str, aliases: List[str]) -> Tuple[Optional[List[Dict[str, Any]]], str]:
    for cand in [ticker] + aliases:
        bars = fetch_yahoo_bars(f"{cand}.WA")
        if bars:
            return bars, f"yahoo:{cand}.WA"
    for cand in [ticker] + aliases:
        bars = fetch_stooq_bars(cand)
        if bars:
            return bars, f"stooq:{cand}"
    return None, "none"


def fetch_wig_benchmark() -> Dict[str, Any]:
    for sym in ("^WIG", "WIG.WA", "WIG20.WA"):
        bars = fetch_yahoo_bars(sym)
        if bars and len(bars) >= 21:
            last_c = bars[-1]["c"]
            prev20 = bars[-21]["c"]
            ret20 = round((last_c / prev20 - 1.0) * 100.0, 2) if prev20 > 0 else 0.0
            return {"symbol": sym, "price": round(last_c, 2), "ret20d": ret20}
    bars = fetch_stooq_bars("wig")
    if bars and len(bars) >= 21:
        last_c = bars[-1]["c"]
        prev20 = bars[-21]["c"]
        ret20 = round((last_c / prev20 - 1.0) * 100.0, 2) if prev20 > 0 else 0.0
        return {"symbol": "WIG", "price": round(last_c, 2), "ret20d": ret20}
    return {"symbol": "WIG", "price": None, "ret20d": 0.0}


# =============================================================================
# 4. POBIERANIE NAGŁÓWKÓW ESPI / WIADOMOŚCI (RSS)
# =============================================================================

def parse_rss_headlines(xml_text: str, source_label: str, cutoff_date: dt.date) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    if not xml_text:
        return out
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return out

    for item in root.findall(".//item"):
        title_el = item.find("title")
        pub_el = item.find("pubDate")
        if title_el is None or not title_el.text:
            continue
        title = html.unescape(title_el.text.strip())
        pub_date = dt.date.today()
        if pub_el is not None and pub_el.text:
            try:
                pub_date = email.utils.parsedate_to_datetime(pub_el.text.strip()).date()
            except Exception:
                pass
        if pub_date >= cutoff_date:
            out.append({"date": pub_date.strftime("%Y-%m-%d"), "title": title, "source": source_label})
    return out


def fetch_global_espi_feeds(days: int = NEWS_DAYS) -> List[Dict[str, str]]:
    cutoff = dt.date.today() - dt.timedelta(days=days)
    feeds = [
        ("https://www.bankier.pl/rss/espi.xml", "ESPI/Bankier"),
        ("https://www.bankier.pl/rss/wiadomosci.xml", "Bankier"),
    ]
    items: List[Dict[str, str]] = []
    for url, label in feeds:
        txt = http_get_text(url, timeout=10, retries=1)
        if txt:
            items.extend(parse_rss_headlines(txt, label, cutoff))
    return items


def fetch_company_google_news(name: str, days: int = NEWS_DAYS) -> List[Dict[str, str]]:
    cutoff = dt.date.today() - dt.timedelta(days=days)
    q = f'"{name}" (GPW OR ESPI OR akcje OR wyniki OR rekomendacja OR kontrakt) when:{days}d'
    url = "https://news.google.com/rss/search?" + urllib.parse.urlencode(
        {"q": q, "hl": "pl", "gl": "PL", "ceid": "PL:pl"}
    )
    txt = http_get_text(url, timeout=10, retries=1)
    return parse_rss_headlines(txt or "", "GoogleNews/ESPI", cutoff)


def match_and_dedupe_news(
    name: str,
    global_items: List[Dict[str, str]],
    extra_items: List[Dict[str, str]],
    limit: int = MAX_NEWS_PER_STOCK,
) -> List[Dict[str, str]]:
    name_low = name.lower()
    first_word = name_low.split()[0]
    matched: List[Dict[str, str]] = []

    for it in global_items:
        tl = it["title"].lower()
        if name_low in tl or (len(first_word) >= 5 and re.search(rf"\b{re.escape(first_word)}\b", tl)):
            matched.append(it)

    matched.extend(extra_items)
    matched.sort(key=lambda x: x["date"], reverse=True)

    deduped: List[Dict[str, str]] = []
    seen = set()
    for it in matched:
        norm = re.sub(r"[^a-z0-9ąćęłńóśźż]+", "", it["title"].lower())[:55]
        if norm in seen:
            continue
        seen.add(norm)
        deduped.append(it)
        if len(deduped) >= limit:
            break
    return deduped


# =============================================================================
# 5. GŁÓWNY PRZEBIEG I ZAPIS ATOMOWY
# =============================================================================

def load_previous_snapshot(path: Path) -> Dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def main() -> int:
    started = time.time()
    prev_snapshot = load_previous_snapshot(OUT_PATH)
    prev_stocks: Dict[str, Any] = prev_snapshot.get("stocks") or {}

    universe: List[Tuple[str, str, str, List[str]]] = []
    for t, (nm, al) in WIG20.items():
        universe.append((t, nm, "WIG20", al))
    for t, (nm, al) in SWIG80.items():
        universe.append((t, nm, "sWIG80", al))

    print("[1/3] Pobieram benchmark WIG oraz kanały RSS ESPI/Bankier...")
    benchmark = fetch_wig_benchmark()
    global_news = fetch_global_espi_feeds(NEWS_DAYS)
    print(f"      Benchmark: {benchmark} | Wpisów RSS: {len(global_news)}")

    print(f"[2/3] Pobieram roczne świece OHLCV i nagłówki newsów dla {len(universe)} spółek...")
    stocks_out: Dict[str, Any] = {}
    ok_live = 0
    reused_prev = 0

    def process_one(item: Tuple[str, str, str, List[str]]) -> Tuple[str, Optional[Dict[str, Any]], str]:
        ticker, name, index_name, aliases = item
        bars, src = fetch_bars_with_fallback(ticker, aliases)
        if not bars:
            return ticker, None, "failed"

        gnews = fetch_company_google_news(name, NEWS_DAYS)
        news_list = match_and_dedupe_news(name, global_news, gnews, MAX_NEWS_PER_STOCK)

        last_bar = bars[-1]
        prev_bar = bars[-2] if len(bars) >= 2 else last_bar
        price = last_bar["c"]
        prev_close = prev_bar["c"]
        day_chg_pct = round((price / prev_close - 1.0) * 100.0, 2) if prev_close > 0 else 0.0

        record = {
            "ticker": ticker,
            "name": name,
            "index": index_name,
            "price": price,
            "prev_close": prev_close,
            "day_chg_pct": day_chg_pct,
            "last_date": last_bar["d"],
            "source": src,
            "bars": bars,
            "news": news_list,
        }
        return ticker, record, "live"

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        for ticker, rec, status in ex.map(process_one, universe):
            if rec is not None:
                stocks_out[ticker] = rec
                ok_live += 1
            elif ticker in prev_stocks:
                prev_copy = dict(prev_stocks[ticker])
                prev_copy["stale"] = True
                stocks_out[ticker] = prev_copy
                reused_prev += 1

    print(f"[3/3] Zakończono w {time.time() - started:.1f}s | LIVE: {ok_live}/{len(universe)} | Zachowano z poprz.: {reused_prev}")

    if ok_live < 10 and prev_stocks:
        print("BŁĄD: Pobrano zbyt mało aktualnych spółek (<10) — zachowuję poprzedni plik bez nadpisywania.", file=sys.stderr)
        return 1

    now_warsaw = dt.datetime.now(WARSAW_TZ).isoformat(timespec="seconds")
    payload = {
        "updated_at": now_warsaw,
        "generated_at": now_warsaw,
        "source": "GitHub Actions (Yahoo Finance + Stooq + Bankier/GoogleNews RSS)",
        "benchmark": benchmark,
        "benchmark_ret20": benchmark.get("ret20d", 0.0),
        "count": len(stocks_out),
        "live_count": ok_live,
        "stocks": stocks_out,
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = OUT_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp_path, OUT_PATH)

    size_kb = OUT_PATH.stat().st_size / 1024.0
    print(f"Zapisano {OUT_PATH} ({size_kb:.1f} KB, {len(stocks_out)} spółek, stan: {now_warsaw})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
