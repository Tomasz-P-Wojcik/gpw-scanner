#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/fetch_market.py
-----------------------
Pobiera:
1. Roczne świece dzienne (OHLCV) dla wszystkich spółek WIG20 (20) i sWIG80 (80)
   z Yahoo Finance (z fallbackiem na Stooq).
2. AKTUALNE kursy intraday (nie tylko kurs otwarcia / zamknięcia z wczoraj):
   - bezpośrednio z pól `meta.regularMarketPrice` / `regularMarketTime` Yahoo Finance,
   - oraz z paczkowego endpointu intraday Stooq (`q/l/?s=...&f=sd2t2ohlcv&h&e=csv`),
   aktualizując bieżącą świecę dzienną i poprawnie licząc zmianę dzienną względem
   poprzedniej sesji (`prev_close`).
3. Nagłówki najnowszych raportów ESPI / wiadomości (ostatnie 30 dni).

Wynik zapisuje atomowo do `data/market_data.json`.
Nie wymaga zewnętrznych bibliotek (czysta biblioteka standardowa Pythona 3).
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
# 1. WARSTWA HTTP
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


def safe_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    try:
        s = str(val).strip()
        if not s or s.upper() in ("N/D", "NAN", "NONE", "-"):
            return None
        f = float(s.replace(",", "."))
        return f if f > 0 else None
    except Exception:
        return None


# =============================================================================
# 2. POBIERANIE ŚWIEC 1R + AKTUALNEGO KURSU INTRADAY (YAHOO + STOOQ BATCH)
# =============================================================================

def fetch_stooq_live_batch(tickers_with_aliases: List[Tuple[str, List[str]]]) -> Dict[str, Dict[str, Any]]:
    """
    Pobiera bieżące notowania intraday ze Stooq w paczkach po 25 spółek
    (tylko ~4 zapytania HTTP dla całego WIG20 + sWIG80).
    """
    sym_to_ticker: Dict[str, str] = {}
    symbols: List[str] = []
    for t, aliases in tickers_with_aliases:
        for cand in [t] + aliases:
            low = cand.lower()
            if low not in sym_to_ticker:
                sym_to_ticker[low] = t
                symbols.append(low)

    quotes: Dict[str, Dict[str, Any]] = {}
    chunk_size = 25
    for i in range(0, len(symbols), chunk_size):
        chunk = symbols[i : i + chunk_size]
        joined = "+".join(urllib.parse.quote(s) for s in chunk)
        url = f"https://stooq.pl/q/l/?s={joined}&f=sd2t2ohlcv&h&e=csv"
        txt = http_get_text(url, timeout=12, retries=1)
        if not txt or "Exceeded" in txt:
            continue
        try:
            reader = csv.DictReader(io.StringIO(txt))
            for row in reader:
                raw_sym = (row.get("Symbol") or "").strip().lower()
                if not raw_sym:
                    continue
                base_sym = raw_sym.split(".")[0]
                ticker = sym_to_ticker.get(raw_sym) or sym_to_ticker.get(base_sym)
                if not ticker or ticker in quotes:
                    continue

                d = (row.get("Date") or row.get("Data") or "").strip()
                tm = (row.get("Time") or row.get("Czas") or "").strip()
                o = safe_float(row.get("Open") or row.get("Otwarcie"))
                h = safe_float(row.get("High") or row.get("Najwyzszy"))
                l = safe_float(row.get("Low") or row.get("Najnizszy"))
                c = safe_float(row.get("Close") or row.get("Zamkniecie"))
                v_raw = row.get("Volume") or row.get("Wolumen") or "0"
                try:
                    v = int(float(v_raw)) if str(v_raw).strip() not in ("", "N/D") else 0
                except Exception:
                    v = 0

                if not d or d.upper() == "N/D" or c is None:
                    continue
                quotes[ticker] = {
                    "date": d,
                    "time": tm if tm and tm.upper() != "N/D" else "",
                    "o": round(o or c, 4),
                    "h": round(h or c, 4),
                    "l": round(l or c, 4),
                    "c": round(c, 4),
                    "v": v,
                }
        except Exception:
            continue
    return quotes


def fetch_yahoo_with_meta(symbol: str) -> Tuple[Optional[List[Dict[str, Any]]], Dict[str, Any]]:
    url = (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}"
        "?range=1y&interval=1d&includePrePost=false"
    )
    txt = http_get_text(url, timeout=12, retries=2)
    if not txt:
        return None, {}
    try:
        payload = json.loads(txt)
        results = payload.get("chart", {}).get("result")
        if not results:
            return None, {}
        r0 = results[0]
        meta = r0.get("meta") or {}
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
            o = safe_float(opens[i] if i < len(opens) else None)
            h = safe_float(highs[i] if i < len(highs) else None)
            l = safe_float(lows[i] if i < len(lows) else None)
            c = safe_float(closes[i])
            v = vols[i] if i < len(vols) else 0
            if c is None:
                continue
            day_str = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).astimezone(WARSAW_TZ).strftime("%Y-%m-%d")
            o_val = o if o is not None else c
            h_val = h if h is not None else max(o_val, c)
            l_val = l if l is not None else min(o_val, c)
            by_date[day_str] = {
                "d": day_str,
                "o": round(o_val, 4),
                "h": round(max(h_val, o_val, c), 4),
                "l": round(min(l_val, o_val, c), 4),
                "c": round(c, 4),
                "v": int(v or 0),
            }

        # Nadpisz / uzupełnij bieżącą świecę AKTUALNĄ ceną rynkową z `meta.regularMarketPrice`
        # (Yahoo często zostawia w tablicy `close` kurs otwarcia albo nieaktualny punkt w trakcie sesji!)
        reg_price = safe_float(meta.get("regularMarketPrice"))
        reg_time = meta.get("regularMarketTime")
        reg_open = safe_float(meta.get("regularMarketOpen"))
        reg_high = safe_float(meta.get("regularMarketDayHigh"))
        reg_low = safe_float(meta.get("regularMarketDayLow"))
        reg_vol = meta.get("regularMarketVolume")
        meta_quote_time = ""

        if reg_price is not None and reg_time:
            rt_dt = dt.datetime.fromtimestamp(int(reg_time), tz=dt.timezone.utc).astimezone(WARSAW_TZ)
            rt_day = rt_dt.strftime("%Y-%m-%d")
            meta_quote_time = rt_dt.strftime("%Y-%m-%d %H:%M")
            existing = by_date.get(rt_day)
            o_cur = reg_open or (existing["o"] if existing else reg_price)
            h_cur = max(x for x in [reg_high, existing["h"] if existing else None, o_cur, reg_price] if x is not None)
            l_cur = min(x for x in [reg_low, existing["l"] if existing else None, o_cur, reg_price] if x is not None)
            v_cur = int(reg_vol) if reg_vol else (existing["v"] if existing else 0)
            by_date[rt_day] = {
                "d": rt_day,
                "o": round(o_cur, 4),
                "h": round(h_cur, 4),
                "l": round(l_cur, 4),
                "c": round(reg_price, 4),
                "v": v_cur,
            }

        bars = [by_date[k] for k in sorted(by_date.keys())]
        if len(bars) < 30:
            return None, {}

        meta_info = {
            "regularMarketPrice": reg_price,
            "previousClose": safe_float(meta.get("previousClose")) or safe_float(meta.get("chartPreviousClose")),
            "quote_time": meta_quote_time,
        }
        return bars, meta_info
    except Exception:
        return None, {}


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
                o = safe_float(row.get("Otwarcie") or row.get("Open"))
                h = safe_float(row.get("Najwyzszy") or row.get("High"))
                l = safe_float(row.get("Najnizszy") or row.get("Low"))
                c = safe_float(row.get("Zamkniecie") or row.get("Close"))
                v_raw = row.get("Wolumen") or row.get("Volume") or "0"
                try:
                    v = int(float(v_raw)) if v_raw else 0
                except Exception:
                    v = 0
                if c is None or o is None:
                    continue
                by_date[d] = {
                    "d": d,
                    "o": round(o, 4),
                    "h": round(h or max(o, c), 4),
                    "l": round(l or min(o, c), 4),
                    "c": round(c, 4),
                    "v": v,
                }
            bars = [by_date[k] for k in sorted(by_date.keys())]
            if len(bars) >= 30:
                return bars
        except Exception:
            continue
    return None


def merge_intraday_quote(
    bars: List[Dict[str, Any]],
    stooq_q: Optional[Dict[str, Any]],
    yahoo_meta: Dict[str, Any],
) -> Tuple[List[Dict[str, Any]], str, str]:
    """
    Scala bieżący kurs intraday ze Stooq (jeśli jest z dzisiejszej lub nowszej sesji)
    do ostatniej świecy dziennej, gwarantując że `bars[-1]["c"]` to AKTUALNY kurs,
    a nie kurs otwarcia.
    """
    quote_time = yahoo_meta.get("quote_time") or bars[-1]["d"]
    quote_src = "yahoo-meta" if yahoo_meta.get("regularMarketPrice") else "hist-close"

    if stooq_q and stooq_q.get("c"):
        sq_date = stooq_q["date"]
        last_d = bars[-1]["d"]
        # Użyj intraday Stooq, jeśli data jest >= ostatniej świecy historycznej
        if sq_date >= last_d:
            stooq_bar = {
                "d": sq_date,
                "o": stooq_q["o"],
                "h": max(stooq_q["h"], stooq_q["o"], stooq_q["c"]),
                "l": min(stooq_q["l"], stooq_q["o"], stooq_q["c"]),
                "c": stooq_q["c"],
                "v": stooq_q["v"],
            }
            if sq_date == last_d:
                # Zachowaj większy wolumen i szerszy zakres H/L jeśli Yahoo miał pełniejszy
                prev = bars[-1]
                stooq_bar["h"] = round(max(stooq_bar["h"], prev["h"]), 4)
                stooq_bar["l"] = round(min(stooq_bar["l"], prev["l"]), 4)
                stooq_bar["v"] = max(stooq_bar["v"], prev["v"])
                bars[-1] = stooq_bar
            else:
                bars.append(stooq_bar)
            tm_part = stooq_q["time"][:5] if stooq_q.get("time") else ""
            quote_time = f"{sq_date} {tm_part}".strip()
            quote_src = "stooq-live"

    return bars, quote_time, quote_src


def fetch_bars_with_fallback(
    ticker: str, aliases: List[str], stooq_live: Dict[str, Dict[str, Any]]
) -> Tuple[Optional[List[Dict[str, Any]]], str, str, Dict[str, Any]]:
    for cand in [ticker] + aliases:
        bars, meta = fetch_yahoo_with_meta(f"{cand}.WA")
        if bars:
            bars, qtime, qsrc = merge_intraday_quote(bars, stooq_live.get(ticker), meta)
            return bars, f"yahoo:{cand}.WA+{qsrc}", qtime, meta
    for cand in [ticker] + aliases:
        bars = fetch_stooq_bars(cand)
        if bars:
            bars, qtime, qsrc = merge_intraday_quote(bars, stooq_live.get(ticker), {})
            return bars, f"stooq:{cand}+{qsrc}", qtime, {}
    return None, "none", "", {}


def fetch_wig_benchmark() -> Dict[str, Any]:
    for sym in ("WIG20.WA", "^WIG", "WIG.WA", "ETFBW20TR.WA"):
        bars, _ = fetch_yahoo_with_meta(sym)
        if bars and len(bars) >= 21:
            last_c = bars[-1]["c"]
            prev20 = bars[-21]["c"]
            ret20 = round((last_c / prev20 - 1.0) * 100.0, 2) if prev20 > 0 else 0.0
            return {"symbol": sym, "price": round(last_c, 2), "ret20d": ret20}
    for s_sym in ("wig20", "wig"):
        bars = fetch_stooq_bars(s_sym)
        if bars and len(bars) >= 21:
            last_c = bars[-1]["c"]
            prev20 = bars[-21]["c"]
            ret20 = round((last_c / prev20 - 1.0) * 100.0, 2) if prev20 > 0 else 0.0
            return {"symbol": s_sym.upper(), "price": round(last_c, 2), "ret20d": ret20}
    return {"symbol": "WIG", "price": None, "ret20d": None}


def fetch_yahoo_fast_quote(symbol: str) -> Optional[Dict[str, Any]]:
    """Szybki odczyt tylko 5 dni + meta.regularMarketPrice (tryb --fast)."""
    url = (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}"
        "?range=5d&interval=1d&includePrePost=false"
    )
    txt = http_get_text(url, timeout=10, retries=1)
    if not txt:
        return None
    try:
        payload = json.loads(txt)
        results = payload.get("chart", {}).get("result")
        if not results:
            return None
        meta = results[0].get("meta") or {}
        reg_price = safe_float(meta.get("regularMarketPrice"))
        reg_time = meta.get("regularMarketTime")
        if reg_price is None:
            return None
        rt_dt = (
            dt.datetime.fromtimestamp(int(reg_time), tz=dt.timezone.utc).astimezone(WARSAW_TZ)
            if reg_time
            else dt.datetime.now(WARSAW_TZ)
        )
        return {
            "date": rt_dt.strftime("%Y-%m-%d"),
            "time": rt_dt.strftime("%H:%M"),
            "o": round(safe_float(meta.get("regularMarketOpen")) or reg_price, 4),
            "h": round(safe_float(meta.get("regularMarketDayHigh")) or reg_price, 4),
            "l": round(safe_float(meta.get("regularMarketDayLow")) or reg_price, 4),
            "c": round(reg_price, 4),
            "v": int(meta.get("regularMarketVolume") or 0),
        }
    except Exception:
        return None


# =============================================================================
# 3. NAGŁÓWKI ESPI / WIADOMOŚCI (RSS)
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
# 4. GŁÓWNY PRZEBIEG I ZAPIS ATOMOWY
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
    fast_mode = "--fast" in sys.argv or os.environ.get("FETCH_MODE", "").lower() == "fast"
    prev_snapshot = load_previous_snapshot(OUT_PATH)
    prev_stocks: Dict[str, Any] = prev_snapshot.get("stocks") or {}

    if fast_mode and len(prev_stocks) < 20:
        print("Tryb --fast wymaga istniejącego data/market_data.json — przełączam na pełne pobranie.")
        fast_mode = False

    universe: List[Tuple[str, str, str, List[str]]] = []
    for t, (nm, al) in WIG20.items():
        universe.append((t, nm, "WIG20", al))
    for t, (nm, al) in SWIG80.items():
        universe.append((t, nm, "sWIG80", al))

    mode_label = "FAST (tylko aktualne kursy)" if fast_mode else "FULL (świece 1R + kursy + ESPI)"
    print(f"[1/4] Tryb: {mode_label}")
    benchmark = prev_snapshot.get("benchmark") if (fast_mode and prev_snapshot.get("benchmark")) else fetch_wig_benchmark()
    global_news = [] if fast_mode else fetch_global_espi_feeds(NEWS_DAYS)
    if not fast_mode:
        print(f"      Benchmark: {benchmark} | Wpisów RSS: {len(global_news)}")

    print("[2/4] Pobieram paczkowo bieżące kursy intraday ze Stooq...")
    stooq_live = fetch_stooq_live_batch([(t, al) for t, _, _, al in universe])
    print(f"      Kursy intraday Stooq: {len(stooq_live)}/{len(universe)} spółek")

    print(f"[3/4] Aktualizuję notowania dla {len(universe)} spółek...")
    stocks_out: Dict[str, Any] = {}
    ok_live = 0
    reused_prev = 0

    def process_one(item: Tuple[str, str, str, List[str]]) -> Tuple[str, Optional[Dict[str, Any]], str]:
        ticker, name, index_name, aliases = item

        # Tryb FAST: bierzemy istniejącą historię 1R + newsy i podmieniamy bieżącą świecę z Yahoo meta / Stooq
        if fast_mode and ticker in prev_stocks and len(prev_stocks[ticker].get("bars") or []) >= 30:
            rec = json.loads(json.dumps(prev_stocks[ticker]))
            bars = rec["bars"]
            q_live = None
            q_src = ""
            # Najpierw sprawdź Yahoo meta (często najświeższe dla GPW -15m)
            for cand in [ticker] + aliases:
                yq = fetch_yahoo_fast_quote(f"{cand}.WA")
                if yq:
                    q_live = yq
                    q_src = f"yahoo-fast:{cand}.WA"
                    break
            # Porównaj ze Stooq live i wybierz nowszy znacznik czasu
            sq = stooq_live.get(ticker)
            if sq and sq.get("c"):
                sq_stamp = f"{sq['date']} {sq.get('time', '')[:5]}".strip()
                yq_stamp = f"{q_live['date']} {q_live.get('time', '')[:5]}".strip() if q_live else ""
                if not q_live or sq_stamp > yq_stamp:
                    q_live = sq
                    q_src = "stooq-live-fast"

            if q_live:
                bars, qtime, _ = merge_intraday_quote(bars, q_live, {})
                last_bar = bars[-1]
                prev_bar = bars[-2] if len(bars) >= 2 else last_bar
                price = round(float(last_bar["c"]), 4)
                open_price = round(float(last_bar["o"]), 4)
                prev_close = round(float(prev_bar["c"]), 4)
                rec["price"] = price
                rec["open_price"] = open_price
                rec["prev_close"] = prev_close
                rec["day_chg_pct"] = round((price / prev_close - 1.0) * 100.0, 2) if prev_close > 0 else 0.0
                rec["last_date"] = last_bar["d"]
                rec["quote_time"] = qtime
                rec["source"] = q_src
                rec["bars"] = bars
                rec.pop("stale", None)
                return ticker, rec, "live"
            return ticker, rec, "reused"

        # Tryb FULL: pełne świece 1R + kursy + ESPI/Google News
        bars, src, qtime, ymeta = fetch_bars_with_fallback(ticker, aliases, stooq_live)
        if not bars:
            return ticker, None, "failed"

        gnews = fetch_company_google_news(name, NEWS_DAYS)
        news_list = match_and_dedupe_news(name, global_news, gnews, MAX_NEWS_PER_STOCK)

        last_bar = bars[-1]
        prev_bar = bars[-2] if len(bars) >= 2 else last_bar
        price = round(float(last_bar["c"]), 4)
        open_price = round(float(last_bar["o"]), 4)
        prev_close = round(float(prev_bar["c"]), 4)
        day_chg_pct = round((price / prev_close - 1.0) * 100.0, 2) if prev_close > 0 else 0.0

        record = {
            "ticker": ticker,
            "name": name,
            "index": index_name,
            "price": price,
            "open_price": open_price,
            "prev_close": prev_close,
            "day_chg_pct": day_chg_pct,
            "last_date": last_bar["d"],
            "quote_time": qtime,
            "source": src,
            "bars": bars,
            "news": news_list,
        }
        return ticker, record, "live"

    workers = 14 if fast_mode else MAX_WORKERS
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for ticker, rec, status in ex.map(process_one, universe):
            if rec is not None and status == "live":
                stocks_out[ticker] = rec
                ok_live += 1
            elif rec is not None:
                stocks_out[ticker] = rec
                reused_prev += 1
            elif ticker in prev_stocks:
                prev_copy = dict(prev_stocks[ticker])
                prev_copy["stale"] = True
                stocks_out[ticker] = prev_copy
                reused_prev += 1

    # Fallback dla benchmarku WIG (20d): jeśli Yahoo/Stooq nie podały indeksu, wylicz medianę 20d z WIG20
    if not benchmark or benchmark.get("ret20d") is None:
        wig20_rets = []
        for t in WIG20:
            st = stocks_out.get(t)
            if st and len(st.get("bars") or []) >= 21:
                b = st["bars"]
                if b[-21]["c"] > 0:
                    wig20_rets.append((b[-1]["c"] / b[-21]["c"] - 1.0) * 100.0)
        if wig20_rets:
            wig20_rets.sort()
            med = wig20_rets[len(wig20_rets) // 2]
            benchmark = {"symbol": "WIG20-mediana", "price": None, "ret20d": round(med, 2)}
        else:
            benchmark = {"symbol": "WIG", "price": None, "ret20d": 0.0}

    print(f"[4/4] Zakończono w {time.time() - started:.1f}s | LIVE: {ok_live}/{len(universe)} | Zachowano: {reused_prev} | Bench 20d: {benchmark}")

    if ok_live < 10 and prev_stocks:
        print("BŁĄD: Pobrano zbyt mało aktualnych spółek (<10) — zachowuję poprzedni plik.", file=sys.stderr)
        return 1

    now_warsaw = dt.datetime.now(WARSAW_TZ).isoformat(timespec="seconds")
    payload = {
        "updated_at": now_warsaw,
        "generated_at": now_warsaw,
        "mode": "fast" if fast_mode else "full",
        "source": "GitHub Actions (Yahoo Meta + Stooq Live Intraday" + (")" if fast_mode else " + ESPI RSS)"),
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
