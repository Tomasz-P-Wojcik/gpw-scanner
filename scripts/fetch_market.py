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
MAX_WORKERS = 12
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
        txt = http_get_text(url, timeout=5, retries=0)
        if not txt or "Exceeded" in txt:
            if i == 0:
                # Stooq blokuje lub odrzuca IP tego runnera — nie marnuj czasu na kolejne paczki
                break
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
        txt = http_get_text(url, timeout=5, retries=0)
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
            prev = bars[-1]
            c_val = stooq_q["c"]
            o_val = stooq_q.get("o")
            if o_val is None:
                o_val = prev["o"] if sq_date == last_d else c_val
            h_val = stooq_q.get("h") or c_val
            l_val = stooq_q.get("l") or c_val
            v_val = int(stooq_q.get("v") or 0)
            stooq_bar = {
                "d": sq_date,
                "o": round(float(o_val), 4),
                "h": round(float(max(h_val, o_val, c_val)), 4),
                "l": round(float(min(l_val, o_val, c_val)), 4),
                "c": round(float(c_val), 4),
                "v": v_val,
            }
            if sq_date == last_d:
                # Zachowaj większy wolumen i szerszy zakres H/L jeśli poprzedni odczyt miał pełniejszy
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
    """
    Szybki odczyt tylko 5 dni + meta.regularMarketPrice (tryb --fast).
    Pobiera prawdziwy kurs otwarcia (open) z bieżącej świecy w `indicators.quote[0]`,
    gdy `meta.regularMarketOpen` nie jest zwracane przez Yahoo Finance.
    """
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
        r0 = results[0]
        meta = r0.get("meta") or {}
        reg_price = safe_float(meta.get("regularMarketPrice"))
        reg_time = meta.get("regularMarketTime")
        if reg_price is None:
            return None
        rt_dt = (
            dt.datetime.fromtimestamp(int(reg_time), tz=dt.timezone.utc).astimezone(WARSAW_TZ)
            if reg_time
            else dt.datetime.now(WARSAW_TZ)
        )
        rt_day = rt_dt.strftime("%Y-%m-%d")

        # Wyciągnij prawdziwe O/H/L/V dla dnia `rt_day` ze świec dziennych Yahoo
        bar_o = bar_h = bar_l = None
        bar_v = 0
        timestamps = r0.get("timestamp") or []
        quotes = (r0.get("indicators", {}).get("quote") or [{}])[0]
        opens = quotes.get("open") or []
        highs = quotes.get("high") or []
        lows = quotes.get("low") or []
        vols = quotes.get("volume") or []
        for i in range(len(timestamps) - 1, -1, -1):
            ts_day = dt.datetime.fromtimestamp(int(timestamps[i]), tz=dt.timezone.utc).astimezone(WARSAW_TZ).strftime("%Y-%m-%d")
            if ts_day == rt_day:
                bar_o = safe_float(opens[i] if i < len(opens) else None)
                bar_h = safe_float(highs[i] if i < len(highs) else None)
                bar_l = safe_float(lows[i] if i < len(lows) else None)
                bar_v = int((vols[i] if i < len(vols) else 0) or 0)
                break

        real_open = safe_float(meta.get("regularMarketOpen")) or bar_o
        real_high = max(
            x for x in [safe_float(meta.get("regularMarketDayHigh")), bar_h, real_open, reg_price] if x is not None
        )
        real_low = min(
            x for x in [safe_float(meta.get("regularMarketDayLow")), bar_l, real_open, reg_price] if x is not None
        )
        real_vol = max(int(meta.get("regularMarketVolume") or 0), bar_v)

        return {
            "date": rt_day,
            "time": rt_dt.strftime("%H:%M"),
            "o": round(real_open, 4) if real_open is not None else None,
            "h": round(real_high, 4),
            "l": round(real_low, 4),
            "c": round(reg_price, 4),
            "v": real_vol,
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
    txt = http_get_text(url, timeout=6, retries=0)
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
# 3B. ANALIZA SENTYMENTU WIADOMOŚCI / ESPI PRZEZ GEMINI API (Z FALLBACKIEM REGEX)
# =============================================================================

POSITIVE_RX = [
    (re.compile(r"istotn\w*\s+(umow|zamówien|zlecen|kontrakt)", re.I), 4.5, "Istotna umowa/zlecenie"),
    (re.compile(r"(podpisani|zawarci)\w*\s+(umow|kontrakt)", re.I), 3.5, "Nowy kontrakt"),
    (re.compile(r"skup\w*\s+akcji\s+własnych|buyback", re.I), 4.0, "Skup akcji własnych"),
    (re.compile(r"dywidend\w*|zaliczk\w*\s+na\s+poczet\s+dywidend", re.I), 3.5, "Dywidenda"),
    (re.compile(r"rekomendacj\w*\s+[\"„]?kupuj|podwyższ\w*\s+cen[ęy]\s+docelow", re.I), 4.5, "Rekomendacja Kupuj"),
    (re.compile(r"wzrost\w*\s+(przychod|ebitda|zysk|sprzedaż)", re.I), 3.5, "Wzrost wyników"),
    (re.compile(r"rekordow\w*\s+(wynik|przychod|zysk|ebitda|sprzedaż|portfel)", re.I), 4.0, "Rekordowe wyniki"),
    (re.compile(r"awans\w*\s+do\s+(wig20|mwig40)|wejści\w*\s+do\s+indeks", re.I), 4.0, "Awans w indeksie"),
]

NEGATIVE_RX = [
    (re.compile(r"strat[aąy]\s+netto|pogłębi\w*\s+strat|załamani\w*\s+ebitda", re.I), -5.5, "Strata / słabe wyniki"),
    (re.compile(r"emisj\w*\s+akcji|podwyższeni\w*\s+kapitału|rozwodnieni|nowych\s+akcji", re.I), -5.0, "Ryzyko rozwodnienia"),
    (re.compile(r"\babb\b|przyspieszon\w*\s+budow\w*\s+księgi|sprzedaż\w*\s+pakietu\s+akcji", re.I), -4.5, "ABB / podaż akcji"),
    (re.compile(r"kar[aęy]\s+(knf|uokik|sec|pieniężn|finansow)", re.I), -5.0, "Ryzyko regulacyjne"),
    (re.compile(r"wezwani\w*\s+na\s+akcje|wycofani\w*\s+z\s+obrotu|delisting", re.I), -7.0, "Wezwanie / delisting"),
    (re.compile(r"spadek\s+(przychod|ebitda|zysk|sprzedaż)", re.I), -3.5, "Spadek wyników"),
]


def score_news_regex_fallback(news_list: List[Dict[str, str]], days: int = NEWS_DAYS) -> Dict[str, Any]:
    today = dt.date.today()
    raw_sum = 0.0
    flags = set()
    for it in news_list:
        title = it.get("title") or ""
        try:
            d = dt.date.fromisoformat((it.get("date") or "")[:10])
        except Exception:
            d = today
        age = max(0, (today - d).days)
        if age > days:
            continue
        mult = 1.4 if age <= 7 else (1.0 if age <= 16 else 0.7)
        s = 0.0
        for rx, w, lbl in POSITIVE_RX:
            if rx.search(title):
                s += w
        for rx, w, lbl in NEGATIVE_RX:
            if rx.search(title):
                s += w
                if w <= -4.5:
                    flags.add(lbl)
        raw_sum += s * mult
    score_30 = round(max(0.0, min(30.0, 15.0 + raw_sum)), 1)
    return {
        "news_score_30": score_30,
        "summary_pl": "",
        "red_flags": sorted(flags),
        "engine": "regex",
    }


def list_available_gemini_models(api_key: str) -> List[str]:
    """
    Odpytuje oficjalny endpoint GET /v1beta/models, aby pobrać aktualną listę
    modeli obsługujących generateContent dostępnych dla podanego klucza API.
    """
    url = "https://generativelanguage.googleapis.com/v1beta/models?pageSize=100"
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "x-goog-api-key": api_key,
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")[:240].replace("\n", " ")
        except Exception:
            pass
        print(f"      [Gemini ListModels] HTTP {exc.code}: {detail}", file=sys.stderr)
        return []
    except Exception as exc:
        print(f"      [Gemini ListModels] Błąd połączenia: {exc}", file=sys.stderr)
        return []

    excluded_tokens = ("tts", "image", "audio", "live", "embedding", "aqa", "imagen", "veo", "robotics", "computer-use", "vision")
    available: List[str] = []
    for m in data.get("models") or []:
        methods = m.get("supportedGenerationMethods") or []
        if "generateContent" not in methods:
            continue
        raw_name = str(m.get("name") or "")
        short_name = raw_name.split("/")[-1].strip()
        low = short_name.lower()
        if not low.startswith("gemini"):
            continue
        if any(tok in low for tok in excluded_tokens):
            continue
        available.append(short_name)
    return available


def build_gemini_model_candidates(api_key: str, requested_model: str) -> List[str]:
    req_clean = (requested_model or "").strip().split("/")[-1]
    discovered = list_available_gemini_models(api_key)
    if discovered:
        flash_preview = [m for m in discovered if "flash" in m.lower()]
        print(f"      [Gemini] Wykryto {len(discovered)} modeli generateContent (flash: {', '.join(flash_preview[:15])})")

    # Priorytet: lekkie i szybkie modele Flash-Lite (polecane przez Google dla nowych kluczy,
    # znacznie rzadziej zwracają 503/timeout), potem nowsze Flash, a wycofywany 2.5-flash na końcu.
    priority_defaults = [
        "gemini-3.5-flash-lite",
        "gemini-flash-lite-latest",
        "gemini-3.1-flash-lite",
        "gemini-3-flash-lite",
        "gemini-2.5-flash-lite",
        "gemini-3.5-flash",
        "gemini-3.1-flash",
        "gemini-3-flash-preview",
        "gemini-3-flash",
        "gemini-flash-latest",
        "gemini-2.0-flash-lite",
        "gemini-2.0-flash",
        "gemini-2.5-flash",
    ]

    candidates: List[str] = []

    def add_unique(name: str) -> None:
        if name and name not in candidates:
            candidates.append(name)

    def ver_num(model_name: str) -> float:
        m = re.search(r"gemini-(\d+(?:\.\d+)?)", model_name.lower())
        return float(m.group(1)) if m else 0.0

    if discovered:
        disc_set = set(discovered)
        # 1. Jeśli jawnie wskazano konkretny model i istnieje — spróbuj go jako pierwszego
        if req_clean and req_clean.lower() != "auto" and req_clean in disc_set:
            add_unique(req_clean)
        # 2. Najpierw wszystkie wykryte modele z listy priorytetów (lite -> nowsze flash -> latest)
        for pm in priority_defaults:
            if pm in disc_set:
                add_unique(pm)
        # 3. Pozostałe wykryte modele Flash (lite przed pełnymi, stabilne przed preview/exp, wyższe wersje wyżej)
        flashes = [m for m in discovered if "flash" in m.lower()]
        flashes.sort(
            key=lambda s: (
                "exp" in s.lower(),
                "lite" not in s.lower(),
                "preview" in s.lower(),
                -ver_num(s),
                s,
            )
        )
        for fm_name in flashes:
            add_unique(fm_name)
        # 4. Ostatecznie pozostałe wykryte modele Gemini
        for other in discovered:
            add_unique(other)
    else:
        if req_clean and req_clean.lower() != "auto":
            add_unique(req_clean)
        for pm in priority_defaults:
            add_unique(pm)

    return candidates[:10]


def extract_json_array(txt: str) -> Optional[List[Dict[str, Any]]]:
    s = (txt or "").strip()
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*", "", s, flags=re.I)
        s = re.sub(r"\s*```$", "", s)
    try:
        parsed = json.loads(s)
        if isinstance(parsed, list):
            return parsed
        if isinstance(parsed, dict):
            for v in parsed.values():
                if isinstance(v, list):
                    return v
    except Exception:
        pass
    m = re.search(r"\[.*\]", s, flags=re.S)
    if m:
        try:
            parsed = json.loads(m.group(0))
            if isinstance(parsed, list):
                return parsed
        except Exception:
            pass
    return None


def analyze_news_with_gemini(stocks_out: Dict[str, Any], api_key: str, model: str) -> Tuple[int, str]:
    """
    Wysyła nagłówki spółek w paczkach po 20 do Gemini API (structured JSON output).
    Automatycznie wykrywa dostępne modele przez ListModels i przełącza się na kolejny
    model przy 404, 403, 503 (przeciążenie), 429 (limit) lub timeout.
    Zwraca (liczba_ocenionych_spółek, status_opis).
    """
    candidates_stocks = []
    for ticker, rec in stocks_out.items():
        news = rec.get("news") or []
        if not news:
            continue
        candidates_stocks.append({
            "ticker": ticker,
            "name": rec.get("name", ticker),
            "headlines": [f"{n.get('date','')} | {n.get('title','')}" for n in news[:6]],
        })

    if not candidates_stocks:
        return 0, "regex"

    model_candidates = build_gemini_model_candidates(api_key, model)
    if not model_candidates:
        return 0, "regex"

    system_prompt = (
        "Jesteś starszym analitykiem GPW. Oceń wyłącznie fundamentalny i korporacyjny sentyment "
        "na podstawie podanych nagłówków ESPI/wiadomości (deduplikuj ten sam temat z kilku portali — "
        "nie podbijaj oceny za powtórki!). "
        "KLUCZOWE ZASADY: "
        "1) Zbiorcze przeglądy sesji i rutynowe komentarze cenowe (np. 'Czerwień na GPW, tracą KGHM, PGE, Allegro, Modivo') "
        "bez konkretnego zdarzenia fundamentalnego spółki traktuj NEUTRALNIE (news_score_30 w okolicach 14-16) "
        "i NIGDY nie wpisuj dla nich flag typu 'Spadek kursu' czy 'Wyprzedaż na rynku'. "
        "2) Pole red_flags rezerwuj WYŁĄCZNIE dla twardych ryzyk korporacyjnych/fundamentalnych: "
        "emisja akcji/rozwodnienie, ABB/podaż pakietu, wezwanie/delisting, strata netto lub wyniki wyraźnie poniżej konsensusu, "
        "kara KNF/UOKiK, zerwanie kontraktu, odpisy/restrukturyzacja długu, obniżka rekomendacji, opóźnienie kluczowej premiery, "
        "sprzedaż akcji przez insiderów. Jeśli takich zdarzeń brak — zwróć pustą listę []. "
        "Zwróć wyłącznie tablicę JSON obiektów: ticker (string), "
        "news_score_30 (liczba 0..30: 15=neutralnie/brak katalizatorów, 20-30=silny pozytywny katalizator korporacyjny, "
        "0-11=twardy negatywny komunikat fundamentalny), summary_pl (max 12 słów po polsku), red_flags (lista stringów)."
    )

    response_schema = {
        "type": "ARRAY",
        "items": {
            "type": "OBJECT",
            "properties": {
                "ticker": {"type": "STRING"},
                "news_score_30": {"type": "NUMBER"},
                "summary_pl": {"type": "STRING"},
                "red_flags": {"type": "ARRAY", "items": {"type": "STRING"}},
            },
            "required": ["ticker", "news_score_30", "summary_pl", "red_flags"],
        },
    }

    def call_batch(active_model: str, chunk: List[Dict[str, Any]], use_schema: bool = True) -> List[Dict[str, Any]]:
        endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/{urllib.parse.quote(active_model, safe='')}:generateContent"
        gen_cfg: Dict[str, Any] = {
            "temperature": 0.1,
            "responseMimeType": "application/json",
        }
        if use_schema:
            gen_cfg["responseSchema"] = response_schema
        body = {
            "system_instruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"parts": [{"text": json.dumps(chunk, ensure_ascii=False)}]}],
            "generationConfig": gen_cfg,
        }
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "x-goog-api-key": api_key,
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
        parts = (data.get("candidates") or [{}])[0].get("content", {}).get("parts") or []
        txt = "".join(str(p.get("text", "")) for p in parts if not p.get("thought"))
        parsed = extract_json_array(txt)
        if parsed is None:
            raise ValueError(f"Nieprawidłowy JSON z modelu {active_model}: {txt[:160]}")
        return parsed

    scored_count = 0
    batch_size = 20
    model_idx = 0
    used_model_success = ""
    use_schema = True
    total_batches = (len(candidates_stocks) + batch_size - 1) // batch_size
    print(f"      [Gemini] Kolejka modeli: {', '.join(model_candidates[:5])} (paczek: {total_batches})")

    for i in range(0, len(candidates_stocks), batch_size):
        chunk = candidates_stocks[i : i + batch_size]
        batch_no = i // batch_size + 1
        parsed_rows: Optional[List[Dict[str, Any]]] = None
        retried_transient = False

        while model_idx < len(model_candidates):
            active_model = model_candidates[model_idx]
            try:
                parsed_rows = call_batch(active_model, chunk, use_schema=use_schema)
                used_model_success = active_model
                break
            except urllib.error.HTTPError as exc:
                detail = ""
                try:
                    detail = exc.read().decode("utf-8", errors="replace")[:240].replace("\n", " ")
                except Exception:
                    pass
                print(f"      [Gemini] Paczka {batch_no}/{total_batches} ({active_model}) HTTP {exc.code}: {detail}", file=sys.stderr)
                if exc.code in (404, 403):
                    model_idx += 1
                    retried_transient = False
                    use_schema = True
                    if model_idx < len(model_candidates):
                        print(f"      [Gemini] Przełączam na zapasowy model: {model_candidates[model_idx]}")
                    continue
                if exc.code == 400 and use_schema:
                    print("      [Gemini] Ponawiam paczkę bez responseSchema (czysty JSON)...")
                    use_schema = False
                    continue
                if exc.code in (429, 500, 502, 503, 504):
                    if not retried_transient:
                        retried_transient = True
                        wait_s = 5 if exc.code == 429 else 3
                        print(f"      [Gemini] Chwilowy błąd {exc.code} na {active_model} — ponawiam za {wait_s}s...")
                        time.sleep(wait_s)
                        continue
                    # Model przeciążony lub ma wyczerpany limit — przełącz na kolejny z listy!
                    model_idx += 1
                    retried_transient = False
                    use_schema = True
                    if model_idx < len(model_candidates):
                        print(f"      [Gemini] Przełączam po {exc.code} na zapasowy model: {model_candidates[model_idx]}")
                    continue
                # Inny błąd (np. drugi 400): spróbuj kolejnego modelu
                model_idx += 1
                retried_transient = False
                use_schema = True
                continue
            except Exception as exc:
                print(f"      [Gemini fallback] Paczka {batch_no}/{total_batches} ({active_model}): {exc}", file=sys.stderr)
                if not retried_transient and "timed out" in str(exc).lower():
                    retried_transient = True
                    time.sleep(2)
                    continue
                model_idx += 1
                retried_transient = False
                use_schema = True
                if model_idx < len(model_candidates):
                    print(f"      [Gemini] Przełączam po błędzie/timeout na: {model_candidates[model_idx]}")
                continue

        if not parsed_rows:
            if model_idx >= len(model_candidates):
                break
            continue

        active_used = model_candidates[model_idx]
        for row in parsed_rows:
            t = str(row.get("ticker", "")).upper()
            if t not in stocks_out:
                continue
            sc_val = float(row.get("news_score_30", 15.0))
            sc_val = round(max(0.0, min(30.0, sc_val)), 1)
            stocks_out[t]["llm_news"] = {
                "news_score_30": sc_val,
                "summary_pl": str(row.get("summary_pl", ""))[:160],
                "red_flags": [
                    str(x)[:60]
                    for x in (row.get("red_flags") or [])[:5]
                    if not re.search(r"^(spadek|spadki|wahania|presja|wyprzeda[zż]|czerwie[nń]|korekta)\s*(kursu|cen|akcji|na\s+gpw|rynk)?$", str(x).strip(), re.I)
                ],
                "engine": f"gemini:{active_used}",
            }
            scored_count += 1

    if scored_count > 0 and used_model_success:
        return scored_count, f"gemini:{used_model_success}"
    return 0, "regex"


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

    # Analiza LLM (Gemini API) w trybie FULL — z automatycznym fallbackiem na regex
    gemini_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    gemini_model = (os.environ.get("GEMINI_MODEL") or "auto").strip()
    llm_used = int(prev_snapshot.get("llm_scored_count") or 0) if fast_mode else 0
    llm_engine = str(prev_snapshot.get("llm_engine") or "regex") if fast_mode else "regex"
    if not fast_mode and gemini_key:
        print(f"[3b/4] Oceniam nagłówki ESPI/newsów przez Gemini ({gemini_model})...")
        llm_used, llm_engine = analyze_news_with_gemini(stocks_out, gemini_key, gemini_model)
        print(f"       Gemini oceniło {llm_used} spółek.")
    for t, rec in stocks_out.items():
        if "llm_news" not in rec:
            rec["llm_news"] = score_news_regex_fallback(rec.get("news") or [], NEWS_DAYS)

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
        "source": "GitHub Actions (Yahoo Meta + Stooq Live Intraday" + (")" if fast_mode else f" + ESPI RSS + {llm_engine}"),
        "llm_engine": llm_engine,
        "llm_scored_count": llm_used,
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
