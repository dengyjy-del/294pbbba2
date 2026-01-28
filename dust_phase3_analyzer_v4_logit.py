#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Polymarket Dust Phase-3 Analyzer (Bounce / Rebound + Liquidity)

This is a phase-3 focused analyzer for hourly Polymarket "Up or Down" markets.

Core design goals (phase 3 only):
- Track "touch" events when the cheaper side (min(YES, NO)) enters configured dust thresholds.
- For each touch, measure bounce/rebound stats for that cheap side:
  - entry_price (reference = best ask at touch; if ask missing, mid)
  - time_to_expiry_minutes at entry
  - MFE (Maximum Favorable Excursion): maximum EXECUTABLE sell price reached later
    (reference = best bid for that side)
  - MAE (Maximum Adverse Excursion): worst further dip after entry
    (reference = best ask for that side; if missing, mid)
  - time_to_mfe_minutes
  - TP hit flags for user-defined TP targets (absolute / percent / ticks)
- Build 2D statistics by (entry_price_bucket, time_to_expiry_bucket):
  - P(bounce >= TP) and counts
  - bounce height distribution (median/p75/p90 of (MFE-entry))
  - median time_to_mfe
  - P(win | reached dust) once market outcome is known
- Log market ticks and events in stable, self-describing JSONL schemas.

Outputs (in --data-dir):
- dust_market_ticks.jsonl
- dust_events.jsonl
- dust_stats_summary.json
- DUST_ANALYZER_README.md

This tool does NOT trade.

"""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import statistics
import sys
import time
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

# =====================
# Constants / Defaults
# =====================
GAMMA_HOST = "https://gamma-api.polymarket.com"
CLOB_HOST = "https://clob.polymarket.com"
HTTP_TIMEOUT = 12

DEFAULT_API_DELAY = 0.30
DEFAULT_PRICE_INTERVAL_SEC = 2.5
DEFAULT_ORDERBOOK_INTERVAL_SEC = 3.5
DEFAULT_WINDOW_MINUTES = 60.0  # for hourly markets, this effectively means "to expiry"

DEFAULT_COINS = {
    "Bitcoin": "bitcoin",
    "Ethereum": "ethereum",
    "Solana": "solana",
    "XRP": "xrp",
}

MONTHS = [
    "january", "february", "march", "april", "may", "june",
    "july", "august", "september", "october", "november", "december",
]


# =====================
# Small utils
# =====================

def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_ts() -> float:
    return utc_now().timestamp()


def utc_iso() -> str:
    return utc_now().isoformat()


def safe_float(x: Any) -> Optional[float]:
    try:
        if x is None:
            return None
        return float(x)
    except Exception:
        return None


def clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def quantile(sorted_values: List[float], q: float) -> Optional[float]:
    if not sorted_values:
        return None
    if q <= 0:
        return sorted_values[0]
    if q >= 1:
        return sorted_values[-1]
    idx = int(round(q * (len(sorted_values) - 1)))
    idx = max(0, min(len(sorted_values) - 1, idx))
    return sorted_values[idx]


def fmt(x: Optional[float], nd: int = 4) -> str:
    if x is None:
        return "—"
    return f"{x:.{nd}f}"


# =====================
# JSONL Writers
# =====================

class JsonlWriter:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, obj: Dict[str, Any]):
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
            f.flush()


def ensure_readme(data_dir: Path):
    readme = data_dir / "DUST_ANALYZER_README.md"
    if readme.exists():
        return

    content = """# DUST Phase-3 Analyzer — Log & Metrics Definitions

This analyzer tracks phase-3 "dust" touches and bounce/rebound behavior for the *cheaper side* (min(YES, NO)) in hourly Polymarket markets.

## Files

1) `dust_market_ticks.jsonl`
- One record per update per coin.
- Contains prices, spreads, which side is currently cheap, and orderbook depth snapshots.

2) `dust_events.jsonl`
- Event stream.
- Important event types:
  - `touch_dust_level` — new touch when cheap side enters a dust threshold zone
  - `made_new_low` — active bounce event made a lower low (updates MAE)
  - `bounce_hit_tp` — first time a TP target is reached (MFE crosses target)
  - `reached_mfe` — new MFE for an active event
  - `bounce_summary` — final summary for the bounce window (normally to expiry)
  - `hour_resolved` — hour outcome discovered (which side won)
  - `event_outcome` — outcome for a previously logged bounce event

3) `dust_stats_summary.json`
- Aggregated 2D matrices and calibrator tables.

## Core metric definitions

### Cheap side
At each tick:
- `cheap_side` = `YES` if YES price < NO price, else `NO`
- `cheap_price` = best ask of that side (fallback: mid)

### Entry
A bounce event starts on `touch_dust_level`:
- `entry_price` = cheap side best ask at touch (fallback: mid)
- `time_to_expiry_minutes` captured at entry

### MFE / MAE
Within the analysis window (default: until expiry):
- `mfe_price` = maximum *best bid* observed for the tracked side (executable sell price)
- `mae_price` = minimum *best ask* observed after entry (risk / add-buy adverse)
- `time_to_mfe_minutes` = minutes from entry to when `mfe_price` occurred

### TP hit
TP targets are configured as:
- absolute deltas in price (e.g. 0.005)
- percent over entry (e.g. 30%)
- ticks over entry (ticks * market.tick_size)

A TP is considered "hit" when `mfe_price >= target_price`.

### Outcome
`win_for_tracked_side` is computed once the market outcome is known.

## Example records

### `dust_market_ticks.jsonl`
```json
{
  "type": "tick",
  "timestamp": 1737356400.123,
  "iso": "2025-01-20T12:00:00.123456+00:00",
  "hour_id": "20250120_12",
  "coin": "Bitcoin",
  "minutes_since_start": 12.3,
  "time_to_expiry_minutes": 47.7,
  "yes": {"bid": 0.0210, "ask": 0.0220, "mid": 0.0215, "spread": 0.0010},
  "no": {"bid": 0.9780, "ask": 0.9790, "mid": 0.9785, "spread": 0.0010},
  "dominant_side": "NO",
  "cheap_side": "YES",
  "cheap_price": 0.0220,
  "cheap_market": {"bid": 0.0210, "ask": 0.0220, "spread": 0.0010},
  "orderbook": {
    "YES": {"bids": [[0.0210, 120.0], ...], "asks": [[0.0220, 80.0], ...]},
    "NO":  {"bids": [[0.9780, 30.0], ...],  "asks": [[0.9790, 25.0], ...]}
  },
  "slippage": {
    "exit_size": 200.0,
    "YES": {"risk_score": 18.2, "est_vwap": 0.0208, "est_slippage_pct": 0.95},
    "NO":  {"risk_score": 3.1,  "est_vwap": 0.9778, "est_slippage_pct": 0.02}
  }
}
```

### `dust_events.jsonl` (touch)
```json
{
  "type": "event",
  "timestamp": 1737356500.0,
  "iso": "...",
  "event": "touch_dust_level",
  "event_id": "20250120_12:Bitcoin:YES:1737356500000",
  "hour_id": "20250120_12",
  "coin": "Bitcoin",
  "tracked_side": "YES",
  "entry_price": 0.0182,
  "time_to_expiry_minutes": 12.1,
  "dust_threshold": 0.022,
  "buckets": {"price_bucket": "<=0.0220", "time_bucket": "10-20"},
  "entry_market": {"bid": 0.0181, "ask": 0.0182, "spread": 0.0001},
  "entry_orderbook": {"bids": [...], "asks": [...]},
  "entry_slippage": {"exit_size": 200.0, "risk_score": 25.1, "est_vwap": 0.0179, "est_slippage_pct": 1.1},
  "tp_targets": [{"name": "abs+0.0050", "target": 0.0232}, ...]
}
```

"""

    readme.write_text(content, encoding="utf-8")


# =====================
# API Client
# =====================

class RateLimitedClient:
    def __init__(self, api_delay: float):
        self.api_delay = float(api_delay)
        self._last = 0.0
        self._session: Optional[requests.Session] = None
        self._errors = 0

    def session(self) -> requests.Session:
        if self._session is None or self._errors >= 8:
            try:
                if self._session:
                    self._session.close()
            except Exception:
                pass
            self._session = requests.Session()
            self._session.headers.update({
                "User-Agent": "dust-phase3-analyzer/3",
                "Accept": "application/json",
            })
            self._errors = 0
        return self._session

    def request(self, method: str, url: str, *, params: dict | None = None, json_body: Any = None,
                headers: dict | None = None, retries: int = 2) -> Optional[requests.Response]:
        # simple rate limit
        dt = time.time() - self._last
        if dt < self.api_delay:
            time.sleep(self.api_delay - dt)
        self._last = time.time()

        sess = self.session()

        for attempt in range(retries + 1):
            try:
                r = sess.request(method=method, url=url, params=params, json=json_body, headers=headers,
                                 timeout=HTTP_TIMEOUT)
                if r.status_code == 200:
                    self._errors = 0
                    return r
                if r.status_code == 429:
                    time.sleep(2 ** attempt)
                    continue
                # 404 is a valid response for missing resources
                self._errors += 1
                if attempt < retries:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                return r
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
                self._errors += 1
                if attempt < retries:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                return None
            except Exception:
                self._errors += 1
                if attempt < retries:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                return None

        return None


# =====================
# Market discovery
# =====================

@dataclass
class Market:
    coin: str
    slug: str
    condition_id: str
    yes_token_id: str
    no_token_id: str
    hour_start_utc: float
    end_timestamp_utc: float
    tick_size: float = 0.0001

    yes_bid: Optional[float] = None
    yes_ask: Optional[float] = None
    no_bid: Optional[float] = None
    no_ask: Optional[float] = None
    yes_mid: float = 0.5
    no_mid: float = 0.5

    def minutes_since_start(self, now_ts: float) -> float:
        return (now_ts - self.hour_start_utc) / 60.0

    def time_to_expiry_minutes(self, now_ts: float) -> float:
        return max(0.0, (self.end_timestamp_utc - now_ts) / 60.0)

    def is_active(self, now_ts: float) -> bool:
        return self.time_to_expiry_minutes(now_ts) > 0.0


class MarketDiscovery:
    def __init__(self, client: RateLimitedClient, coins: Dict[str, str]):
        self.client = client
        self.coins = dict(coins)
        self.markets: Dict[str, Market] = {}

    @staticmethod
    def _hour_slug_part_et(now_utc: datetime) -> str:
        # Polymarket hourly slug uses ET hour bucket.
        # We avoid zoneinfo dependency; approximate by using UTC-5/UTC-4 is risky.
        # Instead, query Gamma with current UTC hour and scan for matching events is heavier.
        # Practical approach: use Gamma slugs as in previous analyzer with ET via zoneinfo if available.
        try:
            from zoneinfo import ZoneInfo
            ET = ZoneInfo("America/New_York")
            now_et = now_utc.astimezone(ET)
            slot = now_et.replace(minute=0, second=0, microsecond=0)
            month = MONTHS[slot.month - 1]
            day = slot.day
            h24 = slot.hour
            if h24 == 0:
                hour12, ampm = 12, "am"
            elif 1 <= h24 <= 11:
                hour12, ampm = h24, "am"
            elif h24 == 12:
                hour12, ampm = 12, "pm"
            else:
                hour12, ampm = h24 - 12, "pm"
            return f"{month}-{day}-{hour12}{ampm}-et", slot.astimezone(timezone.utc).timestamp()
        except Exception:
            # Fallback: assume UTC hour boundaries (less accurate for slug);
            # user can provide --override-slug-hour if needed.
            slot = now_utc.replace(minute=0, second=0, microsecond=0)
            month = MONTHS[slot.month - 1]
            day = slot.day
            h24 = slot.hour
            if h24 == 0:
                hour12, ampm = 12, "am"
            elif 1 <= h24 <= 11:
                hour12, ampm = h24, "am"
            elif h24 == 12:
                hour12, ampm = 12, "pm"
            else:
                hour12, ampm = h24 - 12, "pm"
            return f"{month}-{day}-{hour12}{ampm}-et", slot.timestamp()

    @staticmethod
    def _parse_token_ids(x: Any) -> List[str]:
        if x is None:
            return []
        if isinstance(x, list):
            return [str(t) for t in x]
        if isinstance(x, str):
            s = x.strip()
            if s.startswith("["):
                try:
                    return [str(t) for t in json.loads(s)]
                except Exception:
                    pass
            if "," in s:
                return [p.strip() for p in s.split(",") if p.strip()]
            return [s] if s else []
        return []

    @staticmethod
    def _parse_outcome_prices(x: Any) -> List[float]:
        if x is None:
            return []
        if isinstance(x, list):
            try:
                return [float(p) for p in x]
            except Exception:
                return []
        if isinstance(x, str):
            s = x.strip()
            if s.startswith("["):
                try:
                    return [float(p) for p in json.loads(s)]
                except Exception:
                    return []
            if "," in s:
                try:
                    return [float(p.strip()) for p in s.split(",") if p.strip()]
                except Exception:
                    return []
        return []

    @staticmethod
    def _parse_end_ts(mkt: dict, event: dict, hour_start_utc: float) -> float:
        for key in ("endTimestamp", "end_timestamp", "endTime", "end_time"):
            v = safe_float(mkt.get(key))
            if v and v > 1e9:
                return float(v)
        for key in ("endTimestamp", "end_timestamp", "endTime", "end_time"):
            v = safe_float(event.get(key))
            if v and v > 1e9:
                return float(v)
        return hour_start_utc + 3600.0

    def discover(self, override_hour_slug_part: Optional[str] = None, override_hour_start_utc: Optional[float] = None) -> Dict[str, Market]:
        now = utc_now()
        hour_slug_part, hour_start_utc = self._hour_slug_part_et(now)
        if override_hour_slug_part:
            hour_slug_part = override_hour_slug_part
        if override_hour_start_utc is not None:
            hour_start_utc = float(override_hour_start_utc)

        markets: Dict[str, Market] = {}
        for coin, coin_slug in self.coins.items():
            slug = f"{coin_slug}-up-or-down-{hour_slug_part}"
            url = f"{GAMMA_HOST}/events/slug/{slug}"
            r = self.client.request("GET", url, retries=2)
            if r is None or r.status_code != 200:
                continue
            try:
                event = r.json()
                mlist = event.get("markets") or []
                if not mlist:
                    continue
                m = mlist[0]
                condition_id = str(m.get("conditionId") or m.get("condition_id") or event.get("conditionId") or "")
                token_ids = self._parse_token_ids(m.get("clobTokenIds") or m.get("clob_token_ids"))
                if len(token_ids) < 2:
                    token_ids = self._parse_token_ids(event.get("clobTokenIds") or event.get("clob_token_ids"))
                yes_tid = token_ids[0] if len(token_ids) >= 1 else ""
                no_tid = token_ids[1] if len(token_ids) >= 2 else ""

                op = self._parse_outcome_prices(m.get("outcomePrices") or m.get("outcome_prices"))
                yes_mid = float(op[0]) if len(op) >= 2 else 0.5
                no_mid = float(op[1]) if len(op) >= 2 else 0.5

                end_ts = self._parse_end_ts(m, event, hour_start_utc)
                tick_size = safe_float(m.get("tickSize") or m.get("tick_size") or m.get("tick")) or 0.0001

                markets[coin] = Market(
                    coin=coin,
                    slug=slug,
                    condition_id=condition_id,
                    yes_token_id=str(yes_tid),
                    no_token_id=str(no_tid),
                    hour_start_utc=float(hour_start_utc),
                    end_timestamp_utc=float(end_ts),
                    tick_size=float(tick_size),
                    yes_mid=yes_mid,
                    no_mid=no_mid,
                )
            except Exception:
                continue

        self.markets = markets
        return markets


# =====================
# Pricing + Orderbook
# =====================

@dataclass
class OrderbookSnapshot:
    bids: List[Tuple[float, float]] = field(default_factory=list)  # (price, size)
    asks: List[Tuple[float, float]] = field(default_factory=list)

    def top_n(self, n: int) -> Dict[str, List[List[float]]]:
        return {
            "bids": [[p, s] for p, s in self.bids[:n]],
            "asks": [[p, s] for p, s in self.asks[:n]],
        }


def parse_book_levels(x: Any) -> List[Tuple[float, float]]:
    out: List[Tuple[float, float]] = []
    if x is None:
        return out
    if isinstance(x, list):
        for it in x:
            if isinstance(it, dict):
                p = safe_float(it.get("price") or it.get("p"))
                s = safe_float(it.get("size") or it.get("amount") or it.get("s"))
                if p is None or s is None:
                    continue
                out.append((float(p), float(s)))
            elif isinstance(it, (list, tuple)) and len(it) >= 2:
                p = safe_float(it[0])
                s = safe_float(it[1])
                if p is None or s is None:
                    continue
                out.append((float(p), float(s)))
    return out


class MarketDataFetcher:
    def __init__(self, client: RateLimitedClient, orderbook_levels: int, orderbook_interval_sec: float):
        self.client = client
        self.orderbook_levels = int(orderbook_levels)
        self.orderbook_interval_sec = float(orderbook_interval_sec)
        self._last_book_fetch: Dict[str, float] = {}  # token_id -> ts
        self._book_cache: Dict[str, OrderbookSnapshot] = {}

    def refresh_best_quotes(self, markets: Dict[str, Market]) -> None:
        # CLOB /prices expects list of {token_id, side}
        reqs: List[dict] = []
        for m in markets.values():
            if m.yes_token_id:
                reqs.append({"token_id": str(m.yes_token_id), "side": "BUY"})
                reqs.append({"token_id": str(m.yes_token_id), "side": "SELL"})
            if m.no_token_id:
                reqs.append({"token_id": str(m.no_token_id), "side": "BUY"})
                reqs.append({"token_id": str(m.no_token_id), "side": "SELL"})

        quotes: Dict[str, Any] = {}
        if reqs:
            url = f"{CLOB_HOST}/prices"
            r = self.client.request("POST", url, json_body=reqs, headers={"Content-Type": "application/json"}, retries=1)
            if r is not None and r.status_code == 200:
                try:
                    data = r.json()
                    if isinstance(data, dict):
                        quotes = data
                except Exception:
                    quotes = {}

        for m in markets.values():
            yq = quotes.get(str(m.yes_token_id), {}) if m.yes_token_id else {}
            nq = quotes.get(str(m.no_token_id), {}) if m.no_token_id else {}

            yb = safe_float(yq.get("BUY") or yq.get("buy"))
            ya = safe_float(yq.get("SELL") or yq.get("sell"))
            nb = safe_float(nq.get("BUY") or nq.get("buy"))
            na = safe_float(nq.get("SELL") or nq.get("sell"))

            # mid from bid/ask when both present
            if yb is not None and ya is not None:
                m.yes_mid = (yb + ya) / 2.0
            elif yb is not None:
                m.yes_mid = float(yb)
            elif ya is not None:
                m.yes_mid = float(ya)

            if nb is not None and na is not None:
                m.no_mid = (nb + na) / 2.0
            elif nb is not None:
                m.no_mid = float(nb)
            elif na is not None:
                m.no_mid = float(na)

            m.yes_bid, m.yes_ask = (float(yb) if yb is not None else None), (float(ya) if ya is not None else None)
            m.no_bid, m.no_ask = (float(nb) if nb is not None else None), (float(na) if na is not None else None)

    def get_orderbook(self, token_id: str) -> OrderbookSnapshot:
        token_id = str(token_id)
        now = time.time()
        last = self._last_book_fetch.get(token_id, 0.0)
        if now - last < self.orderbook_interval_sec and token_id in self._book_cache:
            return self._book_cache[token_id]

        url = f"{CLOB_HOST}/book"
        r = self.client.request("GET", url, params={"token_id": token_id}, retries=1)
        snap = OrderbookSnapshot()
        if r is not None and r.status_code == 200:
            try:
                data = r.json()
                bids = parse_book_levels(data.get("bids") or data.get("buy") or data.get("bid") or [])
                asks = parse_book_levels(data.get("asks") or data.get("sell") or data.get("ask") or [])
                # Sort properly (bids desc, asks asc)
                bids.sort(key=lambda t: t[0], reverse=True)
                asks.sort(key=lambda t: t[0])
                snap = OrderbookSnapshot(bids=bids, asks=asks)
            except Exception:
                snap = OrderbookSnapshot()

        self._last_book_fetch[token_id] = now
        self._book_cache[token_id] = snap
        return snap


# =====================
# Slippage estimation
# =====================

@dataclass
class SlippageEstimate:
    risk_score: float
    est_vwap: Optional[float]
    est_slippage_pct: Optional[float]
    sufficient_depth: bool


def estimate_exit_slippage(book: OrderbookSnapshot, exit_size: float) -> SlippageEstimate:
    # Exit = sell into bids
    if exit_size <= 0:
        return SlippageEstimate(0.0, None, None, True)
    bids = book.bids
    if not bids:
        return SlippageEstimate(100.0, None, None, False)

    remaining = float(exit_size)
    notional = 0.0
    filled = 0.0
    best_bid = bids[0][0]

    for price, size in bids:
        if remaining <= 0:
            break
        take = min(remaining, size)
        notional += take * price
        filled += take
        remaining -= take

    if filled <= 0:
        return SlippageEstimate(100.0, None, None, False)

    vwap = notional / filled
    slip_pct = 0.0
    if best_bid > 0:
        slip_pct = max(0.0, (best_bid - vwap) / best_bid) * 100.0

    # risk score: 0 at 0% slippage, 100 at >=2% slippage or insufficient depth
    score = clamp((slip_pct / 2.0) * 100.0, 0.0, 100.0)
    sufficient = filled >= exit_size
    if not sufficient:
        score = max(score, 85.0)

    return SlippageEstimate(score, vwap, slip_pct, sufficient)


# =====================
# Bucketing
# =====================

class Bucketizer:
    def __init__(self, price_edges: List[float], time_edges: List[int]):
        # price edges are max values for "<=edge" buckets
        pe = [float(x) for x in price_edges if x > 0]
        pe = sorted(set(pe))
        if not pe or pe[-1] < 1.0:
            pe.append(1.0)
        self.price_edges = pe

        te = sorted(set(int(x) for x in time_edges if x > 0))
        self.time_edges = te

    def price_bucket(self, entry_price: float) -> str:
        for e in self.price_edges:
            if entry_price <= e:
                return f"<={e:.4f}"
        return f">{self.price_edges[-1]:.4f}"

    def time_bucket(self, time_to_expiry_min: float) -> str:
        t = float(time_to_expiry_min)
        prev = 0
        for e in self.time_edges:
            if t <= e:
                return f"{prev}-{e}"
            prev = e
        return f">{self.time_edges[-1]}"


# =====================
# Bounce Event Tracking
# =====================

@dataclass
class TPDef:
    name: str
    target_price: float


@dataclass
class BounceEvent:
    event_id: str
    hour_id: str
    coin: str
    slug: str
    tracked_side: str  # YES/NO

    dust_threshold: float

    entry_ts: float
    entry_iso: str
    entry_price: float  # best ask at touch (fallback mid)
    entry_bid: Optional[float]
    entry_ask: Optional[float]
    entry_spread: Optional[float]
    time_to_expiry_minutes: float

    buckets: Dict[str, str]

    entry_orderbook: Dict[str, Any]
    entry_slippage: Dict[str, Any]

    tp_targets: List[TPDef]

    # dynamic stats
    mae_price: float
    mae_ts: float
    mfe_price: float
    mfe_ts: float

    last_price_mid: float
    last_bid: Optional[float]
    last_ask: Optional[float]

    tp_hit: Dict[str, bool] = field(default_factory=dict)
    tp_first_hit_ts: Dict[str, float] = field(default_factory=dict)

    outcome_known: bool = False
    win_for_tracked_side: Optional[bool] = None

    def time_to_mfe_minutes(self) -> float:
        return max(0.0, (self.mfe_ts - self.entry_ts) / 60.0)


# =====================
# Outcome discovery
# =====================

@dataclass
class HourOutcome:
    hour_id: str
    coin: str
    slug: str
    resolved: bool
    winning_side: Optional[str]  # YES/NO
    resolved_ts: float


def parse_winning_side_from_gamma(event_json: Dict[str, Any]) -> Optional[str]:
    # Try several common fields
    # Note: Gamma schemas differ; this is defensive.
    markets = event_json.get("markets") or []
    if markets:
        m = markets[0]
        for k in ("winningOutcome", "winning_outcome", "winner", "resolvedOutcome"):
            v = m.get(k)
            if isinstance(v, str):
                v2 = v.strip().upper()
                if v2 in ("YES", "NO"):
                    return v2
        # some schemas use index or outcome string
        v = m.get("winningOutcomeIndex")
        if isinstance(v, (int, float)):
            idx = int(v)
            if idx == 0:
                return "YES"
            if idx == 1:
                return "NO"
        # sometimes outcomePrices becomes (1,0) on resolution
        op = MarketDiscovery._parse_outcome_prices(m.get("outcomePrices") or m.get("outcome_prices"))
        if len(op) >= 2:
            if op[0] >= 0.999 and op[1] <= 0.001:
                return "YES"
            if op[1] >= 0.999 and op[0] <= 0.001:
                return "NO"

    for k in ("winningOutcome", "winning_outcome", "winner"):
        v = event_json.get(k)
        if isinstance(v, str):
            v2 = v.strip().upper()
            if v2 in ("YES", "NO"):
                return v2

    return None


# =====================
# Main analyzer
# =====================

class DustPhase3Analyzer:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.data_dir = Path(args.data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        ensure_readme(self.data_dir)

        self.ticks_writer = JsonlWriter(self.data_dir / "dust_market_ticks.jsonl")
        self.events_writer = JsonlWriter(self.data_dir / "dust_events.jsonl")
        self.stats_path = self.data_dir / "dust_stats_summary.json"

        self.client = RateLimitedClient(api_delay=args.api_delay)
        self.discovery = MarketDiscovery(self.client, DEFAULT_COINS)
        self.fetcher = MarketDataFetcher(
            self.client,
            orderbook_levels=args.orderbook_levels,
            orderbook_interval_sec=args.orderbook_interval,
        )

        self.dust_thresholds = sorted(set(float(x) for x in args.dust_thresholds if x > 0))
        if not self.dust_thresholds:
            self.dust_thresholds = [0.01, 0.015, 0.02, 0.022, 0.03, 0.044, 0.05]

        self.bucketizer = Bucketizer(price_edges=args.price_bucket_edges, time_edges=args.time_bucket_edges)

        self.window_minutes = float(args.window_minutes)
        self.exit_size = float(args.exit_size)

        self.tp_abs = [float(x) for x in args.tp_abs if x > 0]
        self.tp_pct = [float(x) for x in args.tp_pct if x > 0]
        self.tp_ticks = [int(x) for x in args.tp_ticks if int(x) > 0]
        self.tp_logit = [float(x) for x in getattr(args, "tp_logit", []) if float(x) != 0]

        self.price_interval = float(args.price_interval)
        self._last_tick_fetch = 0.0

        # per coin dust touch state to avoid re-triggering while staying below threshold
        self._in_dust: Dict[str, bool] = {}
        self._current_thr: Dict[str, Optional[float]] = {}

        # active bounce events
        self.active_events: Dict[str, BounceEvent] = {}
        self._active_by_coin: Dict[str, List[str]] = {}

        # outcome tracking
        self._resolved_hours: Dict[Tuple[str, str], HourOutcome] = {}  # (hour_id, coin) -> outcome
        self._pending_resolution: Dict[Tuple[str, str], Dict[str, Any]] = {}  # (hour_id, coin) -> {first_seen_ts, slug}

        self.running = True
        signal.signal(signal.SIGINT, self._sig)
        signal.signal(signal.SIGTERM, self._sig)

    def _sig(self, signum, frame):
        self.running = False

    @staticmethod
    def hour_id_from_ts(ts: float) -> str:
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y%m%d_%H")

    def pick_dust_threshold(self, price: float) -> Optional[float]:
        # thresholds are max_price levels; choose the smallest threshold that still >= price
        for thr in self.dust_thresholds:
            if price <= thr:
                return thr
        return None

    def side_quotes(self, m: Market, side: str) -> Tuple[Optional[float], Optional[float], float]:
        side = side.upper()
        if side == "YES":
            bid, ask, mid = m.yes_bid, m.yes_ask, m.yes_mid
        else:
            bid, ask, mid = m.no_bid, m.no_ask, m.no_mid
        return bid, ask, float(mid)

    def cheap_side_now(self, m: Market) -> Tuple[str, float, Optional[float], Optional[float], float]:
        # cheap price reference = best ask (buyable), fallback mid
        y_bid, y_ask, y_mid = self.side_quotes(m, "YES")
        n_bid, n_ask, n_mid = self.side_quotes(m, "NO")

        y_ref = y_ask if y_ask is not None else y_mid
        n_ref = n_ask if n_ask is not None else n_mid

        if y_ref <= n_ref:
            spread = (y_ask - y_bid) if (y_ask is not None and y_bid is not None) else None
            return "YES", float(y_ref), y_bid, y_ask, float(spread) if spread is not None else float("nan")
        spread = (n_ask - n_bid) if (n_ask is not None and n_bid is not None) else None
        return "NO", float(n_ref), n_bid, n_ask, float(spread) if spread is not None else float("nan")
    @staticmethod
    def _clamp_prob(p: float, eps: float = 1e-6) -> float:
        # Clamp to open interval (0,1) to keep logit/sigmoid numerically stable
        if p < eps:
            return eps
        if p > 1.0 - eps:
            return 1.0 - eps
        return p

    @staticmethod
    def _logit(p: float) -> float:
        p = DustPhase3Analyzer._clamp_prob(p)
        return math.log(p / (1.0 - p))

    @staticmethod
    def _sigmoid(x: float) -> float:
        # Numerically stable sigmoid
        if x >= 0:
            z = math.exp(-x)
            return 1.0 / (1.0 + z)
        z = math.exp(x)
        return z / (1.0 + z)


    def build_tp_targets(self, entry_price: float, tick_size: float) -> List[TPDef]:
        out: List[TPDef] = []
        for d in self.tp_abs:
            out.append(TPDef(name=f"abs+{d:.4f}", target_price=entry_price + d))
        for p in self.tp_pct:
            out.append(TPDef(name=f"pct+{p:.1f}%", target_price=entry_price * (1.0 + p / 100.0)))
        for t in self.tp_ticks:
            out.append(TPDef(name=f"ticks+{t}", target_price=entry_price + t * tick_size))
        for dlogit in self.tp_logit:
            # Δlogit corresponds to multiplying odds by exp(Δ)
            base = self._logit(entry_price)
            target_price = self._sigmoid(base + dlogit)
            out.append(TPDef(name=f"logit+{dlogit:.4f}", target_price=target_price))

        # stable ordering by target price
        out.sort(key=lambda x: x.target_price)
        return out

    def log_tick(self, m: Market, now_ts: float):
        hour_id = self.hour_id_from_ts(now_ts)
        tleft = m.time_to_expiry_minutes(now_ts)

        # orderbooks (cached by token) for YES/NO
        yes_book = self.fetcher.get_orderbook(m.yes_token_id) if m.yes_token_id else OrderbookSnapshot()
        no_book = self.fetcher.get_orderbook(m.no_token_id) if m.no_token_id else OrderbookSnapshot()

        yes_spread = (m.yes_ask - m.yes_bid) if (m.yes_ask is not None and m.yes_bid is not None) else None
        no_spread = (m.no_ask - m.no_bid) if (m.no_ask is not None and m.no_bid is not None) else None

        dominant_side = "YES" if m.yes_mid >= m.no_mid else "NO"
        cheap_side, cheap_price, cheap_bid, cheap_ask, cheap_spread = self.cheap_side_now(m)

        # slippage estimates for exiting with configured size
        yes_slip = estimate_exit_slippage(yes_book, self.exit_size)
        no_slip = estimate_exit_slippage(no_book, self.exit_size)

        tick = {
            "type": "tick",
            "timestamp": now_ts,
            "iso": utc_iso(),
            "hour_id": hour_id,
            "coin": m.coin,
            "minutes_since_start": m.minutes_since_start(now_ts),
            "time_to_expiry_minutes": tleft,
            "yes": {
                "bid": m.yes_bid,
                "ask": m.yes_ask,
                "mid": m.yes_mid,
                "spread": yes_spread,
            },
            "no": {
                "bid": m.no_bid,
                "ask": m.no_ask,
                "mid": m.no_mid,
                "spread": no_spread,
            },
            "dominant_side": dominant_side,
            "cheap_side": cheap_side,
            "cheap_price": cheap_price,
            "cheap_market": {
                "bid": cheap_bid,
                "ask": cheap_ask,
                "spread": (None if (isinstance(cheap_spread, float) and math.isnan(cheap_spread)) else cheap_spread),
            },
            "orderbook": {
                "YES": yes_book.top_n(self.args.orderbook_levels),
                "NO": no_book.top_n(self.args.orderbook_levels),
            },
            "slippage": {
                "exit_size": self.exit_size,
                "YES": {
                    "risk_score": yes_slip.risk_score,
                    "est_vwap": yes_slip.est_vwap,
                    "est_slippage_pct": yes_slip.est_slippage_pct,
                    "sufficient_depth": yes_slip.sufficient_depth,
                },
                "NO": {
                    "risk_score": no_slip.risk_score,
                    "est_vwap": no_slip.est_vwap,
                    "est_slippage_pct": no_slip.est_slippage_pct,
                    "sufficient_depth": no_slip.sufficient_depth,
                },
            },
        }

        self.ticks_writer.write(tick)

    def log_event(self, payload: Dict[str, Any]):
        self.events_writer.write(payload)

    def maybe_start_touch(self, m: Market, now_ts: float):
        if not m.is_active(now_ts):
            return

        hour_id = self.hour_id_from_ts(now_ts)
        tleft = m.time_to_expiry_minutes(now_ts)

        cheap_side, cheap_price, cheap_bid, cheap_ask, _ = self.cheap_side_now(m)
        thr = self.pick_dust_threshold(cheap_price)

        prev_in = self._in_dust.get(m.coin, False)
        prev_thr = self._current_thr.get(m.coin)

        in_now = thr is not None

        # A new "touch" is when we enter dust from not-in-dust OR move to a deeper threshold.
        new_touch = False
        if in_now and not prev_in:
            new_touch = True
        elif in_now and prev_in and prev_thr is not None and thr is not None and thr < prev_thr:
            new_touch = True

        self._in_dust[m.coin] = in_now
        self._current_thr[m.coin] = thr

        if not new_touch:
            return

        entry_price = cheap_ask if cheap_ask is not None else cheap_price
        spread = (cheap_ask - cheap_bid) if (cheap_ask is not None and cheap_bid is not None) else None

        # orderbook snapshot for tracked side
        token_id = m.yes_token_id if cheap_side == "YES" else m.no_token_id
        book = self.fetcher.get_orderbook(token_id) if token_id else OrderbookSnapshot()
        slip = estimate_exit_slippage(book, self.exit_size)

        b = {
            "price_bucket": self.bucketizer.price_bucket(entry_price),
            "time_bucket": self.bucketizer.time_bucket(tleft),
        }

        event_id = f"{hour_id}:{m.coin}:{cheap_side}:{int(now_ts*1000)}"
        tp_targets = self.build_tp_targets(entry_price, m.tick_size)

        be = BounceEvent(
            event_id=event_id,
            hour_id=hour_id,
            coin=m.coin,
            slug=m.slug,
            tracked_side=cheap_side,
            dust_threshold=float(thr),
            entry_ts=now_ts,
            entry_iso=utc_iso(),
            entry_price=float(entry_price),
            entry_bid=cheap_bid,
            entry_ask=cheap_ask,
            entry_spread=spread,
            time_to_expiry_minutes=float(tleft),
            buckets=b,
            entry_orderbook=book.top_n(self.args.orderbook_levels),
            entry_slippage={
                "exit_size": self.exit_size,
                "risk_score": slip.risk_score,
                "est_vwap": slip.est_vwap,
                "est_slippage_pct": slip.est_slippage_pct,
                "sufficient_depth": slip.sufficient_depth,
            },
            tp_targets=tp_targets,
            mae_price=float(entry_price),
            mae_ts=now_ts,
            mfe_price=float(cheap_bid if cheap_bid is not None else cheap_price),
            mfe_ts=now_ts,
            last_price_mid=float(m.yes_mid if cheap_side == "YES" else m.no_mid),
            last_bid=cheap_bid,
            last_ask=cheap_ask,
        )

        be.tp_hit = {tp.name: False for tp in tp_targets}

        self.active_events[event_id] = be
        self._active_by_coin.setdefault(m.coin, []).append(event_id)

        self.log_event({
            "type": "event",
            "timestamp": now_ts,
            "iso": utc_iso(),
            "event": "touch_dust_level",
            "event_id": event_id,
            "hour_id": hour_id,
            "coin": m.coin,
            "slug": m.slug,
            "tracked_side": cheap_side,
            "entry_price": be.entry_price,
            "time_to_expiry_minutes": be.time_to_expiry_minutes,
            "dust_threshold": be.dust_threshold,
            "buckets": b,
            "entry_market": {
                "bid": cheap_bid,
                "ask": cheap_ask,
                "spread": spread,
            },
            "entry_orderbook": be.entry_orderbook,
            "entry_slippage": be.entry_slippage,
            "tp_targets": [{"name": tp.name, "target": tp.target_price} for tp in tp_targets],
        })

    def update_active_events_for_coin(self, m: Market, now_ts: float):
        ids = list(self._active_by_coin.get(m.coin, []))
        if not ids:
            return

        # price sources
        for eid in ids:
            be = self.active_events.get(eid)
            if be is None:
                continue

            # window end
            tleft = m.time_to_expiry_minutes(now_ts)
            window_end_ts = min(
                be.entry_ts + self.window_minutes * 60.0,
                be.entry_ts + be.time_to_expiry_minutes * 60.0,
            )
            if now_ts >= window_end_ts or tleft <= 0.0:
                self.finalize_event(be, now_ts, reason="expired_or_window_end")
                continue

            bid, ask, mid = self.side_quotes(m, be.tracked_side)
            be.last_price_mid = mid
            be.last_bid = bid
            be.last_ask = ask

            # MAE update (adverse further dip)
            adverse = ask if ask is not None else mid
            if adverse < be.mae_price:
                be.mae_price = float(adverse)
                be.mae_ts = now_ts
                self.log_event({
                    "type": "event",
                    "timestamp": now_ts,
                    "iso": utc_iso(),
                    "event": "made_new_low",
                    "event_id": be.event_id,
                    "hour_id": be.hour_id,
                    "coin": be.coin,
                    "tracked_side": be.tracked_side,
                    "new_low": be.mae_price,
                    "entry_price": be.entry_price,
                })

            # MFE update (favorable rebound; executable sell price)
            favorable = bid if bid is not None else mid
            if favorable > be.mfe_price:
                be.mfe_price = float(favorable)
                be.mfe_ts = now_ts
                self.log_event({
                    "type": "event",
                    "timestamp": now_ts,
                    "iso": utc_iso(),
                    "event": "reached_mfe",
                    "event_id": be.event_id,
                    "hour_id": be.hour_id,
                    "coin": be.coin,
                    "tracked_side": be.tracked_side,
                    "mfe_price": be.mfe_price,
                    "mfe_delta": be.mfe_price - be.entry_price,
                    "time_to_mfe_minutes": be.time_to_mfe_minutes(),
                })

            # TP hits
            for tp in be.tp_targets:
                if be.tp_hit.get(tp.name):
                    continue
                if be.mfe_price >= tp.target_price:
                    be.tp_hit[tp.name] = True
                    be.tp_first_hit_ts[tp.name] = now_ts
                    self.log_event({
                        "type": "event",
                        "timestamp": now_ts,
                        "iso": utc_iso(),
                        "event": "bounce_hit_tp",
                        "event_id": be.event_id,
                        "hour_id": be.hour_id,
                        "coin": be.coin,
                        "tracked_side": be.tracked_side,
                        "tp": tp.name,
                        "target": tp.target_price,
                        "mfe_price": be.mfe_price,
                        "time_to_tp_minutes": max(0.0, (now_ts - be.entry_ts) / 60.0),
                    })

    def finalize_event(self, be: BounceEvent, now_ts: float, reason: str):
        # remove from active
        self.active_events.pop(be.event_id, None)
        lst = self._active_by_coin.get(be.coin, [])
        if be.event_id in lst:
            lst.remove(be.event_id)

        summary = {
            "type": "event",
            "timestamp": now_ts,
            "iso": utc_iso(),
            "event": "bounce_summary",
            "event_id": be.event_id,
            "hour_id": be.hour_id,
            "coin": be.coin,
            "slug": be.slug,
            "tracked_side": be.tracked_side,
            "dust_threshold": be.dust_threshold,
            "entry": {
                "price": be.entry_price,
                "ts": be.entry_ts,
                "time_to_expiry_minutes": be.time_to_expiry_minutes,
                "buckets": be.buckets,
            },
            "mfe": {
                "price": be.mfe_price,
                "delta": be.mfe_price - be.entry_price,
                "ts": be.mfe_ts,
                "time_to_mfe_minutes": be.time_to_mfe_minutes(),
            },
            "mae": {
                "price": be.mae_price,
                "delta": be.mae_price - be.entry_price,
                "ts": be.mae_ts,
            },
            "hit_tp": {k: bool(v) for k, v in be.tp_hit.items()},
            "tp_targets": [{"name": tp.name, "target": tp.target_price} for tp in be.tp_targets],
            "close_reason": reason,
        }

        # if already resolved
        oc = self._resolved_hours.get((be.hour_id, be.coin))
        if oc and oc.resolved and oc.winning_side:
            summary["outcome"] = {
                "resolved": True,
                "winning_side": oc.winning_side,
                "win_for_tracked_side": (oc.winning_side == be.tracked_side),
            }
        else:
            summary["outcome"] = {"resolved": False, "winning_side": None, "win_for_tracked_side": None}

        self.log_event(summary)

        # pending resolution linkage
        prev = self._pending_resolution.get((be.hour_id, be.coin))
        if prev is None:
            self._pending_resolution[(be.hour_id, be.coin)] = {"first_seen_ts": now_ts, "slug": be.slug}
        else:
            # keep earliest first_seen_ts, but refresh slug from latest event (should match)
            self._pending_resolution[(be.hour_id, be.coin)] = {"first_seen_ts": float(prev.get("first_seen_ts", now_ts)), "slug": prev.get("slug") or be.slug}


    def maybe_resolve_outcomes(self, now_ts: float):
        # Try resolve for any hour that has ended or has pending events.
        # We keep attempting until --resolve-max-wait-min elapsed since first pending.
        max_wait = float(self.args.resolve_max_wait_minutes)
        keys = list(self._pending_resolution.keys())
        for hour_coin in keys:
            hour_id, coin = hour_coin
            pending = self._pending_resolution.get(hour_coin) or {}
            first = float(pending.get('first_seen_ts', now_ts))
            slug = pending.get('slug')
            if (now_ts - first) > max_wait * 60.0:
                # stop trying
                self._pending_resolution.pop(hour_coin, None)
                continue
            # Resolve using the slug captured at touch time (works across hour rollovers)
            if not slug:
                continue

            url = f"{GAMMA_HOST}/events/slug/{slug}"
            r = self.client.request("GET", url, retries=1)
            if r is None or r.status_code != 200:
                continue

            try:
                event_json = r.json()
            except Exception:
                continue

            winning = parse_winning_side_from_gamma(event_json)
            if winning is None:
                continue

            oc = HourOutcome(
                hour_id=hour_id,
                coin=coin,
                slug=slug,
                resolved=True,
                winning_side=winning,
                resolved_ts=now_ts,
            )
            self._resolved_hours[(hour_id, coin)] = oc
            self._pending_resolution.pop(hour_coin, None)

            self.log_event({
                "type": "event",
                "timestamp": now_ts,
                "iso": utc_iso(),
                "event": "hour_resolved",
                "hour_id": hour_id,
                "coin": coin,
                "slug": slug,
                "winning_side": winning,
            })

            # emit outcomes for any already-summarized events in this hour/coin
            # (we don't rewrite previous JSONL lines; we append linking events)
            # This is used by the stats builder.
            self.log_event({
                "type": "event",
                "timestamp": now_ts,
                "iso": utc_iso(),
                "event": "event_outcome_batch",
                "hour_id": hour_id,
                "coin": coin,
                "winning_side": winning,
            })

    # =====================
    # Stats builder
    # =====================

    def rebuild_stats(self) -> Dict[str, Any]:
        # Read all bounce_summary events; link outcomes via hour_resolved (best-effort)
        events_path = self.data_dir / "dust_events.jsonl"
        if not events_path.exists():
            stats = {"generated_at": utc_iso(), "error": "no_events"}
            self.stats_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
            return stats

        summaries: List[Dict[str, Any]] = []
        hour_wins: Dict[Tuple[str, str], str] = {}

        with open(events_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue

                if obj.get("event") == "hour_resolved":
                    hour_id = obj.get("hour_id")
                    coin = obj.get("coin")
                    win = obj.get("winning_side")
                    if isinstance(hour_id, str) and isinstance(coin, str) and isinstance(win, str):
                        hour_wins[(hour_id, coin)] = win
                elif obj.get("event") == "bounce_summary":
                    summaries.append(obj)

        # attach outcomes
        for s in summaries:
            hour_id = s.get("hour_id")
            coin = s.get("coin")
            tracked = s.get("tracked_side")
            win = hour_wins.get((hour_id, coin))
            if win in ("YES", "NO") and tracked in ("YES", "NO"):
                s.setdefault("outcome", {})
                s["outcome"] = {
                    "resolved": True,
                    "winning_side": win,
                    "win_for_tracked_side": (win == tracked),
                }

        # build matrices
        tp_names: List[str] = []
        for s in summaries:
            for t in (s.get("tp_targets") or []):
                n = t.get("name")
                if isinstance(n, str) and n not in tp_names:
                    tp_names.append(n)
        tp_names.sort()

        def key_of(s: Dict[str, Any]) -> Tuple[str, str, str]:
            coin = str(s.get("coin"))
            pb = (s.get("entry") or {}).get("buckets", {}).get("price_bucket")
            tb = (s.get("entry") or {}).get("buckets", {}).get("time_bucket")
            return coin, str(pb), str(tb)

        cells: Dict[Tuple[str, str, str], List[Dict[str, Any]]] = {}
        for s in summaries:
            k = key_of(s)
            if k[1] == "None" or k[2] == "None":
                continue
            cells.setdefault(k, []).append(s)

        def summarize_cell(items: List[Dict[str, Any]]) -> Dict[str, Any]:
            n = len(items)
            if n == 0:
                return {"n": 0}

            mfe_deltas = []
            ttm = []
            wins = []
            hit_by_tp = {tp: 0 for tp in tp_names}

            for it in items:
                mfe = (it.get("mfe") or {}).get("delta")
                if isinstance(mfe, (int, float)):
                    mfe_deltas.append(float(mfe))
                t = (it.get("mfe") or {}).get("time_to_mfe_minutes")
                if isinstance(t, (int, float)):
                    ttm.append(float(t))
                oc = it.get("outcome") or {}
                w = oc.get("win_for_tracked_side")
                if isinstance(w, bool):
                    wins.append(w)

                hit = it.get("hit_tp") or {}
                for tp in tp_names:
                    if hit.get(tp) is True:
                        hit_by_tp[tp] += 1

            mfe_deltas.sort()
            ttm.sort()

            out: Dict[str, Any] = {
                "n": n,
                "tp": {},
                "bounce": {
                    "median": statistics.median(mfe_deltas) if mfe_deltas else None,
                    "p75": quantile(mfe_deltas, 0.75),
                    "p90": quantile(mfe_deltas, 0.90),
                },
                "time_to_mfe": {
                    "median": statistics.median(ttm) if ttm else None,
                },
                "win": {
                    "n_resolved": len(wins),
                    "p_win": (sum(1 for x in wins if x) / len(wins)) if wins else None,
                }
            }

            for tp, c in hit_by_tp.items():
                out["tp"][tp] = {
                    "hit": c,
                    "p": c / n,
                }

            return out

        # materialize to nested dict for JSON
        coins = sorted(set(k[0] for k in cells.keys()))
        price_buckets = sorted(set(k[1] for k in cells.keys()))
        time_buckets = sorted(set(k[2] for k in cells.keys()), key=lambda x: (9999 if x.startswith(">") else int(x.split("-")[0])))

        matrices: Dict[str, Any] = {}
        for coin in coins:
            matrices[coin] = {"price_buckets": price_buckets, "time_buckets": time_buckets, "cells": {}}
            for pb in price_buckets:
                matrices[coin]["cells"][pb] = {}
                for tb in time_buckets:
                    items = cells.get((coin, pb, tb), [])
                    matrices[coin]["cells"][pb][tb] = summarize_cell(items)

        # Calibrator by dust_threshold
        cal: Dict[str, Any] = {}
        for coin in coins:
            per_thr: Dict[float, List[Dict[str, Any]]] = {}
            for s in summaries:
                if s.get("coin") != coin:
                    continue
                thr = safe_float(s.get("dust_threshold"))
                if thr is None:
                    continue
                per_thr.setdefault(float(thr), []).append(s)

            cal_rows = []
            for thr in sorted(per_thr.keys()):
                items = per_thr[thr]
                n = len(items)
                mfe_deltas = []
                ttm = []
                hit_by_tp = {tp: 0 for tp in tp_names}
                for it in items:
                    d = (it.get("mfe") or {}).get("delta")
                    if isinstance(d, (int, float)):
                        mfe_deltas.append(float(d))
                    t = (it.get("mfe") or {}).get("time_to_mfe_minutes")
                    if isinstance(t, (int, float)):
                        ttm.append(float(t))
                    hit = it.get("hit_tp") or {}
                    for tp in tp_names:
                        if hit.get(tp) is True:
                            hit_by_tp[tp] += 1

                mfe_deltas.sort()
                ttm.sort()
                rec_tp = statistics.median(mfe_deltas) if mfe_deltas else None
                p90 = quantile(mfe_deltas, 0.90)
                med_ttm = statistics.median(ttm) if ttm else None

                # risk_not_enough_time: fraction where time_to_mfe > time_to_expiry at entry
                risk = None
                if items:
                    bad = 0
                    tot = 0
                    for it in items:
                        t_mfe = (it.get("mfe") or {}).get("time_to_mfe_minutes")
                        t_left = (it.get("entry") or {}).get("time_to_expiry_minutes")
                        if isinstance(t_mfe, (int, float)) and isinstance(t_left, (int, float)):
                            tot += 1
                            if float(t_mfe) > float(t_left):
                                bad += 1
                    if tot:
                        risk = bad / tot

                row = {
                    "dust_threshold": thr,
                    "n": n,
                    "tp": {tp: {"p": (hit_by_tp[tp] / n) if n else None, "hit": hit_by_tp[tp]} for tp in tp_names},
                    "recommended_tp_delta_median": rec_tp,
                    "bounce_p90_delta": p90,
                    "median_time_to_mfe": med_ttm,
                    "risk_not_enough_time": risk,
                }
                cal_rows.append(row)

            cal[coin] = cal_rows

        stats = {
            "generated_at": utc_iso(),
            "inputs": {
                "dust_thresholds": self.dust_thresholds,
                "price_bucket_edges": self.bucketizer.price_edges,
                "time_bucket_edges": self.bucketizer.time_edges,
                "tp_abs": self.tp_abs,
                "tp_pct": self.tp_pct,
                "tp_ticks": self.tp_ticks,
                "tp_logit": self.tp_logit,
                "exit_size": self.exit_size,
            },
            "tp_names": tp_names,
            "matrices": matrices,
            "calibrator": cal,
            "counts": {
                "bounce_summaries": len(summaries),
                "resolved_hours": len(hour_wins),
            },
        }

        self.stats_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
        return stats

    # =====================
    # Simple terminal views
    # =====================

    def load_stats(self) -> Optional[Dict[str, Any]]:
        if not self.stats_path.exists():
            return None
        try:
            return json.loads(self.stats_path.read_text(encoding="utf-8"))
        except Exception:
            return None

    def clear(self):
        os.system("cls" if os.name == "nt" else "clear")

    def render_live(self, stats: Optional[Dict[str, Any]]) -> str:
        now_ts = utc_ts()
        lines = []
        lines.append(f"DUST Phase-3 Analyzer | UTC {utc_now().strftime('%Y-%m-%d %H:%M:%S')} | screen=live")
        lines.append("-" * 160)
        lines.append("COIN      T_LEFT  CHEAP  CHEAP_P   BID      ASK      SPRD   PRICE_BUCKET  TIME_BUCKET  P(TP1)  MED_BOUNCE  P90_BOUNCE  SLIP_RISK  DEPTH_OK")

        tp1 = None
        if stats and (stats.get("tp_names") or []):
            tp1 = stats["tp_names"][0]

        for coin, m in sorted(self.discovery.markets.items()):
            if not m.is_active(now_ts):
                continue
            tleft = m.time_to_expiry_minutes(now_ts)
            cheap_side, cheap_price, cheap_bid, cheap_ask, _ = self.cheap_side_now(m)
            entry_price = cheap_ask if cheap_ask is not None else cheap_price

            pb = self.bucketizer.price_bucket(entry_price)
            tb = self.bucketizer.time_bucket(tleft)

            # slippage for cheap side
            token_id = m.yes_token_id if cheap_side == "YES" else m.no_token_id
            book = self.fetcher.get_orderbook(token_id) if token_id else OrderbookSnapshot()
            slip = estimate_exit_slippage(book, self.exit_size)

            p_tp1 = None
            med_b = None
            p90_b = None
            if stats and tp1:
                cell = (((stats.get("matrices") or {}).get(coin) or {}).get("cells") or {}).get(pb, {}).get(tb, {})
                if cell and cell.get("n", 0) > 0:
                    p_tp1 = ((cell.get("tp") or {}).get(tp1) or {}).get("p")
                    med_b = ((cell.get("bounce") or {}).get("median"))
                    p90_b = ((cell.get("bounce") or {}).get("p90"))

            lines.append(
                f"{coin:<9} {tleft:6.1f}  {cheap_side:<5} {entry_price:7.4f} {fmt(cheap_bid):>7} {fmt(cheap_ask):>7} {fmt((cheap_ask-cheap_bid) if (cheap_ask and cheap_bid) else None):>7}"
                f"  {pb:<11}  {tb:<9}  {('—' if p_tp1 is None else f'{p_tp1*100:5.1f}%'):<6}"
                f"  {('—' if med_b is None else f'{med_b:+.4f}'):<10} {('—' if p90_b is None else f'{p90_b:+.4f}'):<10}"
                f"  {slip.risk_score:8.1f}  {str(bool(slip.sufficient_depth)):<7}"
            )

        lines.append("-" * 160)
        lines.append(f"Active events: {len(self.active_events)} | dust_thresholds={','.join(f'{x:.4f}' for x in self.dust_thresholds)}")
        if tp1:
            lines.append(f"TP1 (for live P(TP1)) = {tp1}")
        else:
            lines.append("TP1 (for live P(TP1)) = — (run --rebuild-stats after collecting)")
        return "\n".join(lines)

    def render_matrix(self, stats: Optional[Dict[str, Any]]) -> str:
        coin = self.args.ui_coin
        tp_name = self.args.ui_tp
        lines = []
        lines.append(f"DUST Phase-3 Analyzer | UTC {utc_now().strftime('%Y-%m-%d %H:%M:%S')} | screen=matrix | coin={coin} | tp={tp_name}")
        lines.append("-" * 160)

        if not stats:
            lines.append("No stats. Run --rebuild-stats after collecting.")
            return "\n".join(lines)

        m = (stats.get("matrices") or {}).get(coin)
        if not m:
            lines.append("No matrix for this coin.")
            return "\n".join(lines)

        price_buckets = m.get("price_buckets") or []
        time_buckets = m.get("time_buckets") or []
        cells = m.get("cells") or {}

        # header
        header = "PRICE\\TIME".ljust(12)
        for tb in time_buckets:
            header += f"| {tb:^14} "
        lines.append(header)
        lines.append("-" * 160)

        for pb in price_buckets:
            row = pb.ljust(12)
            for tb in time_buckets:
                cell = (cells.get(pb) or {}).get(tb) or {}
                n = cell.get("n", 0)
                p = None
                if tp_name and cell.get("tp"):
                    p = ((cell.get("tp") or {}).get(tp_name) or {}).get("p")
                med = (cell.get("bounce") or {}).get("median")
                s = "—"
                if n:
                    if p is None:
                        s = f"n={n:4d}"
                    else:
                        s = f"{p*100:5.1f}% n={n:3d}"
                # compact add med
                if isinstance(med, (int, float)):
                    s += f" m={med:+.3f}"
                row += f"| {s:<14} "
            lines.append(row)

        lines.append("-" * 160)
        lines.append("Cell format: P(TP) n=... m=median(MFE-entry)")
        return "\n".join(lines)

    def render_calibrator(self, stats: Optional[Dict[str, Any]]) -> str:
        coin = self.args.ui_coin
        lines = []
        lines.append(f"DUST Phase-3 Analyzer | UTC {utc_now().strftime('%Y-%m-%d %H:%M:%S')} | screen=calibrator | coin={coin}")
        lines.append("-" * 160)

        if not stats:
            lines.append("No stats. Run --rebuild-stats after collecting.")
            return "\n".join(lines)

        cal = (stats.get("calibrator") or {}).get(coin)
        if not cal:
            lines.append("No calibrator table for this coin.")
            return "\n".join(lines)

        tp_names = stats.get("tp_names") or []
        tp1 = tp_names[0] if tp_names else None
        tp2 = tp_names[1] if len(tp_names) >= 2 else None

        lines.append(f"THR      n     P(TP1)     P(TP2)     REC_TP_MED   P90_BOUNCE   MED_TTM   RISK_NO_TIME")
        for row in cal:
            thr = row.get("dust_threshold")
            n = row.get("n", 0)
            p1 = ((row.get("tp") or {}).get(tp1) or {}).get("p") if tp1 else None
            p2 = ((row.get("tp") or {}).get(tp2) or {}).get("p") if tp2 else None
            rec = row.get("recommended_tp_delta_median")
            p90 = row.get("bounce_p90_delta")
            ttm = row.get("median_time_to_mfe")
            risk = row.get("risk_not_enough_time")
            lines.append(
                f"{thr:7.4f} {n:5d}  {('—' if p1 is None else f'{p1*100:6.1f}%'):>8}  {('—' if p2 is None else f'{p2*100:6.1f}%'):>8}  "
                f"{('—' if rec is None else f'{rec:+.4f}'):>11}  {('—' if p90 is None else f'{p90:+.4f}'):>11}  {('—' if ttm is None else f'{ttm:6.2f}'):>8}  {('—' if risk is None else f'{risk*100:6.1f}%'):>12}"
            )

        lines.append("-" * 160)
        if tp1:
            lines.append(f"TP1={tp1}" + (f" | TP2={tp2}" if tp2 else ""))
        else:
            lines.append("No TP names in stats.")
        return "\n".join(lines)

    # =====================
    # Main loop
    # =====================

    def run_collect(self):
        # initial discovery
        self.discovery.discover(
            override_hour_slug_part=self.args.override_hour_slug_part,
            override_hour_start_utc=self.args.override_hour_start_utc,
        )

        stats_cache = self.load_stats()
        last_ui = 0.0
        last_discovery = 0.0

        while self.running:
            now_ts = utc_ts()

            # refresh markets periodically and on hour change
            if now_ts - last_discovery > 12.0:
                last_discovery = now_ts
                self.discovery.discover(
                    override_hour_slug_part=self.args.override_hour_slug_part,
                    override_hour_start_utc=self.args.override_hour_start_utc,
                )

            # fetch prices
            if now_ts - self._last_tick_fetch >= self.price_interval:
                self._last_tick_fetch = now_ts
                self.fetcher.refresh_best_quotes(self.discovery.markets)

                # tick logging + event engine
                for m in self.discovery.markets.values():
                    if not m.is_active(now_ts):
                        continue
                    self.log_tick(m, now_ts)
                    self.maybe_start_touch(m, now_ts)
                    self.update_active_events_for_coin(m, now_ts)

                # try resolve outcomes
                self.maybe_resolve_outcomes(now_ts)

            # UI
            if not self.args.no_ui and (time.time() - last_ui >= float(self.args.ui_refresh_interval)):
                last_ui = time.time()
                stats_cache = self.load_stats()
                self.clear()
                if self.args.ui_screen == "live":
                    print(self.render_live(stats_cache))
                elif self.args.ui_screen == "matrix":
                    print(self.render_matrix(stats_cache))
                else:
                    print(self.render_calibrator(stats_cache))

            # auto stats rebuild
            if self.args.auto_stats and (now_ts % float(self.args.auto_stats_every_sec) < self.price_interval):
                try:
                    stats_cache = self.rebuild_stats()
                except Exception:
                    pass

            time.sleep(0.25)

        # graceful shutdown: finalize remaining events
        now_ts = utc_ts()
        for be in list(self.active_events.values()):
            self.finalize_event(be, now_ts, reason="shutdown")

    def run_rebuild_stats(self):
        stats = self.rebuild_stats()
        print(json.dumps(stats, ensure_ascii=False, indent=2))

    def run_stats_only(self):
        stats = self.load_stats()
        print(json.dumps(stats or {"error": "no_stats"}, ensure_ascii=False, indent=2))


# =====================
# CLI
# =====================


def parse_csv_floats(s: str) -> List[float]:
    out: List[float] = []
    if not s:
        return out
    for p in s.split(","):
        p = p.strip()
        if not p:
            continue
        try:
            out.append(float(p))
        except Exception:
            continue
    return out


def parse_csv_ints(s: str) -> List[int]:
    out: List[int] = []
    if not s:
        return out
    for p in s.split(","):
        p = p.strip()
        if not p:
            continue
        try:
            out.append(int(p))
        except Exception:
            continue
    return out


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Polymarket Dust Phase-3 Analyzer (Bounce + Liquidity)")

    p.add_argument("--data-dir", type=str, default="dust_phase3_data_v3", help="Output folder")

    p.add_argument("--price-interval", type=float, default=DEFAULT_PRICE_INTERVAL_SEC, help="Best-quote refresh interval (sec)")
    p.add_argument("--api-delay", type=float, default=DEFAULT_API_DELAY, help="Rate limit delay between requests (sec)")

    p.add_argument("--orderbook-levels", type=int, default=5, help="Levels to store from orderbook")
    p.add_argument("--orderbook-interval", type=float, default=DEFAULT_ORDERBOOK_INTERVAL_SEC, help="Min seconds between orderbook fetch per token")

    p.add_argument("--dust-thresholds", type=str,
                   default="0.017,0.022,0.030,0.044,0.050,0.070,0.100",
                   help="Comma-separated dust max_price thresholds")

    p.add_argument("--price-bucket-edges", type=str,
                   default="0.010,0.015,0.020,0.022,0.025,0.030,0.040,0.050,0.070,0.100",
                   help="Comma-separated entry price bucket edges (<=edge)")

    p.add_argument("--time-bucket-edges", type=str,
                   default="5,10,20,30,45,60",
                   help="Comma-separated time-to-expiry bucket edges in minutes")

    p.add_argument("--window-minutes", type=float, default=DEFAULT_WINDOW_MINUTES,
                   help="Max window after touch (minutes). Default covers the whole hour.")

    p.add_argument("--exit-size", type=float, default=200.0,
                   help="Size (shares) used for exit slippage risk estimate")

    p.add_argument("--tp-abs", type=str, default="0.005,0.010", help="Comma-separated absolute TP deltas")
    p.add_argument("--tp-pct", type=str, default="", help="Comma-separated percent TP targets (e.g. 30,50)")
    p.add_argument("--tp-ticks", type=str, default="", help="Comma-separated tick TP targets (e.g. 50,100)")
    p.add_argument("--tp-logit", type=str, default="0.223,0.405,0.693",
                   help="Comma-separated logit-space deltas (odds multiplier). Δlogit: target = sigmoid(logit(entry)+Δ).")

    p.add_argument("--no-ui", action="store_true", help="Disable terminal UI")
    p.add_argument("--ui-screen", type=str, default="live", choices=["live", "matrix", "calibrator"], help="UI screen")
    p.add_argument("--ui-coin", type=str, default="Bitcoin", help="Coin for matrix/calibrator")
    p.add_argument("--ui-tp", type=str, default="", help="TP name for matrix (from stats.tp_names)")
    p.add_argument("--ui-refresh-interval", type=float, default=2.0, help="UI refresh interval (sec)")

    p.add_argument("--auto-stats", action="store_true", help="Auto rebuild stats periodically")
    p.add_argument("--auto-stats-every-sec", type=float, default=120.0, help="Auto stats rebuild cadence")

    p.add_argument("--stats-only", action="store_true", help="Print dust_stats_summary.json and exit")
    p.add_argument("--rebuild-stats", action="store_true", help="Rebuild stats from dust_events.jsonl and exit")

    p.add_argument("--resolve-max-wait-minutes", type=float, default=20.0,
                   help="Max minutes to keep attempting outcome resolution for pending hours")

    # Optional overrides (useful if ET slug mismatch)
    p.add_argument("--override-hour-slug-part", type=str, default=None,
                   help="Override slug hour part, e.g. 'january-20-7pm-et'")
    p.add_argument("--override-hour-start-utc", type=float, default=None,
                   help="Override hour start UTC timestamp (seconds)")

    return p


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()

    # parse lists
    args.dust_thresholds = parse_csv_floats(args.dust_thresholds)
    args.price_bucket_edges = parse_csv_floats(args.price_bucket_edges)
    args.time_bucket_edges = parse_csv_ints(args.time_bucket_edges)
    args.tp_abs = parse_csv_floats(args.tp_abs)
    args.tp_pct = parse_csv_floats(args.tp_pct)
    args.tp_ticks = parse_csv_ints(args.tp_ticks)
    args.tp_logit = parse_csv_floats(args.tp_logit)

    analyzer = DustPhase3Analyzer(args)

    if args.stats_only:
        analyzer.run_stats_only()
        return 0
    if args.rebuild_stats:
        analyzer.run_rebuild_stats()
        return 0

    analyzer.run_collect()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
