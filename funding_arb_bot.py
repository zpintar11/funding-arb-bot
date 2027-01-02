"""Bidirectional Delta-Neutral Funding-Rate Arbitrage DRY Bot & 6-Exchange Scanner.

Zero external dependencies (Python 3.9+ standard library only) and zero API keys required.

How it works (0% directional market risk — harvests BOTH positive AND negative funding):
- Fetches live hourly perp funding rates, open interest & 24h volume from Hyperliquid
  (`POST https://api.hyperliquid.xyz/info`) AND live Binance Futures funding rates
  (`GET https://fapi.binance.com/fapi/v1/premiumIndex` + `fundingInfo`), free public APIs.
- For each liquid perp (`24h vol >= $10M`, `OI >= $2M`), evaluates all delta-neutral plays
  and selects the highest realistic NET APY:
  1. `SHORT_PERP`     (Long Spot + Short HL Perp)          -> Net APY = +HL_APY (0% borrow)
  2. `XEXCH_LONG_HL`  (Long HL Perp + Short Binance Perp)  -> Net APY = BIN_APY - HL_APY
  3. `XEXCH_SHORT_HL` (Short HL Perp + Long Binance Perp)  -> Net APY = HL_APY - BIN_APY
  4. `REVERSE_SPOT`   (Short Spot borrow + Long HL Perp)   -> Net APY = -HL_APY - 8.0% borrow
- Also includes a free 6-exchange cross-exchange funding scanner
  (Hyperliquid, Binance, Bybit, Gate, Bitget, MEXC).
- Strictly DRY / paper-trading simulation ($1,000 virtual starting balance).

Usage:
  python funding_arb_bot.py --once               # Single live scan printed to terminal
  python funding_arb_bot.py --json               # Single live scan as JSON
  python funding_arb_bot.py --web --port 8085    # Run background bot + local Web UI
"""

from __future__ import annotations

import argparse
import json
import logging
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent
STATE_PATH = ROOT / "funding_arb_state.json"
DASHBOARD_PATH = ROOT / "dashboard.html"

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
BINANCE_PREMIUM_URL = "https://fapi.binance.com/fapi/v1/premiumIndex"
BINANCE_FUNDING_INFO_URL = "https://fapi.binance.com/fapi/v1/fundingInfo"
SCAN_INTERVAL_S = 300.0  # 5 minutes

START_USD = 1000.0
SLOT_USD = 100.0
MAX_PER_COIN_USD = 300.0         # Manual boost cap per coin (AUTO stays strictly 1x $100)
MAX_SLOTS = 9
MIN_VOL_24H_USD = 10_000_000.0
MIN_OI_USD = 2_000_000.0

ENTRY_MIN_APY_PCT = 30.0         # Net APY >= 30% for single-venue (0.14% RT fee)
ENTRY_MIN_APY_XEXCH_PCT = 45.0   # Net APY >= 45% for cross-exchange XEXCH (0.22% RT fee)
ENTRY_CONFIRM_TICKS = 12         # 12 consecutive scans (60 min) to skip brief spikes
EXIT_LOW_APY_PCT = 4.5           # Exit when Net APY < idle yield (4.5%)
EXIT_LOW_CONFIRM_TICKS = 6       # 6 consecutive scans (30 min)
EXIT_NEG_APY_PCT = -5.0          # Sustained negative Net APY threshold
EXIT_NEG_CONFIRM_TICKS = 6       # 6 consecutive scans (30 min)
EXIT_EXTREME_NEG_APY_PCT = -30.0 # Fast escape on severe squeeze
EXIT_EXTREME_CONFIRM_TICKS = 2   # 2 consecutive scans (10 min)
MIN_HOLD_HOURS = 24.0            # Minimum hold before LOW_FUNDING rotation
REENTRY_COOLDOWN_HOURS = 6.0     # Prevent churn re-entry after winning close
LOSS_COOLDOWN_HOURS = 24.0       # 24h cooldown after a losing close
REPEAT_LOSS_COOLDOWN_HOURS = 72.0  # 72h cooldown after 2 consecutive losses on the same coin

FEE_SIDE_PCT = 0.0007            # 0.07% per side single-venue (0.14% RT)
FEE_SIDE_XEXCH_PCT = 0.0011      # 0.11% per side cross-exchange HL+Binance (0.22% RT)
PERP_LEVERAGE = 2.0              # Conservative 2x leverage on perp legs (50% margin per perp leg)
MAX_ADVERSE_BASIS_PCT = -0.35    # Skip XEXCH auto-entry if entry basis is worse than -0.35%
BORROW_SPOT_APY_PCT = 8.0        # Realistic margin borrow cost for REVERSE_SPOT
IDLE_USDY_APY = 0.045            # 4.5% APY on idle cash

# Hyperliquid spot token aliases -> perp coin names (e.g. Unit wrapped spot assets)
_HL_SPOT_ALIAS_MAP = {
    "UBTC": "BTC",
    "UETH": "ETH",
    "USOL": "SOL",
    "UFART": "FARTCOIN",
    "UPUMP": "PUMP",
}

# Hyperliquid k-prefixed meme coins -> Binance 1000-prefixed USDT perps
_HL_TO_BINANCE_MAP = {
    "KPEPE": "1000PEPEUSDT",
    "KSHIB": "1000SHIBUSDT",
    "KBONK": "1000BONKUSDT",
    "KFLOKI": "1000FLOKIUSDT",
    "KLUNC": "1000LUNCUSDT",
    "KNEIRO": "NEIROUSDT",
    "DOGS": "DOGSUSDT",
}

_LOCK = threading.RLock()
_THREAD: Optional[threading.Thread] = None
_STOP_EVENT = threading.Event()
_SCANNING = False
_LAST_SCAN_TS = 0.0
_LAST_ERROR = ""
_STATE_CACHE: Optional[Dict[str, Any]] = None
_BIN_INTERVAL_CACHE: Dict[str, Any] = {"ts": 0.0, "map": {}}
_HL_SPOT_CACHE: Dict[str, Any] = {"ts": 0.0, "coins": None}


def _now_iso() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def _default_state() -> Dict[str, Any]:
    now = time.time()
    return {
        "mode": "DRY",
        "auto_enabled": True,
        "started_at": _now_iso(),
        "start_usd": START_USD,
        "cash_usd": START_USD,
        "total_funding_usd": 0.0,
        "total_idle_yield_usd": 0.0,
        "total_fees_usd": 0.0,
        "last_accrual_ts": now,
        "last_update_ts": now,
        "last_update_iso": _now_iso(),
        "positions": {},        # coin -> position dict
        "closed_trades": [],    # list of closed trade dicts
        "cooldowns": {},        # coin -> unix ts until re-entry allowed
        "entry_streaks": {},    # coin -> consecutive scans >= ENTRY_MIN_APY_PCT
        "market_rates": [],     # top liquid bidirectional funding opportunities
        "equity_history": [{"ts": int(now), "eq": START_USD, "ret_pct": 0.0}],
    }


def _load_state() -> Dict[str, Any]:
    global _STATE_CACHE
    if _STATE_CACHE is not None:
        return _STATE_CACHE
    if STATE_PATH.exists():
        try:
            d = json.loads(STATE_PATH.read_text(encoding="utf-8"))
            if isinstance(d, dict) and "cash_usd" in d:
                d.setdefault("positions", {})
                d.setdefault("closed_trades", [])
                d.setdefault("cooldowns", {})
                d.setdefault("entry_streaks", {})
                d.setdefault("market_rates", [])
                d.setdefault("equity_history", [])
                d.setdefault("auto_enabled", True)
                d.setdefault("total_funding_usd", 0.0)
                d.setdefault("total_idle_yield_usd", 0.0)
                d.setdefault("total_fees_usd", 0.0)
                d.setdefault("start_usd", START_USD)
                _STATE_CACHE = d
                return d
        except Exception as exc:
            logging.warning("funding_arb load err: %s", exc)
    _STATE_CACHE = _default_state()
    _save_state(_STATE_CACHE)
    return _STATE_CACHE


def _save_state(st: Dict[str, Any]) -> None:
    try:
        tmp = STATE_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(st, indent=2), encoding="utf-8")
        tmp.replace(STATE_PATH)
    except Exception as exc:
        logging.warning("funding_arb save err: %s", exc)


def _fetch_binance_intervals() -> Dict[str, float]:
    now = time.time()
    if _BIN_INTERVAL_CACHE["map"] and (now - float(_BIN_INTERVAL_CACHE["ts"])) < 21600.0:
        return _BIN_INTERVAL_CACHE["map"]
    try:
        req = urllib.request.Request(
            BINANCE_FUNDING_INFO_URL,
            headers={"User-Agent": "FundingArbBot/1.0", "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            items = json.loads(resp.read().decode("utf-8"))
        mp: Dict[str, float] = {}
        if isinstance(items, list):
            for it in items:
                sym = str((it or {}).get("symbol") or "").upper()
                ih = float((it or {}).get("fundingIntervalHours") or 8.0)
                if sym and ih > 0:
                    mp[sym] = ih
        if mp:
            _BIN_INTERVAL_CACHE["ts"] = now
            _BIN_INTERVAL_CACHE["map"] = mp
            return mp
    except Exception as exc:
        logging.debug("binance fundingInfo err: %s", exc)
    return _BIN_INTERVAL_CACHE["map"]


def _fetch_hl_spot_coins() -> Optional[set]:
    """Fetch set of coins with an active Hyperliquid Spot market (cached 6h)."""
    now = time.time()
    if _HL_SPOT_CACHE["coins"] is not None and (now - float(_HL_SPOT_CACHE["ts"])) < 21600.0:
        return _HL_SPOT_CACHE["coins"]
    try:
        payload = json.dumps({"type": "spotMeta"}).encode("utf-8")
        req = urllib.request.Request(
            HL_INFO_URL,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": "FundingArbBot/1.0"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        tokens = (data or {}).get("tokens") or []
        coins = set()
        for t in tokens:
            name = str((t or {}).get("name") or "").strip().upper()
            if not name:
                continue
            coins.add(name)
            if name in _HL_SPOT_ALIAS_MAP:
                coins.add(_HL_SPOT_ALIAS_MAP[name])
        if coins:
            _HL_SPOT_CACHE["ts"] = now
            _HL_SPOT_CACHE["coins"] = coins
            return coins
    except Exception as exc:
        logging.debug("hl spotMeta err: %s", exc)
    return _HL_SPOT_CACHE["coins"]


def _fetch_binance_rates() -> Dict[str, Tuple[float, float, float]]:
    """Return symbol -> (funding_1h_decimal, apy_pct, mark_price) for Binance USD-M Futures."""
    intervals = _fetch_binance_intervals()
    out: Dict[str, Tuple[float, float, float]] = {}
    try:
        req = urllib.request.Request(
            BINANCE_PREMIUM_URL,
            headers={"User-Agent": "FundingArbBot/1.0", "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            items = json.loads(resp.read().decode("utf-8"))
        if isinstance(items, list):
            for it in items:
                sym = str((it or {}).get("symbol") or "").upper()
                if not sym.endswith("USDT"):
                    continue
                try:
                    rate_interval = float(it.get("lastFundingRate") or 0.0)
                    mark_px = float(it.get("markPrice") or 0.0)
                except Exception:
                    continue
                ih = float(intervals.get(sym, 8.0))
                f_1h = rate_interval / max(1.0, ih)
                apy = f_1h * 24.0 * 365.0 * 100.0
                out[sym] = (f_1h, round(apy, 2), mark_px)
    except Exception as exc:
        logging.warning("binance premiumIndex err: %s", exc)
    return out


def _is_xexch(strategy: str) -> bool:
    return str(strategy or "").upper() in ("XEXCH_LONG_HL", "XEXCH_SHORT_HL")


def _capital_multiplier(strategy: str) -> float:
    """Capital required per $1 of per-leg notional (accounts for both legs of a delta-neutral trade)."""
    perp_margin = 1.0 / max(1.0, PERP_LEVERAGE)
    if _is_xexch(strategy):
        return round(2.0 * perp_margin, 4)      # 2 perp legs (e.g. 2x each => 1.0x total capital)
    return round(1.0 + perp_margin, 4)          # 1x spot + perp leg (e.g. 2x perp => 1.5x total capital)


def _calc_xexch_basis_pct(strategy: str, hl_px: float, bin_px: Optional[float]) -> float:
    """Return favorable entry/live basis (%) for XEXCH: positive = selling higher venue, buying lower venue."""
    if not bin_px or bin_px <= 0 or hl_px <= 0:
        return 0.0
    s = str(strategy or "").upper()
    if s == "XEXCH_LONG_HL":
        return round(((bin_px - hl_px) / hl_px) * 100.0, 3)
    if s == "XEXCH_SHORT_HL":
        return round(((hl_px - bin_px) / bin_px) * 100.0, 3)
    return 0.0


def _eval_best_strategy(
    hl_1h: float,
    bin_1h: Optional[float],
    hl_px: float = 0.0,
    bin_px: Optional[float] = None,
    has_hl_spot: bool = True,
) -> Dict[str, Any]:
    """Compare all realistic delta-neutral strategies for a coin and pick the best capital-adjusted Net APY."""
    hl_apy = hl_1h * 24.0 * 365.0 * 100.0
    borrow_1h = (BORROW_SPOT_APY_PCT / 100.0) / 8760.0

    candidates: List[Dict[str, Any]] = []

    if has_hl_spot:
        spot_mult = _capital_multiplier("SHORT_PERP")
        # 1. Classic: Long Spot + Short HL Perp (zero borrow)
        candidates.append({
            "strategy": "SHORT_PERP",
            "strategy_label": "Short HL + Long Spot",
            "net_1h": hl_1h,
            "raw_apy_pct": round(hl_apy, 2),
            "net_apy_pct": round(hl_apy / spot_mult, 2),
            "fee_side_pct": FEE_SIDE_PCT,
            "basis_pct": 0.0,
        })

        # 2. Reverse Spot: Short Spot (8% borrow) + Long HL Perp (monetizes negative HL funding)
        rev_1h = (-hl_1h) - borrow_1h
        rev_raw = rev_1h * 8760.0 * 100.0
        candidates.append({
            "strategy": "REVERSE_SPOT",
            "strategy_label": f"Long HL + Short Spot (-{BORROW_SPOT_APY_PCT:.0f}% borrow)",
            "net_1h": rev_1h,
            "raw_apy_pct": round(rev_raw, 2),
            "net_apy_pct": round(rev_raw / spot_mult, 2),
            "fee_side_pct": FEE_SIDE_PCT,
            "basis_pct": 0.0,
        })

    # 3. Cross-Exchange HL <-> Binance (zero borrow cost)
    if bin_1h is not None:
        x_mult = _capital_multiplier("XEXCH_LONG_HL")
        # 3a. Long HL Perp + Short Binance Perp
        x_long_hl_1h = (-hl_1h) + bin_1h
        x_long_raw = x_long_hl_1h * 8760.0 * 100.0
        candidates.append({
            "strategy": "XEXCH_LONG_HL",
            "strategy_label": "Long HL + Short Binance",
            "net_1h": x_long_hl_1h,
            "raw_apy_pct": round(x_long_raw, 2),
            "net_apy_pct": round(x_long_raw / x_mult, 2),
            "fee_side_pct": FEE_SIDE_XEXCH_PCT,
            "basis_pct": _calc_xexch_basis_pct("XEXCH_LONG_HL", hl_px, bin_px),
        })
        # 3b. Short HL Perp + Long Binance Perp
        x_short_hl_1h = hl_1h - bin_1h
        x_short_raw = x_short_hl_1h * 8760.0 * 100.0
        candidates.append({
            "strategy": "XEXCH_SHORT_HL",
            "strategy_label": "Short HL + Long Binance",
            "net_1h": x_short_hl_1h,
            "raw_apy_pct": round(x_short_raw, 2),
            "net_apy_pct": round(x_short_raw / x_mult, 2),
            "fee_side_pct": FEE_SIDE_XEXCH_PCT,
            "basis_pct": _calc_xexch_basis_pct("XEXCH_SHORT_HL", hl_px, bin_px),
        })

    if not candidates:
        return {
            "strategy": "NO_HEDGE",
            "strategy_label": "No Spot/Binance Hedge",
            "net_1h": 0.0,
            "raw_apy_pct": 0.0,
            "net_apy_pct": 0.0,
            "fee_side_pct": FEE_SIDE_PCT,
            "basis_pct": 0.0,
        }

    # Prefer highest capital-adjusted Net APY; tie-break in favor of lower fee single-venue SHORT_PERP
    candidates.sort(key=lambda x: (x["net_apy_pct"], -x["fee_side_pct"]), reverse=True)
    return candidates[0]


def _position_live_rate(pos: Dict[str, Any], row: Optional[Dict[str, Any]]) -> Tuple[float, float]:
    """Return (net_1h_decimal, capital_adjusted_net_apy_pct) for an open position based on its locked strategy."""
    strat = str(pos.get("strategy") or "SHORT_PERP")
    borrow_1h = (BORROW_SPOT_APY_PCT / 100.0) / 8760.0
    if not row:
        return 0.0, 0.0

    hl_1h = float(row.get("funding_1h") or 0.0)
    bin_1h = row.get("bin_funding_1h")
    if strat == "REVERSE_SPOT":
        net_1h = (-hl_1h) - borrow_1h
    elif strat == "XEXCH_LONG_HL":
        net_1h = (-hl_1h) + float(bin_1h or 0.0)
    elif strat == "XEXCH_SHORT_HL":
        net_1h = hl_1h - float(bin_1h or 0.0)
    else:
        net_1h = hl_1h
    mult = _capital_multiplier(strat)
    return net_1h, round((net_1h * 8760.0 * 100.0) / mult, 2)


def _position_basis_pnl(pos: Dict[str, Any]) -> float:
    """Unrealized/realized price basis PnL ($) for cross-exchange positions."""
    strat = str(pos.get("strategy") or "SHORT_PERP")
    if not _is_xexch(strat):
        return 0.0
    notional = float(pos.get("notional_usd") or 0.0)
    entry_b = float(pos.get("entry_basis_pct") or 0.0)
    cur_b = float(pos.get("cur_basis_pct") or 0.0)
    return round(notional * ((entry_b - cur_b) / 100.0), 4)


def _fetch_hl_rates() -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    payload = json.dumps({"type": "metaAndAssetCtxs"}).encode("utf-8")
    req = urllib.request.Request(
        HL_INFO_URL,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "FundingArbBot/1.0"},
    )
    with urllib.request.urlopen(req, timeout=12) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not isinstance(data, list) or len(data) < 2:
        raise ValueError("Unexpected Hyperliquid response")

    bin_rates = _fetch_binance_rates()
    hl_spot_coins = _fetch_hl_spot_coins()
    universe = (data[0] or {}).get("universe") or []
    ctxs = data[1] or []
    rows: List[Dict[str, Any]] = []
    all_by_coin: Dict[str, Dict[str, Any]] = {}
    for u, c in zip(universe, ctxs):
        coin = str((u or {}).get("name") or "").strip().upper()
        if not coin or not isinstance(c, dict):
            continue
        try:
            mark_px = float(c.get("markPx") or 0.0)
            funding_1h = float(c.get("funding") or 0.0)
            vol_24h = float(c.get("dayNtlVlm") or 0.0)
            oi_coins = float(c.get("openInterest") or 0.0)
            oi_usd = oi_coins * mark_px
        except Exception:
            continue
        if mark_px <= 0:
            continue

        hl_apy = round(funding_1h * 24.0 * 365.0 * 100.0, 2)
        bin_sym = _HL_TO_BINANCE_MAP.get(coin, f"{coin}USDT")
        bin_entry = bin_rates.get(bin_sym)
        bin_1h = bin_entry[0] if bin_entry else None
        bin_apy = bin_entry[1] if bin_entry else None
        bin_px = bin_entry[2] if bin_entry else None
        # Normalize 1000-prefixed Binance price to HL k-prefixed price (both are 1000x unit price)
        has_hl_spot = True if hl_spot_coins is None else (coin in hl_spot_coins)

        best = _eval_best_strategy(
            funding_1h,
            bin_1h,
            hl_px=mark_px,
            bin_px=bin_px,
            has_hl_spot=has_hl_spot,
        )
        rec = {
            "coin": coin,
            "mark_px": round(mark_px, 6 if mark_px < 1 else 4),
            "bin_px": round(bin_px, 6 if bin_px < 1 else 4) if bin_px else None,
            "funding_1h_pct": round(funding_1h * 100.0, 5),
            "funding_1h": funding_1h,
            "hl_apy_pct": hl_apy,
            "bin_apy_pct": bin_apy,
            "bin_funding_1h": bin_1h,
            "has_hl_spot": has_hl_spot,
            "strategy": best["strategy"],
            "strategy_label": best["strategy_label"],
            "fee_side_pct": best["fee_side_pct"],
            "basis_pct": best["basis_pct"],
            "raw_apy_pct": best["raw_apy_pct"],
            "apy_pct": best["net_apy_pct"],
            "net_1h": best["net_1h"],
            "vol_24h_m": round(vol_24h / 1e6, 1),
            "oi_m": round(oi_usd / 1e6, 1),
        }
        all_by_coin[coin] = rec
        if vol_24h >= MIN_VOL_24H_USD and oi_usd >= MIN_OI_USD and best["strategy"] != "NO_HEDGE":
            rows.append(rec)
    rows.sort(key=lambda r: (-r["apy_pct"], -r["vol_24h_m"]))
    return rows, all_by_coin


def _calc_equity(st: Dict[str, Any]) -> float:
    eq = float(st.get("cash_usd") or 0.0)
    for p in (st.get("positions") or {}).values():
        cap = float(p.get("capital_usd") or p.get("notional_usd") or 0.0)
        eq += cap + float(p.get("funding_earned_usd") or 0.0) + _position_basis_pnl(p)
    return round(eq, 4)


def _open_position(st: Dict[str, Any], row: Dict[str, Any], source: str = "AUTO") -> Optional[str]:
    coin = row["coin"]
    positions = st["positions"]
    if coin in positions:
        return None
    strat = str(row.get("strategy") or "SHORT_PERP")
    if strat == "NO_HEDGE":
        return None
    cash = float(st.get("cash_usd") or 0.0)
    capital = min(SLOT_USD, cash)
    if capital < 50.0:
        return None
    mult = _capital_multiplier(strat)
    notional = round(capital / mult, 2)
    fee_side = float(row.get("fee_side_pct") or FEE_SIDE_PCT)
    entry_fee = round(notional * fee_side, 4)
    st["cash_usd"] = round(cash - capital - entry_fee, 4)
    st["total_fees_usd"] = round(float(st.get("total_fees_usd") or 0.0) + entry_fee, 4)
    now = time.time()
    strat_lbl = str(row.get("strategy_label") or "Short HL + Long Spot")
    entry_basis = float(row.get("basis_pct") or 0.0) if _is_xexch(strat) else 0.0
    positions[coin] = {
        "coin": coin,
        "strategy": strat,
        "strategy_label": strat_lbl,
        "fee_side_pct": fee_side,
        "capital_usd": round(capital, 2),
        "notional_usd": notional,
        "entry_px": row["mark_px"],
        "cur_px": row["mark_px"],
        "entry_basis_pct": entry_basis,
        "cur_basis_pct": entry_basis,
        "entry_apy_pct": row["apy_pct"],
        "cur_apy_pct": row["apy_pct"],
        "cur_hl_apy_pct": row.get("hl_apy_pct", row["apy_pct"]),
        "cur_bin_apy_pct": row.get("bin_apy_pct"),
        "cur_funding_1h_pct": row["funding_1h_pct"],
        "entry_ts": now,
        "entry_time": _now_iso(),
        "entry_fee_usd": entry_fee,
        "funding_earned_usd": 0.0,
        "low_rate_ticks": 0,
        "neg_rate_ticks": 0,
        "extreme_neg_ticks": 0,
        "source": source,
    }
    return f"OPEN {coin} [{strat}] ${capital:.0f} cap (${notional:.0f} ntl) @ {row['apy_pct']:.1f}% Net APY (fee ${entry_fee:.2f})"


def _hl_side(strategy: str) -> str:
    s = str(strategy or "SHORT_PERP").upper()
    return "LONG_HL" if s in ("REVERSE_SPOT", "XEXCH_LONG_HL") else "SHORT_HL"


def _cooldown_key(coin: str, strategy: str) -> str:
    return f"{str(coin or '').upper()}:{_hl_side(strategy)}"


def _close_position(st: Dict[str, Any], coin: str, reason: str) -> Optional[Dict[str, Any]]:
    positions = st["positions"]
    pos = positions.pop(coin, None)
    if not pos:
        return None
    now = time.time()
    capital = float(pos.get("capital_usd") or pos.get("notional_usd") or 0.0)
    notional = float(pos.get("notional_usd") or 0.0)
    earned = float(pos.get("funding_earned_usd") or 0.0)
    basis_pnl = _position_basis_pnl(pos)
    entry_fee = float(pos.get("entry_fee_usd") or 0.0)
    fee_side = float(pos.get("fee_side_pct") or FEE_SIDE_PCT)
    exit_fee = round(notional * fee_side, 4)
    net_pnl = round(earned + basis_pnl - entry_fee - exit_fee, 4)
    st["cash_usd"] = round(float(st.get("cash_usd") or 0.0) + capital + earned + basis_pnl - exit_fee, 4)
    st["total_fees_usd"] = round(float(st.get("total_fees_usd") or 0.0) + exit_fee, 4)
    hold_h = max(0.01, (now - float(pos.get("entry_ts") or now)) / 3600.0)
    realized_apy = round((net_pnl / capital) * (8760.0 / hold_h) * 100.0, 1) if capital > 0 else 0.0
    rec = {
        "coin": coin,
        "strategy": pos.get("strategy") or "SHORT_PERP",
        "strategy_label": pos.get("strategy_label") or "Short HL + Long Spot",
        "capital_usd": round(capital, 2),
        "notional_usd": round(notional, 2),
        "entry_time": pos.get("entry_time") or "",
        "exit_time": _now_iso(),
        "exit_ts": now,
        "hold_hours": round(hold_h, 1),
        "funding_earned_usd": round(earned, 4),
        "basis_pnl_usd": round(basis_pnl, 4),
        "fees_usd": round(entry_fee + exit_fee, 4),
        "pnl_usd": round(net_pnl, 4),
        "realized_apy_pct": realized_apy,
        "reason": reason,
        "source": pos.get("source") or "AUTO",
    }
    st["closed_trades"].insert(0, rec)
    st["closed_trades"] = st["closed_trades"][:150]
    if reason != "MANUAL_CLOSE":
        cd_key = _cooldown_key(coin, pos.get("strategy") or "SHORT_PERP")
        if net_pnl > 0:
            cd_h = REENTRY_COOLDOWN_HOURS
        else:
            prev_coin_trades = [t for t in st["closed_trades"][1:] if t.get("coin") == coin]
            if prev_coin_trades and float(prev_coin_trades[0].get("pnl_usd") or 0.0) <= 0.0:
                cd_h = REPEAT_LOSS_COOLDOWN_HOURS
            else:
                cd_h = LOSS_COOLDOWN_HOURS
        st.setdefault("cooldowns", {})[cd_key] = now + (cd_h * 3600.0)
    return rec


def scan_once(include_xexch: bool = False) -> Dict[str, Any]:
    global _SCANNING, _LAST_SCAN_TS, _LAST_ERROR
    with _LOCK:
        if _SCANNING:
            return get_payload()
        _SCANNING = True
    try:
        rows, all_by_coin = _fetch_hl_rates()
        now = time.time()
        with _LOCK:
            st = _load_state()
            last_acc = float(st.get("last_accrual_ts") or now)
            elapsed_h = max(0.0, min(6.0, (now - last_acc) / 3600.0))

            # 1. Accrue idle cash yield
            idle_cash = max(0.0, float(st.get("cash_usd") or 0.0))
            if elapsed_h > 0 and idle_cash > 0:
                idle_inc = idle_cash * IDLE_USDY_APY * (elapsed_h / 8760.0)
                st["cash_usd"] = round(idle_cash + idle_inc, 6)
                st["total_idle_yield_usd"] = round(float(st.get("total_idle_yield_usd") or 0.0) + idle_inc, 6)

            # 2. Accrue hourly net funding on open delta-neutral positions & check exit rules
            to_close: List[Tuple[str, str]] = []
            for coin, pos in list(st["positions"].items()):
                r = all_by_coin.get(coin)
                if r:
                    pos["cur_px"] = r["mark_px"]
                    pos["cur_hl_apy_pct"] = r["hl_apy_pct"]
                    pos["cur_bin_apy_pct"] = r["bin_apy_pct"]
                    pos["cur_funding_1h_pct"] = r["funding_1h_pct"]
                    if _is_xexch(pos.get("strategy") or ""):
                        pos["cur_basis_pct"] = _calc_xexch_basis_pct(
                            pos.get("strategy") or "",
                            float(r.get("mark_px") or 0.0),
                            r.get("bin_px"),
                        )
                net_1h, cur_apy = _position_live_rate(pos, r)
                pos["cur_apy_pct"] = cur_apy

                if elapsed_h > 0:
                    inc = float(pos.get("notional_usd") or 0.0) * net_1h * elapsed_h
                    pos["funding_earned_usd"] = round(float(pos.get("funding_earned_usd") or 0.0) + inc, 6)
                    st["total_funding_usd"] = round(float(st.get("total_funding_usd") or 0.0) + inc, 6)

                hold_h = (now - float(pos.get("entry_ts") or now)) / 3600.0
                if cur_apy <= EXIT_EXTREME_NEG_APY_PCT:
                    pos["extreme_neg_ticks"] = int(pos.get("extreme_neg_ticks") or 0) + 1
                    pos["neg_rate_ticks"] = int(pos.get("neg_rate_ticks") or 0) + 1
                    pos["low_rate_ticks"] = int(pos.get("low_rate_ticks") or 0) + 1
                    if pos["extreme_neg_ticks"] >= EXIT_EXTREME_CONFIRM_TICKS:
                        to_close.append((coin, f"EXTREME_NEG_NET ({cur_apy:+.1f}% APY)"))
                elif cur_apy <= EXIT_NEG_APY_PCT:
                    pos["extreme_neg_ticks"] = 0
                    pos["neg_rate_ticks"] = int(pos.get("neg_rate_ticks") or 0) + 1
                    pos["low_rate_ticks"] = int(pos.get("low_rate_ticks") or 0) + 1
                    if pos["neg_rate_ticks"] >= EXIT_NEG_CONFIRM_TICKS:
                        to_close.append((coin, f"NEG_NET_FUNDING ({cur_apy:+.1f}% APY, {pos['neg_rate_ticks']}x)"))
                elif cur_apy < EXIT_LOW_APY_PCT:
                    pos["extreme_neg_ticks"] = 0
                    pos["neg_rate_ticks"] = 0
                    pos["low_rate_ticks"] = int(pos.get("low_rate_ticks") or 0) + 1
                    if pos["low_rate_ticks"] >= EXIT_LOW_CONFIRM_TICKS and hold_h >= MIN_HOLD_HOURS:
                        to_close.append((coin, f"LOW_NET_FUNDING ({cur_apy:+.1f}% APY)"))
                else:
                    pos["extreme_neg_ticks"] = 0
                    pos["neg_rate_ticks"] = 0
                    pos["low_rate_ticks"] = 0

            for coin, reason in to_close:
                _close_position(st, coin, reason)

            # Prune expired cooldowns & update consecutive high-Net-APY entry streaks
            cooldowns = {k: v for k, v in (st.get("cooldowns") or {}).items() if float(v or 0) > now}
            st["cooldowns"] = cooldowns
            prev_streaks = st.get("entry_streaks") or {}
            new_streaks: Dict[str, int] = {}
            for r in rows:
                strat_r = str(r.get("strategy") or "")
                req_apy = ENTRY_MIN_APY_XEXCH_PCT if _is_xexch(strat_r) else ENTRY_MIN_APY_PCT
                if _is_xexch(strat_r) and float(r.get("basis_pct") or 0.0) < MAX_ADVERSE_BASIS_PCT:
                    continue
                if r["apy_pct"] >= req_apy:
                    c = r["coin"]
                    new_streaks[c] = int(prev_streaks.get(c) or 0) + 1
            st["entry_streaks"] = new_streaks

            # 3. Auto-open top confirmed bidirectional opportunities
            if st.get("auto_enabled", True):
                for r in rows:
                    if r["apy_pct"] < ENTRY_MIN_APY_PCT:
                        break
                    strat_r = str(r.get("strategy") or "")
                    req_apy = ENTRY_MIN_APY_XEXCH_PCT if _is_xexch(strat_r) else ENTRY_MIN_APY_PCT
                    if r["apy_pct"] < req_apy:
                        continue
                    if _is_xexch(strat_r) and float(r.get("basis_pct") or 0.0) < MAX_ADVERSE_BASIS_PCT:
                        continue
                    coin = r["coin"]
                    if coin in st["positions"]:
                        continue
                    cd_key = _cooldown_key(coin, r.get("strategy") or "SHORT_PERP")
                    if cd_key in cooldowns:
                        continue
                    if coin in cooldowns and r["apy_pct"] < 80.0:
                        continue
                    if new_streaks.get(coin, 0) < ENTRY_CONFIRM_TICKS:
                        continue
                    if len(st["positions"]) >= MAX_SLOTS:
                        if r["apy_pct"] >= 80.0 and st["positions"]:
                            weak_coin, weak_pos = min(
                                st["positions"].items(),
                                key=lambda kv: float(kv[1].get("cur_apy_pct") or 0.0),
                            )
                            weak_apy = float(weak_pos.get("cur_apy_pct") or 0.0)
                            if weak_apy < 10.0:
                                _close_position(st, weak_coin, f"ROTATE_FOR_{coin} (+{r['apy_pct']:.0f}% vs {weak_apy:+.1f}%)")
                            else:
                                break
                        else:
                            break
                    _open_position(st, r, source="AUTO")

            st["market_rates"] = rows[:30]
            st["last_accrual_ts"] = now
            st["last_update_ts"] = now
            st["last_update_iso"] = _now_iso()

            eq = _calc_equity(st)
            start_u = float(st.get("start_usd") or START_USD)
            ret_pct = round(((eq - start_u) / start_u) * 100.0, 3) if start_u > 0 else 0.0
            hist = st.get("equity_history") or []
            if not hist or (now - float(hist[-1].get("ts") or 0)) >= 3500:
                hist.append({"ts": int(now), "eq": round(eq, 2), "ret_pct": round(ret_pct, 2)})
                st["equity_history"] = hist[-720:]
            _save_state(st)
            _LAST_SCAN_TS = now
            _LAST_ERROR = ""
    except Exception as exc:
        _LAST_ERROR = str(exc)[:200]
        logging.warning("funding_arb scan err: %s", exc)
    finally:
        with _LOCK:
            _SCANNING = False

    if include_xexch:
        try:
            _fetch_xexch_scanner((_load_state().get("market_rates") or []), force=True)
        except Exception:
            pass
    return get_payload()


# ===== FREE 6-EXCHANGE CROSS-EXCHANGE FUNDING SCANNER (Binance/Bybit/Gate/Bitget/MEXC/HL) =====
_XEXCH_CACHE: Tuple[float, List[Dict[str, Any]]] = (0.0, [])
_XEXCH_TTL_S = 240.0


def _http_get_json(url: str, timeout: float = 10.0) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": "FundingArbBot/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", errors="ignore"))


def _norm_coin(raw: str) -> str:
    s = str(raw or "").upper().strip()
    if s.endswith("_USDT"):
        s = s[:-5]
    elif s.endswith("USDT"):
        s = s[:-4]
    return s


def _fetch_xexch_scanner(hl_markets: Optional[List[Dict[str, Any]]] = None, force: bool = False) -> List[Dict[str, Any]]:
    global _XEXCH_CACHE
    now = time.time()
    if not force and _XEXCH_CACHE[1] and (now - _XEXCH_CACHE[0]) < _XEXCH_TTL_S:
        return _XEXCH_CACHE[1]

    book: Dict[str, Dict[str, Tuple[float, float]]] = {}

    def put(coin: str, ex: str, r8_pct: float, px: float) -> None:
        if not coin or px <= 0 or abs(r8_pct) > 25.0:
            return
        book.setdefault(coin, {})[ex] = (round(r8_pct, 4), px)

    # 1. Hyperliquid (hourly -> 8h %)
    if hl_markets:
        for m in hl_markets:
            try:
                c = str(m.get("coin") or "").upper()
                px = float(m.get("mark_px") or 0.0)
                hr = float(m.get("funding_1h_pct") or m.get("hl_hourly_pct") or 0.0)
                if c and px > 0:
                    put(c, "HL", hr * 8.0, px)
            except Exception:
                pass

    # 2. Binance Futures
    try:
        iv_map = _fetch_binance_intervals()
        for row in _http_get_json("https://fapi.binance.com/fapi/v1/premiumIndex", 8.0) or []:
            sym = str(row.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            r = float(row.get("lastFundingRate") or 0.0)
            px = float(row.get("markPrice") or 0.0)
            iv_h = float(iv_map.get(sym) or 8.0)
            put(_norm_coin(sym), "Binance", r * 100.0 * (8.0 / max(1.0, iv_h)), px)
    except Exception:
        pass

    # 3. Bybit Linear (24h turnover >= $1M)
    try:
        rows = (_http_get_json("https://api.bybit.com/v5/market/tickers?category=linear", 9.0) or {}).get("result", {}).get("list") or []
        for row in rows:
            sym = str(row.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            if float(row.get("turnover24h") or 0.0) < 1_000_000.0:
                continue
            fr = row.get("fundingRate")
            if fr in (None, ""):
                continue
            iv_h = float(row.get("fundingIntervalHour") or 8.0)
            put(_norm_coin(sym), "Bybit", float(fr) * 100.0 * (8.0 / max(1.0, iv_h)), float(row.get("markPrice") or 0.0))
    except Exception:
        pass

    # 4. Gate USDT Futures
    try:
        for row in _http_get_json("https://api.gateio.ws/api/v4/futures/usdt/contracts", 10.0) or []:
            if row.get("in_delisting"):
                continue
            name = str(row.get("name") or "")
            if not name.endswith("_USDT"):
                continue
            if float(row.get("trade_size") or 0.0) <= 0:
                continue
            iv_h = max(1.0, float(row.get("funding_interval") or 28800) / 3600.0)
            put(_norm_coin(name), "Gate", float(row.get("funding_rate") or 0.0) * 100.0 * (8.0 / iv_h), float(row.get("mark_price") or 0.0))
    except Exception:
        pass

    # 5. Bitget USDT-FUTURES (24h vol >= $1M)
    try:
        rows = (_http_get_json("https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES", 9.0) or {}).get("data") or []
        for row in rows:
            sym = str(row.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            if float(row.get("usdtVolume") or 0.0) < 1_000_000.0:
                continue
            fr = row.get("fundingRate")
            if fr in (None, ""):
                continue
            put(_norm_coin(sym), "Bitget", float(fr) * 100.0, float(row.get("markPrice") or row.get("lastPr") or 0.0))
    except Exception:
        pass

    # 6. MEXC Futures
    try:
        rows = (_http_get_json("https://contract.mexc.com/api/v1/contract/funding_rate", 9.0) or {}).get("data") or []
        for row in rows:
            sym = str(row.get("symbol") or "")
            if not sym.endswith("_USDT"):
                continue
            iv_h = max(1.0, float(row.get("collectCycle") or 8.0))
            put(_norm_coin(sym), "MEXC", float(row.get("fundingRate") or 0.0) * 100.0 * (8.0 / iv_h), float(row.get("fairPrice") or row.get("idxPrice") or 0.0))
    except Exception:
        pass

    opps: List[Dict[str, Any]] = []
    for coin, ex_map in book.items():
        if len(ex_map) < 2:
            continue
        med_px = sorted(v[1] for v in ex_map.values())[len(ex_map) // 2]
        clean_ex = {ex: v for ex, v in ex_map.items() if med_px > 0 and 0.8 <= (v[1] / med_px) <= 1.25}
        if len(clean_ex) < 2:
            continue
        long_ex, (long_r, long_px) = min(clean_ex.items(), key=lambda kv: kv[1][0])
        short_ex, (short_r, short_px) = max(clean_ex.items(), key=lambda kv: kv[1][0])
        spread_8h = round(short_r - long_r, 4)
        if spread_8h < 0.02:
            continue
        est_apy = round(spread_8h * 3.0 * 365.0, 1)
        basis_pct = round(((short_px - long_px) / long_px) * 100.0, 2) if long_px > 0 else 0.0
        opps.append({
            "coin": coin,
            "spread_8h_pct": spread_8h,
            "est_apy_pct": est_apy,
            "long_ex": long_ex,
            "long_rate_8h": long_r,
            "short_ex": short_ex,
            "short_rate_8h": short_r,
            "basis_pct": basis_pct,
            "exchanges_n": len(clean_ex),
            "rates": {ex: v[0] for ex, v in clean_ex.items()},
        })
    opps.sort(key=lambda x: x["spread_8h_pct"], reverse=True)
    top = opps[:25]
    _XEXCH_CACHE = (now, top)
    return top


def get_payload() -> Dict[str, Any]:
    with _LOCK:
        st = _load_state()
        eq = _calc_equity(st)
        start_u = float(st.get("start_usd") or START_USD)
        net_pnl = round(eq - start_u, 2)
        ret_pct = round((net_pnl / start_u) * 100.0, 2) if start_u > 0 else 0.0
        now = time.time()
        open_list = []
        weighted_apy_num = 0.0
        deployed = 0.0
        for p in (st.get("positions") or {}).values():
            hold_h = max(0.0, (now - float(p.get("entry_ts") or now)) / 3600.0)
            capital = float(p.get("capital_usd") or p.get("notional_usd") or 0.0)
            notional = float(p.get("notional_usd") or 0.0)
            earned = float(p.get("funding_earned_usd") or 0.0)
            basis_pnl = _position_basis_pnl(p)
            fee_side = float(p.get("fee_side_pct") or FEE_SIDE_PCT)
            fee_est = float(p.get("entry_fee_usd") or 0.0) + round(notional * fee_side, 4)
            deployed += capital
            weighted_apy_num += capital * float(p.get("cur_apy_pct") or 0.0)
            open_list.append({
                "strategy": p.get("strategy") or "SHORT_PERP",
                "strategy_label": p.get("strategy_label") or "Short HL + Long Spot",
                **p,
                "capital_usd": round(capital, 2),
                "basis_pnl_usd": round(basis_pnl, 4),
                "hold_hours": round(hold_h, 1),
                "funding_earned_usd": round(earned, 4),
                "net_after_fees_usd": round(earned + basis_pnl - fee_est, 4),
            })
        open_list.sort(key=lambda x: -float(x.get("cur_apy_pct") or 0.0))
        closed = st.get("closed_trades") or []
        realized_events = [
            [int(float(c.get("exit_ts") or 0)), round(float(c.get("pnl_usd") or 0.0), 2)]
            for c in closed
            if float(c.get("exit_ts") or 0) > 0
        ]
        realized_events.sort(key=lambda x: x[0])
        wins = sum(1 for c in closed if float(c.get("pnl_usd") or 0.0) > 0)
        losses = sum(1 for c in closed if float(c.get("pnl_usd") or 0.0) <= 0)
        port_apy = round((weighted_apy_num + max(0.0, float(st.get("cash_usd") or 0.0)) * (IDLE_USDY_APY * 100.0)) / max(1.0, eq), 2)
        return {
            "ok": True,
            "mode": st.get("mode", "DRY"),
            "bidirectional": True,
            "auto_enabled": bool(st.get("auto_enabled", True)),
            "started_at": st.get("started_at", ""),
            "last_update_iso": st.get("last_update_iso", ""),
            "start_usd": round(start_u, 2),
            "equity_usd": round(eq, 2),
            "cash_usd": round(float(st.get("cash_usd") or 0.0), 2),
            "deployed_usd": round(deployed, 2),
            "net_pnl_usd": net_pnl,
            "return_pct": ret_pct,
            "est_portfolio_apy_pct": port_apy,
            "total_funding_usd": round(float(st.get("total_funding_usd") or 0.0), 4),
            "total_idle_yield_usd": round(float(st.get("total_idle_yield_usd") or 0.0), 4),
            "total_fees_usd": round(float(st.get("total_fees_usd") or 0.0), 4),
            "open_count": len(open_list),
            "max_slots": MAX_SLOTS,
            "wins": wins,
            "losses": losses,
            "positions": open_list,
            "closed_trades": closed[:50],
            "realized_events": realized_events,
            "realized_pnl_usd": round(sum(p for _, p in realized_events), 2),
            "market_rates": (st.get("market_rates") or [])[:25],
            "xexch_scanner": _XEXCH_CACHE[1],
            "equity_history": (st.get("equity_history") or [])[-300:],
            "rules": {
                "slot_usd": SLOT_USD,
                "max_per_coin_usd": MAX_PER_COIN_USD,
                "max_slots": MAX_SLOTS,
                "entry_min_apy_pct": ENTRY_MIN_APY_PCT,
                "entry_confirm_ticks": ENTRY_CONFIRM_TICKS,
                "exit_low_apy_pct": EXIT_LOW_APY_PCT,
                "exit_neg_apy_pct": EXIT_NEG_APY_PCT,
                "exit_neg_confirm_ticks": EXIT_NEG_CONFIRM_TICKS,
                "min_hold_hours": MIN_HOLD_HOURS,
                "reentry_cooldown_hours": REENTRY_COOLDOWN_HOURS,
                "borrow_spot_apy_pct": BORROW_SPOT_APY_PCT,
                "min_vol_24h_m": round(MIN_VOL_24H_USD / 1e6, 1),
                "fee_rt_pct": round(FEE_SIDE_PCT * 200.0, 2),
                "fee_xexch_rt_pct": round(FEE_SIDE_XEXCH_PCT * 200.0, 2),
                "idle_usdy_apy_pct": round(IDLE_USDY_APY * 100.0, 1),
            },
            "last_error": _LAST_ERROR,
        }


def get_health() -> Dict[str, Any]:
    age = round(time.time() - _LAST_SCAN_TS, 1) if _LAST_SCAN_TS > 0 else -1.0
    return {
        "last_scan_ts": _LAST_SCAN_TS,
        "age_sec": age,
        "interval_sec": int(SCAN_INTERVAL_S),
        "scanning": _SCANNING,
        "last_error": _LAST_ERROR,
    }


def action_scan_now() -> Dict[str, Any]:
    return scan_once(include_xexch=True)


def action_open(coin: str) -> Dict[str, Any]:
    c = (coin or "").strip().upper()
    if not c:
        return {"ok": False, "error": "Coin is required"}
    with _LOCK:
        st = _load_state()
        positions = st.setdefault("positions", {})
        if c in positions:
            pos = positions[c]
            cur_cap = float(pos.get("capital_usd") or pos.get("notional_usd") or 0.0)
            cur_not = float(pos.get("notional_usd") or 0.0)
            if cur_cap >= MAX_PER_COIN_USD - 0.01:
                return {"ok": False, "error": f"Max allocation of ${MAX_PER_COIN_USD:.0f} reached for {c}"}
            cash = float(st.get("cash_usd") or 0.0)
            add_cap = round(min(SLOT_USD, MAX_PER_COIN_USD - cur_cap, cash), 2)
            if add_cap < 50.0:
                return {"ok": False, "error": f"Insufficient cash to add to {c} (cash ${cash:.2f})"}
            mult = _capital_multiplier(pos.get("strategy") or "SHORT_PERP")
            add_not = round(add_cap / mult, 2)
            fee_side = float(pos.get("fee_side_pct") or FEE_SIDE_PCT)
            add_fee = round(add_not * fee_side, 4)
            st["cash_usd"] = round(cash - add_cap - add_fee, 4)
            st["total_fees_usd"] = round(float(st.get("total_fees_usd") or 0.0) + add_fee, 4)
            pos["capital_usd"] = round(cur_cap + add_cap, 2)
            pos["notional_usd"] = round(cur_not + add_not, 2)
            pos["entry_fee_usd"] = round(float(pos.get("entry_fee_usd") or 0.0) + add_fee, 4)
            pos["source"] = "MANUAL"
            _save_state(st)
            return {
                "ok": True,
                "message": f"Added +${add_cap:.0f} cap (+${add_not:.0f} ntl) to {c} (total ${pos['capital_usd']:.0f}, fee ${add_fee:.2f})",
                "state": get_payload(),
            }
        row = next((r for r in (st.get("market_rates") or []) if r.get("coin") == c), None)
        if not row:
            return {"ok": False, "error": f"{c} is not on the liquid markets list"}
        msg = _open_position(st, row, source="MANUAL")
        if not msg:
            return {"ok": False, "error": f"Cannot open {c} (insufficient cash or slots)"}
        _save_state(st)
        return {"ok": True, "message": msg, "state": get_payload()}


def action_close(coin: str) -> Dict[str, Any]:
    c = (coin or "").strip().upper()
    with _LOCK:
        st = _load_state()
        rec = _close_position(st, c, "MANUAL_CLOSE")
        if not rec:
            return {"ok": False, "error": f"{c} is not open"}
        _save_state(st)
        return {"ok": True, "message": f"Closed {c} ({rec['pnl_usd']:+.2f}$)", "state": get_payload()}


def action_toggle_auto(enabled: bool) -> Dict[str, Any]:
    with _LOCK:
        st = _load_state()
        st["auto_enabled"] = bool(enabled)
        _save_state(st)
        return {"ok": True, "auto_enabled": st["auto_enabled"]}


def action_reset() -> Dict[str, Any]:
    global _STATE_CACHE
    with _LOCK:
        _STATE_CACHE = _default_state()
        _save_state(_STATE_CACHE)
    return scan_once(include_xexch=True)


def _bg_loop() -> None:
    while not _STOP_EVENT.is_set():
        scan_once(include_xexch=True)
        _STOP_EVENT.wait(SCAN_INTERVAL_S)


def start_background() -> None:
    global _THREAD
    with _LOCK:
        if _THREAD is not None and _THREAD.is_alive():
            return
        _STOP_EVENT.clear()
        _THREAD = threading.Thread(target=_bg_loop, name="funding_arb_bot", daemon=True)
        _THREAD.start()


# ===== STANDALONE CLI & BUILT-IN WEB DASHBOARD =====

def _print_report(payload: Dict[str, Any], top_n: int = 12) -> None:
    print("=" * 86)
    print(
        f"Funding Arb DRY Bot | Equity: ${payload['equity_usd']:.2f} "
        f"({payload['return_pct']:+.2f}%) | Cash: ${payload['cash_usd']:.2f} | "
        f"Est APY: {payload['est_portfolio_apy_pct']:.1f}%"
    )
    print(f"Last Update: {payload['last_update_iso']} | Open Slots: {payload['open_count']}/{payload['max_slots']}")
    print("=" * 86)

    rates = payload.get("market_rates") or []
    print(f"\nTop {min(top_n, len(rates))} Hyperliquid + Binance Delta-Neutral Opportunities (Capital-Adjusted Net APY):")
    print(f"{'COIN':<8} {'NET APY':>9} {'HL APY':>9} {'BIN APY':>9} {'BASIS':>7} {'VOL24H':>8} {'OI':>8}  STRATEGY")
    print("-" * 96)
    for r in rates[:top_n]:
        bin_s = f"{r['bin_apy_pct']:+.1f}%" if r.get("bin_apy_pct") is not None else "n/a"
        bas_s = f"{r['basis_pct']:+.2f}%" if _is_xexch(r.get("strategy") or "") else "  n/a"
        print(
            f"{r['coin']:<8} {r['apy_pct']:>+8.1f}% {r['hl_apy_pct']:>+8.1f}% {bin_s:>9} "
            f"{bas_s:>7} ${r['vol_24h_m']:>6.1f}M ${r['oi_m']:>6.1f}M  {r['strategy_label']}"
        )

    xexch = payload.get("xexch_scanner") or []
    if xexch:
        print(f"\nTop {min(top_n, len(xexch))} 6-Exchange Cross-Exchange Spreads (HL/Binance/Bybit/Gate/Bitget/MEXC):")
        print(f"{'COIN':<8} {'8H SPREAD':>10} {'EST APY':>9} {'LONG EX':<16} {'SHORT EX':<16} {'BASIS':>7}")
        print("-" * 86)
        for x in xexch[:top_n]:
            l_str = f"{x['long_ex']} ({x['long_rate_8h']:+.3f}%)"
            s_str = f"{x['short_ex']} ({x['short_rate_8h']:+.3f}%)"
            print(
                f"{x['coin']:<8} {x['spread_8h_pct']:>+9.4f}% {x['est_apy_pct']:>+8.1f}% "
                f"{l_str:<16} {s_str:<16} {x['basis_pct']:>+6.2f}%"
            )


class _DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        logging.debug("HTTP %s", format % args)

    def _send_json(self, data: Any, status: int = 200) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            if DASHBOARD_PATH.exists():
                html = DASHBOARD_PATH.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
            else:
                self._send_json({"error": "dashboard.html not found"}, status=404)
        elif parsed.path == "/api/state":
            self._send_json(get_payload())
        elif parsed.path == "/api/health":
            self._send_json(get_health())
        else:
            self._send_json({"error": "not found"}, status=404)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            body = {}

        if parsed.path == "/api/scan":
            self._send_json(action_scan_now())
        elif parsed.path == "/api/open":
            self._send_json(action_open(str(body.get("coin") or "")))
        elif parsed.path == "/api/close":
            self._send_json(action_close(str(body.get("coin") or "")))
        elif parsed.path == "/api/auto":
            self._send_json(action_toggle_auto(bool(body.get("enabled", True))))
        elif parsed.path == "/api/reset":
            self._send_json(action_reset())
        else:
            self._send_json({"error": "not found"}, status=404)


def run_web_server(host: str = "127.0.0.1", port: int = 8085) -> None:
    start_background()
    server = ThreadingHTTPServer((host, port), _DashboardHandler)
    print(f"Funding Arb Bot Web UI running at http://{host}:{port} (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        _STOP_EVENT.set()
        server.server_close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Delta-Neutral Funding-Rate Arbitrage DRY Bot & 6-Exchange Scanner"
    )
    parser.add_argument("--once", action="store_true", help="Run a single scan and print a formatted table")
    parser.add_argument("--json", action="store_true", help="Run a single scan and print JSON to stdout")
    parser.add_argument("--web", action="store_true", help="Start background scanner and local Web UI")
    parser.add_argument("--host", default="127.0.0.1", help="Web UI bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8085, help="Web UI port (default: 8085)")
    parser.add_argument("--top", type=int, default=12, help="Rows to show in --once table (default: 12)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    if args.json:
        payload = scan_once(include_xexch=True)
        print(json.dumps(payload, indent=2))
    elif args.once:
        payload = scan_once(include_xexch=True)
        _print_report(payload, top_n=args.top)
    else:
        run_web_server(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
