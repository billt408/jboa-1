"""Shared constants, time/OCC/chain re-exports, math stats, and formatting helpers for findthewinners."""

from __future__ import annotations

import math
import re
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from lib.multistream.chain_utils import (
    _CHAIN_TZ_ABBR_MAP,
    _OPTIONCHAIN_BUY_RE,
    _OPTIONCHAIN_SELL_RE,
    _STRIKE_RANK_LABELS,
    _infer_spot_from_chain_snapshot,
    _parse_chain_tz_stamp,
    _parse_optionchain_file_meta as _shared_parse_optionchain_file_meta,
)
from lib.multistream.occ_utils import (
    OPTION_CONTRACT_SYMBOL_RE,
    _opt_safe_float,
    _parse_occ_contract,
    _to_dxlink_option_symbol,
)
from lib.multistream.time_utils import (
    CLOSE_TIME,
    MARKET_TZ,
    MINUTE,
    OPEN_TIME,
    UTC,
    _TIMEZONE_ALIASES,
    _opt_parse_utc,
    _resolve_display_timezone,
    session_bounds,
)

__all__ = [
    "CLOSE_TIME",
    "HOLD_DURATION_BUCKETS",
    "MARKET_TZ",
    "MINUTE",
    "OPEN_TIME",
    "OPTION_CONTRACT_SYMBOL_RE",
    "UTC",
    "_CHAIN_TZ_ABBR_MAP",
    "_OPTIONCHAIN_BUY_RE",
    "_OPTIONCHAIN_SELL_RE",
    "_OPTION_KV_KEY_RE",
    "_OPTION_LOG_HEADER_RE",
    "_STRIKE_RANK_LABELS",
    "_TIMEZONE_ALIASES",
    "_avg_or_none",
    "_fmt_dollars",
    "_fmt_opt",
    "_fmt_pct",
    "_infer_spot_from_chain_snapshot",
    "_median_or_none",
    "_opt_parse_utc",
    "_opt_safe_float",
    "_parse_chain_tz_stamp",
    "_parse_occ_contract",
    "_parse_optionchain_file_meta",
    "_quantile_or_none",
    "_resolve_display_timezone",
    "_to_dxlink_option_symbol",
    "_to_dxlink_option_symbol_standalone",
    "as_utc",
    "minute_utc",
    "session_bounds",
    "session_bounds_for_dt",
]

_OPTION_LOG_HEADER_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}(?:,\d+)?)\s+"
    r"(INFO|WARNING|ERROR|DEBUG|CRITICAL)\s+(\S+)(?:\s+(.*))?$"
)
_OPTION_KV_KEY_RE = re.compile(r"(?:^|\s)([A-Za-z_][A-Za-z0-9_%]*)=")

HOLD_DURATION_BUCKETS = (
    ("5m", 5, "5 min"),
    ("10m", 10, "10 min"),
    ("15m", 15, "15 min"),
    ("20m", 20, "20 min"),
    ("30m", 30, "30 min"),
    ("45m", 45, "45 min"),
    ("60m", 60, "60 min"),
    ("90m", 90, "90 min"),
    ("120m", 120, "120 min"),
    ("180m", 180, "180 min"),
)

# Backward-compatible alias for the shared DXLink OCC converter
_to_dxlink_option_symbol_standalone = _to_dxlink_option_symbol


def as_utc(value: datetime) -> datetime:
    """Convert aware datetime to UTC or attach UTC to naive datetime."""
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def minute_utc(value: datetime) -> datetime:
    return as_utc(value).replace(second=0, microsecond=0)


def session_bounds_for_dt(dt_utc: datetime) -> tuple[datetime, datetime]:
    """Return (session_open_utc, session_close_utc) for the local NYSE date of dt_utc."""
    local_day = as_utc(dt_utc).astimezone(MARKET_TZ).date()
    try:
        bounds = session_bounds(local_day)
    except Exception:
        bounds = None
    if bounds is not None:
        return bounds
    open_dt = datetime.combine(local_day, OPEN_TIME, tzinfo=MARKET_TZ).astimezone(UTC)
    close_dt = datetime.combine(local_day, CLOSE_TIME, tzinfo=MARKET_TZ).astimezone(UTC)
    return (open_dt, close_dt)


def _parse_optionchain_file_meta(
    path: Path, payload: dict, display_tz: ZoneInfo
) -> dict:
    """Parse option-chain metadata with JSON payload signal fallback enabled."""
    return _shared_parse_optionchain_file_meta(
        path,
        payload,
        display_tz,
        allow_payload_signal_fallback=True,
    )


def _avg_or_none(vals: list[float], dec: int = 2):
    return round(sum(vals) / len(vals), dec) if vals else None


def _median_or_none(vals: list[float], dec: int = 2):
    if not vals:
        return None
    s = sorted(float(v) for v in vals)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return round(s[mid], dec)
    return round((s[mid - 1] + s[mid]) / 2.0, dec)


def _quantile_or_none(vals: list[float], q: float, dec: int = 1):
    if not vals:
        return None
    s = sorted(float(v) for v in vals)
    if len(s) == 1:
        return round(s[0], dec)
    pos = max(0.0, min(1.0, q)) * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return round(s[lo], dec)
    frac = pos - lo
    return round(s[lo] * (1.0 - frac) + s[hi] * frac, dec)


def _fmt_opt(val, decimals=2, prefix="", suffix="") -> str:
    if val is None:
        return "--"
    return f"{prefix}{float(val):.{decimals}f}{suffix}"


def _fmt_pct(val, decimals=2) -> str:
    if val is None:
        return "--"
    n = float(val)
    return f"{n:+.{decimals}f}%"


def _fmt_dollars(val, decimals=2) -> str:
    if val is None:
        return "--"
    n = float(val)
    sign = "+" if n >= 0 else "-"
    return f"{sign}${abs(n):.{decimals}f}"
