"""Shared option-chain snapshot metadata, strike-rank labels, and spot inference utilities.

Pure, zero-broker-dependency helpers shared by both live dashboard strike
analysis (``lib.multistream.analytics.strike_analysis``) and the standalone
post-session evaluator (``lib.findthewinners``).
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from lib.multistream.occ_utils import _opt_safe_float, _parse_occ_contract
from lib.multistream.time_utils import UTC, _opt_parse_utc

__all__ = [
    "_CHAIN_TZ_ABBR_MAP",
    "_OPTIONCHAIN_BUY_RE",
    "_OPTIONCHAIN_HOLD_RE",
    "_OPTIONCHAIN_SELL_RE",
    "_STRIKE_RANK_LABELS",
    "_infer_spot_from_chain_snapshot",
    "_parse_chain_tz_stamp",
    "_parse_optionchain_file_meta",
]

_CHAIN_TZ_ABBR_MAP = {
    "PST": "America/Los_Angeles",
    "PDT": "America/Los_Angeles",
    "EST": "America/New_York",
    "EDT": "America/New_York",
    "CST": "America/Chicago",
    "CDT": "America/Chicago",
    "MST": "America/Denver",
    "MDT": "America/Denver",
    "UTC": "UTC",
    "GMT": "UTC",
}

_OPTIONCHAIN_BUY_RE = re.compile(
    r"^optionchain-(.+?)-([A-Za-z0-9._-]+)-BUY-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)
_OPTIONCHAIN_SELL_RE = re.compile(
    r"^optionchain-(.+?)-([A-Za-z0-9._-]+)-SELL-(?:(.+?)-)?rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)
_OPTIONCHAIN_HOLD_RE = re.compile(
    r"^optionchain-(.+)-([A-Za-z0-9._]+)-HOLD_1M-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)

_STRIKE_RANK_LABELS = {
    -2: "-2 ITM",
    -1: "-1 ITM",
    0: "0 ATM",
    1: "+1 OTM",
    2: "+2 OTM",
    3: "+3 OTM",
    4: "+4 OTM",
}


def _safe_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _safe_minute_utc(dt: datetime) -> datetime:
    return _safe_utc(dt).replace(second=0, microsecond=0)


def _parse_chain_tz_stamp(
    stamp_str: str, tz_abbr: str, display_tz: ZoneInfo
) -> datetime | None:
    try:
        naive = datetime.strptime(stamp_str, "%Y%m%dT%H%M%S")
    except ValueError:
        return None
    tz_name = _CHAIN_TZ_ABBR_MAP.get(str(tz_abbr or "").strip().upper())
    try:
        tz = ZoneInfo(tz_name) if tz_name else display_tz
    except Exception:
        tz = display_tz
    return naive.replace(tzinfo=tz).astimezone(UTC)


def _parse_optionchain_file_meta(
    path: Path,
    payload: dict,
    display_tz: ZoneInfo,
    *,
    allow_payload_signal_fallback: bool = False,
) -> dict:
    """Extract (signal, symbol, rsi, dt_utc, source, expiry, trigger) from filename + JSON."""
    name = path.name
    side = None
    sym = None
    rsi = None
    dt_utc = None
    source = None
    trigger = None

    m_buy = _OPTIONCHAIN_BUY_RE.match(name)
    if m_buy:
        source, sym, rsi_raw, stamp_s, tz_s, _ = m_buy.groups()
        side = "BUY"
        rsi = _opt_safe_float(rsi_raw, None)
        dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s, display_tz)
    else:
        m_sell = _OPTIONCHAIN_SELL_RE.match(name)
        if m_sell:
            source, sym, trigger, rsi_raw, stamp_s, tz_s, _ = m_sell.groups()
            side = "SELL"
            rsi = _opt_safe_float(rsi_raw, None)
            dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s, display_tz)
        else:
            m_hold = _OPTIONCHAIN_HOLD_RE.match(name)
            if m_hold:
                source, sym, rsi_raw, stamp_s, tz_s, _ = m_hold.groups()
                side = "HOLD"
                trigger = "hold_1m"
                rsi = _opt_safe_float(rsi_raw, None)
                dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s, display_tz)

    if isinstance(payload, dict):
        if allow_payload_signal_fallback and side is None:
            raw_sig = str(
                payload.get("signal")
                or payload.get("side")
                or payload.get("action")
                or ""
            ).strip().upper()
            if raw_sig in {"BUY", "SELL"}:
                side = raw_sig
        if payload.get("underlying"):
            sym = str(payload.get("underlying")).strip().upper()
        ts_resolved = None
        for ts_k in ("sell_utc_timestamp", "utc_timestamp"):
            parsed_ts = _opt_parse_utc(payload.get(ts_k))
            if parsed_ts is not None:
                ts_resolved = parsed_ts
                break
        if ts_resolved is None:
            raw_ts = payload.get("timestamp")
            if isinstance(raw_ts, str) and raw_ts.strip():
                try:
                    parsed_raw = datetime.fromisoformat(
                        raw_ts.strip().replace("Z", "+00:00")
                    )
                    if parsed_raw.tzinfo is not None:
                        ts_resolved = _safe_utc(parsed_raw)
                    elif dt_utc is None:
                        ts_resolved = parsed_raw.replace(tzinfo=display_tz).astimezone(
                            UTC
                        )
                except ValueError:
                    pass
        if ts_resolved is not None:
            dt_utc = ts_resolved
        if trigger is None and payload.get("exit_trigger"):
            trigger = str(payload.get("exit_trigger"))

    if dt_utc is None:
        try:
            dt_utc = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        except OSError:
            dt_utc = datetime.now(UTC)

    expiry = None
    if isinstance(payload, dict):
        exp_raw = str(payload.get("expiration_date") or "").strip()
        if exp_raw:
            expiry = exp_raw[:10]
        if not expiry:
            for item in payload.get("chain_snapshot") or []:
                if isinstance(item, dict) and item.get("contract"):
                    is_o, _, _, _, exp_p = _parse_occ_contract(item["contract"])
                    if is_o and exp_p:
                        expiry = exp_p
                        break

    return {
        "signal": side,
        "symbol": str(sym or "").strip().upper(),
        "rsi": rsi,
        "dt_utc": _safe_utc(dt_utc),
        "source": source
        or (payload.get("provider") if isinstance(payload, dict) else None),
        "expiry": expiry,
        "trigger": trigger,
    }


def _infer_spot_from_chain_snapshot(
    payload: dict, dt_utc: datetime, symbol: str, kin_index: dict
) -> tuple[float | None, str]:
    """Recover spot price at chain capture time: explicit -> minute summary close -> strike/distance consensus."""
    if isinstance(payload, dict):
        sp = _opt_safe_float(payload.get("spot_ask_price"), None)
        if sp is not None and sp > 0:
            return round(sp, 4), "snapshot"

    base_min = _safe_minute_utc(dt_utc)
    for offset in (0, -1, 1, -2):
        m_iso = (base_min + timedelta(minutes=offset)).isoformat()
        kin = kin_index.get((m_iso, symbol))
        if kin and kin.get("close") is not None and kin["close"] > 0:
            return round(float(kin["close"]), 4), "minute_summary"

    chain = payload.get("chain_snapshot") if isinstance(payload, dict) else None
    pairs = []
    for c in chain or []:
        if not isinstance(c, dict):
            continue
        k = _opt_safe_float(c.get("strike"), None)
        d = _opt_safe_float(c.get("distance_from_spot"), None)
        if k is not None and d is not None and k > 0 and d >= 0:
            pairs.append((k, d))
    if not pairs:
        return None, "missing"

    candidates = []
    for k, d in pairs[:30]:
        if k + d > 0:
            candidates.append(round(k + d, 4))
        if k - d > 0:
            candidates.append(round(k - d, 4))
    if not candidates:
        return None, "missing"

    best_s = None
    best_err = None
    for cand in set(candidates):
        err = sum(abs(abs(k - cand) - d) for k, d in pairs)
        if best_err is None or err < best_err:
            best_err = err
            best_s = cand
    if best_s is not None and best_s > 0:
        return round(best_s, 4), "inferred_from_chain"
    return None, "missing"
