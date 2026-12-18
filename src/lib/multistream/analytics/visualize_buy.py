"""Modular minute-by-minute Buy-Side Gate Visualizer & Proximity Analyzer.

Self-contained analytics helper for the ``Visualize Buy`` modal. Reads existing
``parms.ini`` settings via ``lib.multistream.config`` without introducing or
modifying any configuration parameters, and evaluates every minute bar against
live ``[option_buyer]``, ``[general]``, and ``[kinematics]`` entry gates so
operators can see which parameters are enabled, passing, close, or blocking.
"""

from __future__ import annotations

from collections import OrderedDict
from functools import lru_cache
import json
import math
import re
import threading
from datetime import datetime
from typing import Any, Optional

from lib.multistream import config as _cfg
from lib.multistream.analytics.kinematics_snapshot import (
    _gather_symbol_trade_events,
    build_symbol_kinematics_history,
)
from lib.multistream.analytics import option_logs as _option_logs_mod
from lib.multistream.analytics.option_logs import read_option_analysis_logs
from lib.multistream.indicators import (
    classify_kinematic_regime,
    compute_kinematic_forecast,
)
from lib.multistream.occ_utils import _opt_safe_float
from lib.multistream.time_utils import (
    MARKET_TZ,
    UTC,
    _is_within_entry_window_et,
    _opt_parse_utc,
    as_utc,
    display_tz_abbr,
    minute_utc,
)

__all__ = ["build_visualize_buy_payload", "build_visualize_sqqq_payload"]


def _display_tz():
    return getattr(_cfg, "DISPLAY_TZ", None) or MARKET_TZ


@lru_cache(maxsize=128)
def _parse_hhmm_minutes(raw: Optional[str]) -> Optional[int]:
    txt = str(raw or "").strip()
    if not txt or ":" not in txt:
        return None
    parts = txt.split(":", 1)
    try:
        hh = int(parts[0].strip())
        mm = int(parts[1].strip())
    except (TypeError, ValueError):
        return None
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return None
    return hh * 60 + mm


def _convert_et_hhmm_to_display(
    hhmm_str: Optional[str],
    ref_date_str: Optional[str] = None,
) -> tuple[str, str]:
    """Convert an HH:MM US/Eastern clock string on ``ref_date_str`` to active DISPLAY_TZ."""
    mins = _parse_hhmm_minutes(hhmm_str)
    disp_tz = _display_tz()
    fallback_abbr = str(getattr(_cfg, "DISPLAY_TIMEZONE_SETTING", "") or "PST").strip().upper() or "PST"
    if mins is None:
        try:
            ref_d = (
                datetime.strptime(str(ref_date_str or "").strip()[:10], "%Y-%m-%d")
                if ref_date_str
                else datetime.now(disp_tz)
            )
            sample = datetime(ref_d.year, ref_d.month, ref_d.day, 12, 0, tzinfo=MARKET_TZ).astimezone(disp_tz)
            return "", (sample.tzname() or fallback_abbr)
        except Exception:
            return "", fallback_abbr
    hh, mm = divmod(mins, 60)
    try:
        ref_d = (
            datetime.strptime(str(ref_date_str or "").strip()[:10], "%Y-%m-%d")
            if ref_date_str
            else datetime.now(disp_tz)
        )
        et_dt = datetime(ref_d.year, ref_d.month, ref_d.day, hh, mm, tzinfo=MARKET_TZ)
        disp_dt = et_dt.astimezone(disp_tz)
        return disp_dt.strftime("%H:%M"), (disp_dt.tzname() or fallback_abbr)
    except Exception:
        return "", fallback_abbr


def _format_entry_window_labels(
    win_start: Optional[str],
    win_end: Optional[str],
    ref_date_str: Optional[str] = None,
) -> dict[str, Any]:
    """Build synchronized display-timezone (e.g. PST) and US/Eastern entry window strings."""
    s_et = str(win_start or "").strip()
    e_et = str(win_end or "").strip()
    disp_s, abbr_s = _convert_et_hhmm_to_display(s_et, ref_date_str)
    disp_e, abbr_e = _convert_et_hhmm_to_display(e_et, ref_date_str)
    disp_tz_lbl = abbr_s or abbr_e or str(display_tz_abbr() or "PST")
    if not s_et and not e_et:
        return {
            "display_tz_label": disp_tz_lbl,
            "display_start": "",
            "display_end": "",
            "display_range": "",
            "et_range": "",
            "combined_range": "",
            "is_different_tz": False,
        }
    et_range = f"{s_et or '*'}–{e_et or '*'} ET"
    disp_tz = _display_tz()
    same_tz = False
    try:
        ref_d = (
            datetime.strptime(str(ref_date_str or "").strip()[:10], "%Y-%m-%d")
            if ref_date_str
            else datetime.now(disp_tz)
        )
        probe_et = datetime(ref_d.year, ref_d.month, ref_d.day, 12, 0, tzinfo=MARKET_TZ)
        probe_disp = probe_et.astimezone(disp_tz)
        same_tz = (probe_disp.utcoffset() == probe_et.utcoffset())
    except Exception:
        same_tz = False
    disp_range = "" if same_tz else f"{disp_s or '*'}–{disp_e or '*'} {disp_tz_lbl}"
    combined_range = f"{disp_range} ({et_range})" if disp_range else et_range
    return {
        "display_tz_label": disp_tz_lbl,
        "display_start": disp_s,
        "display_end": disp_e,
        "display_range": disp_range,
        "et_range": et_range,
        "combined_range": combined_range,
        "is_different_tz": not same_tz,
    }


@lru_cache(maxsize=16384)
def _ts_meta_cached(
    ts_str: str, tz_key: str
) -> Optional[tuple[float, str, str, str, int, str, str]]:
    """Parse ISO timestamp once per (ts_str, tz_key) -> (min_epoch, min_iso, disp_date, et_hhmm, et_mod, disp_hhmm, disp_abbr)."""
    dt = _opt_parse_utc(ts_str)
    if dt is None:
        return None
    utc_dt = as_utc(dt)
    min_dt = minute_utc(utc_dt)
    disp_dt = utc_dt.astimezone(_display_tz())
    et_dt = utc_dt.astimezone(MARKET_TZ)
    disp_abbr = disp_dt.tzname() or str(getattr(_cfg, "DISPLAY_TIMEZONE_SETTING", "") or "PST")
    return (
        min_dt.timestamp(),
        min_dt.isoformat(),
        disp_dt.strftime("%Y-%m-%d"),
        et_dt.strftime("%H:%M"),
        et_dt.hour * 60 + et_dt.minute,
        disp_dt.strftime("%H:%M"),
        disp_abbr,
    )


def _ts_meta(raw_ts: Any) -> Optional[tuple[float, str, str, str, int, str, str]]:
    if not raw_ts:
        return None
    tz_key = str(_display_tz())
    if isinstance(raw_ts, str):
        s = raw_ts.strip()
        if not s:
            return None
        return _ts_meta_cached(s, tz_key)
    if isinstance(raw_ts, datetime):
        utc_dt = as_utc(raw_ts) if raw_ts.tzinfo is not None else raw_ts.replace(tzinfo=UTC)
        min_dt = minute_utc(utc_dt)
        disp_dt = utc_dt.astimezone(_display_tz())
        et_dt = utc_dt.astimezone(MARKET_TZ)
        disp_abbr = disp_dt.tzname() or str(getattr(_cfg, "DISPLAY_TIMEZONE_SETTING", "") or "PST")
        return (
            min_dt.timestamp(),
            min_dt.isoformat(),
            disp_dt.strftime("%Y-%m-%d"),
            et_dt.strftime("%H:%M"),
            et_dt.hour * 60 + et_dt.minute,
            disp_dt.strftime("%H:%M"),
            disp_abbr,
        )
    s = str(raw_ts).strip()
    return _ts_meta_cached(s, tz_key) if s else None


def _minute_iso_key(raw_ts: Any) -> Optional[str]:
    meta = _ts_meta(raw_ts)
    return meta[1] if meta is not None else None


def _date_key_in_display_tz(raw_ts: Any) -> Optional[str]:
    meta = _ts_meta(raw_ts)
    return meta[2] if meta is not None else None


def _normalize_target_date(raw_date: Optional[str]) -> Optional[str]:
    txt = str(raw_date or "").strip()
    if not txt:
        return None
    try:
        dt = datetime.strptime(txt[:10], "%Y-%m-%d")
        return dt.strftime("%Y-%m-%d")
    except ValueError:
        return None


def _date_bounds_utc_epoch(date_str: str) -> tuple[Optional[float], Optional[float]]:
    try:
        day = datetime.strptime(date_str, "%Y-%m-%d")
    except ValueError:
        return None, None
    tz = _display_tz()
    start_dt = day.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=tz)
    stop_dt = day.replace(hour=23, minute=59, second=59, microsecond=999999, tzinfo=tz)
    return start_dt.astimezone(UTC).timestamp(), stop_dt.astimezone(UTC).timestamp()


def _format_date_label(date_str: str, is_today: bool) -> str:
    try:
        d = datetime.strptime(date_str, "%Y-%m-%d")
        nice = d.strftime("%a %b %d, %Y")
    except ValueError:
        nice = date_str
    return f"Today · {nice}" if is_today else nice


def _synthesize_bars_from_logs(logs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Build chronological minute points from OPTION_BUY_ANALYSIS logs when bar history is absent."""
    by_min: dict[str, dict[str, Any]] = {}
    for rec in reversed(logs or []):
        mk = _minute_iso_key(rec.get("minute") or rec.get("timestamp"))
        if not mk:
            continue
        prev = by_min.get(mk)
        cad = str(rec.get("cadence") or "").strip().lower()
        if prev is not None and cad in {"15s", "15s_log_only"} and str(prev.get("_cad") or "") not in {"15s", "15s_log_only"}:
            continue
        vel = _opt_safe_float(rec.get("v"), None)
        acc = _opt_safe_float(rec.get("a"), None)
        pd_val = _opt_safe_float(rec.get("projected_delta"), None)
        by_min[mk] = {
            "timestamp": rec.get("minute") or rec.get("timestamp") or mk,
            "tick_time_utc": None,
            "close": _opt_safe_float(rec.get("close"), None),
            "smoothed_close": None,
            "price_velocity": vel,
            "price_acceleration": acc,
            "smoothed_velocity": vel,
            "smoothed_acceleration": acc,
            "rsi": _opt_safe_float(rec.get("rsi"), None),
            "rsi_30d": _opt_safe_float(rec.get("rsi_30d"), None),
            "crossover_signal": "none",
            "projected_delta": pd_val,
            "is_live_tick": False,
            "_cad": cad,
        }
    out = []
    for mk in sorted(by_min.keys()):
        row = dict(by_min[mk])
        row.pop("_cad", None)
        out.append(row)
    return out


def _is_sqqq_buyer_symbol(symbol: Optional[str]) -> bool:
    sym_u = str(symbol or "").strip().upper()
    if not sym_u or not bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False)):
        return False
    sqqq_sym = str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ").strip().upper()
    return bool(sqqq_sym and sym_u == sqqq_sym)


def _build_buy_config_payload(
    is_sqqq_buyer: bool = False,
    target_date: Optional[str] = None,
) -> dict[str, Any]:
    """Snapshot active buy-related parms.ini values with zero schema additions."""
    sqqq_enabled = bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False))
    sqqq_track_sym = str(getattr(_cfg, "SQQQ_BUY_TRACKING_SYMBOL", "QQQ") or "QQQ").strip().upper() or "QQQ"
    sqqq_pur_sym = str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ").strip().upper() or "SQQQ"
    eff_nq_sym = sqqq_track_sym if is_sqqq_buyer else (str(_cfg.NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ")
    eff_nq_dir_on = True if is_sqqq_buyer else bool(_cfg.NASDAQ_MUST_BE_POSITIVE)
    eff_nq_open_on = False if is_sqqq_buyer else bool(getattr(_cfg, "NASDAQ_MUST_BE_ABOVE_OPEN", False))
    win_start_et = str(_cfg.OPTION_BUY_ENTRY_WINDOW_START_ET or "").strip()
    win_end_et = str(_cfg.OPTION_BUY_ENTRY_WINDOW_END_ET or "").strip()
    win_labels = _format_entry_window_labels(win_start_et, win_end_et, target_date)
    return {
        "parms_snapshot_id": str(getattr(_cfg, "_ACTIVE_PARMS_SNAPSHOT_ID", "") or ""),
        "is_sqqq_buyer": bool(is_sqqq_buyer),
        "sqqq_buyer_enabled": sqqq_enabled,
        "sqqq_tracking_symbol": sqqq_track_sym,
        "sqqq_purchase_symbol": sqqq_pur_sym,
        "nasdaq_gate_mode": "sqqq_inverse" if is_sqqq_buyer else "standard",
        # [option_buyer] / [sqqq_buyer]
        "enabled": bool(sqqq_enabled if is_sqqq_buyer else _cfg.OPTION_BUY_ENABLED),
        "dry_run": bool(_cfg.OPTION_BUY_DRY_RUN),
        "paper": bool(_cfg.ALPACA_PAPER),
        "entry_mode": str(_cfg.OPTION_BUY_ENTRY_MODE or "kinematics_forecast"),
        "rsi_low": round(float(_cfg.OPTION_CHAIN_RSI_LOW), 2),
        "rsi_high": round(float(_cfg.OPTION_CHAIN_RSI_HIGH), 2),
        "oversold_lookback_minutes": int(_cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES or 0),
        "bounce_rsi_max": round(
            max(float(_cfg.OPTION_CHAIN_RSI_LOW), float(_cfg.OPTION_BUY_BOUNCE_RSI_MAX)),
            2,
        ),
        "require_positive_velocity": bool(_cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY),
        "require_projection_alignment": bool(_cfg.OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT),
        "require_right_match": bool(_cfg.OPTION_BUY_REQUIRE_RIGHT_MATCH),
        "allowed_forecasts": sorted(list(_cfg.OPTION_BUY_ALLOWED_FORECASTS or ())),
        "entry_window_start_et": win_start_et,
        "entry_window_end_et": win_end_et,
        "display_tz_label": win_labels["display_tz_label"],
        "entry_window_display_start": win_labels["display_start"],
        "entry_window_display_end": win_labels["display_end"],
        "entry_window_display_tz": win_labels["display_tz_label"],
        "entry_window_display_range": win_labels["display_range"],
        "entry_window_et_range": win_labels["et_range"],
        "entry_window_combined": win_labels["combined_range"],
        "cooldown_minutes": int(_cfg.OPTION_BUY_COOLDOWN_MINUTES or 0),
        "max_open_contracts": int(_cfg.OPTION_BUY_MAX_OPEN_CONTRACTS or 1),
        "allow_duplicate_underlying": bool(_cfg.OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING),
        "max_buys_per_minute": int(_cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE or 0),
        "qty": int(_cfg.OPTION_BUY_QTY or 1),
        "order_type": str(_cfg.OPTION_BUY_ORDER_TYPE or "limit").strip().lower(),
        "limit_aggression": round(float(_cfg.OPTION_BUY_LIMIT_AGGRESSION), 2),
        "limit_order_cancel_seconds": int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0),
        "buy_eval_cadence": str(_cfg.OPTION_BUY_EVAL_CADENCE or "15s_log_only"),
        "buy_eval_15s_confirm_ticks": int(_cfg.OPTION_BUY_EVAL_15S_CONFIRM_TICKS or 2),
        "max_spread_pct": round(float(_cfg.OPTION_BUY_MAX_SPREAD_PCT or 0.0), 2),
        "max_contract_age_seconds": int(_cfg.OPTION_BUY_MAX_AGE_SECONDS or 180),
        "fetch_if_missing": bool(_cfg.OPTION_BUY_FETCH_IF_MISSING),
        "max_single_trade_dollars": round(float(_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS or 0.0), 2),
        "invest_buffer_withhold_pct": round(float(_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT or 0.0), 2),
        "contract_selection_mode": str(_cfg.OPTION_BUY_CONTRACT_SELECTION_MODE or "plus2_otm"),
        "contract_target_delta": round(float(_cfg.OPTION_BUY_CONTRACT_TARGET_DELTA), 2),
        "contract_delta_min": round(float(_cfg.OPTION_BUY_CONTRACT_DELTA_MIN), 2),
        "contract_delta_max": round(float(_cfg.OPTION_BUY_CONTRACT_DELTA_MAX), 2),
        "contract_min_open_interest": int(_cfg.OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST or 0),
        "contract_min_volume": int(_cfg.OPTION_BUY_CONTRACT_MIN_VOLUME or 0),
        "contract_budget_stepdown": bool(_cfg.OPTION_BUY_CONTRACT_BUDGET_STEPDOWN),
        # [general] buy gates (with SQQQ Buyer inverse/bypass overrides when applicable)
        "nasdaq_must_be_positive": eff_nq_dir_on,
        "nasdaq_must_be_above_open": eff_nq_open_on,
        "general_nasdaq_must_be_positive": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
        "general_nasdaq_must_be_above_open": bool(getattr(_cfg, "NASDAQ_MUST_BE_ABOVE_OPEN", False)),
        "nasdaq_symbol": eff_nq_sym,
        "rsi_30d_enabled": bool(_cfg.RSI_30D_ENABLED),
        "rsi_30d_min": round(float(_cfg.RSI_30D_MIN), 2),
        "options_only": bool(_cfg.OPTIONS_ONLY),
        # [kinematics]
        "smooth_method": str(_cfg.KINEMATICS_SMOOTH_METHOD or "hma"),
        "smooth_period": int(_cfg.KINEMATICS_SMOOTH_PERIOD or 14),
        "rsi_session": str(_cfg.RSI_SESSION_MODE or "regular"),
        "rsi_oversold": round(float(_cfg.KINEMATICS_RSI_OVERSOLD), 1),
        "rsi_overbought": round(float(_cfg.KINEMATICS_RSI_OVERBOUGHT), 1),
    }


def _find_recent_oversold(bars: list[dict], idx: int, lookback_min: int, rsi_low: float) -> Optional[tuple[int, float]]:
    if idx <= 0 or lookback_min <= 0:
        return None
    cur_meta = _ts_meta(bars[idx].get("timestamp"))
    if cur_meta is None:
        return None
    cur_ep = cur_meta[0]
    for j in range(idx - 1, -1, -1):
        prev_meta = _ts_meta(bars[j].get("timestamp"))
        if prev_meta is None:
            continue
        diff_min = (cur_ep - prev_meta[0]) / 60.0
        if diff_min <= 0:
            continue
        if diff_min > lookback_min:
            break
        r_val = _opt_safe_float(bars[j].get("rsi"), None)
        if r_val is not None and r_val <= rsi_low:
            return int(round(diff_min)), float(r_val)
    return None


_KV_TOKEN_RE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)=([^\s]+)")
_REASON_PREV_CLOSE_RE = re.compile(r"prev_close:(\d+(?:\.\d+)?)")
_REASON_OPEN_PRICE_RE = re.compile(r"open:(\d+(?:\.\d+)?)")

_NQ_FILE_CACHE_LOCK = threading.Lock()
_MINUTE_SUMMARY_NQ_CACHE: "OrderedDict[tuple, dict]" = OrderedDict()
_NASDAQ_LOG_CACHE: "OrderedDict[tuple, dict]" = OrderedDict()
_NQ_CACHE_MAX_ENTRIES = 128


def _extract_sym_close_from_summary(sym_val: Any, prio_order: tuple[str, ...]) -> Optional[float]:
    if not isinstance(sym_val, dict):
        return None
    direct = _opt_safe_float(sym_val.get("close"), None)
    if direct is not None and direct > 0:
        return direct
    for prov in prio_order:
        sub = sym_val.get(prov)
        if isinstance(sub, dict):
            cl = _opt_safe_float(sub.get("close"), None)
            if cl is not None and cl > 0:
                return cl
    for sub in sym_val.values():
        if isinstance(sub, dict):
            cl = _opt_safe_float(sub.get("close"), None)
            if cl is not None and cl > 0:
                return cl
    return None


def _extract_sym_open_from_summary(sym_val: Any, prio_order: tuple[str, ...]) -> Optional[float]:
    if not isinstance(sym_val, dict):
        return None
    for fld in ("open", "close"):
        direct = _opt_safe_float(sym_val.get(fld), None)
        if direct is not None and direct > 0:
            return direct
    for prov in prio_order:
        sub = sym_val.get(prov)
        if isinstance(sub, dict):
            for fld in ("open", "close"):
                val = _opt_safe_float(sub.get(fld), None)
                if val is not None and val > 0:
                    return val
    for sub in sym_val.values():
        if isinstance(sub, dict):
            for fld in ("open", "close"):
                val = _opt_safe_float(sub.get(fld), None)
                if val is not None and val > 0:
                    return val
    return None


def _parse_minute_summary_line_into_state(
    line_str: str,
    state: dict[str, Any],
    nq_sym: str,
    prio_order: tuple[str, ...],
) -> None:
    line = line_str.strip()
    if not line:
        return
    try:
        rec = json.loads(line)
    except Exception:
        return
    meta = _ts_meta(
        rec.get("minute_start_utc") or rec.get("minute_utc") or rec.get("minute")
    )
    if meta is None:
        return
    mk = meta[1]
    dk = meta[2]
    et_mod = meta[4]
    nq_block = rec.get("nasdaq_market") if isinstance(rec.get("nasdaq_market"), dict) else None
    if isinstance(nq_block, dict):
        blk_sym = str(nq_block.get("symbol") or nq_sym).strip().upper()
        if blk_sym == nq_sym:
            pc = _opt_safe_float(
                nq_block.get("prev_close")
                if nq_block.get("prev_close") is not None
                else nq_block.get("reference_price"),
                None,
            )
            op = _opt_safe_float(nq_block.get("open_price"), None)
            cl = _opt_safe_float(nq_block.get("current_price"), None)
            diff = _opt_safe_float(nq_block.get("diff"), None)
            dpct = _opt_safe_float(nq_block.get("diff_pct"), None)
            is_pos = (
                nq_block.get("is_positive")
                if isinstance(nq_block.get("is_positive"), bool)
                else None
            )
            odiff = _opt_safe_float(nq_block.get("open_diff"), None)
            odpct = _opt_safe_float(nq_block.get("open_diff_pct"), None)
            above_open = (
                nq_block.get("is_above_open")
                if isinstance(nq_block.get("is_above_open"), bool)
                else None
            )
            if pc is not None and pc > 0:
                state["prev_close_any"] = pc
                state["prev_close_by_date"][dk] = pc
            if op is not None and op > 0:
                state["open_any"] = op
                state["open_by_date"][dk] = op
            if diff is None and cl is not None and pc is not None and pc > 0:
                diff = cl - pc
                dpct = (diff / pc) * 100.0
            if is_pos is None and diff is not None:
                is_pos = diff > 0.0
            if odiff is None and cl is not None and op is not None and op > 0:
                odiff = cl - op
                odpct = (odiff / op) * 100.0
            if above_open is None and odiff is not None:
                above_open = odiff > 0.0
            if diff is not None or is_pos is not None or cl is not None or odiff is not None:
                state["entries_by_date"].setdefault(dk, {})[mk] = {
                    "close": round(cl, 4) if cl is not None else None,
                    "prev_close": round(pc, 4) if pc is not None else None,
                    "diff": round(diff, 4) if diff is not None else None,
                    "diff_pct": round(dpct, 3) if dpct is not None else None,
                    "is_positive": is_pos,
                    "open_price": round(op, 4) if op is not None else None,
                    "open_diff": round(odiff, 4) if odiff is not None else None,
                    "open_diff_pct": round(odpct, 3) if odpct is not None else None,
                    "is_above_open": above_open,
                }
    syms_block = rec.get("symbols")
    if isinstance(syms_block, dict) and nq_sym in syms_block:
        cl_s = _extract_sym_close_from_summary(syms_block.get(nq_sym), prio_order)
        if cl_s is not None:
            state["closes_by_date"].setdefault(dk, {})[mk] = cl_s
        if et_mod >= 9 * 60 + 30 and dk not in state["open_by_date"]:
            op_s = _extract_sym_open_from_summary(syms_block.get(nq_sym), prio_order)
            if op_s is not None and et_mod <= 9 * 60 + 35:
                state["open_by_date"][dk] = op_s
                if state["open_any"] is None:
                    state["open_any"] = op_s


def _load_minute_summary_nq_state(
    path: Any,
    nq_sym: str,
    tz_key: str,
    prio_order: tuple[str, ...],
) -> Optional[dict[str, Any]]:
    """Incrementally tail and cache NASDAQ entries from a minute-summary-*.jsonl file."""
    try:
        st = path.stat()
    except OSError:
        return None
    st_ino = int(getattr(st, "st_ino", 0) or 0)
    st_mtime_ns = int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1e9)))
    st_size = int(st.st_size)
    cache_key = (str(path), nq_sym, tz_key, prio_order)

    with _NQ_FILE_CACHE_LOCK:
        cached = _MINUTE_SUMMARY_NQ_CACHE.get(cache_key)
        if cached is not None and cached["mtime_ns"] == st_mtime_ns and cached["size"] == st_size:
            _MINUTE_SUMMARY_NQ_CACHE.move_to_end(cache_key)
            return cached
        can_tail = (
            cached is not None
            and cached["ino"] == st_ino
            and st_ino != 0
            and st_size >= cached["offset"]
            and cached["offset"] > 0
        )
        base_state = cached if can_tail else None
        start_offset = base_state["offset"] if base_state is not None else 0

    try:
        with open(path, "rb") as fh:
            if start_offset > 0:
                fh.seek(start_offset)
            chunk = fh.read()
    except OSError:
        return None

    if base_state is None:
        state: dict[str, Any] = {
            "ino": st_ino,
            "mtime_ns": st_mtime_ns,
            "size": st_size,
            "offset": 0,
            "prev_close_any": None,
            "prev_close_by_date": {},
            "open_any": None,
            "open_by_date": {},
            "entries_by_date": {},
            "closes_by_date": {},
        }
    else:
        state = {
            "ino": st_ino,
            "mtime_ns": st_mtime_ns,
            "size": st_size,
            "offset": start_offset,
            "prev_close_any": base_state["prev_close_any"],
            "prev_close_by_date": dict(base_state["prev_close_by_date"]),
            "open_any": base_state.get("open_any"),
            "open_by_date": dict(base_state.get("open_by_date") or {}),
            "entries_by_date": {k: dict(v) for k, v in base_state["entries_by_date"].items()},
            "closes_by_date": {k: dict(v) for k, v in base_state["closes_by_date"].items()},
        }

    if chunk:
        last_nl = chunk.rfind(b"\n")
        if last_nl >= 0:
            complete_bytes = chunk[: last_nl + 1]
            state["offset"] = start_offset + len(complete_bytes)
            for raw_b in complete_bytes.splitlines():
                _parse_minute_summary_line_into_state(
                    raw_b.decode("utf-8", errors="replace"),
                    state,
                    nq_sym,
                    prio_order,
                )
            trailing = chunk[last_nl + 1 :]
        else:
            trailing = chunk
        if trailing.strip():
            _parse_minute_summary_line_into_state(
                trailing.decode("utf-8", errors="replace"),
                state,
                nq_sym,
                prio_order,
            )

    with _NQ_FILE_CACHE_LOCK:
        _MINUTE_SUMMARY_NQ_CACHE[cache_key] = state
        _MINUTE_SUMMARY_NQ_CACHE.move_to_end(cache_key)
        while len(_MINUTE_SUMMARY_NQ_CACHE) > _NQ_CACHE_MAX_ENTRIES:
            _MINUTE_SUMMARY_NQ_CACHE.popitem(last=False)

    return state


def _parse_nasdaq_log_line_into_state(
    raw: str,
    state: dict[str, Any],
    nq_sym: str,
) -> None:
    if "NASDAQ_MINUTE" not in raw and "NASDAQ_PREV_CLOSE" not in raw and "NASDAQ_OPEN_PRICE" not in raw:
        return
    kv = dict(_KV_TOKEN_RE.findall(raw))
    if str(kv.get("symbol") or "").strip().upper() != nq_sym:
        return
    if "NASDAQ_PREV_CLOSE" in raw:
        pc = _opt_safe_float(kv.get("prev_close"), None)
        if pc is not None and pc > 0:
            state["prev_close_any"] = pc
            d_str = str(kv.get("date") or "").strip()
            if d_str:
                state["prev_close_by_date"][d_str] = pc
        return
    if "NASDAQ_OPEN_PRICE" in raw:
        op = _opt_safe_float(kv.get("open_price"), None)
        if op is not None and op > 0:
            state["open_any"] = op
            d_str = str(kv.get("date") or "").strip()
            if d_str:
                state["open_by_date"][d_str] = op
        return
    if "NASDAQ_MINUTE" in raw:
        meta = _ts_meta(kv.get("minute"))
        if meta is None:
            return
        mk = meta[1]
        mk_day = meta[2]
        kv_date = str(kv.get("date") or "").strip()
        pc = _opt_safe_float(kv.get("prev_close"), None)
        cl = _opt_safe_float(kv.get("current"), None)
        diff = _opt_safe_float(kv.get("diff"), None)
        dpct_raw = str(kv.get("diff_pct") or "").rstrip("%")
        dpct = _opt_safe_float(dpct_raw, None)
        pos_s = str(kv.get("positive") or "").strip().lower()
        is_pos = True if pos_s == "true" else (False if pos_s == "false" else None)

        op = _opt_safe_float(kv.get("open_price"), None)
        odiff = _opt_safe_float(kv.get("open_diff"), None)
        odpct_raw = str(kv.get("open_diff_pct") or "").rstrip("%")
        odpct = _opt_safe_float(odpct_raw, None)
        above_s = str(kv.get("above_open") or "").strip().lower()
        above_open = True if above_s == "true" else (False if above_s == "false" else None)

        if pc is not None and pc > 0:
            state["prev_close_any"] = pc
            state["prev_close_by_date"][mk_day] = pc
            if kv_date:
                state["prev_close_by_date"][kv_date] = pc
        if op is not None and op > 0:
            state["open_any"] = op
            state["open_by_date"][mk_day] = op
            if kv_date:
                state["open_by_date"][kv_date] = op
        if diff is None and cl is not None and pc is not None and pc > 0:
            diff = cl - pc
            if dpct is None:
                dpct = (diff / pc) * 100.0
        if is_pos is None and diff is not None:
            is_pos = diff > 0.0
        if odiff is None and cl is not None and op is not None and op > 0:
            odiff = cl - op
            if odpct is None:
                odpct = (odiff / op) * 100.0
        if above_open is None and odiff is not None:
            above_open = odiff > 0.0
        if diff is not None or is_pos is not None or cl is not None or odiff is not None:
            date_keys = {mk_day}
            if kv_date:
                date_keys.add(kv_date)
            for target_dk in date_keys:
                bucket = state["entries_by_date"].setdefault(target_dk, {})
                prev_entry = bucket.get(mk) or {}
                bucket[mk] = {
                    "close": round(cl, 4) if cl is not None else prev_entry.get("close"),
                    "prev_close": round(pc, 4) if pc is not None else prev_entry.get("prev_close"),
                    "diff": round(diff, 4) if diff is not None else prev_entry.get("diff"),
                    "diff_pct": round(dpct, 3) if dpct is not None else prev_entry.get("diff_pct"),
                    "is_positive": is_pos if is_pos is not None else prev_entry.get("is_positive"),
                    "open_price": round(op, 4) if op is not None else prev_entry.get("open_price"),
                    "open_diff": round(odiff, 4) if odiff is not None else prev_entry.get("open_diff"),
                    "open_diff_pct": round(odpct, 3) if odpct is not None else prev_entry.get("open_diff_pct"),
                    "is_above_open": above_open if above_open is not None else prev_entry.get("is_above_open"),
                }


def _load_nasdaq_log_state(
    path: Any,
    nq_sym: str,
    tz_key: str,
) -> Optional[dict[str, Any]]:
    """Incrementally tail and cache NASDAQ entries from a logs/nasdaq/*.log file."""
    try:
        st = path.stat()
    except OSError:
        return None
    st_ino = int(getattr(st, "st_ino", 0) or 0)
    st_mtime_ns = int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1e9)))
    st_size = int(st.st_size)
    cache_key = (str(path), nq_sym, tz_key)

    with _NQ_FILE_CACHE_LOCK:
        cached = _NASDAQ_LOG_CACHE.get(cache_key)
        if cached is not None and cached["mtime_ns"] == st_mtime_ns and cached["size"] == st_size:
            _NASDAQ_LOG_CACHE.move_to_end(cache_key)
            return cached
        can_tail = (
            cached is not None
            and cached["ino"] == st_ino
            and st_ino != 0
            and st_size >= cached["offset"]
            and cached["offset"] > 0
        )
        base_state = cached if can_tail else None
        start_offset = base_state["offset"] if base_state is not None else 0

    try:
        with open(path, "rb") as fh:
            if start_offset > 0:
                fh.seek(start_offset)
            chunk = fh.read()
    except OSError:
        return None

    if base_state is None:
        state: dict[str, Any] = {
            "ino": st_ino,
            "mtime_ns": st_mtime_ns,
            "size": st_size,
            "offset": 0,
            "prev_close_any": None,
            "prev_close_by_date": {},
            "open_any": None,
            "open_by_date": {},
            "entries_by_date": {},
        }
    else:
        state = {
            "ino": st_ino,
            "mtime_ns": st_mtime_ns,
            "size": st_size,
            "offset": start_offset,
            "prev_close_any": base_state["prev_close_any"],
            "prev_close_by_date": dict(base_state["prev_close_by_date"]),
            "open_any": base_state.get("open_any"),
            "open_by_date": dict(base_state.get("open_by_date") or {}),
            "entries_by_date": {k: dict(v) for k, v in base_state["entries_by_date"].items()},
        }

    if chunk:
        last_nl = chunk.rfind(b"\n")
        if last_nl >= 0:
            complete_bytes = chunk[: last_nl + 1]
            state["offset"] = start_offset + len(complete_bytes)
            for raw_b in complete_bytes.splitlines():
                _parse_nasdaq_log_line_into_state(
                    raw_b.decode("utf-8", errors="replace"),
                    state,
                    nq_sym,
                )
            trailing = chunk[last_nl + 1 :]
        else:
            trailing = chunk
        if trailing.strip():
            _parse_nasdaq_log_line_into_state(
                trailing.decode("utf-8", errors="replace"),
                state,
                nq_sym,
            )

    with _NQ_FILE_CACHE_LOCK:
        _NASDAQ_LOG_CACHE[cache_key] = state
        _NASDAQ_LOG_CACHE.move_to_end(cache_key)
        while len(_NASDAQ_LOG_CACHE) > _NQ_CACHE_MAX_ENTRIES:
            _NASDAQ_LOG_CACHE.popitem(last=False)

    return state


def _build_nasdaq_minute_map(
    coordinator: Any,
    nq_symbol: str,
    *,
    target_date: Optional[str] = None,
    date_logs: Optional[list[dict[str, Any]]] = None,
    tracker_override: Any = None,
) -> tuple[Optional[float], Optional[float], dict[str, dict[str, Any]]]:
    """Return (prev_close, open_price, {minute_iso: {...}}) for NASDAQ proxy.

    Combines incrementally cached ``logs/minute-summary-*.jsonl`` snapshots,
    ``logs/nasdaq/*.log`` tracker output (``NASDAQ_MINUTE`` / ``NASDAQ_PREV_CLOSE`` /
    ``NASDAQ_OPEN_PRICE``), and live in-memory ``nasdaq_tracker`` / ``kinematics_history`` state.
    """
    nq_sym = str(nq_symbol or "QQQ").strip().upper() or "QQQ"
    prev_close: Optional[float] = None
    open_price: Optional[float] = None
    minute_map: dict[str, dict[str, Any]] = {}
    nq_close_by_min: dict[str, float] = {}

    day_start_ep: Optional[float] = None
    if target_date:
        day_start_ep, _ = _date_bounds_utc_epoch(target_date)

    log_root = getattr(_cfg, "LOG_ROOT", None)
    tz_key = str(_display_tz())
    prio_order = tuple(str(x).upper() for x in (getattr(_cfg, "PROVIDER_PRIORITY", None) or ()))

    # 1. Persisted minute-summary-*.jsonl files (stat/tail cached)
    if log_root is not None and log_root.exists() and log_root.is_dir():
        for p in sorted(log_root.glob("minute-summary-*.jsonl")):
            try:
                if not p.is_file():
                    continue
                if day_start_ep is not None and p.stat().st_mtime < (day_start_ep - 60.0):
                    continue
            except OSError:
                continue
            f_state = _load_minute_summary_nq_state(p, nq_sym, tz_key, prio_order)
            if not f_state:
                continue
            if target_date:
                pc = f_state["prev_close_by_date"].get(target_date) or f_state["prev_close_any"]
                if pc is not None and pc > 0:
                    prev_close = pc
                op = (f_state.get("open_by_date") or {}).get(target_date) or f_state.get("open_any")
                if op is not None and op > 0:
                    open_price = op
                d_entries = f_state["entries_by_date"].get(target_date)
                if d_entries:
                    minute_map.update(d_entries)
                d_closes = f_state["closes_by_date"].get(target_date)
                if d_closes:
                    nq_close_by_min.update(d_closes)
            else:
                if f_state["prev_close_any"] is not None:
                    prev_close = f_state["prev_close_any"]
                if f_state.get("open_any") is not None:
                    open_price = f_state.get("open_any")
                for d_entries in f_state["entries_by_date"].values():
                    minute_map.update(d_entries)
                for d_closes in f_state["closes_by_date"].values():
                    nq_close_by_min.update(d_closes)

        # 2. Persisted logs/nasdaq/*.log files written by NasdaqMarketTracker (stat/tail cached)
        nq_dir = log_root / "nasdaq"
        if nq_dir.exists() and nq_dir.is_dir():
            for p in sorted(nq_dir.glob("*.log")):
                try:
                    if not p.is_file():
                        continue
                    fname_u = p.name.upper()
                    if f"{nq_sym}-" not in fname_u and f"-{nq_sym}" not in fname_u and "NASDAQ" not in fname_u:
                        continue
                    if day_start_ep is not None and p.stat().st_mtime < (day_start_ep - 60.0):
                        continue
                except OSError:
                    continue
                l_state = _load_nasdaq_log_state(p, nq_sym, tz_key)
                if not l_state:
                    continue
                if target_date:
                    pc = l_state["prev_close_by_date"].get(target_date)
                    if pc is not None and pc > 0:
                        prev_close = pc
                    op = (l_state.get("open_by_date") or {}).get(target_date)
                    if op is not None and op > 0:
                        open_price = op
                    d_entries = l_state["entries_by_date"].get(target_date)
                    if d_entries:
                        for mk, entry in d_entries.items():
                            prev_entry = minute_map.get(mk) or {}
                            minute_map[mk] = {
                                "close": entry["close"] if entry.get("close") is not None else prev_entry.get("close"),
                                "prev_close": entry["prev_close"] if entry.get("prev_close") is not None else prev_entry.get("prev_close"),
                                "diff": entry["diff"] if entry.get("diff") is not None else prev_entry.get("diff"),
                                "diff_pct": entry["diff_pct"] if entry.get("diff_pct") is not None else prev_entry.get("diff_pct"),
                                "is_positive": entry["is_positive"] if entry.get("is_positive") is not None else prev_entry.get("is_positive"),
                                "open_price": entry.get("open_price") if entry.get("open_price") is not None else prev_entry.get("open_price"),
                                "open_diff": entry.get("open_diff") if entry.get("open_diff") is not None else prev_entry.get("open_diff"),
                                "open_diff_pct": entry.get("open_diff_pct") if entry.get("open_diff_pct") is not None else prev_entry.get("open_diff_pct"),
                                "is_above_open": entry.get("is_above_open") if entry.get("is_above_open") is not None else prev_entry.get("is_above_open"),
                            }
                else:
                    if l_state["prev_close_any"] is not None:
                        prev_close = l_state["prev_close_any"]
                    if l_state.get("open_any") is not None:
                        open_price = l_state.get("open_any")
                    for d_entries in l_state["entries_by_date"].values():
                        for mk, entry in d_entries.items():
                            prev_entry = minute_map.get(mk) or {}
                            minute_map[mk] = {
                                "close": entry["close"] if entry.get("close") is not None else prev_entry.get("close"),
                                "prev_close": entry["prev_close"] if entry.get("prev_close") is not None else prev_entry.get("prev_close"),
                                "diff": entry["diff"] if entry.get("diff") is not None else prev_entry.get("diff"),
                                "diff_pct": entry["diff_pct"] if entry.get("diff_pct") is not None else prev_entry.get("diff_pct"),
                                "is_positive": entry["is_positive"] if entry.get("is_positive") is not None else prev_entry.get("is_positive"),
                                "open_price": entry.get("open_price") if entry.get("open_price") is not None else prev_entry.get("open_price"),
                                "open_diff": entry.get("open_diff") if entry.get("open_diff") is not None else prev_entry.get("open_diff"),
                                "open_diff_pct": entry.get("open_diff_pct") if entry.get("open_diff_pct") is not None else prev_entry.get("open_diff_pct"),
                                "is_above_open": entry.get("is_above_open") if entry.get("is_above_open") is not None else prev_entry.get("is_above_open"),
                            }

    # 3. Live in-memory nasdaq_tracker / sqqq_tracker (scoped to target_date when specified)
    nq_tracker = tracker_override
    if nq_tracker is None and coordinator is not None:
        sq_t = getattr(coordinator, "sqqq_tracker", None)
        if sq_t is not None and str(getattr(sq_t, "symbol", "") or "").strip().upper() == nq_sym:
            nq_tracker = sq_t
        else:
            nq_tracker = getattr(coordinator, "nasdaq_tracker", None)
    if nq_tracker is not None and hasattr(nq_tracker, "get_status"):
        try:
            live_snap = nq_tracker.get_status()
            if isinstance(live_snap, dict):
                snap_tdate = str(live_snap.get("trading_date") or "").strip()
                same_day = (target_date is None) or (snap_tdate == target_date)
                if same_day:
                    if prev_close is None:
                        pc_live = _opt_safe_float(
                            live_snap.get("prev_close")
                            if live_snap.get("prev_close") is not None
                            else live_snap.get("open_price"),
                            None,
                        )
                        if pc_live is not None and pc_live > 0:
                            prev_close = pc_live
                    if open_price is None:
                        op_live = _opt_safe_float(live_snap.get("open_price"), None)
                        if op_live is not None and op_live > 0:
                            open_price = op_live
                    mk_live = _minute_iso_key(live_snap.get("current_minute_utc"))
                    cl_live = _opt_safe_float(live_snap.get("current_price"), None)
                    diff_live = _opt_safe_float(live_snap.get("diff"), None)
                    dpct_live = _opt_safe_float(live_snap.get("diff_pct"), None)
                    pos_live = live_snap.get("is_positive") if isinstance(live_snap.get("is_positive"), bool) else None
                    odiff_live = _opt_safe_float(live_snap.get("open_diff"), None)
                    odpct_live = _opt_safe_float(live_snap.get("open_diff_pct"), None)
                    above_open_live = live_snap.get("is_above_open") if isinstance(live_snap.get("is_above_open"), bool) else None
                    if mk_live and (diff_live is not None or pos_live is not None or odiff_live is not None) and mk_live not in minute_map:
                        minute_map[mk_live] = {
                            "close": round(cl_live, 4) if cl_live is not None else None,
                            "prev_close": round(prev_close, 4) if prev_close is not None else None,
                            "diff": round(diff_live, 4) if diff_live is not None else None,
                            "diff_pct": round(dpct_live, 3) if dpct_live is not None else None,
                            "is_positive": pos_live if pos_live is not None else (diff_live > 0.0 if diff_live is not None else None),
                            "open_price": round(open_price, 4) if open_price is not None else None,
                            "open_diff": round(odiff_live, 4) if odiff_live is not None else None,
                            "open_diff_pct": round(odpct_live, 3) if odpct_live is not None else None,
                            "is_above_open": above_open_live if above_open_live is not None else (odiff_live > 0.0 if odiff_live is not None else None),
                        }
        except Exception:
            pass

    # Fallback: extract prev_close / open_price from matched OPTION_BUY_ANALYSIS logs if still missing
    if prev_close is None and date_logs:
        for rec in date_logs:
            m = _REASON_PREV_CLOSE_RE.search(str(rec.get("reason") or ""))
            if m:
                pc_r = _opt_safe_float(m.group(1), None)
                if pc_r is not None and pc_r > 0:
                    prev_close = pc_r
                    break
    if open_price is None and date_logs:
        for rec in date_logs:
            m = _REASON_OPEN_PRICE_RE.search(str(rec.get("reason") or ""))
            if m:
                op_r = _opt_safe_float(m.group(1), None)
                if op_r is not None and op_r > 0:
                    open_price = op_r
                    break

    # 4. Fill remaining minutes from in-memory kinematics_history + summary QQQ closes
    if coordinator is not None and hasattr(coordinator, "kinematics_history"):
        best_hist = []
        for (_prov, sym), hist in list((coordinator.kinematics_history or {}).items()):
            if str(sym or "").strip().upper() == nq_sym and hist:
                filtered_hist = (
                    [h for h in hist if _date_key_in_display_tz(h.get("timestamp")) == target_date]
                    if target_date
                    else list(hist)
                )
                if len(filtered_hist) > len(best_hist):
                    best_hist = filtered_hist
        for h in best_hist:
            ts_h = h.get("timestamp")
            mk = _minute_iso_key(ts_h)
            cl = _opt_safe_float(h.get("close"), None)
            if open_price is None:
                m_h = _ts_meta(ts_h)
                if m_h is not None and 9 * 60 + 30 <= m_h[4] <= 9 * 60 + 32:
                    op_h = _opt_safe_float(h.get("open"), None) or cl
                    if op_h is not None and op_h > 0:
                        open_price = op_h
            if mk and cl is not None and mk not in nq_close_by_min:
                nq_close_by_min[mk] = cl

    # Derive day open_price from earliest 09:30-09:35 ET bar if still unavailable
    if open_price is None:
        all_cand_mins = sorted(set(minute_map.keys()) | set(nq_close_by_min.keys()))
        for mk in all_cand_mins:
            m_mk = _ts_meta(mk)
            if m_mk is not None and 9 * 60 + 30 <= m_mk[4] <= 9 * 60 + 35:
                c_cand = (minute_map.get(mk) or {}).get("close") or nq_close_by_min.get(mk)
                c_f = _opt_safe_float(c_cand, None)
                if c_f is not None and c_f > 0:
                    open_price = c_f
                    break

    for mk, cl in nq_close_by_min.items():
        existing = minute_map.get(mk)
        if existing and existing.get("diff") is not None and existing.get("open_diff") is not None:
            continue
        diff = (cl - prev_close) if (prev_close is not None and prev_close > 0) else None
        dpct = ((diff / prev_close) * 100.0) if (diff is not None and prev_close) else None
        odiff = (cl - open_price) if (open_price is not None and open_price > 0) else None
        odpct = ((odiff / open_price) * 100.0) if (odiff is not None and open_price) else None
        if diff is not None or odiff is not None:
            base = dict(existing or {})
            base.setdefault("close", round(cl, 4))
            if prev_close is not None:
                base.setdefault("prev_close", round(prev_close, 4))
            if diff is not None and base.get("diff") is None:
                base["diff"] = round(diff, 4)
                base["diff_pct"] = round(dpct, 3) if dpct is not None else None
                base["is_positive"] = diff > 0.0
            if open_price is not None:
                base.setdefault("open_price", round(open_price, 4))
            if odiff is not None and base.get("open_diff") is None:
                base["open_diff"] = round(odiff, 4)
                base["open_diff_pct"] = round(odpct, 3) if odpct is not None else None
                base["is_above_open"] = odiff > 0.0
            minute_map[mk] = base

    # Backfill open_diff / open_diff_pct on existing entries that lacked open_price at log time
    if open_price is not None and open_price > 0:
        for mk, entry in minute_map.items():
            if entry.get("open_price") is None:
                entry["open_price"] = round(open_price, 4)
            cl_e = _opt_safe_float(entry.get("close"), None)
            if entry.get("open_diff") is None and cl_e is not None:
                od = cl_e - open_price
                entry["open_diff"] = round(od, 4)
                entry["open_diff_pct"] = round((od / open_price) * 100.0, 3)
                entry["is_above_open"] = od > 0.0

    return prev_close, open_price, minute_map


def _evaluate_bar_gates(
    bar: dict[str, Any],
    *,
    bars: list[dict[str, Any]],
    idx: int,
    cfg: dict[str, Any],
    nq_prev_close: Optional[float],
    nq_minute_map: dict[str, dict[str, Any]],
    nq_live_status: Optional[dict[str, Any]],
    nq_open_price: Optional[float] = None,
    is_today: bool = True,
    portfolio_ctx: Optional[dict[str, Any]] = None,
    log_rec: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Evaluate all 9 buy-side gates for one minute bar and report PASS/CLOSE/FAIL/DISABLED/N/A."""
    ts_raw = bar.get("timestamp")
    ts_meta = _ts_meta(ts_raw)
    min_key = ts_meta[1] if ts_meta is not None else None
    close_val = _opt_safe_float(bar.get("close"), None)
    rsi = _opt_safe_float(bar.get("rsi"), None)
    rsi_30d = _opt_safe_float(bar.get("rsi_30d"), None)
    vel = _opt_safe_float(
        bar.get("smoothed_velocity") if bar.get("smoothed_velocity") is not None else bar.get("price_velocity"),
        None,
    )
    acc = _opt_safe_float(
        bar.get("smoothed_acceleration") if bar.get("smoothed_acceleration") is not None else bar.get("price_acceleration"),
        None,
    )
    proj_delta = _opt_safe_float(bar.get("projected_delta"), None)
    proj_delta_pct = _opt_safe_float(bar.get("projected_delta_pct"), None)
    forecast = str(bar.get("forecast_direction") or "neutral").lower()
    crossover = str(bar.get("crossover_signal") or "none").lower()

    gates: dict[str, dict[str, Any]] = {}
    reason_tokens: list[str] = []

    # 1. Entry Time Window (US/Eastern + Display TZ)
    win_start = cfg["entry_window_start_et"]
    win_end = cfg["entry_window_end_et"]
    has_win = bool(win_start or win_end)
    disp_range = str(cfg.get("entry_window_display_range") or "").strip()
    et_range = str(cfg.get("entry_window_et_range") or f"{win_start or '*'}–{win_end or '*'} ET").strip()
    win_target_str = f"{disp_range} ({et_range})" if disp_range else et_range
    if not has_win:
        gates["entry_window"] = {
            "enabled": False,
            "status": "DISABLED",
            "proximity_pct": 100,
            "actual": "unrestricted",
            "target": "blank",
            "detail": "Unrestricted (entry_window_start_et & end_et blank)",
        }
    else:
        start_m = _parse_hhmm_minutes(win_start)
        end_m = _parse_hhmm_minutes(win_end)
        disp_clock = ""
        if ts_meta is not None and (start_m is not None or end_m is not None):
            et_label = ts_meta[3]
            et_clock = f"{et_label} ET"
            et_mod = ts_meta[4]
            disp_clock = f"{ts_meta[5]} {ts_meta[6]}" if disp_range else ""
            win_label = f"{win_start or '*'}-{win_end or '*'}"
            if start_m is not None and end_m is not None and start_m > end_m:
                win_ok = et_mod >= start_m or et_mod <= end_m
            else:
                win_ok = (start_m is None or et_mod >= start_m) and (end_m is None or et_mod <= end_m)
            win_reject = None if win_ok else f"outside_entry_window_et(et={et_label},window={win_label})"
        else:
            win_ok, win_reject = _is_within_entry_window_et(ts_raw, win_start, win_end)
            et_clock = "--"
            et_mod = None
            dt = _opt_parse_utc(ts_raw)
            if dt is not None:
                utc_dt = as_utc(dt)
                et_dt = utc_dt.astimezone(MARKET_TZ)
                et_clock = et_dt.strftime("%H:%M ET")
                et_mod = et_dt.hour * 60 + et_dt.minute
                if disp_range:
                    disp_dt = utc_dt.astimezone(_display_tz())
                    d_abbr = disp_dt.tzname() or str(cfg.get("display_tz_label") or "PST")
                    disp_clock = f"{disp_dt.strftime('%H:%M')} {d_abbr}"
        dual_actual = f"{disp_clock} / {et_clock}" if disp_clock else et_clock
        bracket_lbl = f"[{disp_range} · {et_range}]" if disp_range else f"[{et_range}]"
        clock_lbl = f"{disp_clock} ({et_clock})" if disp_clock else et_clock
        if win_ok:
            gates["entry_window"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": dual_actual,
                "display_actual": disp_clock or None,
                "et_actual": et_clock,
                "target": win_target_str,
                "detail": f"{clock_lbl} inside {bracket_lbl}",
            }
        else:
            close_to_win = bool(et_mod is not None and start_m is not None and 0 < (start_m - et_mod) <= 15)
            gates["entry_window"] = {
                "enabled": True,
                "status": "CLOSE" if close_to_win else "FAIL",
                "proximity_pct": 75 if close_to_win else 0,
                "actual": dual_actual,
                "display_actual": disp_clock or None,
                "et_actual": et_clock,
                "target": win_target_str,
                "detail": f"{clock_lbl} outside {bracket_lbl}",
            }
            if win_reject:
                reason_tokens.append(win_reject)

    # 2. 1m RSI & Oversold Bounce Lookback
    rsi_low = float(cfg["rsi_low"])
    lookback_m = int(cfg["oversold_lookback_minutes"])
    bounce_cap = max(rsi_low, float(cfg["bounce_rsi_max"]))
    used_lookback = False
    lb_info = None
    rsi_pass = False
    rsi_tag = ""

    if rsi is None:
        gates["rsi_entry"] = {
            "enabled": True,
            "status": "FAIL",
            "proximity_pct": 0,
            "actual": "n/a",
            "target": f"<= {rsi_low:.1f}",
            "detail": "RSI unavailable (warming up)",
        }
        reason_tokens.append("rsi_unavailable")
    else:
        if rsi <= rsi_low:
            rsi_pass = True
            rsi_tag = f"rsi={rsi:.2f}<=low"
            prox = 100
            st = "PASS"
            detail = f"RSI {rsi:.2f} <= {rsi_low:.1f} (oversold zone)"
        elif lookback_m > 0 and rsi <= bounce_cap:
            lb_info = _find_recent_oversold(bars, idx, lookback_m, rsi_low)
            if lb_info is not None:
                lb_mins, lb_rsi = lb_info
                used_lookback = True
                rsi_pass = True
                rsi_tag = f"rsi={rsi:.2f}<={bounce_cap:.2f}(oversold_{lb_mins}m_ago={lb_rsi:.2f})"
                prox = 100
                st = "PASS"
                detail = f"Bounce lookback pass: RSI {rsi:.2f} <= {bounce_cap:.1f} (dipped {lb_rsi:.2f} {lb_mins}m ago)"
            else:
                gap = rsi - rsi_low
                prox = max(0, min(99, int(round(max(0.0, 100.0 - gap * 4.0)))))
                st = "CLOSE" if gap <= 5.0 else "FAIL"
                detail = f"RSI {rsi:.2f} > {rsi_low:.1f} (+{gap:.2f} above buy zone; no dip <= {rsi_low:.1f} in last {lookback_m}m)"
                reason_tokens.append(f"rsi_above_buy_threshold(rsi={rsi:.2f}>{rsi_low:.2f},no_oversold_in_{lookback_m}m)")
        else:
            gap = rsi - rsi_low
            prox = max(0, min(99, int(round(max(0.0, 100.0 - gap * 3.5)))))
            st = "CLOSE" if gap <= 5.0 else "FAIL"
            detail = f"RSI {rsi:.2f} > {rsi_low:.1f} (+{gap:.2f} above buy zone)"
            reason_tokens.append(f"rsi_above_buy_threshold(rsi={rsi:.2f}>{rsi_low:.2f})")

        if rsi_pass:
            gates["rsi_entry"] = {
                "enabled": True,
                "status": "PASS",
                "via_bounce": bool(used_lookback),
                "proximity_pct": 100,
                "actual": f"{rsi:.2f}",
                "target": f"<= {rsi_low:.1f}" + (f" (bounce <= {bounce_cap:.1f})" if used_lookback else ""),
                "detail": detail,
            }
        else:
            gates["rsi_entry"] = {
                "enabled": True,
                "status": st,
                "via_bounce": False,
                "proximity_pct": prox,
                "actual": f"{rsi:.2f}",
                "target": f"<= {rsi_low:.1f}",
                "detail": detail,
            }

    # 3. Kinematics / Velocity / Acceleration / Forecast Gate
    entry_mode = cfg["entry_mode"]
    req_pos_vel = bool(cfg["require_positive_velocity"])
    allowed_forecasts = set(cfg["allowed_forecasts"] or ())
    kin_pass = False
    kin_reason_tok = ""

    if entry_mode == "rsi_ex_ante":
        if (used_lookback or req_pos_vel) and vel is None:
            kin_reason_tok = "kinematics_unavailable(v=n/a)"
            gates["kinematics"] = {
                "enabled": True,
                "status": "FAIL",
                "proximity_pct": 0,
                "actual": "v=n/a",
                "target": "v > 0" if (req_pos_vel or used_lookback) else "no freefall",
                "detail": "Velocity unavailable",
            }
        elif (used_lookback or req_pos_vel) and vel <= 0:
            prefix = "bounce_velocity_not_positive" if used_lookback else "velocity_not_positive"
            kin_reason_tok = f"{prefix}(v={vel:+.4f},a={f'{acc:+.4f}' if acc is not None else 'n/a'})"
            close_vel = vel >= -0.05 or (acc is not None and acc > 0)
            gates["kinematics"] = {
                "enabled": True,
                "status": "CLOSE" if close_vel else "FAIL",
                "proximity_pct": 78 if close_vel else 25,
                "actual": f"v={vel:+.4f}, a={f'{acc:+.4f}' if acc is not None else 'n/a'}",
                "target": "v > 0",
                "detail": f"v={vel:+.4f} <= 0 ({'accelerating upward a=' + f'{acc:+.4f}' if (acc is not None and acc > 0) else 'awaiting positive slope'})",
            }
        elif vel is not None and acc is not None and vel < 0 and acc <= 0:
            kin_reason_tok = f"kinematics_unfavorable[v={vel:+.4f}<0,a={acc:+.4f}<=0(accelerating_drop)]"
            gates["kinematics"] = {
                "enabled": True,
                "status": "FAIL",
                "proximity_pct": 15,
                "actual": f"v={vel:+.4f}, a={acc:+.4f}",
                "target": "not falling & accelerating down",
                "detail": f"Freefall block: v={vel:+.4f} < 0 & a={acc:+.4f} <= 0",
            }
        else:
            kin_pass = True
            kin_reason_tok = f"rsi_ex_ante(v={f'{vel:+.4f}' if vel is not None else 'n/a'})"
            gates["kinematics"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": f"v={f'{vel:+.4f}' if vel is not None else 'n/a'}",
                "target": "rsi_ex_ante",
                "detail": f"rsi_ex_ante satisfied (v={f'{vel:+.4f}' if vel is not None else 'n/a'}, a={f'{acc:+.4f}' if acc is not None else 'n/a'})",
            }
    else:
        if vel is None or acc is None:
            kin_reason_tok = "kinematics_warming" if vel is not None else "kinematics_unavailable"
            gates["kinematics"] = {
                "enabled": True,
                "status": "FAIL",
                "proximity_pct": 0,
                "actual": f"v={f'{vel:+.4f}' if vel is not None else 'n/a'}, a=n/a",
                "target": "v > 0 & a > 0 / bullish trigger",
                "detail": "Kinematics warming up (need >= 3 bars)",
            }
        elif (used_lookback or req_pos_vel) and vel <= 0:
            prefix = "bounce_velocity_not_positive" if used_lookback else "velocity_not_positive"
            kin_reason_tok = f"{prefix}(v={vel:+.4f},a={acc:+.4f})"
            close_vel = (vel >= -0.04 and acc > 0) or (acc > 0)
            gates["kinematics"] = {
                "enabled": True,
                "status": "CLOSE" if close_vel else "FAIL",
                "proximity_pct": 76 if close_vel else 28,
                "actual": f"v={vel:+.4f}, a={acc:+.4f}",
                "target": "v > 0 & upward trigger",
                "detail": f"v={vel:+.4f} <= 0" + (f" (decelerating bottom a={acc:+.4f} > 0 — close!)" if acc > 0 else f" & a={acc:+.4f} <= 0"),
            }
        else:
            eff_req_pos = req_pos_vel or used_lookback
            trig_tag = None
            if vel > 0 and acc > 0:
                trig_tag = f"bullish_thrust(v={vel:+.4f},a={acc:+.4f})"
            elif not eff_req_pos and vel < 0 and acc > 0:
                trig_tag = forecast if forecast in allowed_forecasts else "oversold_decel_bottom"
            elif crossover in {"leading_bullish", "confirmed_bullish"} and acc >= 0 and (not eff_req_pos or vel > 0):
                trig_tag = f"crossover={crossover}"
            elif forecast in allowed_forecasts and acc > 0 and (not eff_req_pos or vel > 0):
                trig_tag = f"forecast={forecast}"

            if trig_tag is not None:
                kin_pass = True
                kin_reason_tok = trig_tag
                gates["kinematics"] = {
                    "enabled": True,
                    "status": "PASS",
                    "proximity_pct": 100,
                    "actual": f"v={vel:+.4f}, a={acc:+.4f}",
                    "target": "bullish thrust / forecast",
                    "detail": f"{trig_tag} (forecast={forecast}, cross={crossover})",
                }
            else:
                details = []
                if vel <= 0:
                    details.append(f"v={vel:+.4f}<=0")
                if acc <= 0:
                    details.append(f"a={acc:+.4f}<=0(no_upward_accel)")
                if crossover not in {"leading_bullish", "confirmed_bullish"}:
                    details.append(f"cross={crossover}")
                if forecast not in allowed_forecasts:
                    details.append(f"forecast={forecast or 'none'}")
                kin_reason_tok = f"kinematics_unfavorable[{','.join(details)}]"
                almost = (vel > 0 and acc > -0.05) or (acc > 0) or (forecast in allowed_forecasts)
                gates["kinematics"] = {
                    "enabled": True,
                    "status": "CLOSE" if almost else "FAIL",
                    "proximity_pct": 72 if almost else 22,
                    "actual": f"v={vel:+.4f}, a={acc:+.4f}",
                    "target": "v>0 & a>0 / allowed forecast",
                    "detail": ", ".join(details),
                }

    if not kin_pass and kin_reason_tok:
        reason_tokens.append(kin_reason_tok)

    # 4. 1m Projection Alignment (P_hat > P_t)
    req_proj = bool(cfg["require_projection_alignment"])
    if not req_proj:
        gates["projection"] = {
            "enabled": False,
            "status": "DISABLED",
            "proximity_pct": 100,
            "actual": f"{proj_delta:+.4f}" if proj_delta is not None else "n/a",
            "target": "disabled",
            "detail": f"Disabled (require_projection_alignment=false · proj Δ={f'{proj_delta:+.4f}' if proj_delta is not None else 'n/a'})",
        }
    else:
        if proj_delta is None:
            gates["projection"] = {
                "enabled": True,
                "status": "N/A",
                "proximity_pct": 50,
                "actual": "n/a",
                "target": "> 0",
                "detail": "Projection unavailable on bar",
            }
        elif proj_delta > 0:
            gates["projection"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": f"{proj_delta:+.4f}" + (f" ({proj_delta_pct:+.2f}%)" if proj_delta_pct is not None else ""),
                "target": "> 0",
                "detail": f"Projected Δ {proj_delta:+.4f} > 0 aligns with CALL",
            }
        else:
            near_zero = (proj_delta_pct is not None and proj_delta_pct >= -0.05) or (
                close_val and close_val > 0 and abs(proj_delta) / close_val <= 0.0008
            )
            gates["projection"] = {
                "enabled": True,
                "status": "CLOSE" if near_zero else "FAIL",
                "proximity_pct": 80 if near_zero else 25,
                "actual": f"{proj_delta:+.4f}" + (f" ({proj_delta_pct:+.2f}%)" if proj_delta_pct is not None else ""),
                "target": "> 0",
                "detail": f"projection_misaligned(CALL, delta={proj_delta:+.4f})",
            }
            reason_tokens.append(f"projection_misaligned(CALL,delta={proj_delta:+.4f})")

    # 5. 30-Day Daily RSI Gate
    r30_on = bool(cfg["rsi_30d_enabled"])
    r30_min = float(cfg["rsi_30d_min"])
    if not r30_on:
        gates["rsi_30d"] = {
            "enabled": False,
            "status": "DISABLED",
            "proximity_pct": 100,
            "actual": f"{rsi_30d:.2f}" if rsi_30d is not None else "n/a",
            "target": f"> {r30_min:.1f} (off)",
            "detail": f"Disabled (rsi_30d_enabled=false · live 30D={f'{rsi_30d:.2f}' if rsi_30d is not None else 'n/a'})",
        }
    else:
        if rsi_30d is None:
            gates["rsi_30d"] = {
                "enabled": True,
                "status": "FAIL",
                "proximity_pct": 0,
                "actual": "n/a",
                "target": f"> {r30_min:.1f}",
                "detail": f"rsi_30d_unavailable(min>{r30_min:.1f})",
            }
            reason_tokens.append(f"rsi_30d_unavailable(min>{r30_min:.1f})")
        elif rsi_30d > r30_min:
            gates["rsi_30d"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": f"{rsi_30d:.2f}",
                "target": f"> {r30_min:.1f}",
                "detail": f"30D RSI {rsi_30d:.2f} > {r30_min:.1f}",
            }
        else:
            gap30 = r30_min - rsi_30d
            close30 = gap30 <= 3.0
            gates["rsi_30d"] = {
                "enabled": True,
                "status": "CLOSE" if close30 else "FAIL",
                "proximity_pct": max(0, min(99, int(round(max(0.0, 100.0 - gap30 * 6.0))))),
                "actual": f"{rsi_30d:.2f}",
                "target": f"> {r30_min:.1f}",
                "detail": f"30D RSI {rsi_30d:.2f} <= {r30_min:.1f} (-{gap30:.2f} below min)",
            }
            reason_tokens.append(f"rsi_30d_below_min({rsi_30d:.2f}<={r30_min:.1f})")

    # 6. NASDAQ Direction Gate (QQQ vs previous trading day close)
    nq_on = bool(cfg["nasdaq_must_be_positive"])
    nq_sym = cfg["nasdaq_symbol"]
    nq_bar = nq_minute_map.get(min_key) if min_key else None
    if nq_bar is None and is_today and idx == len(bars) - 1 and isinstance(nq_live_status, dict):
        nq_diff_l = _opt_safe_float(nq_live_status.get("diff"), None)
        nq_dpct_l = _opt_safe_float(nq_live_status.get("diff_pct"), None)
        nq_cl_l = _opt_safe_float(nq_live_status.get("current_price"), None)
        if nq_cl_l is not None or nq_diff_l is not None:
            nq_bar = {
                "close": nq_cl_l,
                "diff": nq_diff_l,
                "diff_pct": nq_dpct_l,
                "is_positive": nq_live_status.get("is_positive"),
            }
    nq_diff = _opt_safe_float(nq_bar.get("diff"), None) if nq_bar else None
    nq_dpct = _opt_safe_float(nq_bar.get("diff_pct"), None) if nq_bar else None
    nq_cl_px = _opt_safe_float(nq_bar.get("close"), None) if nq_bar else None
    nq_pc_px = _opt_safe_float(nq_bar.get("prev_close"), None) if nq_bar else nq_prev_close
    nq_pos_flag = (
        nq_bar.get("is_positive")
        if (nq_bar and isinstance(nq_bar.get("is_positive"), bool))
        else (nq_diff > 0.0 if nq_diff is not None else None)
    )
    nq_act_str = (
        f"{nq_dpct:+.2f}%"
        if nq_dpct is not None
        else (f"{nq_diff:+.2f}" if nq_diff is not None else ("POS" if nq_pos_flag is True else ("<=0" if nq_pos_flag is False else "n/a")))
    )
    nq_px_ctx = (
        f" (${nq_cl_px:.2f} vs ${nq_pc_px:.2f})"
        if (nq_cl_px is not None and nq_pc_px is not None)
        else ""
    )

    is_sqqq_mode = bool(cfg.get("is_sqqq_buyer"))
    if not nq_on:
        gates["nasdaq"] = {
            "enabled": False,
            "status": "DISABLED",
            "proximity_pct": 100,
            "actual": nq_act_str,
            "target": f"{nq_sym} > prev_close (off)",
            "detail": f"Disabled (nasdaq_must_be_positive=false · {nq_sym} {nq_act_str}{nq_px_ctx})",
        }
    elif is_sqqq_mode:
        nq_neg_flag = (
            (nq_diff < 0.0)
            if nq_diff is not None
            else (
                (nq_cl_px < nq_pc_px)
                if (nq_cl_px is not None and nq_pc_px is not None)
                else ((not nq_pos_flag) if nq_pos_flag is not None else None)
            )
        )
        if nq_neg_flag is None:
            gates["nasdaq"] = {
                "enabled": True,
                "status": "N/A",
                "proximity_pct": 50,
                "actual": "n/a",
                "target": f"{nq_sym} < prev_close",
                "detail": f"{nq_sym} prev_close delta unavailable (no {nq_sym} log entry for minute)",
            }
        elif nq_neg_flag is True:
            gates["nasdaq"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": nq_act_str,
                "target": f"{nq_sym} < 0",
                "detail": f"{nq_sym} negative ({nq_act_str}{nq_px_ctx}) · SQQQ inverse OK",
            }
        else:
            close_nq = nq_dpct is not None and nq_dpct <= 0.25
            gates["nasdaq"] = {
                "enabled": True,
                "status": "CLOSE" if close_nq else "FAIL",
                "proximity_pct": max(0, min(99, int(round(100.0 - abs(nq_dpct or 1.0) * 60.0)))) if close_nq else 15,
                "actual": nq_act_str,
                "target": f"{nq_sym} < 0",
                "detail": f"sqqq_tracking_not_negative({nq_sym}={nq_act_str}{nq_px_ctx})",
            }
            reason_tokens.append(f"sqqq_tracking_not_negative({nq_sym}={nq_act_str})")
    else:
        if nq_pos_flag is None:
            gates["nasdaq"] = {
                "enabled": True,
                "status": "N/A",
                "proximity_pct": 50,
                "actual": "n/a",
                "target": f"{nq_sym} > prev_close",
                "detail": f"{nq_sym} prev_close delta unavailable (no {nq_sym} log entry for minute)",
            }
        elif nq_pos_flag is True:
            gates["nasdaq"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": nq_act_str,
                "target": f"{nq_sym} > 0",
                "detail": f"{nq_sym} positive ({nq_act_str}{nq_px_ctx})",
            }
        else:
            close_nq = nq_dpct is not None and nq_dpct >= -0.25
            gates["nasdaq"] = {
                "enabled": True,
                "status": "CLOSE" if close_nq else "FAIL",
                "proximity_pct": max(0, min(99, int(round(100.0 - abs(nq_dpct or 1.0) * 60.0)))) if close_nq else 15,
                "actual": nq_act_str,
                "target": f"{nq_sym} > 0",
                "detail": f"nasdaq_down({nq_sym}={nq_act_str}{nq_px_ctx})",
            }
            reason_tokens.append(f"nasdaq_down({nq_sym}={nq_act_str})")

    # 7. NASDAQ Intraday Open / Gap-Fade Gate (QQQ vs today's 09:30 ET open)
    nq_open_on = bool(cfg.get("nasdaq_must_be_above_open"))
    nq_open_live_px = _opt_safe_float(nq_live_status.get("open_price"), None) if isinstance(nq_live_status, dict) else None
    nq_open_px = _opt_safe_float(nq_bar.get("open_price"), None) if nq_bar else (nq_open_price or nq_open_live_px)
    if nq_open_px is None:
        nq_open_px = nq_open_price or nq_open_live_px
    nq_odiff = _opt_safe_float(nq_bar.get("open_diff"), None) if nq_bar else None
    nq_odpct = _opt_safe_float(nq_bar.get("open_diff_pct"), None) if nq_bar else None
    if nq_odiff is None and is_today and idx == len(bars) - 1 and isinstance(nq_live_status, dict):
        nq_odiff = _opt_safe_float(nq_live_status.get("open_diff"), None)
        nq_odpct = _opt_safe_float(nq_live_status.get("open_diff_pct"), None)
        if nq_cl_px is None:
            nq_cl_px = _opt_safe_float(nq_live_status.get("current_price"), None)
    if nq_odiff is None and nq_cl_px is not None and nq_open_px is not None and nq_open_px > 0:
        nq_odiff = round(nq_cl_px - nq_open_px, 4)
        nq_odpct = round((nq_odiff / nq_open_px) * 100.0, 3)
    nq_above_open_flag = (
        nq_bar.get("is_above_open")
        if (nq_bar and isinstance(nq_bar.get("is_above_open"), bool))
        else (
            nq_odiff > 0.0
            if nq_odiff is not None
            else (nq_live_status.get("is_above_open") if (is_today and idx == len(bars) - 1 and isinstance(nq_live_status, dict) and isinstance(nq_live_status.get("is_above_open"), bool)) else None)
        )
    )
    nq_o_act_str = (
        f"{nq_odpct:+.2f}%"
        if nq_odpct is not None
        else (f"{nq_odiff:+.2f}" if nq_odiff is not None else ("ABOVE" if nq_above_open_flag is True else ("<=0" if nq_above_open_flag is False else "n/a")))
    )
    nq_o_px_ctx = (
        f" (${nq_cl_px:.2f} vs Open ${nq_open_px:.2f})"
        if (nq_cl_px is not None and nq_open_px is not None)
        else ""
    )

    if not nq_open_on:
        gates["nasdaq_open"] = {
            "enabled": False,
            "status": "DISABLED",
            "proximity_pct": 100,
            "actual": nq_o_act_str,
            "target": (
                f"{nq_sym} vs 09:30 open (ignored)"
                if is_sqqq_mode
                else f"{nq_sym} > 09:30 open (off)"
            ),
            "detail": (
                f"Ignored for SQQQ Buyer ([general] nasdaq_must_be_above_open is bypassed · {nq_sym} {nq_o_act_str}{nq_o_px_ctx})"
                if is_sqqq_mode
                else f"Disabled (nasdaq_must_be_above_open=false · {nq_sym} {nq_o_act_str}{nq_o_px_ctx})"
            ),
        }
    else:
        if nq_above_open_flag is None:
            gates["nasdaq_open"] = {
                "enabled": True,
                "status": "N/A",
                "proximity_pct": 50,
                "actual": "n/a",
                "target": f"{nq_sym} > 09:30 open",
                "detail": f"{nq_sym} 09:30 open delta unavailable (no {nq_sym} open/minute entry for bar)",
            }
        elif nq_above_open_flag is True:
            gates["nasdaq_open"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": nq_o_act_str,
                "target": f"{nq_sym} > 09:30 open",
                "detail": f"{nq_sym} above open ({nq_o_act_str}{nq_o_px_ctx})",
            }
        else:
            close_nq_open = nq_odpct is not None and nq_odpct >= -0.25
            gates["nasdaq_open"] = {
                "enabled": True,
                "status": "CLOSE" if close_nq_open else "FAIL",
                "proximity_pct": max(0, min(99, int(round(100.0 - abs(nq_odpct or 1.0) * 60.0)))) if close_nq_open else 15,
                "actual": nq_o_act_str,
                "target": f"{nq_sym} > 09:30 open",
                "detail": f"nasdaq_below_open({nq_sym}={nq_o_act_str}{nq_o_px_ctx})",
            }
            reason_tokens.append(f"nasdaq_below_open({nq_sym}={nq_o_act_str})")

    # 8. Portfolio Caps, Cooldown & Order Sizing (GATE 8)
    p_ctx = portfolio_ctx or {}
    bar_min_ep = ts_meta[0] if ts_meta is not None else None
    is_live_edge = bool(is_today and idx == len(bars) - 1)
    max_open = max(1, int(cfg.get("max_open_contracts") or 1))
    cd_min = float(cfg.get("cooldown_minutes") or 0.0)
    log_dec_u = str((log_rec or {}).get("decision") or "").upper()
    log_reason_l = str((log_rec or {}).get("reason") or "").lower()
    log_buy_submitted = any(
        tok in log_dec_u
        for tok in ("QUALIFIED_SUBMITTED", "QUALIFIED_DRY_RUN", "ORDER_SUBMITTED", "DRY_RUN_ORDER")
    )
    sub_min_epochs = p_ctx.get("submitted_buy_min_epochs") or ()
    bar_executed_buy = bool(bar_min_ep is not None and bar_min_ep in sub_min_epochs)
    timeline_intervals = p_ctx.get("timeline_intervals") or ()
    has_hist_timeline = bool(p_ctx.get("has_timeline"))

    if is_live_edge:
        open_n = int(p_ctx.get("open_option_count") or 0)
        holding_at_bar = bool(p_ctx.get("holding_this_underlying"))
        cd_rem = int(p_ctx.get("cooldown_remaining_sec") or 0)
    elif bar_min_ep is not None:
        target_sym_u = str(p_ctx.get("symbol") or "").strip().upper()
        open_n = 0
        holding_at_bar = False
        for iv_und, iv_buy_ep, iv_sell_ep in timeline_intervals:
            if iv_buy_ep < bar_min_ep and (iv_sell_ep is None or iv_sell_ep >= bar_min_ep):
                open_n += 1
                if target_sym_u and iv_und == target_sym_u:
                    holding_at_bar = True
        cd_rem = 0
        if cd_min > 0:
            sym_buy_eps = p_ctx.get("sym_buy_min_epochs") or ()
            prev_buys = [b_ep for b_ep in sym_buy_eps if b_ep < bar_min_ep]
            if prev_buys:
                elapsed_s = bar_min_ep - max(prev_buys)
                rem_s = cd_min * 60.0 - elapsed_s
                if rem_s > 0:
                    cd_rem = int(math.ceil(rem_s))
    else:
        open_n = 0
        holding_at_bar = False
        cd_rem = 0

    dup_blocked = bool(
        (is_live_edge or has_hist_timeline)
        and not cfg.get("allow_duplicate_underlying")
        and holding_at_bar
    )
    cap_blocked = bool((is_live_edge or has_hist_timeline) and open_n >= max_open)
    port_log_reject = (
        ("REJECTED" in log_dec_u or "SKIPPED" in log_dec_u)
        and any(
            tok in log_reason_l
            for tok in (
                "cooldown",
                "max_open",
                "duplicate",
                "holding",
                "max_buys_per_minute",
                "position_cap",
            )
        )
    )
    if port_log_reject:
        gates["portfolio"] = {
            "enabled": True,
            "status": "FAIL",
            "proximity_pct": 15,
            "actual": "blocked",
            "target": f"open<{max_open}, cd=0",
            "detail": f"Log blocked: {(log_rec or {}).get('reason')}",
            "open_at_bar": open_n,
            "cooldown_at_bar": cd_rem,
            "holding_at_bar": holding_at_bar,
            "is_live_edge": is_live_edge,
        }
        reason_tokens.append(str((log_rec or {}).get("reason")))
    elif log_buy_submitted or bar_executed_buy:
        gates["portfolio"] = {
            "enabled": True,
            "status": "PASS",
            "proximity_pct": 100,
            "actual": f"{open_n}/{max_open} open" if (is_live_edge or has_hist_timeline) else "submitted",
            "target": f"open<{max_open}",
            "detail": f"Order submitted at bar (prior open={open_n}/{max_open}, cooldown={cfg['cooldown_minutes']}m, qty={cfg['qty']})",
            "open_at_bar": open_n,
            "cooldown_at_bar": cd_rem,
            "holding_at_bar": holding_at_bar,
            "is_live_edge": is_live_edge,
        }
    elif dup_blocked or cap_blocked or cd_rem > 0:
        why = []
        if dup_blocked:
            why.append("holding_underlying")
        if cap_blocked:
            why.append(f"open {open_n}/{max_open}")
        if cd_rem > 0:
            why.append(f"cooldown {cd_rem}s")
        gates["portfolio"] = {
            "enabled": True,
            "status": "FAIL",
            "proximity_pct": 20,
            "actual": "HELD" if dup_blocked else (f"{cd_rem}s cd" if cd_rem > 0 else f"{open_n}/{max_open} open"),
            "target": f"open<{max_open}, cd=0",
            "detail": "Blocked: " + ", ".join(why),
            "open_at_bar": open_n,
            "cooldown_at_bar": cd_rem,
            "holding_at_bar": holding_at_bar,
            "is_live_edge": is_live_edge,
        }
        reason_tokens.append("portfolio_limit(" + ",".join(why) + ")")
    else:
        port_close = (is_live_edge or has_hist_timeline) and open_n == max_open - 1
        gates["portfolio"] = {
            "enabled": True,
            "status": "CLOSE" if port_close else "PASS",
            "proximity_pct": 80 if port_close else 100,
            "actual": f"{open_n}/{max_open} open" if (is_live_edge or has_hist_timeline) else f"cap {max_open}",
            "target": f"open<{max_open}",
            "detail": f"open={open_n}/{max_open}, cooldown={cfg['cooldown_minutes']}m, qty={cfg['qty']}",
            "open_at_bar": open_n,
            "cooldown_at_bar": cd_rem,
            "holding_at_bar": holding_at_bar,
            "is_live_edge": is_live_edge,
        }

    # 9. Option Strike Selection, Spread & Liquidity (GATE 9)
    cc = p_ctx.get("cached_contract") if isinstance(p_ctx.get("cached_contract"), dict) else None
    spr_pct = _opt_safe_float(cc.get("spread_pct"), None) if cc else None
    max_spr = float(cfg.get("max_spread_pct") or 0.0)
    contract_log_reject = (
        ("REJECTED" in log_dec_u or "SKIPPED" in log_dec_u or "FAILED" in log_dec_u)
        and any(tok in log_reason_l for tok in (
            "no_candidate_matched", "spread", "right_mismatch", "budget",
            "no_chain", "chain_failed", "open_interest", "volume", "contract",
        ))
    )
    if contract_log_reject:
        gates["contract_sel"] = {
            "enabled": True,
            "status": "FAIL",
            "proximity_pct": 20,
            "actual": "rejected",
            "target": f"{cfg['contract_selection_mode']} <= {max_spr:.1f}%",
            "detail": f"Log blocked: {(log_rec or {}).get('reason')}",
            "is_live_edge": is_live_edge,
        }
        reason_tokens.append(str((log_rec or {}).get("reason")))
    elif log_buy_submitted or bar_executed_buy:
        gates["contract_sel"] = {
            "enabled": True,
            "status": "PASS",
            "proximity_pct": 100,
            "actual": cfg["contract_selection_mode"] or "plus2_otm",
            "target": f"spread <= {max_spr:.1f}%",
            "detail": f"Contract selected & order submitted at bar · mode={cfg['contract_selection_mode']}",
            "is_live_edge": is_live_edge,
        }
    elif is_live_edge and spr_pct is not None and max_spr > 0:
        if spr_pct <= max_spr:
            c_st, c_prox = "PASS", 100
        elif spr_pct <= max_spr * 1.4:
            c_st, c_prox = "CLOSE", 75
        else:
            c_st, c_prox = "FAIL", 35
            reason_tokens.append(f"spread_too_wide({spr_pct:.2f}%>{max_spr:.1f}%)")
        gates["contract_sel"] = {
            "enabled": True,
            "status": c_st,
            "proximity_pct": c_prox,
            "actual": f"Spr {spr_pct:.1f}%",
            "target": f"<= {max_spr:.1f}%",
            "detail": f"{cc.get('contract') or cfg['contract_selection_mode']} · spread {spr_pct:.2f}% (max {max_spr:.1f}%)",
            "is_live_edge": is_live_edge,
        }
    else:
        gates["contract_sel"] = {
            "enabled": True,
            "status": "PASS",
            "proximity_pct": 100,
            "actual": cfg["contract_selection_mode"] or "plus2_otm",
            "target": f"spread <= {max_spr:.1f}%",
            "detail": f"mode={cfg['contract_selection_mode']}, max_spread={max_spr:.1f}%, max_trade=${float(cfg['max_single_trade_dollars']):.0f}",
            "is_live_edge": is_live_edge,
        }

    all_gate_vals = list(gates.values())
    disabled_count = sum(1 for g in all_gate_vals if not g["enabled"] or g["status"] == "DISABLED")
    enabled_gates = [g for g in all_gate_vals if g["enabled"] and g["status"] != "DISABLED"]
    na_count = sum(1 for g in enabled_gates if g["status"] == "N/A")
    passed_count = sum(1 for g in enabled_gates if g["status"] == "PASS")
    close_count = sum(1 for g in enabled_gates if g["status"] == "CLOSE")
    fail_count = sum(1 for g in enabled_gates if g["status"] == "FAIL")
    total_enabled = len(enabled_gates)

    if fail_count == 0 and close_count == 0 and na_count == 0 and passed_count > 0:
        overall_status = "QUALIFIED"
        composite_reason = f"{rsi_tag}&{kin_reason_tok}" if rsi_tag else kin_reason_tok
    elif fail_count == 0 and close_count > 0 and na_count == 0:
        overall_status = "CLOSE"
        composite_reason = "; ".join(reason_tokens) if reason_tokens else "close_to_trigger"
    elif passed_count >= max(1, total_enabled - 1) and close_count >= 1:
        overall_status = "CLOSE"
        composite_reason = "; ".join(reason_tokens)
    elif rsi is not None and rsi <= rsi_low + 5.0 and (fail_count + na_count) <= 2:
        overall_status = "CLOSE"
        composite_reason = "; ".join(reason_tokens)
    else:
        overall_status = "REJECTED"
        composite_reason = "; ".join(reason_tokens) if reason_tokens else "awaiting_signal"

    return {
        "gates": gates,
        "passed_count": passed_count,
        "close_count": close_count,
        "fail_count": fail_count,
        "total_enabled": total_enabled,
        "disabled_count": disabled_count,
        "na_count": na_count,
        "total_gates": len(all_gate_vals),
        "overall_status": overall_status,
        "composite_reason": composite_reason,
        "nasdaq_diff_pct": nq_dpct,
        "nasdaq_open_diff_pct": nq_odpct,
    }


def _trade_event_ts(ev: Any, *, is_cancel: bool = False) -> Optional[str]:
    """Return best available UTC timestamp string from consolidated or raw trade event dicts."""
    if not isinstance(ev, dict):
        return None
    if is_cancel:
        cand = (
            ev.get("canceled_at_utc")
            or ev.get("minute_utc")
            or ev.get("executed_at_utc")
            or ev.get("trigger_minute_utc")
            or ev.get("timestamp")
        )
    else:
        cand = (
            ev.get("trigger_minute_utc")
            or ev.get("minute_utc")
            or ev.get("executed_at_utc")
            or ev.get("timestamp")
        )
    return str(cand).strip() if cand else None


def _normalize_trade_event(ev: Any, *, is_cancel: bool = False) -> Optional[dict[str, Any]]:
    if not isinstance(ev, dict):
        return None
    out = dict(ev)
    ts = _trade_event_ts(out, is_cancel=is_cancel)
    if ts and not out.get("timestamp"):
        out["timestamp"] = ts
    return out


def _fast_count_bar_dates_for_symbol(coordinator: Any, target_sym: str) -> dict[str, int]:
    """Count bars per display-TZ date from coordinator.kinematics_history without copying bar dicts."""
    if coordinator is None or not target_sym:
        return {}
    kh_map = getattr(coordinator, "kinematics_history", None) or {}
    best_score = (-1, -1, "")
    best_hist = None
    for (prov, sym), hist in list(kh_map.items()):
        if str(sym or "").strip().upper() != target_sym or not hist:
            continue
        tail_20 = hist[-20:]
        rsi_count_tail = sum(1 for h in tail_20 if h.get("rsi") is not None)
        last_ts = str(hist[-1].get("timestamp") or "")
        score = (rsi_count_tail, len(hist), last_ts)
        if score > best_score:
            best_score = score
            best_hist = hist
    counts: dict[str, int] = {}
    if best_hist:
        for h in best_hist:
            dk = _date_key_in_display_tz(h.get("timestamp"))
            if dk:
                counts[dk] = counts.get(dk, 0) + 1
    return counts


def build_visualize_buy_payload(
    coordinator: Any,
    symbol: Optional[str] = None,
    *,
    history_limit: int = 240,
    include_live_ticks: bool = False,
    option_buyer: Any = None,
    position_monitor: Any = None,
    target_date: Optional[str] = None,
    dates_only: bool = False,
    sqqq_mode: bool = False,
) -> dict[str, Any]:
    """Assemble buy-gate config, available lookback dates, and date-scoped minute telemetry."""
    symbols = list(getattr(coordinator, "symbols", []) or []) if coordinator is not None else []
    target_sym = str(symbol or "").strip().upper()
    if sqqq_mode and not target_sym:
        target_sym = (
            str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
            .strip()
            .upper()
            or "SQQQ"
        )
    if not target_sym and symbols:
        target_sym = str(symbols[0]).strip().upper()

    today_date = datetime.now(_display_tz()).strftime("%Y-%m-%d")
    clean_target_date = _normalize_target_date(target_date)
    is_sqqq = True if sqqq_mode else _is_sqqq_buyer_symbol(target_sym)
    cfg = _build_buy_config_payload(
        is_sqqq_buyer=is_sqqq,
        target_date=clean_target_date or today_date,
    )
    log_stream_filter = "SQQQ" if is_sqqq else "BUY"
    max_hist_cap = max(2, int(_cfg.KINEMATICS_HISTORY_MAX_BARS or 2400))
    cap = max(2, min(max_hist_cap, int(history_limit or 240)))

    log_counts_by_date: dict[str, int] = {}
    if target_sym:
        try:
            date_counts_fn = getattr(_option_logs_mod, "get_option_log_date_counts", None)
            if callable(date_counts_fn):
                log_counts_by_date = date_counts_fn(
                    stream_filter=log_stream_filter,
                    exact_symbol=target_sym,
                    limit_per_file=50000,
                )
            else:
                fallback_scan = read_option_analysis_logs(
                    limit_per_file=50000,
                    max_total_entries=5000,
                    stream_filter=log_stream_filter,
                    exact_symbol=target_sym,
                )
                for rec in fallback_scan.get("entries") or []:
                    dk = _date_key_in_display_tz(rec.get("minute") or rec.get("timestamp"))
                    if dk:
                        log_counts_by_date[dk] = log_counts_by_date.get(dk, 0) + 1
        except Exception:
            log_counts_by_date = {}

    nq_tracker = (
        (getattr(coordinator, "sqqq_tracker", None) or getattr(coordinator, "nasdaq_tracker", None))
        if is_sqqq
        else getattr(coordinator, "nasdaq_tracker", None)
    ) if coordinator is not None else None
    nq_live_status = None
    if nq_tracker is not None and hasattr(nq_tracker, "get_status"):
        try:
            nq_live_status = nq_tracker.get_status()
        except Exception:
            nq_live_status = None

    if dates_only:
        bar_counts_by_date = _fast_count_bar_dates_for_symbol(coordinator, target_sym)
        buy_ev_counts_by_date: dict[str, int] = {}
        cancel_ev_counts_by_date: dict[str, int] = {}
        if coordinator is not None and target_sym:
            try:
                fast_buys, _fast_sells, fast_cancels = _gather_symbol_trade_events(
                    coordinator, target_sym, include_cancels=True
                )
                for ev in fast_buys:
                    dk = _date_key_in_display_tz(_trade_event_ts(ev))
                    if dk:
                        buy_ev_counts_by_date[dk] = buy_ev_counts_by_date.get(dk, 0) + 1
                for ev in fast_cancels:
                    dk = _date_key_in_display_tz(_trade_event_ts(ev, is_cancel=True))
                    if dk:
                        cancel_ev_counts_by_date[dk] = cancel_ev_counts_by_date.get(dk, 0) + 1
            except Exception:
                buy_ev_counts_by_date = {}
                cancel_ev_counts_by_date = {}

        date_keys = (
            set(bar_counts_by_date.keys())
            | set(log_counts_by_date.keys())
            | set(buy_ev_counts_by_date.keys())
            | set(cancel_ev_counts_by_date.keys())
        )
        date_keys.add(today_date)
        available_dates = [
            {
                "date": dk,
                "label": _format_date_label(dk, dk == today_date),
                "bars_count": bar_counts_by_date.get(dk, 0),
                "logs_count": log_counts_by_date.get(dk, 0),
                "buy_events_count": buy_ev_counts_by_date.get(dk, 0),
                "cancel_events_count": cancel_ev_counts_by_date.get(dk, 0),
                "is_today": (dk == today_date),
            }
            for dk in sorted(date_keys, reverse=True)
        ]
        default_date = today_date
        for d_info in available_dates:
            if (
                d_info["bars_count"] > 0
                or d_info["logs_count"] > 0
                or d_info["buy_events_count"] > 0
                or d_info["cancel_events_count"] > 0
            ):
                default_date = d_info["date"]
                break
        return {
            "symbol": target_sym,
            "is_sqqq_view": bool(is_sqqq),
            "available_symbols": symbols,
            "today_date": today_date,
            "default_date": default_date,
            "selected_date": clean_target_date or default_date,
            "available_dates": available_dates,
            "buy_config": cfg,
            "nasdaq_market": nq_live_status,
        }

    sel_date = clean_target_date or today_date
    is_today = (sel_date == today_date)
    day_start_ep, day_stop_ep = _date_bounds_utc_epoch(sel_date)

    # Fetch full in-memory history window first so date discovery & historical lookback
    # retain earlier sessions (e.g. Friday 12/11 viewed on Sunday 12/13).
    hist_payload = (
        build_symbol_kinematics_history(
            coordinator,
            target_sym,
            history_limit=max_hist_cap,
            include_live_ticks=bool(include_live_ticks and is_today),
        )
        if (coordinator is not None and target_sym)
        else {
            "symbol": target_sym,
            "provider": None,
            "total_bars": 0,
            "returned_bars": 0,
            "max_history_bars": _cfg.KINEMATICS_HISTORY_MAX_BARS,
            "history": [],
            "buy_events": [],
            "sell_events": [],
            "cancel_events": [],
        }
    )

    all_bars_raw = list(hist_payload.get("history") or [])
    all_buy_events = list(hist_payload.get("buy_events") or [])
    all_sell_events = list(hist_payload.get("sell_events") or [])
    all_cancel_events = list(hist_payload.get("cancel_events") or [])

    bar_counts_by_date: dict[str, int] = {}
    date_bars: list[dict[str, Any]] = []
    for pt in all_bars_raw:
        dk = _date_key_in_display_tz(pt.get("timestamp"))
        if dk:
            bar_counts_by_date[dk] = bar_counts_by_date.get(dk, 0) + 1
            if dk == sel_date:
                date_bars.append(pt)

    buy_ev_counts_by_date: dict[str, int] = {}
    for ev in all_buy_events:
        dk = _date_key_in_display_tz(_trade_event_ts(ev))
        if dk:
            buy_ev_counts_by_date[dk] = buy_ev_counts_by_date.get(dk, 0) + 1

    cancel_ev_counts_by_date: dict[str, int] = {}
    for ev in all_cancel_events:
        dk = _date_key_in_display_tz(_trade_event_ts(ev, is_cancel=True))
        if dk:
            cancel_ev_counts_by_date[dk] = cancel_ev_counts_by_date.get(dk, 0) + 1

    date_keys = (
        set(bar_counts_by_date.keys())
        | set(log_counts_by_date.keys())
        | set(buy_ev_counts_by_date.keys())
        | set(cancel_ev_counts_by_date.keys())
    )
    date_keys.add(today_date)
    available_dates = [
        {
            "date": dk,
            "label": _format_date_label(dk, dk == today_date),
            "bars_count": bar_counts_by_date.get(dk, 0),
            "logs_count": log_counts_by_date.get(dk, 0),
            "buy_events_count": buy_ev_counts_by_date.get(dk, 0),
            "cancel_events_count": cancel_ev_counts_by_date.get(dk, 0),
            "is_today": (dk == today_date),
        }
        for dk in sorted(date_keys, reverse=True)
    ]

    default_date = today_date
    for d_info in available_dates:
        if (
            d_info["bars_count"] > 0
            or d_info["logs_count"] > 0
            or d_info["buy_events_count"] > 0
            or d_info["cancel_events_count"] > 0
        ):
            default_date = d_info["date"]
            break

    # Fetch ONLY sel_date BUY logs using date-bounded start_epoch/stop_epoch
    date_logs: list[dict[str, Any]] = []
    if target_sym:
        try:
            logs_scan = read_option_analysis_logs(
                limit_per_file=50000,
                max_total_entries=3000,
                stream_filter=log_stream_filter,
                exact_symbol=target_sym,
                start_epoch=day_start_ep,
                stop_epoch=day_stop_ep,
            )
            date_logs = list(logs_scan.get("entries") or [])
        except Exception:
            date_logs = []
    log_only_fallback = False
    if not date_bars and date_logs:
        date_bars = _synthesize_bars_from_logs(date_logs)
        log_only_fallback = True
    date_bars = date_bars[-cap:] if date_bars else []

    date_buy_events: list[dict[str, Any]] = []
    for ev in all_buy_events:
        nev = _normalize_trade_event(ev)
        if nev and _date_key_in_display_tz(nev.get("timestamp")) == sel_date:
            date_buy_events.append(nev)

    date_sell_events: list[dict[str, Any]] = []
    for ev in all_sell_events:
        nev = _normalize_trade_event(ev)
        if nev and _date_key_in_display_tz(nev.get("timestamp")) == sel_date:
            date_sell_events.append(nev)

    date_cancel_events: list[dict[str, Any]] = []
    for ev in all_cancel_events:
        nev = _normalize_trade_event(ev, is_cancel=True)
        if nev and _date_key_in_display_tz(nev.get("timestamp")) == sel_date:
            date_cancel_events.append(nev)

    # Pull original history list to recover pre-computed forecast fields if present,
    # and fill any missing forecast/projection/regime fields causally.
    best_provider = hist_payload.get("provider")
    raw_store_hist = []
    if coordinator is not None and best_provider and target_sym:
        raw_store_hist = list(
            (getattr(coordinator, "kinematics_history", {}) or {}).get((best_provider, target_sym), []) or []
        )
    by_ts_store = {
        str(item.get("timestamp") or ""): item
        for item in raw_store_hist
        if isinstance(item, dict) and item.get("timestamp")
    }

    enriched_bars: list[dict[str, Any]] = []
    prev_vel = None
    prev_acc = None
    for idx, pt in enumerate(date_bars):
        bar = dict(pt)
        orig = by_ts_store.get(str(bar.get("timestamp") or "")) or {}
        cl = _opt_safe_float(bar.get("close"), None)
        rsi = _opt_safe_float(bar.get("rsi"), None)
        vel = _opt_safe_float(
            bar.get("smoothed_velocity") if bar.get("smoothed_velocity") is not None else bar.get("price_velocity"),
            None,
        )
        acc = _opt_safe_float(
            bar.get("smoothed_acceleration") if bar.get("smoothed_acceleration") is not None else bar.get("price_acceleration"),
            None,
        )
        proj_px = _opt_safe_float(orig.get("projected_price_next"), None)
        proj_d = _opt_safe_float(orig.get("projected_delta"), None)
        if proj_d is None:
            proj_d = _opt_safe_float(bar.get("projected_delta"), None)
        proj_dp = _opt_safe_float(orig.get("projected_delta_pct"), None)
        fdir = orig.get("forecast_direction")
        rzone = orig.get("rsi_zone")
        tact = orig.get("trading_action")
        cross = bar.get("crossover_signal") or orig.get("crossover_signal") or "none"
        if (fdir is None or proj_d is None) and cl is not None:
            fc = compute_kinematic_forecast(
                cl,
                vel,
                acc,
                rsi,
                prev_velocity=prev_vel,
                prev_acceleration=prev_acc,
            )
            proj_px = proj_px if proj_px is not None else fc.get("projected_price_next")
            proj_d = proj_d if proj_d is not None else fc.get("projected_delta")
            proj_dp = proj_dp if proj_dp is not None else fc.get("projected_delta_pct")
            fdir = fdir or fc.get("forecast_direction")
            rzone = rzone or fc.get("rsi_zone")
            tact = tact or fc.get("trading_action")
            if cross == "none" and fc.get("crossover_signal"):
                cross = fc.get("crossover_signal")

        rv = _opt_safe_float(orig.get("rsi_velocity"), None)
        ra = _opt_safe_float(orig.get("rsi_acceleration"), None)
        if rv is None and idx > 0 and rsi is not None:
            prev_rsi = _opt_safe_float(enriched_bars[-1].get("rsi"), None)
            if prev_rsi is not None:
                rv = round(rsi - prev_rsi, 4)
        reg = orig.get("regime") or classify_kinematic_regime(rv, ra, vel, acc)

        bar["projected_price_next"] = proj_px
        bar["projected_delta"] = proj_d
        bar["projected_delta_pct"] = proj_dp
        bar["forecast_direction"] = fdir or "neutral"
        bar["rsi_zone"] = rzone or "unknown"
        bar["trading_action"] = tact or "neutral"
        bar["crossover_signal"] = cross
        bar["regime"] = reg
        enriched_bars.append(bar)
        prev_vel = vel
        prev_acc = acc

    # Map OPTION_BUY_ANALYSIS logs for selected_date by minute key
    log_by_minute: dict[str, dict[str, Any]] = {}
    for rec in reversed(date_logs):
        mk = _minute_iso_key(rec.get("minute") or rec.get("timestamp"))
        if not mk:
            continue
        prev_rec = log_by_minute.get(mk)
        rec_cad = str(rec.get("cadence") or "").strip().lower()
        if prev_rec is None:
            log_by_minute[mk] = rec
        else:
            prev_cad = str(prev_rec.get("cadence") or "").strip().lower()
            if prev_cad in {"15s", "15s_log_only"} and rec_cad not in {"15s", "15s_log_only"}:
                log_by_minute[mk] = rec
            elif (rec_cad not in {"15s", "15s_log_only"}) or ("QUALIFIED" in str(rec.get("decision") or "").upper()):
                log_by_minute[mk] = rec

    nq_prev_close, nq_open_price, nq_minute_map = _build_nasdaq_minute_map(
        coordinator,
        cfg["nasdaq_symbol"],
        target_date=sel_date,
        date_logs=date_logs,
        tracker_override=nq_tracker,
    )

    effective_nq_market = nq_live_status
    if not is_today and nq_minute_map:
        latest_nq_mk = sorted(nq_minute_map.keys())[-1]
        latest_nq = nq_minute_map[latest_nq_mk]
        effective_nq_market = {
            "symbol": cfg["nasdaq_symbol"],
            "gate_enabled": bool(cfg["nasdaq_must_be_positive"]),
            "open_gate_enabled": bool(cfg["nasdaq_must_be_above_open"]),
            "trading_date": sel_date,
            "prev_close": latest_nq.get("prev_close") if latest_nq.get("prev_close") is not None else nq_prev_close,
            "open_price": latest_nq.get("open_price") if latest_nq.get("open_price") is not None else nq_open_price,
            "current_price": latest_nq.get("close"),
            "current_minute_utc": latest_nq_mk,
            "diff": latest_nq.get("diff"),
            "diff_pct": latest_nq.get("diff_pct"),
            "is_positive": latest_nq.get("is_positive"),
            "open_diff": latest_nq.get("open_diff"),
            "open_diff_pct": latest_nq.get("open_diff_pct"),
            "is_above_open": latest_nq.get("is_above_open"),
            "status": "lookback",
        }

    # Live portfolio & option chain context (only meaningful for today; historical view shows live reference state)
    open_option_count = 0
    holding_underlying = False
    open_contract_syms: list[str] = []
    if coordinator is not None:
        pos_cache = getattr(coordinator, "_shared_positions_cache", None)
        if isinstance(pos_cache, tuple) and len(pos_cache) == 2 and isinstance(pos_cache[1], list):
            for p in pos_cache[1]:
                psym = str((p.get("symbol") if isinstance(p, dict) else getattr(p, "symbol", "")) or "").strip().upper()
                if not psym:
                    continue
                if len(psym) >= 12 and any(ch.isdigit() for ch in psym):
                    open_option_count += 1
                    open_contract_syms.append(psym)
                    if target_sym and psym.startswith(target_sym):
                        holding_underlying = True
        if position_monitor is not None and open_option_count == 0:
            try:
                open_option_count = int(getattr(position_monitor, "option_count", 0) or 0)
            except Exception:
                pass

    cooldown_remaining_sec = 0
    if is_today and option_buyer is not None and target_sym and cfg["cooldown_minutes"] > 0:
        try:
            last_buy_dt = (getattr(option_buyer, "last_buy_by_symbol", {}) or {}).get(target_sym)
            if last_buy_dt is not None:
                elapsed = (datetime.now(UTC) - as_utc(last_buy_dt)).total_seconds()
                rem = cfg["cooldown_minutes"] * 60.0 - elapsed
                if rem > 0:
                    cooldown_remaining_sec = int(math.ceil(rem))
        except Exception:
            cooldown_remaining_sec = 0

    cached_contract_info = None
    if coordinator is not None and target_sym and hasattr(coordinator, "latest_option_contract"):
        try:
            cached = coordinator.latest_option_contract(target_sym, max_age_seconds=cfg["max_contract_age_seconds"])
            if cached and isinstance(cached, dict):
                cp = cached.get("clean_payload") or {}
                c_raw = cached.get("contract") or {}
                c_sym = (
                    (c_raw.get("symbol") or c_raw.get("contract_symbol"))
                    if isinstance(c_raw, dict)
                    else str(c_raw or "")
                )
                bid = _opt_safe_float(c_raw.get("bid") if isinstance(c_raw, dict) else None, None)
                ask = _opt_safe_float(c_raw.get("ask") if isinstance(c_raw, dict) else None, None)
                spr_pct = None
                if bid is not None and ask is not None and bid > 0 and ask >= bid:
                    mid = (bid + ask) / 2.0
                    if mid > 0:
                        spr_pct = round(((ask - bid) / mid) * 100.0, 2)
                cached_contract_info = {
                    "contract": c_sym or None,
                    "source": cached.get("source"),
                    "bid": bid,
                    "ask": ask,
                    "spread_pct": spr_pct,
                    "delta": _opt_safe_float(c_raw.get("delta") if isinstance(c_raw, dict) else None, None),
                    "open_interest": c_raw.get("open_interest") if isinstance(c_raw, dict) else None,
                    "volume": c_raw.get("volume") if isinstance(c_raw, dict) else None,
                    "chain_contracts_count": len(cp.get("contracts") or []) if isinstance(cp, dict) else None,
                }
        except Exception:
            cached_contract_info = None

    timeline_intervals: list[tuple[str, float, Optional[float]]] = []
    sym_buy_min_epochs: set[float] = set()
    submitted_buy_min_epochs: set[float] = set()
    opt_hist = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if opt_hist is not None:
        try:
            with opt_hist._lock:
                hist_items = list(opt_hist.open_contracts.values()) + list(opt_hist.closed_contracts)
        except Exception:
            hist_items = []
        for item in hist_items:
            if not isinstance(item, dict) or item.get("dry_run"):
                continue
            p_meta = _ts_meta(item.get("purchased_at_utc") or item.get("purchased_minute_utc"))
            if p_meta is None:
                continue
            c_und = str(item.get("underlying") or "").strip().upper()
            if not c_und:
                c_con = str(item.get("contract") or "").strip().upper()
                c_und = _parse_occ_contract(c_con)[1] or c_con
            s_meta = _ts_meta(item.get("sold_at_utc"))
            timeline_intervals.append((c_und, p_meta[0], s_meta[0] if s_meta is not None else None))
            if target_sym and c_und == target_sym:
                sym_buy_min_epochs.add(p_meta[0])
                submitted_buy_min_epochs.add(p_meta[0])

    for ev in date_buy_events:
        b_meta = _ts_meta(_trade_event_ts(ev))
        if b_meta is not None:
            submitted_buy_min_epochs.add(b_meta[0])
            if not ev.get("canceled"):
                sym_buy_min_epochs.add(b_meta[0])

    if is_today and option_buyer is not None and target_sym:
        try:
            lb_dt = (getattr(option_buyer, "last_buy_by_symbol", {}) or {}).get(target_sym)
            lb_meta = _ts_meta(lb_dt)
            if lb_meta is not None:
                sym_buy_min_epochs.add(lb_meta[0])
        except Exception:
            pass

    portfolio_ctx = {
        "symbol": target_sym,
        "open_option_count": open_option_count,
        "max_open_contracts": cfg["max_open_contracts"],
        "holding_this_underlying": holding_underlying,
        "allow_duplicate_underlying": cfg["allow_duplicate_underlying"],
        "cooldown_remaining_sec": cooldown_remaining_sec,
        "cached_contract": cached_contract_info,
        "has_timeline": bool(timeline_intervals),
        "timeline_intervals": tuple(timeline_intervals),
        "sym_buy_min_epochs": tuple(sorted(sym_buy_min_epochs)),
        "submitted_buy_min_epochs": frozenset(submitted_buy_min_epochs),
    }

    evaluated_bars: list[dict[str, Any]] = []
    for idx, bar in enumerate(enriched_bars):
        mk = _minute_iso_key(bar.get("timestamp"))
        log_rec = log_by_minute.get(mk) if mk else None
        if bar.get("rsi_30d") is None and log_rec is not None:
            log_r30 = _opt_safe_float(log_rec.get("rsi_30d"), None)
            if log_r30 is not None:
                bar["rsi_30d"] = log_r30
        eval_res = _evaluate_bar_gates(
            bar,
            bars=enriched_bars,
            idx=idx,
            cfg=cfg,
            nq_prev_close=nq_prev_close,
            nq_open_price=nq_open_price,
            nq_minute_map=nq_minute_map,
            nq_live_status=nq_live_status,
            is_today=is_today,
            portfolio_ctx=portfolio_ctx,
            log_rec=log_rec,
        )
        out_bar = {
            **bar,
            "gates": eval_res["gates"],
            "passed_count": eval_res["passed_count"],
            "close_count": eval_res["close_count"],
            "fail_count": eval_res["fail_count"],
            "total_enabled": eval_res["total_enabled"],
            "disabled_count": eval_res["disabled_count"],
            "na_count": eval_res["na_count"],
            "total_gates": eval_res["total_gates"],
            "overall_status": eval_res["overall_status"],
            "composite_reason": eval_res["composite_reason"],
            "nasdaq_diff_pct": eval_res["nasdaq_diff_pct"],
            "nasdaq_open_diff_pct": eval_res["nasdaq_open_diff_pct"],
            "logged_decision": log_rec.get("decision") if log_rec else None,
            "logged_reason": log_rec.get("reason") if log_rec else None,
            "logged_contract": log_rec.get("contract") if log_rec else None,
            "logged_cadence": log_rec.get("cadence") if log_rec else None,
        }
        evaluated_bars.append(out_bar)

    # Ensure every logged QUALIFIED_SUBMITTED / QUALIFIED_DRY_RUN / ORDER_SUBMITTED buy
    # on sel_date is surfaced in date_buy_events (e.g., if order wasn't filled yet or canceled),
    # and include logged SELL submissions/exits if not already present in date_sell_events.
    seen_buy_mins: set[str] = set()
    for ev in date_buy_events:
        for k_fld in ("trigger_minute_utc", "minute_utc", "executed_at_utc", "timestamp"):
            mk_ev = _minute_iso_key(ev.get(k_fld))
            if mk_ev:
                seen_buy_mins.add(mk_ev)
    for b in evaluated_bars:
        dec_u = str(b.get("logged_decision") or "").upper()
        if any(tok in dec_u for tok in ("QUALIFIED_SUBMITTED", "QUALIFIED_DRY_RUN", "ORDER_SUBMITTED", "DRY_RUN_ORDER")):
            mk_b = _minute_iso_key(b.get("timestamp"))
            if mk_b and mk_b not in seen_buy_mins:
                seen_buy_mins.add(mk_b)
                date_buy_events.append(
                    {
                        "symbol": target_sym,
                        "timestamp": b.get("timestamp") or mk_b,
                        "minute_utc": mk_b,
                        "executed_at_utc": b.get("timestamp") or mk_b,
                        "trigger_minute_utc": mk_b,
                        "contract": b.get("logged_contract"),
                        "qty": cfg.get("qty") or 1,
                        "order_id": None,
                        "reason": b.get("logged_reason") or dec_u,
                        "decision": dec_u,
                        "rsi": _opt_safe_float(b.get("rsi"), None),
                        "dry_run": "DRY_RUN" in dec_u,
                        "submitted_only": True,
                    }
                )

    if target_sym:
        try:
            sell_scan = read_option_analysis_logs(
                limit_per_file=50000,
                max_total_entries=1500,
                stream_filter="SELL",
                exact_symbol=target_sym,
                start_epoch=day_start_ep,
                stop_epoch=day_stop_ep,
            )
            seen_sell_mins: set[str] = set()
            for ev in date_sell_events:
                for k_fld in ("trigger_minute_utc", "minute_utc", "executed_at_utc", "timestamp"):
                    mk_ev = _minute_iso_key(ev.get(k_fld))
                    if mk_ev:
                        seen_sell_mins.add(mk_ev)
            for rec in sell_scan.get("entries") or []:
                s_ts = rec.get("timestamp") or rec.get("minute")
                if _date_key_in_display_tz(s_ts) != sel_date:
                    continue
                dec_u = str(rec.get("decision") or "").upper()
                if not any(tok in dec_u for tok in ("SUBMITTED", "DRY_RUN", "EXECUTED", "SOLD", "CLOSED")):
                    continue
                mk_s = _minute_iso_key(rec.get("minute") or rec.get("timestamp"))
                if mk_s and mk_s not in seen_sell_mins:
                    seen_sell_mins.add(mk_s)
                    date_sell_events.append(
                        {
                            "symbol": target_sym,
                            "timestamp": s_ts or mk_s,
                            "minute_utc": mk_s,
                            "executed_at_utc": s_ts or mk_s,
                            "trigger_minute_utc": mk_s,
                            "contract": rec.get("contract"),
                            "qty": cfg.get("qty") or 1,
                            "order_id": None,
                            "reason": rec.get("reason") or dec_u,
                            "decision": dec_u,
                            "dry_run": "DRY_RUN" in dec_u,
                            "submitted_only": True,
                        }
                    )
        except Exception:
            pass

    date_buy_events.sort(key=lambda e: str(_trade_event_ts(e) or ""))
    date_sell_events.sort(key=lambda e: str(_trade_event_ts(e) or ""))

    portfolio_state = {
        "open_option_count": open_option_count,
        "max_open_contracts": cfg["max_open_contracts"],
        "holding_this_underlying": holding_underlying,
        "allow_duplicate_underlying": cfg["allow_duplicate_underlying"],
        "cooldown_remaining_sec": cooldown_remaining_sec,
        "open_contract_symbols": open_contract_syms[:12],
        "cached_contract": cached_contract_info,
        "buyer_status": getattr(option_buyer, "last_status", None) if option_buyer is not None else None,
        "buyer_mode": getattr(option_buyer, "mode", None) if option_buyer is not None else None,
    }

    return {
        "symbol": target_sym,
        "is_sqqq_view": bool(is_sqqq),
        "available_symbols": symbols,
        "today_date": today_date,
        "default_date": default_date,
        "selected_date": sel_date,
        "is_today": is_today,
        "log_only_fallback": log_only_fallback,
        "available_dates": available_dates,
        "provider": hist_payload.get("provider"),
        "total_bars": len(evaluated_bars),
        "returned_bars": len(evaluated_bars),
        "max_history_bars": hist_payload.get("max_history_bars", _cfg.KINEMATICS_HISTORY_MAX_BARS),
        "buy_config": cfg,
        "nasdaq_market": effective_nq_market,
        "portfolio_state": portfolio_state,
        "history": evaluated_bars,
        "buy_events": date_buy_events,
        "sell_events": date_sell_events,
        "cancel_events": date_cancel_events,
        "recent_buy_logs": date_logs[:80],
    }


def build_visualize_sqqq_payload(
    coordinator: Any,
    symbol: Optional[str] = None,
    *,
    history_limit: int = 240,
    include_live_ticks: bool = False,
    option_buyer: Any = None,
    position_monitor: Any = None,
    target_date: Optional[str] = None,
    dates_only: bool = False,
) -> dict[str, Any]:
    """Assemble dedicated ``Visualize SQQQ`` telemetry & ``[sqqq_buyer]`` inverse gate breakdown."""
    return build_visualize_buy_payload(
        coordinator,
        symbol=symbol,
        history_limit=history_limit,
        include_live_ticks=include_live_ticks,
        option_buyer=option_buyer,
        position_monitor=position_monitor,
        target_date=target_date,
        dates_only=dates_only,
        sqqq_mode=True,
    )
