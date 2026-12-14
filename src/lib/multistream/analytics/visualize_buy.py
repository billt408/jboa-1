"""Modular minute-by-minute Buy-Side Gate Visualizer & Proximity Analyzer.

Self-contained analytics helper for the ``Visualize Buy`` modal. Reads existing
``parms.ini`` settings via ``lib.multistream.config`` without introducing or
modifying any configuration parameters, and evaluates every minute bar against
live ``[option_buyer]``, ``[general]``, and ``[kinematics]`` entry gates so
operators can see which parameters are enabled, passing, close, or blocking.
"""

from __future__ import annotations

import json
import math
import re
from datetime import datetime
from typing import Any, Optional

from lib.multistream import config as _cfg
from lib.multistream.analytics.kinematics_snapshot import build_symbol_kinematics_history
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
    minute_utc,
)

__all__ = ["build_visualize_buy_payload"]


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


def _minute_iso_key(raw_ts: Any) -> Optional[str]:
    if not raw_ts:
        return None
    dt = _opt_parse_utc(str(raw_ts))
    if dt is None:
        return None
    return minute_utc(as_utc(dt)).isoformat()


def _display_tz():
    return getattr(_cfg, "DISPLAY_TZ", None) or MARKET_TZ


def _date_key_in_display_tz(raw_ts: Any) -> Optional[str]:
    if not raw_ts:
        return None
    dt = _opt_parse_utc(str(raw_ts))
    if dt is None:
        return None
    return as_utc(dt).astimezone(_display_tz()).strftime("%Y-%m-%d")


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


def _build_buy_config_payload() -> dict[str, Any]:
    """Snapshot active buy-related parms.ini values with zero schema additions."""
    return {
        "parms_snapshot_id": str(getattr(_cfg, "_ACTIVE_PARMS_SNAPSHOT_ID", "") or ""),
        # [option_buyer]
        "enabled": bool(_cfg.OPTION_BUY_ENABLED),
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
        "entry_window_start_et": str(_cfg.OPTION_BUY_ENTRY_WINDOW_START_ET or "").strip(),
        "entry_window_end_et": str(_cfg.OPTION_BUY_ENTRY_WINDOW_END_ET or "").strip(),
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
        # [general] buy gates
        "nasdaq_must_be_positive": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
        "nasdaq_symbol": str(_cfg.NASDAQ_SYMBOL or "QQQ"),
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
    cur_dt = _opt_parse_utc(bars[idx].get("timestamp"))
    if cur_dt is None:
        return None
    cur_m = minute_utc(as_utc(cur_dt))
    for j in range(idx - 1, -1, -1):
        prev_dt = _opt_parse_utc(bars[j].get("timestamp"))
        if prev_dt is None:
            continue
        prev_m = minute_utc(as_utc(prev_dt))
        diff_min = (cur_m - prev_m).total_seconds() / 60.0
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


def _build_nasdaq_minute_map(
    coordinator: Any,
    nq_symbol: str,
    *,
    target_date: Optional[str] = None,
    date_logs: Optional[list[dict[str, Any]]] = None,
) -> tuple[Optional[float], dict[str, dict[str, Any]]]:
    """Return (prev_close, {minute_iso: {close, prev_close, diff, diff_pct, is_positive}}) for NASDAQ proxy.

    Combines persisted ``logs/minute-summary-*.jsonl`` snapshots, persisted
    ``logs/nasdaq/*.log`` tracker output (``NASDAQ_MINUTE`` / ``NASDAQ_PREV_CLOSE``),
    and live in-memory ``nasdaq_tracker`` / ``kinematics_history`` state.
    """
    nq_sym = str(nq_symbol or "QQQ").strip().upper() or "QQQ"
    prev_close: Optional[float] = None
    minute_map: dict[str, dict[str, Any]] = {}
    nq_close_by_min: dict[str, float] = {}

    day_start_ep: Optional[float] = None
    if target_date:
        day_start_ep, _ = _date_bounds_utc_epoch(target_date)

    log_root = getattr(_cfg, "LOG_ROOT", None)
    prio_order = tuple(str(x).upper() for x in (getattr(_cfg, "PROVIDER_PRIORITY", None) or ()))

    # 1. Persisted minute-summary-*.jsonl files (contain full nasdaq_market block per minute)
    if log_root is not None and log_root.exists() and log_root.is_dir():
        for p in sorted(log_root.glob("minute-summary-*.jsonl")):
            try:
                if not p.is_file():
                    continue
                if day_start_ep is not None and p.stat().st_mtime < (day_start_ep - 60.0):
                    continue
                with open(p, "r", encoding="utf-8", errors="replace") as fh:
                    for raw in fh:
                        line = raw.strip()
                        if not line:
                            continue
                        try:
                            rec = json.loads(line)
                        except Exception:
                            continue
                        mk = _minute_iso_key(
                            rec.get("minute_start_utc") or rec.get("minute_utc") or rec.get("minute")
                        )
                        if not mk:
                            continue
                        if target_date and _date_key_in_display_tz(mk) != target_date:
                            continue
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
                                cl = _opt_safe_float(nq_block.get("current_price"), None)
                                diff = _opt_safe_float(nq_block.get("diff"), None)
                                dpct = _opt_safe_float(nq_block.get("diff_pct"), None)
                                is_pos = (
                                    nq_block.get("is_positive")
                                    if isinstance(nq_block.get("is_positive"), bool)
                                    else None
                                )
                                if pc is not None and pc > 0:
                                    prev_close = pc
                                if diff is None and cl is not None and pc is not None and pc > 0:
                                    diff = cl - pc
                                    dpct = (diff / pc) * 100.0
                                if is_pos is None and diff is not None:
                                    is_pos = diff > 0.0
                                if diff is not None or is_pos is not None or cl is not None:
                                    minute_map[mk] = {
                                        "close": round(cl, 4) if cl is not None else None,
                                        "prev_close": round(pc, 4) if pc is not None else None,
                                        "diff": round(diff, 4) if diff is not None else None,
                                        "diff_pct": round(dpct, 3) if dpct is not None else None,
                                        "is_positive": is_pos,
                                    }
                        syms_block = rec.get("symbols")
                        if isinstance(syms_block, dict) and nq_sym in syms_block:
                            cl_s = _extract_sym_close_from_summary(syms_block.get(nq_sym), prio_order)
                            if cl_s is not None:
                                nq_close_by_min[mk] = cl_s
            except OSError:
                continue

        # 2. Persisted logs/nasdaq/*.log files written by NasdaqMarketTracker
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
                    with open(p, "r", encoding="utf-8", errors="replace") as fh:
                        for raw in fh:
                            if "NASDAQ_MINUTE" not in raw and "NASDAQ_PREV_CLOSE" not in raw:
                                continue
                            kv = dict(_KV_TOKEN_RE.findall(raw))
                            if str(kv.get("symbol") or "").strip().upper() != nq_sym:
                                continue
                            if "NASDAQ_PREV_CLOSE" in raw:
                                if not target_date or kv.get("date") == target_date:
                                    pc = _opt_safe_float(kv.get("prev_close"), None)
                                    if pc is not None and pc > 0:
                                        prev_close = pc
                                continue
                            if "NASDAQ_MINUTE" in raw:
                                mk = _minute_iso_key(kv.get("minute"))
                                if not mk:
                                    continue
                                if target_date:
                                    mk_day = _date_key_in_display_tz(mk)
                                    if mk_day != target_date and kv.get("date") != target_date:
                                        continue
                                pc = _opt_safe_float(kv.get("prev_close"), None)
                                cl = _opt_safe_float(kv.get("current"), None)
                                diff = _opt_safe_float(kv.get("diff"), None)
                                dpct_raw = str(kv.get("diff_pct") or "").rstrip("%")
                                dpct = _opt_safe_float(dpct_raw, None)
                                pos_s = str(kv.get("positive") or "").strip().lower()
                                is_pos = True if pos_s == "true" else (False if pos_s == "false" else None)
                                if pc is not None and pc > 0:
                                    prev_close = pc
                                if diff is None and cl is not None and pc is not None and pc > 0:
                                    diff = cl - pc
                                    if dpct is None:
                                        dpct = (diff / pc) * 100.0
                                if is_pos is None and diff is not None:
                                    is_pos = diff > 0.0
                                if diff is not None or is_pos is not None or cl is not None:
                                    prev_entry = minute_map.get(mk) or {}
                                    minute_map[mk] = {
                                        "close": round(cl, 4) if cl is not None else prev_entry.get("close"),
                                        "prev_close": round(pc, 4) if pc is not None else prev_entry.get("prev_close"),
                                        "diff": round(diff, 4) if diff is not None else prev_entry.get("diff"),
                                        "diff_pct": round(dpct, 3) if dpct is not None else prev_entry.get("diff_pct"),
                                        "is_positive": is_pos if is_pos is not None else prev_entry.get("is_positive"),
                                    }
                except OSError:
                    continue

    # 3. Live in-memory nasdaq_tracker (scoped to target_date when specified)
    nq_tracker = getattr(coordinator, "nasdaq_tracker", None) if coordinator is not None else None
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
                    mk_live = _minute_iso_key(live_snap.get("current_minute_utc"))
                    cl_live = _opt_safe_float(live_snap.get("current_price"), None)
                    diff_live = _opt_safe_float(live_snap.get("diff"), None)
                    dpct_live = _opt_safe_float(live_snap.get("diff_pct"), None)
                    pos_live = live_snap.get("is_positive") if isinstance(live_snap.get("is_positive"), bool) else None
                    if mk_live and (diff_live is not None or pos_live is not None) and mk_live not in minute_map:
                        minute_map[mk_live] = {
                            "close": round(cl_live, 4) if cl_live is not None else None,
                            "prev_close": round(prev_close, 4) if prev_close is not None else None,
                            "diff": round(diff_live, 4) if diff_live is not None else None,
                            "diff_pct": round(dpct_live, 3) if dpct_live is not None else None,
                            "is_positive": pos_live if pos_live is not None else (diff_live > 0.0 if diff_live is not None else None),
                        }
        except Exception:
            pass

    # Fallback: extract prev_close from matched OPTION_BUY_ANALYSIS logs if still missing
    if prev_close is None and date_logs:
        for rec in date_logs:
            m = _REASON_PREV_CLOSE_RE.search(str(rec.get("reason") or ""))
            if m:
                pc_r = _opt_safe_float(m.group(1), None)
                if pc_r is not None and pc_r > 0:
                    prev_close = pc_r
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
            mk = _minute_iso_key(h.get("timestamp"))
            cl = _opt_safe_float(h.get("close"), None)
            if mk and cl is not None and mk not in nq_close_by_min:
                nq_close_by_min[mk] = cl

    for mk, cl in nq_close_by_min.items():
        if mk in minute_map and minute_map[mk].get("diff") is not None:
            continue
        diff = (cl - prev_close) if (prev_close is not None and prev_close > 0) else None
        dpct = ((diff / prev_close) * 100.0) if (diff is not None and prev_close) else None
        if diff is not None:
            minute_map[mk] = {
                "close": round(cl, 4),
                "prev_close": round(prev_close, 4),
                "diff": round(diff, 4),
                "diff_pct": round(dpct, 3) if dpct is not None else None,
                "is_positive": diff > 0.0,
            }

    return prev_close, minute_map


def _evaluate_bar_gates(
    bar: dict[str, Any],
    *,
    bars: list[dict[str, Any]],
    idx: int,
    cfg: dict[str, Any],
    nq_prev_close: Optional[float],
    nq_minute_map: dict[str, dict[str, Any]],
    nq_live_status: Optional[dict[str, Any]],
    is_today: bool = True,
    portfolio_ctx: Optional[dict[str, Any]] = None,
    log_rec: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Evaluate all 8 buy-side gates for one minute bar and report PASS/CLOSE/FAIL/DISABLED/N/A."""
    ts_raw = bar.get("timestamp")
    min_key = _minute_iso_key(ts_raw)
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

    # 1. Entry Time Window (US/Eastern)
    win_start = cfg["entry_window_start_et"]
    win_end = cfg["entry_window_end_et"]
    has_win = bool(win_start or win_end)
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
        win_ok, win_reject = _is_within_entry_window_et(ts_raw, win_start, win_end)
        et_clock = "--"
        et_mod = None
        dt = _opt_parse_utc(ts_raw)
        if dt is not None:
            et_dt = as_utc(dt).astimezone(MARKET_TZ)
            et_clock = et_dt.strftime("%H:%M ET")
            et_mod = et_dt.hour * 60 + et_dt.minute
        if win_ok:
            gates["entry_window"] = {
                "enabled": True,
                "status": "PASS",
                "proximity_pct": 100,
                "actual": et_clock,
                "target": f"{win_start or '*'}..{win_end or '*'} ET",
                "detail": f"{et_clock} inside [{win_start or '*'}..{win_end or '*'}]",
            }
        else:
            start_m = _parse_hhmm_minutes(win_start)
            close_to_win = bool(et_mod is not None and start_m is not None and 0 < (start_m - et_mod) <= 15)
            gates["entry_window"] = {
                "enabled": True,
                "status": "CLOSE" if close_to_win else "FAIL",
                "proximity_pct": 75 if close_to_win else 0,
                "actual": et_clock,
                "target": f"{win_start or '*'}..{win_end or '*'} ET",
                "detail": win_reject or f"Outside {win_start or '*'}..{win_end or '*'} ET",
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

    if not nq_on:
        gates["nasdaq"] = {
            "enabled": False,
            "status": "DISABLED",
            "proximity_pct": 100,
            "actual": nq_act_str,
            "target": f"{nq_sym} > prev_close (off)",
            "detail": f"Disabled (nasdaq_must_be_positive=false · {nq_sym} {nq_act_str}{nq_px_ctx})",
        }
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

    # 7. Portfolio Caps, Cooldown & Order Sizing (GATE 7)
    p_ctx = portfolio_ctx or {}
    open_n = int(p_ctx.get("open_option_count") or 0)
    max_open = max(1, int(cfg.get("max_open_contracts") or 1))
    cd_rem = int(p_ctx.get("cooldown_remaining_sec") or 0) if is_today else 0
    dup_blocked = bool(
        is_today
        and not cfg.get("allow_duplicate_underlying")
        and p_ctx.get("holding_this_underlying")
    )
    cap_blocked = bool(is_today and open_n >= max_open)
    log_dec_u = str((log_rec or {}).get("decision") or "").upper()
    log_reason_l = str((log_rec or {}).get("reason") or "").lower()
    port_log_reject = (
        ("REJECTED" in log_dec_u or "SKIPPED" in log_dec_u)
        and any(tok in log_reason_l for tok in ("cooldown", "max_open", "duplicate", "max_buys_per_minute", "position_cap"))
    )
    if port_log_reject:
        gates["portfolio"] = {
            "enabled": True,
            "status": "FAIL",
            "proximity_pct": 15,
            "actual": "blocked",
            "target": f"open<{max_open}, cd=0",
            "detail": f"Log blocked: {(log_rec or {}).get('reason')}",
        }
        reason_tokens.append(str((log_rec or {}).get("reason")))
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
        }
        reason_tokens.append("portfolio_limit(" + ",".join(why) + ")")
    else:
        port_close = is_today and open_n == max_open - 1
        gates["portfolio"] = {
            "enabled": True,
            "status": "CLOSE" if port_close else "PASS",
            "proximity_pct": 80 if port_close else 100,
            "actual": f"{open_n}/{max_open} open" if is_today else f"cap {max_open}",
            "target": f"open<{max_open}",
            "detail": f"open={open_n}/{max_open}, cooldown={cfg['cooldown_minutes']}m, qty={cfg['qty']}",
        }

    # 8. Option Strike Selection, Spread & Liquidity (GATE 8)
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
        }
        reason_tokens.append(str((log_rec or {}).get("reason")))
    elif is_today and spr_pct is not None and max_spr > 0:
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
        }
    else:
        gates["contract_sel"] = {
            "enabled": True,
            "status": "PASS",
            "proximity_pct": 100,
            "actual": cfg["contract_selection_mode"] or "plus2_otm",
            "target": f"spread <= {max_spr:.1f}%",
            "detail": f"mode={cfg['contract_selection_mode']}, max_spread={max_spr:.1f}%, max_trade=${float(cfg['max_single_trade_dollars']):.0f}",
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
) -> dict[str, Any]:
    """Assemble buy-gate config, available lookback dates, and date-scoped minute telemetry."""
    cfg = _build_buy_config_payload()
    symbols = list(getattr(coordinator, "symbols", []) or []) if coordinator is not None else []
    target_sym = str(symbol or "").strip().upper()
    if not target_sym and symbols:
        target_sym = str(symbols[0]).strip().upper()

    today_date = datetime.now(_display_tz()).strftime("%Y-%m-%d")
    clean_target_date = _normalize_target_date(target_date)
    max_hist_cap = max(2, int(_cfg.KINEMATICS_HISTORY_MAX_BARS or 2400))
    cap = max(2, min(max_hist_cap, int(history_limit or 240)))

    # Fetch full in-memory history window first so date discovery & historical lookback
    # retain earlier sessions (e.g. Friday 12/11 viewed on Sunday 12/13).
    hist_payload = (
        build_symbol_kinematics_history(
            coordinator,
            target_sym,
            history_limit=max_hist_cap,
            include_live_ticks=bool(include_live_ticks and (clean_target_date is None or clean_target_date == today_date)),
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
    for pt in all_bars_raw:
        dk = _date_key_in_display_tz(pt.get("timestamp"))
        if dk:
            bar_counts_by_date[dk] = bar_counts_by_date.get(dk, 0) + 1

    buy_ev_counts_by_date: dict[str, int] = {}
    for ev in all_buy_events:
        dk = _date_key_in_display_tz(_trade_event_ts(ev))
        if dk:
            buy_ev_counts_by_date[dk] = buy_ev_counts_by_date.get(dk, 0) + 1

    all_symbol_logs: list[dict[str, Any]] = []
    log_counts_by_date: dict[str, int] = {}
    if target_sym:
        try:
            logs_scan = read_option_analysis_logs(
                limit_per_file=50000,
                max_total_entries=3000,
                stream_filter="BUY",
                exact_symbol=target_sym,
            )
            all_symbol_logs = list(logs_scan.get("entries") or [])
            for rec in all_symbol_logs:
                dk = _date_key_in_display_tz(rec.get("timestamp") or rec.get("minute"))
                if dk:
                    log_counts_by_date[dk] = log_counts_by_date.get(dk, 0) + 1
        except Exception:
            all_symbol_logs = []
            log_counts_by_date = {}

    date_keys = set(bar_counts_by_date.keys()) | set(log_counts_by_date.keys()) | set(buy_ev_counts_by_date.keys())
    date_keys.add(today_date)
    available_dates = [
        {
            "date": dk,
            "label": _format_date_label(dk, dk == today_date),
            "bars_count": bar_counts_by_date.get(dk, 0),
            "logs_count": log_counts_by_date.get(dk, 0),
            "buy_events_count": buy_ev_counts_by_date.get(dk, 0),
            "is_today": (dk == today_date),
        }
        for dk in sorted(date_keys, reverse=True)
    ]

    default_date = today_date
    for d_info in available_dates:
        if d_info["bars_count"] > 0 or d_info["logs_count"] > 0:
            default_date = d_info["date"]
            break

    nq_tracker = getattr(coordinator, "nasdaq_tracker", None) if coordinator is not None else None
    nq_live_status = None
    if nq_tracker is not None and hasattr(nq_tracker, "get_status"):
        try:
            nq_live_status = nq_tracker.get_status()
        except Exception:
            nq_live_status = None

    if dates_only:
        return {
            "symbol": target_sym,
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

    # Filter bars, logs, and trade events strictly to selected_date
    date_bars = [
        pt for pt in all_bars_raw
        if _date_key_in_display_tz(pt.get("timestamp")) == sel_date
    ]
    date_logs = [
        rec for rec in all_symbol_logs
        if _date_key_in_display_tz(rec.get("timestamp") or rec.get("minute")) == sel_date
    ]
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

    nq_prev_close, nq_minute_map = _build_nasdaq_minute_map(
        coordinator,
        cfg["nasdaq_symbol"],
        target_date=sel_date,
        date_logs=date_logs,
    )

    effective_nq_market = nq_live_status
    if not is_today and nq_minute_map:
        latest_nq_mk = sorted(nq_minute_map.keys())[-1]
        latest_nq = nq_minute_map[latest_nq_mk]
        effective_nq_market = {
            "symbol": cfg["nasdaq_symbol"],
            "gate_enabled": bool(cfg["nasdaq_must_be_positive"]),
            "trading_date": sel_date,
            "prev_close": latest_nq.get("prev_close") if latest_nq.get("prev_close") is not None else nq_prev_close,
            "current_price": latest_nq.get("close"),
            "current_minute_utc": latest_nq_mk,
            "diff": latest_nq.get("diff"),
            "diff_pct": latest_nq.get("diff_pct"),
            "is_positive": latest_nq.get("is_positive"),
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

    portfolio_ctx = {
        "open_option_count": open_option_count,
        "max_open_contracts": cfg["max_open_contracts"],
        "holding_this_underlying": holding_underlying,
        "allow_duplicate_underlying": cfg["allow_duplicate_underlying"],
        "cooldown_remaining_sec": cooldown_remaining_sec,
        "cached_contract": cached_contract_info,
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
