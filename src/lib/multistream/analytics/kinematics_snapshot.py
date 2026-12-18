"""Kinematics snapshot builders, trade-event overlays, and 1-minute PNG ChartCaptureManager.

Extracted from multiStreamRSI.py (Step 9 — Analytics & Web Server).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``.
"""

import asyncio
import logging
import math
import os
import queue
import threading
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from lib.multistream import config as _cfg
from lib.multistream.analytics.option_logs import (
    _OPTION_KV_KEY_RE,
    _normalize_option_log_record_tz,
    _parse_option_log_line,
)
from lib.multistream.chart_renderer import render_kinematics_chart_png
from lib.multistream.config import (
    _get_app_base_dir,
    _read_chart_capture_ini_enabled,
    update_chart_capture_ini,
)
from lib.multistream.indicators import (
    MinuteCandidate,
    classify_kinematic_regime,
    compute_kinematic_forecast,
    compute_smoothed_series,
)
from lib.multistream.occ_utils import (
    _opt_safe_float,
    _parse_occ_contract,
)
from lib.multistream.time_utils import (
    MARKET_TZ,
    MINUTE,
    UTC,
    _opt_parse_utc,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    extended_session,
    format_display_iso,
    minute_utc,
    regular_session,
    session_bounds,
)
from lib.multistream.trackers import _hist_minute_utc

__all__ = [
    "ChartCaptureManager",
    "_TRADE_LOG_EVENTS_CACHE",
    "_TRADE_LOG_EVENTS_LOCK",
    "_build_provider_entry_from_state",
    "_gather_symbol_trade_events",
    "_median_or_none",
    "_preview_pending_candidate_point",
    "_read_logged_submitted_trade_events",
    "_safe_symbol_folder",
    "_write_png_file_atomic",
    "build_kinematics_snapshot_data",
    "build_symbol_kinematics_history",
    "select_live_preview_kinematics_entry",
    "set_kinematics_runtime",
]

_PROVIDER_REGISTRY = {}


def set_kinematics_runtime(*, provider_registry=None) -> None:
    """Register shared PROVIDER_REGISTRY reference from multiStreamRSI.py."""
    global _PROVIDER_REGISTRY
    if provider_registry is not None:
        _PROVIDER_REGISTRY = provider_registry


def _get_provider_registry() -> dict:
    return _PROVIDER_REGISTRY if isinstance(_PROVIDER_REGISTRY, dict) else {}


def _finite_float(val):
    """Return finite float(val) or None for None/bool/NaN/Infinity/non-numeric."""
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) else None


def _safe_round(val, ndigits=2):
    num = _finite_float(val)
    if num is None:
        return None
    return round(num, ndigits)


def _snapshot_dict_items(mapping):
    """Copy mapping.items() defensively against concurrent dict mutations."""
    if not isinstance(mapping, dict):
        return []
    for _ in range(4):
        try:
            return list(mapping.items())
        except RuntimeError:
            continue
    try:
        return list(dict(mapping).items())
    except Exception:
        return []


def _snapshot_dict_keys(mapping):
    """Copy mapping.keys() defensively against concurrent dict mutations."""
    if not isinstance(mapping, dict):
        return []
    for _ in range(4):
        try:
            return list(mapping.keys())
        except RuntimeError:
            continue
    try:
        return list(dict(mapping).keys())
    except Exception:
        return []


def _snapshot_seq(seq):
    """Copy a sequence defensively against concurrent thread mutations."""
    if not seq:
        return []
    for _ in range(4):
        try:
            return list(seq)
        except RuntimeError:
            continue
    return []


def _median_or_none(vals):
    if not vals:
        return None
    clean = [v for v in (_finite_float(x) for x in vals) if v is not None]
    if not clean:
        return None
    s = sorted(clean)
    mid = len(s) // 2
    return s[mid] if len(s) % 2 != 0 else (s[mid - 1] + s[mid]) / 2.0


def _build_provider_entry_from_state(provider, symbol, cur, feed_status="LIVE"):
    if not isinstance(cur, dict):
        cur = {}
    pv_val = _finite_float(cur.get("price_velocity"))
    pa_val = _finite_float(cur.get("price_acceleration"))
    rv_val = _finite_float(cur.get("rsi_velocity"))
    ra_val = _finite_float(cur.get("rsi_acceleration"))
    regime = cur.get("regime")
    if not regime or regime == "neutral":
        regime = classify_kinematic_regime(
            rv_val,
            ra_val,
            pv_val,
            pa_val,
        )
    return {
        "provider": provider,
        "symbol": symbol,
        "close": _finite_float(cur.get("close")),
        "smoothed_close": _finite_float(cur.get("smoothed_close")),
        "rsi": _finite_float(cur.get("rsi")),
        "rsi_30d": _finite_float(cur.get("rsi_30d")),
        "price_velocity": pv_val,
        "price_velocity_pct": _finite_float(cur.get("price_velocity_pct")),
        "price_acceleration": pa_val,
        "smoothed_velocity": _finite_float(cur.get("smoothed_velocity")),
        "smoothed_acceleration": _finite_float(cur.get("smoothed_acceleration")),
        "rsi_velocity": rv_val,
        "rsi_acceleration": ra_val,
        "momentum_3m_pct": _finite_float(cur.get("momentum_3m_pct")),
        "projected_price_next": _finite_float(cur.get("projected_price_next")),
        "projected_delta": _finite_float(cur.get("projected_delta")),
        "projected_delta_pct": _finite_float(cur.get("projected_delta_pct")),
        "rsi_zone": cur.get("rsi_zone"),
        "forecast_direction": cur.get("forecast_direction"),
        "trading_action": cur.get("trading_action"),
        "crossover_signal": cur.get("crossover_signal"),
        "ema_slope": _finite_float(cur.get("ema_slope")),
        "regime": regime,
        "timestamp": cur.get("timestamp"),
        "tick_time_utc": cur.get("tick_time_utc"),
        "is_live_tick": bool(cur.get("is_live_tick")),
        "feed_status": feed_status,
    }


def _preview_pending_candidate_point(
    provider,
    hist,
    p_minute,
    cand,
    coordinator=None,
    symbol=None,
    tick_time_utc=None,
    is_live_tick=None,
):
    """Build a non-mutating live preview bar state from a pending MinuteCandidate."""
    curr_close = _finite_float(getattr(cand, "close", None))
    if provider == "TRADINGVIEW":
        curr_rsi = _finite_float(getattr(cand, "reported_rsi", None))
    else:
        curr_rsi = None
        if coordinator is not None and symbol and curr_close is not None:
            tracker = (getattr(coordinator, "trackers", None) or {}).get((provider, symbol))
            if tracker is not None and hasattr(tracker, "preview_rsi"):
                try:
                    curr_rsi = _finite_float(tracker.preview_rsi(curr_close))
                except Exception:
                    curr_rsi = None
        if curr_rsi is None and hist:
            curr_rsi = _finite_float(hist[-1].get("rsi"))
    curr_rsi_30d = None
    if (
        coordinator is not None
        and symbol
        and curr_close is not None
        and hasattr(coordinator, "_compute_rsi_30d")
    ):
        try:
            curr_rsi_30d = _finite_float(
                coordinator._compute_rsi_30d(
                    symbol, curr_close, ref_dt=p_minute
                )
            )
        except Exception:
            curr_rsi_30d = None
    if curr_rsi_30d is None and hist:
        curr_rsi_30d = _finite_float(hist[-1].get("rsi_30d"))

    price_velocity = None
    price_velocity_pct = None
    price_acceleration = None
    rsi_velocity = None
    rsi_acceleration = None
    momentum_3m_pct = None

    if curr_close is not None:
        prev_entry = next(
            (e for e in reversed(hist) if _finite_float(e.get("close")) is not None), None
        )
        if prev_entry is not None:
            prev_close = _finite_float(prev_entry.get("close"))
            if prev_close is not None:
                price_velocity = round(curr_close - prev_close, 4)
                if prev_close > 0:
                    price_velocity_pct = round(
                        ((curr_close - prev_close) / prev_close) * 100.0, 4
                    )
                prev_pv = _finite_float(prev_entry.get("price_velocity"))
                if prev_pv is not None:
                    price_acceleration = round(price_velocity - prev_pv, 4)
        valid_closes = [
            c_v for c_v in (_finite_float(e.get("close")) for e in hist) if c_v is not None
        ]
        if len(valid_closes) >= 3:
            c3m = valid_closes[-3]
            if c3m > 0:
                momentum_3m_pct = round(((curr_close - c3m) / c3m) * 100.0, 4)

    if curr_rsi is not None:
        prev_rsi_entry = next(
            (e for e in reversed(hist) if _finite_float(e.get("rsi")) is not None), None
        )
        if prev_rsi_entry is not None:
            prev_rsi_v = _finite_float(prev_rsi_entry.get("rsi"))
            if prev_rsi_v is not None:
                rsi_velocity = round(curr_rsi - prev_rsi_v, 4)
                prev_rv = _finite_float(prev_rsi_entry.get("rsi_velocity"))
                if prev_rv is not None:
                    rsi_acceleration = round(rsi_velocity - prev_rv, 4)

    smoothed_close = None
    smoothed_velocity = None
    smoothed_acceleration = None
    if curr_close is not None:
        close_series = [
            c_v
            for c_v in (_finite_float(e.get("close")) for e in hist[-120:])
            if c_v is not None
        ] + [curr_close]
        smoothed_vals = compute_smoothed_series(close_series)
        if smoothed_vals:
            s_last = _finite_float(smoothed_vals[-1])
            if s_last is not None:
                smoothed_close = round(s_last, 4)
                s_prev = _finite_float(smoothed_vals[-2]) if len(smoothed_vals) >= 2 else None
                if s_prev is not None:
                    smoothed_velocity = round(s_last - s_prev, 4)
                    s_prev2 = _finite_float(smoothed_vals[-3]) if len(smoothed_vals) >= 3 else None
                    if s_prev2 is not None:
                        prev_smoothed_vel = s_prev - s_prev2
                        smoothed_acceleration = round(smoothed_velocity - prev_smoothed_vel, 4)

    prev_vel_for_cross = None
    prev_acc_for_cross = None
    if hist:
        prev_hist = next(
            (
                e
                for e in reversed(hist)
                if e.get("smoothed_velocity") is not None
                or e.get("price_velocity") is not None
            ),
            None,
        )
        if prev_hist is not None:
            prev_vel_for_cross = (
                prev_hist.get("smoothed_velocity")
                if prev_hist.get("smoothed_velocity") is not None
                else prev_hist.get("price_velocity")
            )
            prev_acc_for_cross = (
                prev_hist.get("smoothed_acceleration")
                if prev_hist.get("smoothed_acceleration") is not None
                else prev_hist.get("price_acceleration")
            )

    active_pv = smoothed_velocity if smoothed_velocity is not None else price_velocity
    active_pa = (
        smoothed_acceleration
        if smoothed_acceleration is not None
        else price_acceleration
    )
    forecast = compute_kinematic_forecast(
        curr_close,
        active_pv,
        active_pa,
        curr_rsi,
        prev_velocity=prev_vel_for_cross,
        prev_acceleration=prev_acc_for_cross,
    )
    regime = classify_kinematic_regime(
        rsi_velocity,
        rsi_acceleration,
        active_pv,
        active_pa,
    )
    raw_tick_ts = tick_time_utc if tick_time_utc is not None else getattr(cand, "event_time", None)
    if raw_tick_ts is not None:
        try:
            tick_ts_iso = as_utc(raw_tick_ts).isoformat()
        except Exception:
            tick_ts_iso = str(raw_tick_ts)
    else:
        tick_ts_iso = p_minute.isoformat() if hasattr(p_minute, "isoformat") else str(p_minute)
    eff_is_live_tick = bool(getattr(cand, "kind", None) == "tick") if is_live_tick is None else bool(is_live_tick)

    return {
        "minute": p_minute,
        "timestamp": (
            p_minute.isoformat() if hasattr(p_minute, "isoformat") else str(p_minute)
        ),
        "tick_time_utc": tick_ts_iso,
        "close": curr_close,
        "smoothed_close": smoothed_close,
        "rsi": curr_rsi,
        "rsi_30d": curr_rsi_30d,
        "price_velocity": price_velocity,
        "price_velocity_pct": price_velocity_pct,
        "price_acceleration": price_acceleration,
        "smoothed_velocity": smoothed_velocity,
        "smoothed_acceleration": smoothed_acceleration,
        "rsi_velocity": rsi_velocity,
        "rsi_acceleration": rsi_acceleration,
        "momentum_3m_pct": momentum_3m_pct,
        "projected_price_next": forecast["projected_price_next"],
        "projected_delta": forecast["projected_delta"],
        "projected_delta_pct": forecast["projected_delta_pct"],
        "rsi_zone": forecast["rsi_zone"],
        "forecast_direction": forecast["forecast_direction"],
        "trading_action": forecast["trading_action"],
        "crossover_signal": forecast["crossover_signal"],
        "regime": regime,
        "is_live_tick": eff_is_live_tick,
    }


def _resolve_live_preview_candidate(
    provider, symbol, hist, pending_pair, live_quote_entry, include_live_ticks
):
    """Select the freshest non-mutating preview candidate for (provider, symbol).

    In 1m mode (include_live_ticks=False), live_quote_entry is ignored so 1m snapshots
    and PNG chart captures retain exact legacy bar semantics.
    In 5s mode (include_live_ticks=True), whichever of the pending MinuteCandidate or
    DXLink live_quote_entry has the newer event timestamp strictly after the last
    finalized history minute wins.
    """
    last_hist_min = _hist_minute_utc(hist[-1]) if hist else None

    cand_a = None
    if pending_pair is not None:
        p_min, p_cand = pending_pair
        is_newer = last_hist_min is None or p_min > last_hist_min
        should_preview = bool(include_live_ticks) or p_cand.kind != "tick" or not hist
        if is_newer and should_preview:
            p_ev_dt = as_utc(getattr(p_cand, "event_time", None) or p_min)
            cand_a = (p_min, p_cand, p_ev_dt, bool(getattr(p_cand, "kind", None) == "tick"))

    cand_b = None
    if include_live_ticks and isinstance(live_quote_entry, dict):
        q_min = live_quote_entry.get("minute_utc")
        q_ev = live_quote_entry.get("event_time")
        q_px = live_quote_entry.get("price")
        if q_min is not None and q_ev is not None and q_px is not None:
            q_min_utc = as_utc(q_min)
            q_ev_utc = as_utc(q_ev)
            if last_hist_min is None or q_min_utc > last_hist_min:
                q_recv_utc = as_utc(live_quote_entry.get("received_at") or q_ev_utc)
                q_cand = MinuteCandidate(
                    close=float(q_px),
                    source=f"dxlink_{live_quote_entry.get('source_kind', 'quote')}",
                    kind="tick",
                    event_time=q_ev_utc,
                    received_at=q_recv_utc,
                )
                cand_b = (q_min_utc, q_cand, q_ev_utc, True)

    if cand_a is not None and cand_b is not None:
        if cand_b[0] > cand_a[0]:
            return cand_b
        if cand_b[0] == cand_a[0] and cand_b[2] >= cand_a[2]:
            return cand_b
        return cand_a
    return cand_b or cand_a


def select_live_preview_kinematics_entry(
    coordinator, symbol, *, max_quote_age_seconds=90.0
):
    """Return (provider, entry, recent_history, is_live_preview) using non-mutating live ticks.

    Combines pending 1m candidates and fresh sub-minute quotes without mutating SessionRSI
    or kinematics_history, ranked with _kinematics_entry_rank in provider priority order.
    """
    from lib.multistream.execution.position_monitor import (
        _has_complete_kinematics,
        _kinematics_entry_rank,
    )

    sym = str(symbol or "").strip().upper()
    if coordinator is None or not sym:
        return None, None, [], False

    latest_pending = {}
    for (p_prov, p_sym, p_min), p_cand in _snapshot_dict_items(
        getattr(coordinator, "pending", None)
    ):
        if str(p_sym or "").strip().upper() != sym:
            continue
        existing = latest_pending.get(p_prov)
        if existing is None or p_min > existing[0]:
            latest_pending[p_prov] = (p_min, p_cand)

    live_quotes_map = (
        coordinator.get_all_live_quotes(
            symbol=sym, max_age_seconds=max_quote_age_seconds
        )
        if hasattr(coordinator, "get_all_live_quotes")
        else {}
    )

    kin_hist_map = getattr(coordinator, "kinematics_history", None) or {}
    providers = list(
        dict.fromkeys(
            [
                p
                for (p, s) in _snapshot_dict_keys(kin_hist_map)
                if s == sym
            ]
            + list(latest_pending.keys())
            + [p for (p, s) in live_quotes_map.keys() if s == sym]
        )
    )
    if not providers:
        return None, None, [], False

    candidates = []
    for provider in providers:
        hist = _snapshot_seq(kin_hist_map.get((provider, sym)))
        pending_pair = latest_pending.get(provider)
        live_quote_entry = live_quotes_map.get((provider, sym))
        preview_choice = _resolve_live_preview_candidate(
            provider,
            sym,
            hist,
            pending_pair,
            live_quote_entry,
            include_live_ticks=True,
        )
        if preview_choice is not None:
            p_min, p_cand, p_tick_dt, p_is_tick = preview_choice
            preview_cur = _preview_pending_candidate_point(
                provider,
                hist,
                p_min,
                p_cand,
                coordinator=coordinator,
                symbol=sym,
                tick_time_utc=p_tick_dt,
                is_live_tick=p_is_tick,
            )
            cand_entry = _build_provider_entry_from_state(
                provider, sym, preview_cur, feed_status="PENDING"
            )
            is_live_preview = True
        elif hist:
            cand_entry = dict(hist[-1])
            cand_entry["is_live_tick"] = False
            cand_entry.setdefault("tick_time_utc", cand_entry.get("timestamp"))
            is_live_preview = False
        else:
            continue
        candidates.append((provider, cand_entry, hist, is_live_preview, _hist_minute_utc(cand_entry)))

    if not candidates:
        return None, None, [], False

    ref_min = getattr(coordinator, "last_finalized", None)
    if ref_min is not None:
        ref_min = minute_utc(as_utc(ref_min))
    else:
        valid_mins = [
            cm for _, c, _, _, cm in candidates if cm is not None and _has_complete_kinematics(c)
        ] or [cm for _, _, _, _, cm in candidates if cm is not None]
        ref_min = max(valid_mins) if valid_mins else None

    connected_map = getattr(coordinator, "connected", None) or {}
    best = (None, None, [], False)
    best_rank = None
    for provider, cand_entry, hist, is_live_preview, cand_min in candidates:
        if ref_min is not None and cand_min is not None:
            is_current = cand_min >= ref_min
            is_recent = cand_min >= (ref_min - MINUTE)
        else:
            is_current = True
            is_recent = True
        is_connected = bool(connected_map.get(provider, True))
        rank = _kinematics_entry_rank(
            provider,
            cand_entry,
            is_current=is_current,
            is_recent=is_recent,
            is_connected=is_connected,
        )
        if best_rank is None or rank > best_rank:
            best_rank = rank
            best = (provider, cand_entry, hist, is_live_preview)
    return best


# _hist_minute_utc lives in lib/multistream/trackers/history_tracker.py.

_TRADE_LOG_EVENTS_LOCK = threading.Lock()
_TRADE_LOG_EVENTS_CACHE = {"sig": None, "buy": {}, "sell": {}, "cancel": {}}
_TRADE_LOG_FILE_CACHE = {}


def _parse_single_trade_log_file(path, stream: str, start_seq: int = 0):
    """Parse one option_buyer/option_seller log file into (buy_by_sym, sell_by_sym, cancel_by_sym)."""
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            raw_lines = f.readlines()
    except OSError:
        return {}, {}, {}

    buy_by_sym = {}
    sell_by_sym = {}
    cancel_by_sym = {}
    seq = start_seq
    file_recs = []
    utc_votes = 0
    disp_votes = 0
    last_trig_by_contract = {}
    for raw in raw_lines:
        seq += 1
        line = (raw or "").strip()
        if not line:
            continue
        if (
            "OPTION_BUY_ANALYSIS" not in line
            and "OPTION_SELL_ANALYSIS" not in line
            and "OPTION_BUY_SUBMITTED" not in line
            and "OPTION_SELL_SUBMITTED" not in line
            and "QUALIFIED_SUBMITTED" not in line
            and "OPTION_BUY_LIMIT_CANCELED" not in line
            and "OPTION_BUY_ORPHAN_LIMIT_CANCELED" not in line
            and "OPTION_SELL_LIMIT_CANCELED" not in line
            and "OPTION_SELL_ORPHAN_LIMIT_CANCELED" not in line
        ):
            continue
        if "DRY_RUN" in line:
            continue
        rec = _parse_option_log_line(line, stream=stream, seq=seq)
        if rec is None:
            continue
        hint = _normalize_option_log_record_tz(rec)
        if hint == "utc":
            utc_votes += 1
        elif hint == "display":
            disp_votes += 1
        file_recs.append((rec, hint, line))

    file_is_utc = utc_votes > 0 and utc_votes > disp_votes
    for rec, hint, line in file_recs:
        if hint is None and file_is_utc:
            _normalize_option_log_record_tz(rec, force_utc_source=True)
        epoch = rec.get("_sort_key", (0.0, 0))[0]
        if not epoch or epoch <= 0:
            continue
        exec_dt = datetime.fromtimestamp(float(epoch), tz=UTC)
        min_dt = minute_utc(exec_dt)

        sym = str(rec.get("symbol") or "").strip().upper()
        contract = str(rec.get("contract") or "").strip().upper()
        if contract in {"", "N/A", "NONE"}:
            contract = sym
        if (not sym or sym == "NONE") and contract:
            _, parsed_und, _, _, _ = _parse_occ_contract(contract)
            sym = parsed_und or contract
        if not sym or sym == "NONE":
            continue

        ev_name = str(rec.get("event") or "")
        trig_iso = None
        raw_min = rec.get("minute")
        if raw_min and raw_min not in {"n/a", "none", "None"}:
            p_min = _opt_parse_utc(raw_min)
            if p_min is not None:
                trig_iso = minute_utc(p_min).isoformat()

        if ev_name in {"OPTION_BUY_ANALYSIS", "OPTION_SELL_ANALYSIS"}:
            if trig_iso and contract:
                last_trig_by_contract[(stream, contract)] = (epoch, trig_iso)
            continue

        kv_m = list(_OPTION_KV_KEY_RE.finditer(line))
        kv = {}
        for idx, km in enumerate(kv_m):
            k = km.group(1)
            v_start = km.end()
            v_end = kv_m[idx + 1].start() if idx + 1 < len(kv_m) else len(line)
            kv[k] = line[v_start:v_end].strip()

        oid = kv.get("order_id")
        if oid in {"", "None", "none"}:
            oid = None

        if ev_name in {
            "OPTION_BUY_LIMIT_CANCELED",
            "OPTION_BUY_ORPHAN_LIMIT_CANCELED",
            "OPTION_SELL_LIMIT_CANCELED",
            "OPTION_SELL_ORPHAN_LIMIT_CANCELED",
        }:
            if stream == "BUY":
                c_und = str(kv.get("symbol") or sym or "").strip().upper()
                c_con = str(kv.get("contract") or contract or "").strip().upper()
            else:
                c_und = str(kv.get("underlying") or sym or "").strip().upper()
                c_con = str(kv.get("contract") or kv.get("symbol") or contract or "").strip().upper()
            if c_con in {"", "N/A", "NONE"}:
                c_con = None
            if (not c_und or c_und in {"NONE", "N/A"}) and c_con:
                _, parsed_und, _, _, _ = _parse_occ_contract(c_con)
                c_und = parsed_und or c_con
            if not c_und or c_und in {"NONE", "N/A"}:
                continue
            rem_val = _opt_safe_float(kv.get("remaining_qty"), 1.0) or 1.0
            clean_rem = int(round(rem_val)) if abs(rem_val - round(rem_val)) < 1e-6 else round(rem_val, 4)
            st_str = str(kv.get("status") or "canceled").strip().lower()
            ttl_s = kv.get("ttl")
            age_s = kv.get("age_sec")
            c_reason = (
                f"orphan_limit_canceled(age={age_s},ttl={ttl_s})"
                if "ORPHAN" in ev_name
                else f"limit_canceled(ttl={ttl_s},status={st_str})"
            )
            cancel_by_sym.setdefault(c_und, []).append(
                {
                    "symbol": c_und,
                    "side": "buy" if stream == "BUY" else "sell",
                    "minute_utc": min_dt.isoformat(),
                    "executed_at_utc": exec_dt.isoformat(),
                    "canceled_at_utc": exec_dt.isoformat(),
                    "trigger_minute_utc": trig_iso,
                    "contract": c_con,
                    "qty": clean_rem,
                    "filled_qty": 0,
                    "partial_fill": False,
                    "order_id": oid,
                    "reason": c_reason,
                    "status": st_str,
                    "dry_run": False,
                }
            )
            continue

        qty_val = _opt_safe_float(kv.get("qty"), 1.0) or 1.0
        clean_qty = int(round(qty_val)) if abs(qty_val - round(qty_val)) < 1e-6 else round(qty_val, 4)
        rsi_val = _opt_safe_float(kv.get("rsi"), None)
        reason = kv.get("trigger") or kv.get("kind") or rec.get("reason")
        if not trig_iso and (stream, contract) in last_trig_by_contract:
            t_ep, t_iso = last_trig_by_contract[(stream, contract)]
            if abs(epoch - t_ep) <= 180.0:
                trig_iso = t_iso

        ev_obj = {
            "symbol": sym,
            "minute_utc": min_dt.isoformat(),
            "executed_at_utc": exec_dt.isoformat(),
            "trigger_minute_utc": trig_iso,
            "contract": contract or None,
            "qty": clean_qty,
            "order_id": oid,
            "reason": reason,
            "rsi": round(float(rsi_val), 2) if rsi_val is not None else None,
            "dry_run": False,
        }
        target_map = buy_by_sym if stream == "BUY" else sell_by_sym
        target_map.setdefault(sym, []).append(ev_obj)

    return buy_by_sym, sell_by_sym, cancel_by_sym


def _read_logged_submitted_trade_events(include_cancels=False, target_symbol=None):
    """Scan all option_buyer and option_seller logs for submitted & canceled non-dry-run orders (per-file stat-cached)."""
    all_files = []
    tz_key = str(getattr(_cfg, "DISPLAY_TZ", "UTC"))
    for subdir in ("option_buyer", "option_seller"):
        stream = "BUY" if subdir == "option_buyer" else "SELL"
        d = _cfg.LOG_ROOT / subdir
        if not d.exists() or not d.is_dir():
            continue
        for p in sorted(d.glob("*.log")):
            try:
                if not p.is_file():
                    continue
                st = p.stat()
                all_files.append((stream, p, (str(p), int(st.st_mtime_ns), int(st.st_size), tz_key)))
            except OSError:
                continue

    sig = tuple(item[2] for item in all_files)
    clean_target = str(target_symbol or "").strip().upper() or None
    with _TRADE_LOG_EVENTS_LOCK:
        if _TRADE_LOG_EVENTS_CACHE["sig"] == sig:
            if clean_target:
                b_copy = {clean_target: list(_TRADE_LOG_EVENTS_CACHE["buy"].get(clean_target, ()))}
                s_copy = {clean_target: list(_TRADE_LOG_EVENTS_CACHE["sell"].get(clean_target, ()))}
                if include_cancels:
                    c_copy = {clean_target: list(_TRADE_LOG_EVENTS_CACHE["cancel"].get(clean_target, ()))}
                    return b_copy, s_copy, c_copy
                return b_copy, s_copy
            b_copy = {k: list(v) for k, v in _TRADE_LOG_EVENTS_CACHE["buy"].items()}
            s_copy = {k: list(v) for k, v in _TRADE_LOG_EVENTS_CACHE["sell"].items()}
            if include_cancels:
                c_copy = {k: list(v) for k, v in _TRADE_LOG_EVENTS_CACHE["cancel"].items()}
                return b_copy, s_copy, c_copy
            return b_copy, s_copy

    buy_by_sym = {}
    sell_by_sym = {}
    cancel_by_sym = {}
    for file_idx, (stream, path, file_sig) in enumerate(all_files):
        cache_key = (str(path), stream)
        with _TRADE_LOG_EVENTS_LOCK:
            cached_file = _TRADE_LOG_FILE_CACHE.get(cache_key)
        if cached_file is not None and cached_file[0] == file_sig:
            fb, fs, fc = cached_file[1], cached_file[2], cached_file[3]
        else:
            fb, fs, fc = _parse_single_trade_log_file(path, stream=stream, start_seq=file_idx * 1000000)
            with _TRADE_LOG_EVENTS_LOCK:
                _TRADE_LOG_FILE_CACHE[cache_key] = (file_sig, fb, fs, fc)
                if len(_TRADE_LOG_FILE_CACHE) > 256:
                    oldest_key = next(iter(_TRADE_LOG_FILE_CACHE))
                    _TRADE_LOG_FILE_CACHE.pop(oldest_key, None)

        for sym_k, evs in fb.items():
            buy_by_sym.setdefault(sym_k, []).extend(evs)
        for sym_k, evs in fs.items():
            sell_by_sym.setdefault(sym_k, []).extend(evs)
        for sym_k, evs in fc.items():
            cancel_by_sym.setdefault(sym_k, []).extend(evs)

    for sym_map in (buy_by_sym, sell_by_sym, cancel_by_sym):
        for _s_k, evs in sym_map.items():
            evs.sort(key=lambda e: str(e.get("canceled_at_utc") or e.get("executed_at_utc") or e.get("minute_utc") or ""))

    with _TRADE_LOG_EVENTS_LOCK:
        _TRADE_LOG_EVENTS_CACHE["sig"] = sig
        _TRADE_LOG_EVENTS_CACHE["buy"] = {k: list(v) for k, v in buy_by_sym.items()}
        _TRADE_LOG_EVENTS_CACHE["sell"] = {k: list(v) for k, v in sell_by_sym.items()}
        _TRADE_LOG_EVENTS_CACHE["cancel"] = {k: list(v) for k, v in cancel_by_sym.items()}

    if clean_target:
        b_out = {clean_target: list(buy_by_sym.get(clean_target, ()))}
        s_out = {clean_target: list(sell_by_sym.get(clean_target, ()))}
        if include_cancels:
            c_out = {clean_target: list(cancel_by_sym.get(clean_target, ()))}
            return b_out, s_out, c_out
        return b_out, s_out

    if include_cancels:
        return buy_by_sym, sell_by_sym, cancel_by_sym
    return buy_by_sym, sell_by_sym


def _build_trade_events_preindex(coordinator):
    """Snapshot log, broker history, and coordinator trade events once across all symbols."""
    log_buys, log_sells, log_cancels = _read_logged_submitted_trade_events(
        include_cancels=True,
        target_symbol=None,
    )
    opt_hist = getattr(coordinator, "option_history", None)

    hist_buys_by_sym = {}
    hist_sells_by_sym = {}
    hist_cancels_by_sym = {}
    filled_oids = set()
    if opt_hist is not None:
        with opt_hist._lock:
            for fo in getattr(opt_hist, "filled_orders_history", []) or []:
                if not isinstance(fo, dict):
                    continue
                fo_oid = str(fo.get("order_id") or "").strip()
                if fo_oid and (float(fo.get("qty") or 0) > 0):
                    filled_oids.add(fo_oid)
                fo_sym = str(fo.get("symbol") or "").strip().upper()
                fo_con = str(fo.get("contract") or "").strip().upper()
                sym_u = fo_sym or _parse_occ_contract(fo_con)[1]
                if not sym_u:
                    continue
                ev_item = {
                    "symbol": sym_u,
                    "minute_utc": fo.get("minute_utc"),
                    "executed_at_utc": fo.get("executed_at_utc") or fo.get("minute_utc"),
                    "trigger_minute_utc": None,
                    "contract": fo_con or None,
                    "qty": fo.get("qty") or 1,
                    "order_id": fo.get("order_id"),
                    "reason": f"filled_{fo.get('side')}",
                    "rsi": None,
                    "dry_run": False,
                }
                if fo.get("side") == "buy":
                    hist_buys_by_sym.setdefault(sym_u, []).append(ev_item)
                elif fo.get("side") == "sell":
                    hist_sells_by_sym.setdefault(sym_u, []).append(ev_item)

            for oo in getattr(opt_hist, "open_orders_history", []) or []:
                if not isinstance(oo, dict) or oo.get("dry_run"):
                    continue
                if str(oo.get("side") or "buy").strip().lower() != "buy":
                    continue
                oo_sym = str(oo.get("symbol") or "").strip().upper()
                oo_con = str(oo.get("contract") or "").strip().upper()
                sym_u = oo_sym or _parse_occ_contract(oo_con)[1]
                if not sym_u:
                    continue
                sub_iso = oo.get("submitted_at_utc") or oo.get("executed_at_utc") or oo.get("minute_utc")
                sub_dt = _opt_parse_utc(sub_iso)
                if sub_dt is None:
                    continue
                hist_buys_by_sym.setdefault(sym_u, []).append(
                    {
                        "symbol": sym_u,
                        "minute_utc": oo.get("minute_utc") or minute_utc(sub_dt).isoformat(),
                        "submitted_at_utc": sub_dt.isoformat(),
                        "executed_at_utc": sub_dt.isoformat(),
                        "trigger_minute_utc": None,
                        "contract": oo_con or None,
                        "qty": oo.get("qty") or 1,
                        "order_id": oo.get("order_id"),
                        "order_status": str(oo.get("status") or "open").strip().lower(),
                        "reason": oo.get("reason") or f"open_order({oo.get('status') or 'working'})",
                        "submitted_only": True,
                        "rsi": None,
                        "dry_run": False,
                    }
                )

            for co in getattr(opt_hist, "canceled_orders_history", []) or []:
                if not isinstance(co, dict) or co.get("dry_run"):
                    continue
                co_sym = str(co.get("symbol") or "").strip().upper()
                co_con = str(co.get("contract") or "").strip().upper()
                sym_u = co_sym or _parse_occ_contract(co_con)[1]
                if not sym_u:
                    continue
                hist_cancels_by_sym.setdefault(sym_u, []).append(
                    {
                        "symbol": sym_u,
                        "side": str(co.get("side") or "buy").strip().lower(),
                        "minute_utc": co.get("minute_utc"),
                        "submitted_at_utc": co.get("submitted_at_utc"),
                        "executed_at_utc": co.get("canceled_at_utc") or co.get("executed_at_utc") or co.get("minute_utc"),
                        "canceled_at_utc": co.get("canceled_at_utc") or co.get("executed_at_utc") or co.get("minute_utc"),
                        "trigger_minute_utc": co.get("trigger_minute_utc"),
                        "contract": co_con or None,
                        "qty": co.get("qty") or 1,
                        "filled_qty": co.get("filled_qty") or 0,
                        "partial_fill": bool(co.get("partial_fill")),
                        "order_id": co.get("order_id"),
                        "reason": co.get("reason") or f"broker_{co.get('status') or 'canceled'}",
                        "status": str(co.get("status") or "canceled").strip().lower(),
                        "dry_run": False,
                    }
                )

            for c in list(opt_hist.open_contracts.values()) + list(opt_hist.closed_contracts):
                if not isinstance(c, dict) or c.get("dry_run"):
                    continue
                c_und = str(c.get("underlying") or "").strip().upper()
                c_con = str(c.get("contract") or "").strip().upper()
                sym_u = c_und or _parse_occ_contract(c_con)[1] or (c_con if c_con else "")
                if not sym_u:
                    continue
                p_dt = _opt_parse_utc(c.get("purchased_at_utc"))
                if p_dt is not None:
                    hist_buys_by_sym.setdefault(sym_u, []).append(
                        {
                            "symbol": sym_u,
                            "minute_utc": minute_utc(p_dt).isoformat(),
                            "executed_at_utc": p_dt.isoformat(),
                            "trigger_minute_utc": None,
                            "contract": c_con or None,
                            "qty": c.get("qty") or 1,
                            "order_id": c.get("buy_order_id") or c.get("order_id"),
                            "reason": c.get("buy_reason") or "position_entry",
                            "rsi": None,
                            "dry_run": False,
                        }
                    )
                s_dt = _opt_parse_utc(c.get("sold_at_utc"))
                if s_dt is not None:
                    hist_sells_by_sym.setdefault(sym_u, []).append(
                        {
                            "symbol": sym_u,
                            "minute_utc": minute_utc(s_dt).isoformat(),
                            "executed_at_utc": s_dt.isoformat(),
                            "trigger_minute_utc": None,
                            "contract": c_con or None,
                            "qty": c.get("qty") or 1,
                            "order_id": c.get("sell_order_id") or c.get("trade_id"),
                            "reason": c.get("reason") or "position_exit",
                            "rsi": None,
                            "dry_run": False,
                        }
                    )

    live_buys_map = {
        str(k or "").strip().upper(): [dict(e) for e in _snapshot_seq(v) if isinstance(e, dict) and not e.get("dry_run")]
        for k, v in _snapshot_dict_items(getattr(coordinator, "option_buy_events", None))
    }
    live_sells_map = {
        str(k or "").strip().upper(): [dict(e) for e in _snapshot_seq(v) if isinstance(e, dict) and not e.get("dry_run")]
        for k, v in _snapshot_dict_items(getattr(coordinator, "option_sell_events", None))
    }
    live_cancels_map = {
        str(k or "").strip().upper(): [dict(e) for e in _snapshot_seq(v) if isinstance(e, dict) and not e.get("dry_run")]
        for k, v in _snapshot_dict_items(getattr(coordinator, "option_cancel_events", None))
    }

    return {
        "log_buys": log_buys,
        "log_sells": log_sells,
        "log_cancels": log_cancels,
        "filled_oids": filled_oids,
        "hist_buys": hist_buys_by_sym,
        "hist_sells": hist_sells_by_sym,
        "hist_cancels": hist_cancels_by_sym,
        "live_buys": live_buys_map,
        "live_sells": live_sells_map,
        "live_cancels": live_cancels_map,
    }


def _gather_symbol_trade_events(coordinator, symbol, include_cancels=False, _preindex=None):
    """Merge live coordinator events, broker-backfilled option_history, and log events chronologically."""
    target_sym = str(symbol or "").strip().upper()
    if not target_sym:
        return ([], [], []) if include_cancels else ([], [])

    if isinstance(_preindex, dict):
        log_buys = _preindex["log_buys"]
        log_sells = _preindex["log_sells"]
        log_cancels = _preindex["log_cancels"]
        filled_oids = _preindex["filled_oids"]
        hist_buys = list(_preindex["hist_buys"].get(target_sym, ()))
        hist_sells = list(_preindex["hist_sells"].get(target_sym, ()))
        hist_cancels = list(_preindex["hist_cancels"].get(target_sym, ()))
        live_buys = list(_preindex["live_buys"].get(target_sym, ()))
        live_sells = list(_preindex["live_sells"].get(target_sym, ()))
        live_cancels = list(_preindex["live_cancels"].get(target_sym, ()))
    else:
        log_buys, log_sells, log_cancels = _read_logged_submitted_trade_events(
            include_cancels=True,
            target_symbol=target_sym,
        )
        opt_hist = getattr(coordinator, "option_history", None)

        hist_buys = []
        hist_sells = []
        hist_cancels = []
        filled_oids = set()
        if opt_hist is not None:
            with opt_hist._lock:
                for fo in getattr(opt_hist, "filled_orders_history", []) or []:
                    fo_oid = str(fo.get("order_id") or "").strip()
                    if fo_oid and (float(fo.get("qty") or 0) > 0):
                        filled_oids.add(fo_oid)
                    fo_sym = str(fo.get("symbol") or "").strip().upper()
                    fo_con = str(fo.get("contract") or "").strip().upper()
                    if fo_sym != target_sym and _parse_occ_contract(fo_con)[1] != target_sym:
                        continue
                    ev_item = {
                        "symbol": target_sym,
                        "minute_utc": fo.get("minute_utc"),
                        "executed_at_utc": fo.get("executed_at_utc") or fo.get("minute_utc"),
                        "trigger_minute_utc": None,
                        "contract": fo_con or None,
                        "qty": fo.get("qty") or 1,
                        "order_id": fo.get("order_id"),
                        "reason": f"filled_{fo.get('side')}",
                        "rsi": None,
                        "dry_run": False,
                    }
                    if fo.get("side") == "buy":
                        hist_buys.append(ev_item)
                    elif fo.get("side") == "sell":
                        hist_sells.append(ev_item)

                for oo in getattr(opt_hist, "open_orders_history", []) or []:
                    if not isinstance(oo, dict) or oo.get("dry_run"):
                        continue
                    if str(oo.get("side") or "buy").strip().lower() != "buy":
                        continue
                    oo_sym = str(oo.get("symbol") or "").strip().upper()
                    oo_con = str(oo.get("contract") or "").strip().upper()
                    if oo_sym != target_sym and _parse_occ_contract(oo_con)[1] != target_sym:
                        continue
                    sub_iso = oo.get("submitted_at_utc") or oo.get("executed_at_utc") or oo.get("minute_utc")
                    sub_dt = _opt_parse_utc(sub_iso)
                    if sub_dt is None:
                        continue
                    hist_buys.append(
                        {
                            "symbol": target_sym,
                            "minute_utc": oo.get("minute_utc") or minute_utc(sub_dt).isoformat(),
                            "submitted_at_utc": sub_dt.isoformat(),
                            "executed_at_utc": sub_dt.isoformat(),
                            "trigger_minute_utc": None,
                            "contract": oo_con or None,
                            "qty": oo.get("qty") or 1,
                            "order_id": oo.get("order_id"),
                            "order_status": str(oo.get("status") or "open").strip().lower(),
                            "reason": oo.get("reason") or f"open_order({oo.get('status') or 'working'})",
                            "submitted_only": True,
                            "rsi": None,
                            "dry_run": False,
                        }
                    )

                for co in getattr(opt_hist, "canceled_orders_history", []) or []:
                    if not isinstance(co, dict) or co.get("dry_run"):
                        continue
                    co_sym = str(co.get("symbol") or "").strip().upper()
                    co_con = str(co.get("contract") or "").strip().upper()
                    if co_sym != target_sym and _parse_occ_contract(co_con)[1] != target_sym:
                        continue
                    hist_cancels.append(
                        {
                            "symbol": target_sym,
                            "side": str(co.get("side") or "buy").strip().lower(),
                            "minute_utc": co.get("minute_utc"),
                            "submitted_at_utc": co.get("submitted_at_utc"),
                            "executed_at_utc": co.get("canceled_at_utc") or co.get("executed_at_utc") or co.get("minute_utc"),
                            "canceled_at_utc": co.get("canceled_at_utc") or co.get("executed_at_utc") or co.get("minute_utc"),
                            "trigger_minute_utc": co.get("trigger_minute_utc"),
                            "contract": co_con or None,
                            "qty": co.get("qty") or 1,
                            "filled_qty": co.get("filled_qty") or 0,
                            "partial_fill": bool(co.get("partial_fill")),
                            "order_id": co.get("order_id"),
                            "reason": co.get("reason") or f"broker_{co.get('status') or 'canceled'}",
                            "status": str(co.get("status") or "canceled").strip().lower(),
                            "dry_run": False,
                        }
                    )

                for c in list(opt_hist.open_contracts.values()) + list(opt_hist.closed_contracts):
                    if c.get("dry_run"):
                        continue
                    c_und = str(c.get("underlying") or "").strip().upper()
                    c_con = str(c.get("contract") or "").strip().upper()
                    if c_und != target_sym and _parse_occ_contract(c_con)[1] != target_sym and c_con != target_sym:
                        continue
                    p_dt = _opt_parse_utc(c.get("purchased_at_utc"))
                    if p_dt is not None:
                        hist_buys.append(
                            {
                                "symbol": target_sym,
                                "minute_utc": minute_utc(p_dt).isoformat(),
                                "executed_at_utc": p_dt.isoformat(),
                                "trigger_minute_utc": None,
                                "contract": c_con or None,
                                "qty": c.get("qty") or 1,
                                "order_id": c.get("buy_order_id") or c.get("order_id"),
                                "reason": c.get("buy_reason") or "position_entry",
                                "rsi": None,
                                "dry_run": False,
                            }
                        )
                    s_dt = _opt_parse_utc(c.get("sold_at_utc"))
                    if s_dt is not None:
                        hist_sells.append(
                            {
                                "symbol": target_sym,
                                "minute_utc": minute_utc(s_dt).isoformat(),
                                "executed_at_utc": s_dt.isoformat(),
                                "trigger_minute_utc": None,
                                "contract": c_con or None,
                                "qty": c.get("qty") or 1,
                                "order_id": c.get("sell_order_id") or c.get("trade_id"),
                                "reason": c.get("reason") or "position_exit",
                                "rsi": None,
                                "dry_run": False,
                            }
                        )

        live_buys = [
            dict(e)
            for e in _snapshot_seq((getattr(coordinator, "option_buy_events", {}) or {}).get(target_sym))
            if isinstance(e, dict) and not e.get("dry_run")
        ]
        live_sells = [
            dict(e)
            for e in _snapshot_seq((getattr(coordinator, "option_sell_events", {}) or {}).get(target_sym))
            if isinstance(e, dict) and not e.get("dry_run")
        ]
        live_cancels = [
            dict(e)
            for e in _snapshot_seq((getattr(coordinator, "option_cancel_events", {}) or {}).get(target_sym))
            if isinstance(e, dict) and not e.get("dry_run")
        ]

    def _merge_stream(sources_low_to_high, is_cancel=False):
        merged = []
        by_oid = {}
        for src_list in sources_low_to_high:
            for ev in src_list:
                if not isinstance(ev, dict) or ev.get("dry_run"):
                    continue
                oid = str(ev.get("order_id") or "").strip() or None
                con = str(ev.get("contract") or "").strip().upper() or None
                ev_dt = _opt_parse_utc(
                    ev.get("canceled_at_utc") or ev.get("executed_at_utc") or ev.get("minute_utc")
                )
                if ev_dt is None:
                    continue
                norm_ev = {
                    "symbol": target_sym,
                    "minute_utc": ev.get("minute_utc") or minute_utc(ev_dt).isoformat(),
                    "submitted_at_utc": ev.get("submitted_at_utc"),
                    "executed_at_utc": ev_dt.isoformat(),
                    "trigger_minute_utc": ev.get("trigger_minute_utc"),
                    "contract": con,
                    "qty": ev.get("qty") or 1,
                    "order_id": oid,
                    "order_status": ev.get("order_status"),
                    "submitted_only": bool(ev.get("submitted_only")),
                    "canceled": bool(ev.get("canceled")),
                    "reason": ev.get("reason"),
                    "rsi": ev.get("rsi"),
                    "dry_run": False,
                }
                if is_cancel:
                    norm_ev["side"] = str(ev.get("side") or "buy").strip().lower()
                    norm_ev["canceled_at_utc"] = ev_dt.isoformat()
                    norm_ev["filled_qty"] = ev.get("filled_qty") or 0
                    norm_ev["partial_fill"] = bool(ev.get("partial_fill") or (float(ev.get("filled_qty") or 0) > 1e-9))
                    norm_ev["status"] = str(ev.get("status") or "canceled").strip().lower()
                match_idx = None
                if oid and oid in by_oid:
                    match_idx = by_oid[oid]
                else:
                    for idx, cur in enumerate(merged):
                        if is_cancel and cur.get("side") != norm_ev.get("side"):
                            continue
                        cur_con = cur.get("contract")
                        cur_dt = _opt_parse_utc(
                            cur.get("canceled_at_utc") or cur.get("executed_at_utc") or cur.get("minute_utc")
                        )
                        if cur_dt is None:
                            continue
                        same_con = (con == cur_con) or (not con) or (not cur_con)
                        same_oid_compat = (not oid) or (not cur.get("order_id")) or (oid == cur.get("order_id"))
                        if same_con and same_oid_compat and abs((ev_dt - cur_dt).total_seconds()) <= 90.0:
                            match_idx = idx
                            break
                if match_idx is None:
                    new_idx = len(merged)
                    merged.append(norm_ev)
                    if oid:
                        by_oid[oid] = new_idx
                else:
                    cur = merged[match_idx]
                    for k, v in norm_ev.items():
                        if v is not None and (
                            k in {"executed_at_utc", "canceled_at_utc", "minute_utc", "submitted_at_utc", "reason", "order_id", "status", "order_status"}
                            or cur.get(k) is None
                        ):
                            cur[k] = v
                    if norm_ev.get("submitted_only") and cur.get("submitted_only") is False:
                        cur["submitted_only"] = False
                    if oid:
                        by_oid[oid] = match_idx
        merged.sort(
            key=lambda e: str(e.get("canceled_at_utc") or e.get("executed_at_utc") or e.get("minute_utc") or "")
        )
        return merged

    cancels = _merge_stream(
        [log_cancels.get(target_sym, []), hist_cancels, live_cancels], is_cancel=True
    )
    unfilled_canceled_sell_oids = set()
    canceled_buy_by_oid = {}
    for ce in cancels:
        c_oid = str(ce.get("order_id") or "").strip()
        c_side = str(ce.get("side") or "buy").strip().lower()
        is_part = bool(ce.get("partial_fill") or (float(ce.get("filled_qty") or 0) > 1e-9))
        if c_oid and c_oid in filled_oids:
            ce["partial_fill"] = True
            is_part = True
        if c_side == "buy":
            if c_oid:
                canceled_buy_by_oid[c_oid] = ce
        elif c_oid and not is_part:
            unfilled_canceled_sell_oids.add(c_oid)

    buys = _merge_stream([log_buys.get(target_sym, []), hist_buys, live_buys])
    matched_cancel_oids = set()
    for bev in buys:
        b_oid = str(bev.get("order_id") or "").strip()
        if b_oid and b_oid in canceled_buy_by_oid:
            ce = canceled_buy_by_oid[b_oid]
            matched_cancel_oids.add(b_oid)
            if not ce.get("partial_fill") and b_oid not in filled_oids:
                bev["submitted_only"] = True
                bev["canceled"] = True
                bev["order_status"] = ce.get("status") or "canceled"
    for ce in cancels:
        if str(ce.get("side") or "buy").strip().lower() != "buy":
            continue
        c_oid = str(ce.get("order_id") or "").strip()
        if c_oid and c_oid in matched_cancel_oids:
            continue
        sub_iso = (
            ce.get("submitted_at_utc")
            or ce.get("trigger_minute_utc")
            or ce.get("executed_at_utc")
            or ce.get("minute_utc")
        )
        sub_dt = _opt_parse_utc(sub_iso)
        if sub_dt is None:
            continue
        c_con = ce.get("contract")
        already_present = False
        for bev in buys:
            if c_oid and bev.get("order_id") and str(bev.get("order_id")).strip() == c_oid:
                already_present = True
                break
            b_con = bev.get("contract")
            if c_con and b_con and c_con != b_con:
                continue
            b_dt = _opt_parse_utc(
                bev.get("submitted_at_utc")
                or bev.get("executed_at_utc")
                or bev.get("minute_utc")
            )
            if b_dt is not None and abs((sub_dt - b_dt).total_seconds()) <= 90.0:
                if not ce.get("partial_fill") and (not c_oid or c_oid not in filled_oids):
                    bev["canceled"] = True
                    bev["order_status"] = ce.get("status") or "canceled"
                already_present = True
                break
        if not already_present:
            is_unfilled = (not ce.get("partial_fill")) and (not c_oid or c_oid not in filled_oids)
            buys.append(
                {
                    "symbol": target_sym,
                    "minute_utc": minute_utc(sub_dt).isoformat(),
                    "submitted_at_utc": sub_dt.isoformat(),
                    "executed_at_utc": sub_dt.isoformat(),
                    "trigger_minute_utc": ce.get("trigger_minute_utc"),
                    "contract": c_con,
                    "qty": ce.get("qty") or 1,
                    "order_id": c_oid or None,
                    "order_status": ce.get("status") or "canceled",
                    "submitted_only": bool(is_unfilled),
                    "canceled": bool(is_unfilled),
                    "reason": ce.get("reason") or f"buy_{ce.get('status') or 'canceled'}",
                    "rsi": ce.get("rsi"),
                    "dry_run": False,
                }
            )
    buys.sort(
        key=lambda e: str(e.get("submitted_at_utc") or e.get("executed_at_utc") or e.get("minute_utc") or "")
    )
    sells = [
        ev
        for ev in _merge_stream([log_sells.get(target_sym, []), hist_sells, live_sells])
        if not (ev.get("order_id") and str(ev.get("order_id")).strip() in unfilled_canceled_sell_oids)
    ]
    if include_cancels:
        return buys, sells, cancels
    return buys, sells


def build_kinematics_snapshot_data(coordinator, history_limit=20, include_live_ticks=False):
    """Build unified per-symbol and per-provider kinematics snapshot for both UI and PNG capture."""
    latest = {}
    records_flat = []
    symbols_map = {}
    hist_cap = max(2, int(history_limit or 20))
    configured_providers = _snapshot_seq(getattr(coordinator, "providers", ()))
    connected_map = dict(_snapshot_dict_items(getattr(coordinator, "connected", None)))

    # Index latest closed/pending candidate per (provider, symbol) so newly received
    # TradingView webhooks appear immediately instead of waiting up to +45s finalization.
    latest_pending = {}
    for (p_prov, p_sym, p_min), p_cand in _snapshot_dict_items(
        getattr(coordinator, "pending", None)
    ):
        existing = latest_pending.get((p_prov, p_sym))
        if existing is None or p_min > existing[0]:
            latest_pending[(p_prov, p_sym)] = (p_min, p_cand)

    try:
        live_quotes_map = (
            coordinator.get_all_live_quotes()
            if include_live_ticks and hasattr(coordinator, "get_all_live_quotes")
            else {}
        )
    except Exception:
        live_quotes_map = {}

    tv_entry = _get_provider_registry().get("TRADINGVIEW", {})
    tv_router = tv_entry.get("router") if isinstance(tv_entry, dict) else None
    tv_latest_map = dict(_snapshot_dict_items(getattr(tv_router, "latest", None))) if tv_router is not None else {}

    kin_hist_map = getattr(coordinator, "kinematics_history", None) or {}
    all_stream_keys = list(
        dict.fromkeys(
            _snapshot_dict_keys(kin_hist_map)
            + list(latest_pending.keys())
            + list(live_quotes_map.keys())
        )
    )

    for provider, symbol in all_stream_keys:
        hist = _snapshot_seq(kin_hist_map.get((provider, symbol)))
        pending_pair = latest_pending.get((provider, symbol))
        live_quote_entry = live_quotes_map.get((provider, symbol))
        feed_status = "LIVE"
        eff_hist = hist

        preview_choice = _resolve_live_preview_candidate(
            provider, symbol, hist, pending_pair, live_quote_entry, include_live_ticks
        )
        if preview_choice is not None:
            p_min, p_cand, p_tick_dt, p_is_tick = preview_choice
            preview_cur = _preview_pending_candidate_point(
                provider,
                hist,
                p_min,
                p_cand,
                coordinator=coordinator,
                symbol=symbol,
                tick_time_utc=p_tick_dt,
                is_live_tick=p_is_tick,
            )
            eff_hist = hist + [preview_cur]
            feed_status = "PENDING"

        if not eff_hist:
            continue

        cur = eff_hist[-1]
        entry = _build_provider_entry_from_state(
            provider, symbol, cur, feed_status=feed_status
        )
        regime = entry["regime"]
        latest.setdefault(provider, {})[symbol] = entry
        records_flat.append(entry)

        sym_group = symbols_map.setdefault(
            symbol,
            {
                "symbol": symbol,
                "providers": [],
                "entries": [],
                "closes": [],
                "smoothed_closes": [],
                "rsis": [],
                "rsi_30ds": [],
                "price_velocities": [],
                "price_velocity_pcts": [],
                "price_accelerations": [],
                "smoothed_velocities": [],
                "smoothed_accelerations": [],
                "rsi_velocities": [],
                "rsi_accelerations": [],
                "momentums": [],
                "regimes": [],
                "best_history": [],
                "best_history_total_bars": 0,
                "best_history_score": (-1, -1, "", ""),
                "latest_timestamps": [],
                "tick_timestamps": [],
                "has_live_tick": False,
            },
        )
        sym_group["providers"].append(provider)
        sym_group["entries"].append(entry)
        if entry["timestamp"]:
            sym_group["latest_timestamps"].append(str(entry["timestamp"]))
        if entry.get("tick_time_utc"):
            sym_group["tick_timestamps"].append(str(entry["tick_time_utc"]))
        elif entry["timestamp"]:
            sym_group["tick_timestamps"].append(str(entry["timestamp"]))
        if entry.get("is_live_tick"):
            sym_group["has_live_tick"] = True
        window_slice = eff_hist[-hist_cap:]
        window_rsi_count = sum(1 for h in window_slice if _finite_float(h.get("rsi")) is not None)
        window_last_ts = (
            str(window_slice[-1].get("timestamp") or "") if window_slice else ""
        )
        window_last_tick = (
            str(window_slice[-1].get("tick_time_utc") or window_last_ts)
            if window_slice
            else ""
        )
        window_score = (window_rsi_count, len(window_slice), window_last_ts, window_last_tick)
        if window_score > sym_group["best_history_score"]:
            sym_group["best_history_score"] = window_score
            sym_group["best_history_total_bars"] = len(eff_hist)
            sym_group["best_history"] = [
                {
                    "timestamp": h.get("timestamp"),
                    "tick_time_utc": h.get("tick_time_utc"),
                    "close": _finite_float(h.get("close")),
                    "smoothed_close": _finite_float(h.get("smoothed_close")),
                    "price_velocity": _finite_float(h.get("price_velocity")),
                    "price_acceleration": _finite_float(h.get("price_acceleration")),
                    "smoothed_velocity": _finite_float(h.get("smoothed_velocity")),
                    "smoothed_acceleration": _finite_float(h.get("smoothed_acceleration")),
                    "rsi": _finite_float(h.get("rsi")),
                    "rsi_30d": _finite_float(h.get("rsi_30d")),
                    "crossover_signal": h.get("crossover_signal"),
                    "is_live_tick": bool(h.get("is_live_tick")),
                }
                for h in window_slice
            ]
        if entry["close"] is not None:
            sym_group["closes"].append(entry["close"])
        if entry["smoothed_close"] is not None:
            sym_group["smoothed_closes"].append(entry["smoothed_close"])
        if entry["rsi"] is not None:
            sym_group["rsis"].append(entry["rsi"])
        if entry.get("rsi_30d") is not None:
            sym_group["rsi_30ds"].append(entry["rsi_30d"])
        if entry["price_velocity"] is not None:
            sym_group["price_velocities"].append(entry["price_velocity"])
        if entry["price_velocity_pct"] is not None:
            sym_group["price_velocity_pcts"].append(entry["price_velocity_pct"])
        if entry["price_acceleration"] is not None:
            sym_group["price_accelerations"].append(entry["price_acceleration"])
        if entry["smoothed_velocity"] is not None:
            sym_group["smoothed_velocities"].append(entry["smoothed_velocity"])
        if entry["smoothed_acceleration"] is not None:
            sym_group["smoothed_accelerations"].append(entry["smoothed_acceleration"])
        if entry["rsi_velocity"] is not None:
            sym_group["rsi_velocities"].append(entry["rsi_velocity"])
        if entry["rsi_acceleration"] is not None:
            sym_group["rsi_accelerations"].append(entry["rsi_acceleration"])
        if entry["momentum_3m_pct"] is not None:
            sym_group["momentums"].append(entry["momentum_3m_pct"])
        sym_group["regimes"].append(regime)

    consolidated_symbols = []
    regime_counts = {
        "accelerating_bullish": 0,
        "decelerating_bullish": 0,
        "accelerating_bearish": 0,
        "decelerating_bearish": 0,
        "neutral": 0,
    }

    tv_stats = (
        tv_router.get_stats()
        if tv_router is not None and hasattr(tv_router, "get_stats")
        else {}
    )
    tv_reporting_symbols = sorted(list(latest.get("TRADINGVIEW", {}).keys()))
    tv_reporting_count = len(tv_reporting_symbols)
    configured_symbols = _snapshot_seq(getattr(coordinator, "symbols", ()))
    tv_configured_count = len(configured_symbols)
    trade_events_preindex = _build_trade_events_preindex(coordinator)

    for sym, g in sorted(symbols_map.items()):
        c_close = _median_or_none(g["closes"])
        c_smooth = _median_or_none(g["smoothed_closes"])
        c_rsi = _median_or_none(g["rsis"])
        c_rsi_30d = _median_or_none(g["rsi_30ds"])
        c_pv = _median_or_none(g["price_velocities"])
        c_pv_pct = _median_or_none(g["price_velocity_pcts"])
        c_pa = _median_or_none(g["price_accelerations"])
        c_sv = _median_or_none(g["smoothed_velocities"])
        c_sa = _median_or_none(g["smoothed_accelerations"])
        c_rv = _median_or_none(g["rsi_velocities"])
        c_ra = _median_or_none(g["rsi_accelerations"])
        c_mom = _median_or_none(g["momentums"])

        active_pv = c_sv if c_sv is not None else c_pv
        active_pa = c_sa if c_sa is not None else c_pa
        c_forecast = compute_kinematic_forecast(c_close, active_pv, active_pa, c_rsi)
        c_regime = classify_kinematic_regime(c_rv, c_ra, active_pv, active_pa)
        if c_regime in regime_counts:
            regime_counts[c_regime] += 1

        # Include configured providers with no bar yet for this symbol so the
        # Provider Feed comparison table explicitly displays AWAITING_WEBHOOK /
        # LATE / OFFLINE / NO_DATA instead of silently hiding the provider.
        reporting_set = set(g["providers"])
        all_provider_entries = list(g["entries"])
        for prov in configured_providers:
            if prov in reporting_set:
                continue
            is_conn = bool(connected_map.get(prov, False))
            tv_latest = tv_latest_map.get(sym) if prov == "TRADINGVIEW" else None
            if (
                prov == "TRADINGVIEW"
                and isinstance(tv_latest, dict)
                and tv_latest.get("accepted_for_summary") is False
            ):
                placeholder_status = "LATE"
                placeholder_action = "Webhook Arrived Past Deadline"
                p_close = tv_latest.get("price")
                p_rsi = tv_latest.get("rsi_value")
                p_ts = tv_latest.get("event_time")
            else:
                if not is_conn:
                    placeholder_status = "OFFLINE"
                    placeholder_action = "Provider Disconnected"
                elif prov == "TRADINGVIEW":
                    placeholder_status = "AWAITING_WEBHOOK"
                    if tv_reporting_count > 0:
                        placeholder_action = f"Not Sent by TV ({tv_reporting_count}/{tv_configured_count} active)"
                    elif tv_stats.get("last_skipped_symbols"):
                        placeholder_action = (
                            "TV Ticker Unconfigured ("
                            + ",".join(tv_stats["last_skipped_symbols"][:3])
                            + ")"
                        )
                    elif tv_stats.get("last_error"):
                        placeholder_action = (
                            f"TV Webhook Error ({str(tv_stats['last_error'])[:26]})"
                        )
                    else:
                        placeholder_action = "No Webhook For Symbol Yet"
                else:
                    placeholder_status = "NO_DATA"
                    placeholder_action = "No Bar Data"
                p_close = None
                p_rsi = None
                p_ts = None

            all_provider_entries.append(
                {
                    "provider": prov,
                    "symbol": sym,
                    "close": p_close,
                    "smoothed_close": None,
                    "rsi": p_rsi,
                    "rsi_30d": None,
                    "price_velocity": None,
                    "price_velocity_pct": None,
                    "price_acceleration": None,
                    "smoothed_velocity": None,
                    "smoothed_acceleration": None,
                    "rsi_velocity": None,
                    "rsi_acceleration": None,
                    "momentum_3m_pct": None,
                    "projected_price_next": None,
                    "projected_delta": None,
                    "projected_delta_pct": None,
                    "rsi_zone": "unknown",
                    "forecast_direction": "neutral",
                    "trading_action": placeholder_action,
                    "crossover_signal": "none",
                    "ema_slope": None,
                    "regime": "neutral",
                    "timestamp": p_ts,
                    "feed_status": placeholder_status,
                }
            )

        merged_buys, merged_sells, merged_cancels = _gather_symbol_trade_events(
            coordinator, sym, include_cancels=True, _preindex=trade_events_preindex
        )
        latest_ts = max(g["latest_timestamps"]) if g["latest_timestamps"] else None
        latest_tick_ts = max(g["tick_timestamps"]) if g["tick_timestamps"] else latest_ts
        consolidated_symbols.append(
            {
                "symbol": sym,
                "providers_count": len(g["providers"]),
                "configured_providers_count": len(configured_providers),
                "providers": sorted(g["providers"]),
                "configured_providers": configured_providers,
                "latest_bar_timestamp": latest_ts,
                "latest_tick_time_utc": latest_tick_ts,
                "has_live_tick": bool(g["has_live_tick"]),
                "close": _safe_round(c_close, 2),
                "smoothed_close": _safe_round(c_smooth, 2),
                "rsi": _safe_round(c_rsi, 2),
                "rsi_30d": _safe_round(c_rsi_30d, 2),
                "price_velocity": _safe_round(c_pv, 2),
                "price_velocity_pct": _safe_round(c_pv_pct, 4),
                "price_acceleration": _safe_round(c_pa, 2),
                "smoothed_velocity": _safe_round(c_sv, 2),
                "smoothed_acceleration": _safe_round(c_sa, 2),
                "rsi_velocity": _safe_round(c_rv, 2),
                "rsi_acceleration": _safe_round(c_ra, 2),
                "momentum_3m_pct": _safe_round(c_mom, 2),
                "projected_price_next": c_forecast["projected_price_next"],
                "projected_delta": c_forecast["projected_delta"],
                "projected_delta_pct": c_forecast["projected_delta_pct"],
                "rsi_zone": c_forecast["rsi_zone"],
                "forecast_direction": c_forecast["forecast_direction"],
                "trading_action": c_forecast["trading_action"],
                "crossover_signal": c_forecast["crossover_signal"],
                "regime": c_regime,
                "history_window": g["best_history"],
                "history_total_bars": g["best_history_total_bars"],
                "buy_events": merged_buys,
                "sell_events": merged_sells,
                "cancel_events": merged_cancels,
                "provider_entries": sorted(
                    all_provider_entries,
                    key=lambda item: str(item.get("provider") or ""),
                ),
            }
        )

    late_counts_map = dict(_snapshot_dict_items(getattr(coordinator, "late_counts", None)))
    provider_coverage = {}
    for prov in configured_providers:
        cov = {
            "reporting_symbols": sorted(list(latest.get(prov, {}).keys())),
            "reporting_count": len(latest.get(prov, {})),
            "configured_count": len(configured_symbols),
            "connected": bool(connected_map.get(prov, False)),
            "late_count": int(late_counts_map.get(prov, 0) or 0),
        }
        if prov == "TRADINGVIEW" and tv_stats:
            cov.update(
                {
                    "requests_total": tv_stats.get("requests_total", 0),
                    "events_queued": tv_stats.get("events_queued", 0),
                    "rejected_count": tv_stats.get("rejected_count", 0),
                    "last_webhook_utc": tv_stats.get("last_webhook_utc"),
                    "last_skipped_symbols": tv_stats.get("last_skipped_symbols", []),
                    "last_error": tv_stats.get("last_error"),
                }
            )
        provider_coverage[prov] = cov
    total_late = sum(int(v or 0) for v in late_counts_map.values())

    def _safe_tracker_status(tracker_obj):
        if tracker_obj is None or not hasattr(tracker_obj, "get_status"):
            return None
        try:
            return tracker_obj.get_status()
        except Exception as exc:
            logging.warning("TRACKER_STATUS_ERR detail=%s", exc)
            return None

    nasdaq_mkt_status = _safe_tracker_status(getattr(coordinator, "nasdaq_tracker", None))
    sqqq_trk_obj = (
        getattr(coordinator, "sqqq_tracker", None)
        or getattr(coordinator, "nasdaq_tracker", None)
    )
    sqqq_mkt_status = (
        nasdaq_mkt_status
        if sqqq_trk_obj is getattr(coordinator, "nasdaq_tracker", None)
        else _safe_tracker_status(sqqq_trk_obj)
    )

    now_utc = datetime.now(UTC)
    today_et = now_utc.astimezone(MARKET_TZ).date()

    return {
        "total_unique_symbols": len(consolidated_symbols),
        "total_provider_streams": len(records_flat),
        "configured_symbols": configured_symbols,
        "configured_providers": configured_providers,
        "provider_coverage": provider_coverage,
        "total_late_records": total_late,
        "market_status": {
            "is_regular_open": bool(regular_session(now_utc)),
            "is_extended_open": bool(extended_session(now_utc)),
            "is_trading_day": session_bounds(today_et) is not None,
            "session_mode": str(_cfg.RSI_SESSION_MODE or "regular"),
            "checked_at_utc": now_utc.isoformat(),
        },
        "smooth_config": {
            "method": _cfg.KINEMATICS_SMOOTH_METHOD,
            "period": _cfg.KINEMATICS_SMOOTH_PERIOD,
            "overbought": _cfg.KINEMATICS_RSI_OVERBOUGHT,
            "oversold": _cfg.KINEMATICS_RSI_OVERSOLD,
            "history_max_bars": _cfg.KINEMATICS_HISTORY_MAX_BARS,
        },
        "rsi_30d_config": {
            "enabled": bool(_cfg.RSI_30D_ENABLED),
            "min_threshold": float(_cfg.RSI_30D_MIN),
        },
        "buy_threshold_config": {
            "enabled": bool(_cfg.OPTION_BUY_ENABLED),
            "rsi_low": float(_cfg.OPTION_CHAIN_RSI_LOW),
            "bounce_rsi_max": float(_cfg.OPTION_BUY_BOUNCE_RSI_MAX),
            "oversold_lookback_minutes": int(
                _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES or 0
            ),
            "buy_eval_cadence": str(_cfg.OPTION_BUY_EVAL_CADENCE),
            "buy_eval_15s_confirm_ticks": int(
                _cfg.OPTION_BUY_EVAL_15S_CONFIRM_TICKS or 2
            ),
        },
        "nasdaq_market": nasdaq_mkt_status,
        "sqqq_tracking_market": sqqq_mkt_status,
        "sqqq_buyer_config": {
            "enabled": bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False)),
            "tracking_symbol": (
                str(getattr(_cfg, "SQQQ_BUY_TRACKING_SYMBOL", "QQQ") or "QQQ")
                .strip()
                .upper()
                or "QQQ"
            ),
            "purchase_symbol": (
                str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                .strip()
                .upper()
                or "SQQQ"
            ),
        },
        "history_max_bars": _cfg.KINEMATICS_HISTORY_MAX_BARS,
        "regime_counts": regime_counts,
        "display_timezone": {
            "setting": _cfg.DISPLAY_TIMEZONE_SETTING,
            "iana": _cfg.DISPLAY_TZ_IANA,
            "abbr": display_tz_abbr(),
        },
        "latest_by_provider": latest,
        "consolidated_symbols": consolidated_symbols,
        "instruments": records_flat,
    }


def build_symbol_kinematics_history(coordinator, symbol, history_limit=None, include_live_ticks=False):
    """Return extended chronological bar history (up to KINEMATICS_HISTORY_MAX_BARS) for one symbol."""
    target_sym = str(symbol or "").strip().upper()
    cap = max(
        2,
        min(
            _cfg.KINEMATICS_HISTORY_MAX_BARS,
            int(history_limit or _cfg.KINEMATICS_HISTORY_MAX_BARS),
        ),
    )
    if not target_sym:
        return {
            "symbol": "",
            "provider": None,
            "total_bars": 0,
            "returned_bars": 0,
            "max_history_bars": _cfg.KINEMATICS_HISTORY_MAX_BARS,
            "history": [],
            "buy_events": [],
            "sell_events": [],
            "cancel_events": [],
        }

    latest_pending = {}
    for (p_prov, p_sym, p_min), p_cand in _snapshot_dict_items(
        getattr(coordinator, "pending", None)
    ):
        if str(p_sym or "").strip().upper() != target_sym:
            continue
        existing = latest_pending.get(p_prov)
        if existing is None or p_min > existing[0]:
            latest_pending[p_prov] = (p_min, p_cand)

    try:
        live_quotes_sym = (
            coordinator.get_all_live_quotes(symbol=target_sym)
            if include_live_ticks and hasattr(coordinator, "get_all_live_quotes")
            else {}
        )
    except Exception:
        live_quotes_sym = {}

    kin_hist_map = getattr(coordinator, "kinematics_history", None) or {}
    stream_providers = list(
        dict.fromkeys(
            [
                prov
                for (prov, sym) in _snapshot_dict_keys(kin_hist_map)
                if str(sym or "").strip().upper() == target_sym
            ]
            + list(latest_pending.keys())
            + [prov for (prov, _sym) in live_quotes_sym.keys()]
        )
    )

    best_score = (-1, -1, -1, "", "")
    best_provider = None
    best_eff_hist = []

    for prov in stream_providers:
        hist = _snapshot_seq(kin_hist_map.get((prov, target_sym)))
        eff_hist = hist
        pending_pair = latest_pending.get(prov)
        live_quote_entry = live_quotes_sym.get((prov, target_sym))
        preview_choice = _resolve_live_preview_candidate(
            prov, target_sym, hist, pending_pair, live_quote_entry, include_live_ticks
        )
        if preview_choice is not None:
            p_min, p_cand, p_tick_dt, p_is_tick = preview_choice
            preview_cur = _preview_pending_candidate_point(
                prov,
                hist,
                p_min,
                p_cand,
                coordinator=coordinator,
                symbol=target_sym,
                tick_time_utc=p_tick_dt,
                is_live_tick=p_is_tick,
            )
            eff_hist = hist + [preview_cur]

        if not eff_hist:
            continue

        tail_20 = eff_hist[-20:]
        rsi_count_tail = sum(1 for h in tail_20 if _finite_float(h.get("rsi")) is not None)
        last_ts = str(eff_hist[-1].get("timestamp") or "")
        last_tick_ts = str(eff_hist[-1].get("tick_time_utc") or last_ts)
        score = (rsi_count_tail, len(eff_hist), len(tail_20), last_ts, last_tick_ts)
        if score > best_score:
            best_score = score
            best_provider = prov
            best_eff_hist = eff_hist

    sliced = best_eff_hist[-cap:] if best_eff_hist else []
    history_payload = [
        {
            "timestamp": h.get("timestamp"),
            "tick_time_utc": h.get("tick_time_utc"),
            "close": _finite_float(h.get("close")),
            "smoothed_close": _finite_float(h.get("smoothed_close")),
            "price_velocity": _finite_float(h.get("price_velocity")),
            "price_acceleration": _finite_float(h.get("price_acceleration")),
            "smoothed_velocity": _finite_float(h.get("smoothed_velocity")),
            "smoothed_acceleration": _finite_float(h.get("smoothed_acceleration")),
            "rsi": _finite_float(h.get("rsi")),
            "rsi_30d": _finite_float(h.get("rsi_30d")),
            "crossover_signal": h.get("crossover_signal"),
            "is_live_tick": bool(h.get("is_live_tick")),
        }
        for h in sliced
    ]
    merged_buys, merged_sells, merged_cancels = _gather_symbol_trade_events(
        coordinator, target_sym, include_cancels=True
    )
    return {
        "symbol": target_sym,
        "provider": best_provider,
        "total_bars": len(best_eff_hist),
        "returned_bars": len(history_payload),
        "max_history_bars": _cfg.KINEMATICS_HISTORY_MAX_BARS,
        "history": history_payload,
        "buy_events": merged_buys,
        "sell_events": merged_sells,
        "cancel_events": merged_cancels,
    }


# ---------------------------------------------------------------------------
# Pure-Python Anti-Aliased PNG Renderer & 1-Minute Per-Symbol Chart Capture
# ---------------------------------------------------------------------------

# PNG renderer (_FONT_5X7, _PngCanvas, render_kinematics_chart_png, etc.)
# lives in lib/multistream/chart_renderer.py (imported at top of module).


def _safe_symbol_folder(symbol):
    clean = "".join(
        c if c.isalnum() or c in "-_." else "_"
        for c in str(symbol or "UNKNOWN").upper()
    )
    return clean or "UNKNOWN"


def _write_png_file_atomic(target_path, png_bytes):
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".tmp_{target_path.name}_{uuid4().hex[:6]}")
    try:
        tmp_path.write_bytes(png_bytes)
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


class ChartCaptureManager:
    """Dedicated start/stop-configurable thread saving per-symbol 3-panel PNG chart snapshots."""

    def __init__(self, coordinator, output_dir=None, enabled=None):
        self.provider = "CHART_CAPTURE"
        self.coordinator = coordinator
        base_dir = _get_app_base_dir()
        raw_dir = output_dir or _cfg.CHART_CAPTURE_DIR or str(_cfg.LOG_ROOT / "charts")
        cfg_path = Path(raw_dir)
        self.output_dir = cfg_path if cfg_path.is_absolute() else (base_dir / cfg_path)
        self.enabled = bool(_cfg.CHART_CAPTURE_ENABLED if enabled is None else enabled)
        self.only_updated = bool(_cfg.CHART_CAPTURE_ONLY_UPDATED)
        self.write_latest = bool(_cfg.CHART_CAPTURE_WRITE_LATEST)
        self.width = int(_cfg.CHART_CAPTURE_WIDTH)
        self.height = int(_cfg.CHART_CAPTURE_HEIGHT)
        self.history_bars = int(_cfg.CHART_CAPTURE_HISTORY_BARS)
        self.stale_after_seconds = int(_cfg.CHART_CAPTURE_STALE_AFTER_SECONDS)
        self.last_status = "idle" if self.enabled else "disabled"
        self.captures_total = 0
        self.last_capture_utc = None
        self.last_capture_symbol_count = 0
        self.last_captured_files = {}
        self._last_seen_signature = {}

        self._state_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._task_queue = queue.Queue(maxsize=32)
        self._worker_thread = None
        self._event_loop = None
        self._async_wake = None
        self._trigger_immediate_capture = False

    def _wake_async_loop(self):
        if self._async_wake is None or self._event_loop is None:
            return
        try:
            if not self._event_loop.is_closed():
                self._event_loop.call_soon_threadsafe(self._async_wake.set)
        except Exception:
            pass

    def _capture_symbol_sync(self, sym_data, smooth_cfg, minute_dt):
        sym = str(sym_data.get("symbol") or "").upper()
        folder = self.output_dir / _safe_symbol_folder(sym)
        stamp_dt = as_utc(minute_dt) if minute_dt is not None else datetime.now(UTC)
        dt_disp = as_display_tz(stamp_dt)
        tz_tag = (
            "".join(c for c in str(display_tz_abbr(dt_disp) or "TZ") if c.isalnum())
            or "TZ"
        )
        fname = (
            f"{_safe_symbol_folder(sym)}_{dt_disp.strftime('%Y%m%d_%H%M')}_{tz_tag}.png"
        )
        png_bytes = render_kinematics_chart_png(
            sym_data,
            smooth_config=smooth_cfg,
            finalized_minute=stamp_dt,
            width=self.width,
            height=self.height,
        )
        out_path = folder / fname
        _write_png_file_atomic(out_path, png_bytes)
        if self.write_latest:
            _write_png_file_atomic(folder / "latest.png", png_bytes)
        return str(out_path)

    def _process_snapshot_sync(self, minute_dt, snapshot):
        if not self.enabled:
            return 0
        now_utc = datetime.now(UTC)
        has_live_fn = getattr(self.coordinator, "has_recent_live_data", None)
        if callable(has_live_fn) and not has_live_fn(
            None, now=now_utc, max_age_seconds=self.stale_after_seconds
        ):
            with self._state_lock:
                if self.last_status != "stopped":
                    self.last_status = "paused_no_live_data"
            return 0
        smooth_cfg = snapshot.get("smooth_config") or {}
        candidates = snapshot.get("consolidated_symbols") or []
        saved_count = 0
        for sym_data in candidates:
            if self._stop_event.is_set() or not self.enabled:
                break
            sym = sym_data.get("symbol")
            if not sym:
                continue
            if callable(has_live_fn) and not has_live_fn(
                sym, now=now_utc, max_age_seconds=self.stale_after_seconds
            ):
                continue
            pts = sym_data.get("history_window") or []
            if not pts:
                continue
            sig = (
                sym_data.get("latest_bar_timestamp"),
                len(pts),
                len(sym_data.get("buy_events") or []),
                len(sym_data.get("sell_events") or []),
            )
            if self.only_updated and self._last_seen_signature.get(sym) == sig:
                continue
            saved_path = self._capture_symbol_sync(sym_data, smooth_cfg, minute_dt)
            with self._state_lock:
                self._last_seen_signature[sym] = sig
                self.last_captured_files[sym] = saved_path
                self.captures_total += 1
            saved_count += 1

        if saved_count > 0:
            with self._state_lock:
                self.last_capture_symbol_count = saved_count
                self.last_capture_utc = datetime.now(UTC).isoformat()
                self.last_status = "captured"
            logging.info(
                "CHART_CAPTURE_SAVED minute=%s symbols_saved=%d total=%d dir=%s",
                format_display_iso(minute_dt) if minute_dt is not None else "n/a",
                saved_count,
                self.captures_total,
                self.output_dir,
            )
        elif self.enabled:
            with self._state_lock:
                if self.last_status != "stopped":
                    self.last_status = "idle_no_updates"
        return saved_count

    def _thread_worker(self):
        logging.info(
            "CHART_CAPTURE_THREAD_STARTED thread=%s", threading.current_thread().name
        )
        try:
            while not self._stop_event.is_set():
                try:
                    item = self._task_queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                try:
                    if item is None:
                        break
                    minute_dt, snapshot = item
                    self._process_snapshot_sync(minute_dt, snapshot)
                except Exception as exc:
                    with self._state_lock:
                        self.last_status = f"error: {type(exc).__name__}"
                    logging.warning(
                        "CHART_CAPTURE_WORKER_ERROR error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )
                finally:
                    self._task_queue.task_done()
        finally:
            logging.info(
                "CHART_CAPTURE_THREAD_STOPPED thread=%s",
                threading.current_thread().name,
            )

    def _drain_task_queue_unlocked(self):
        while True:
            try:
                self._task_queue.get_nowait()
                self._task_queue.task_done()
            except queue.Empty:
                break

    def start_capture(self, persist_ini=True, ini_path=None):
        """Start the dedicated chart-capture worker thread and optionally persist to .ini."""
        if persist_ini:
            update_chart_capture_ini(True, ini_path=ini_path)
        with self._state_lock:
            self.output_dir.mkdir(parents=True, exist_ok=True)
            self.enabled = True
            self._stop_event.clear()
            if self._worker_thread is None or not self._worker_thread.is_alive():
                self._drain_task_queue_unlocked()
                self._worker_thread = threading.Thread(
                    target=self._thread_worker,
                    name="CHART_CAPTURE-worker",
                    daemon=True,
                )
                self._worker_thread.start()
            self.last_status = "running"
            self._trigger_immediate_capture = True
        self._wake_async_loop()
        logging.info(
            "CHART_CAPTURE_STARTED persist_ini=%s dir=%s", persist_ini, self.output_dir
        )
        return self.get_status()

    def stop_capture(self, persist_ini=True, ini_path=None, join_timeout=5.0):
        """Stop and join the dedicated chart-capture worker thread and optionally persist to .ini."""
        with self._state_lock:
            self.enabled = False
            self._trigger_immediate_capture = False
            self._stop_event.set()
            worker = self._worker_thread
            if worker is not None and worker.is_alive():
                self._drain_task_queue_unlocked()
                try:
                    self._task_queue.put_nowait(None)
                except queue.Full:
                    pass

        if worker is not None and worker.is_alive():
            worker.join(timeout=join_timeout)

        with self._state_lock:
            if worker is None or not worker.is_alive():
                self._worker_thread = None
            self.last_status = "stopped"

        if persist_ini:
            update_chart_capture_ini(False, ini_path=ini_path)
        self._wake_async_loop()
        logging.info("CHART_CAPTURE_STOPPED persist_ini=%s", persist_ini)
        return self.get_status()

    def get_status(self):
        with self._state_lock:
            alive = bool(
                self._worker_thread is not None and self._worker_thread.is_alive()
            )
            tname = self._worker_thread.name if alive else None
            return {
                "status": self.last_status,
                "enabled": bool(self.enabled),
                "thread_alive": alive,
                "thread_name": tname,
                "ini_enabled": _read_chart_capture_ini_enabled(),
                "output_dir": str(self.output_dir),
                "stale_after_seconds": self.stale_after_seconds,
                "display_timezone": display_tz_abbr(),
                "captures_total": self.captures_total,
                "last_capture_utc": self.last_capture_utc,
                "last_capture_symbol_count": self.last_capture_symbol_count,
            }

    def enqueue_snapshot(self, minute_dt, snapshot):
        if not self.enabled:
            return False
        with self._state_lock:
            if self._worker_thread is None or not self._worker_thread.is_alive():
                return False
        try:
            self._task_queue.put_nowait((minute_dt, snapshot))
            return True
        except queue.Full:
            # Drop stale unrendered frame and keep the latest snapshot
            try:
                self._task_queue.get_nowait()
                self._task_queue.task_done()
            except queue.Empty:
                pass
            try:
                self._task_queue.put_nowait((minute_dt, snapshot))
                return True
            except queue.Full:
                return False

    async def capture_minute(self, minute_dt):
        if not self.enabled:
            self.last_status = "disabled"
            return 0
        snapshot = build_kinematics_snapshot_data(
            self.coordinator, history_limit=self.history_bars
        )
        with self._state_lock:
            worker_alive = bool(
                self._worker_thread is not None and self._worker_thread.is_alive()
            )
        if worker_alive:
            return 1 if self.enqueue_snapshot(minute_dt, snapshot) else 0
        return await asyncio.to_thread(self._process_snapshot_sync, minute_dt, snapshot)

    async def run(self):
        self._event_loop = asyncio.get_running_loop()
        self._async_wake = asyncio.Event()

        if self.enabled:
            self.start_capture(persist_ini=False)
            logging.info(
                "CHART_CAPTURE_READY dir=%s bars=%d size=%dx%d only_updated=%s",
                self.output_dir,
                self.history_bars,
                self.width,
                self.height,
                self.only_updated,
            )
        else:
            with self._state_lock:
                self.last_status = "disabled"
            logging.info("CHART_CAPTURE_DISABLED enabled=False")

        wake_event = self.coordinator.subscribe_minute_finalized()
        last_processed_minute = self.coordinator.last_finalized
        try:
            while True:
                try:
                    if not self.enabled:
                        self._async_wake.clear()
                        if not self.enabled:
                            await self._async_wake.wait()
                            continue

                    now = datetime.now(UTC)
                    next_wake = (
                        now.replace(second=0, microsecond=0)
                        + MINUTE
                        + self.coordinator.delay
                        + timedelta(seconds=2)
                    )
                    wait_sec = max(1.0, (next_wake - now).total_seconds())
                    if self._trigger_immediate_capture:
                        wait_sec = 0.05

                    wait_finalized = asyncio.create_task(wake_event.wait())
                    wait_ctrl = asyncio.create_task(self._async_wake.wait())
                    try:
                        done, pending = await asyncio.wait(
                            {wait_finalized, wait_ctrl},
                            timeout=wait_sec,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        for t in pending:
                            t.cancel()
                        if done:
                            await asyncio.gather(*done, return_exceptions=True)
                    except Exception:
                        for t in (wait_finalized, wait_ctrl):
                            if not t.done():
                                t.cancel()
                        raise

                    if wake_event.is_set():
                        wake_event.clear()
                    if self._async_wake.is_set():
                        self._async_wake.clear()

                    if not self.enabled:
                        continue

                    cur_finalized = self.coordinator.last_finalized
                    force_now = bool(self._trigger_immediate_capture)
                    if force_now:
                        self._trigger_immediate_capture = False

                    if cur_finalized is not None and (
                        cur_finalized != last_processed_minute or force_now
                    ):
                        await self.capture_minute(cur_finalized)
                        last_processed_minute = cur_finalized
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_status = f"error: {type(exc).__name__}"
                    logging.warning(
                        "CHART_CAPTURE_ERROR error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )
                    await asyncio.sleep(2.0)
        finally:
            self.stop_capture(persist_ini=False, join_timeout=2.0)
