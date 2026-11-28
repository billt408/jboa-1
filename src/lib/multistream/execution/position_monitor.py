"""Position monitor, account snapshot, ex-ante contract selection, and dynamic exit rules.

Extracted from multiStreamRSI.py (Step 8 — Execution Layer).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``
so live configuration updates propagate automatically.
"""

import asyncio
import json
import logging
import math
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Optional

from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    build_trading_client,
    diagnose_trading_client_config,
)
from lib.multistream.config import (
    _normalize_dynamic_rules_mode,
    _provider_priority_score,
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
    as_utc,
    minute_utc,
)
from lib.multistream.trackers import _hist_minute_utc

__all__ = [
    "AlpacaPositionMonitor",
    "PositionMonitor",
    "_assign_chain_otm_ranks",
    "_calculate_budget_scaled_qty",
    "_compute_max_single_contract_budget",
    "_evaluate_dynamic_contract_rules",
    "_extract_account_field_num",
    "_fetch_alpaca_portfolio_history",
    "_format_rsi_unavailable_reason",
    "_has_complete_kinematics",
    "_has_finite_field",
    "_kinematics_entry_rank",
    "_replay_dynamic_exit_rules_timeline",
    "_select_best_kinematics_entry",
    "_select_ex_ante_option_contract",
    "extract_account_snapshot",
    "set_position_monitor_runtime",
]

_LOGGER_FACTORY = None


def set_position_monitor_runtime(*, logger_factory=None) -> None:
    """Register runtime logger factory injected from multiStreamRSI.py."""
    global _LOGGER_FACTORY
    if logger_factory is not None:
        _LOGGER_FACTORY = logger_factory


def _create_logger(name: str, suffix: str = ""):
    if callable(_LOGGER_FACTORY):
        return _LOGGER_FACTORY(name, suffix)
    return logging.getLogger(f"rsi.{name}{suffix}")


def _evaluate_dynamic_contract_rules(
    *,
    pnl_pct,
    peak_pnl_pct,
    drawdown_pct,
    pnl_series=None,
    spread_pct=None,
    hold_minutes=0.0,
    underlying_v=None,
    loss_streak=0,
    static_params=None,
    mode=None,
):
    """Compute zero-hindsight dynamic exit thresholds for an open/tracked contract.

    Combines:
      1. Peak-Ratcheting Trailing Stop (tightens drawdown as peak P/L climbs)
      2. Dynamic Breakeven Floor (protects winners once peak >= breakeven activation)
      3. Volatility & Bid/Ask Spread Adaptation (scales drawdown & soft stop-loss to
         contract-specific observed minute-to-minute P/L sigma and live spread_pct)

    Never alters execution directly — caller inspects mode ('off' | 'view_only' | 'view_and_act').
    """
    sp = static_params or {}
    eff_mode = (
        _normalize_dynamic_rules_mode(mode)
        if mode is not None
        else _cfg.OPTION_SELL_DYNAMIC_RULES_MODE
    ) or "off"
    static_ts_act = float(
        sp.get("trailing_activation_pct", _cfg.OPTION_SELL_TRAILING_ACTIVATION_PCT) or 0.0
    )
    static_ts_dd = float(
        sp.get("trailing_drawdown_pct", _cfg.OPTION_SELL_TRAILING_DRAWDOWN_PCT) or 0.0
    )
    static_ts_req_v = bool(
        sp.get(
            "trailing_require_negative_velocity",
            _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY,
        )
    )
    static_sl_pct = float(sp.get("stop_loss_pct", _cfg.OPTION_SELL_STOP_LOSS_PCT) or 0.0)
    static_sl_hard = float(
        sp.get("stop_loss_hard_pct", _cfg.OPTION_SELL_STOP_LOSS_HARD_PCT) or 0.0
    )
    static_sl_mins = int(
        sp.get("stop_loss_consecutive_minutes", _cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES)
        or 5
    )
    static_min_hold = int(
        sp.get("min_hold_minutes", _cfg.OPTION_SELL_MIN_HOLD_MINUTES) or 0
    )

    tiers = _cfg.OPTION_SELL_DYNAMIC_RATCHET_TIERS or ((5.0, 4.0), (10.0, 3.0), (20.0, 2.0))
    be_act_pct = float(_cfg.OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT or 0.0)
    be_floor_pct = 0.5
    vol_adapt_on = bool(_cfg.OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED)
    min_samples = max(2, int(_cfg.OPTION_SELL_DYNAMIC_MIN_SAMPLES or 3))

    cur_pnl = _opt_safe_float(pnl_pct, None)
    pk_pnl = _opt_safe_float(peak_pnl_pct, cur_pnl)
    dd_pct = max(0.0, _opt_safe_float(drawdown_pct, 0.0) or 0.0)
    spr_val = _opt_safe_float(spread_pct, None)
    if spr_val is not None and (spr_val < 0 or spr_val > 100.0):
        spr_val = None
    vel_val = _opt_safe_float(underlying_v, None)

    # 1. Observed minute-to-minute P/L% volatility (sigma of deltas)
    clean_series = []
    for x in (pnl_series or []):
        xf = _opt_safe_float(x, None)
        if xf is not None:
            clean_series.append(xf)
    pnl_deltas = [
        clean_series[i] - clean_series[i - 1]
        for i in range(1, len(clean_series))
    ]
    sample_count = len(clean_series)
    vol_sigma_pct = None
    vol_mult = 1.0
    if vol_adapt_on and len(pnl_deltas) >= max(1, min_samples - 1):
        mean_d = sum(pnl_deltas) / len(pnl_deltas)
        var_d = sum((d - mean_d) ** 2 for d in pnl_deltas) / max(1, len(pnl_deltas))
        vol_sigma_pct = round(math.sqrt(max(0.0, var_d)), 2)
        # Baseline 1m option P/L sigma ~ 2.0% -> clamp multiplier [0.80, 1.40]
        vol_mult = min(1.40, max(0.80, vol_sigma_pct / 2.0)) if vol_sigma_pct > 0 else 0.85

    spread_mult = 1.0
    if vol_adapt_on and spr_val is not None and spr_val > 2.0:
        spread_mult = min(1.35, 1.0 + ((spr_val - 2.0) / 10.0))

    adapt_mult = round(
        min(1.50, max(0.75, max(vol_mult, spread_mult))) if vol_adapt_on else 1.0,
        2,
    )

    # 2. Peak-Ratcheting Trailing Stop Ladder
    lowest_tier_act = tiers[0][0] if tiers else static_ts_act
    eff_ts_act = min(static_ts_act, lowest_tier_act) if static_ts_act > 0 else lowest_tier_act
    active_tier = None
    base_ts_dd = static_ts_dd
    if pk_pnl is not None:
        for t_pk, t_dd in tiers:
            if pk_pnl >= t_pk:
                active_tier = (t_pk, t_dd)
                base_ts_dd = t_dd

    # Apply volatility/spread scaling + minimum noise floor above half-spread
    spread_dd_floor = round(spr_val * 0.60, 2) if (vol_adapt_on and spr_val is not None) else 0.0
    raw_dyn_dd = base_ts_dd * adapt_mult
    eff_ts_dd = round(max(1.5, spread_dd_floor, min(15.0, raw_dyn_dd)), 2) if base_ts_dd > 0 else static_ts_dd

    # 3. Volatility/Spread-Adaptive Soft Stop-Loss
    if static_sl_pct > 0:
        raw_dyn_sl = static_sl_pct * adapt_mult
        if vol_adapt_on and spr_val is not None:
            raw_dyn_sl = max(raw_dyn_sl, spr_val * 1.25)
        if static_sl_hard > 0:
            raw_dyn_sl = min(raw_dyn_sl, max(1.0, static_sl_hard - 1.0))
        eff_sl_pct = round(max(2.0, raw_dyn_sl), 2)
    else:
        eff_sl_pct = 0.0

    # 4. Arming & Dynamic Trigger Evaluation (Shadow or Active)
    ratchet_armed = bool(pk_pnl is not None and pk_pnl >= eff_ts_act and eff_ts_dd > 0)
    breakeven_armed = bool(
        be_act_pct > 0 and pk_pnl is not None and pk_pnl >= be_act_pct
    )
    vel_ok = (not static_ts_req_v) or (vel_val is not None and vel_val < 0)

    would_trigger = False
    trigger_kind = None
    trigger_reason = None
    status = "UNARMED"

    if ratchet_armed:
        status = "RATCHET_ARMED"
        if dd_pct > eff_ts_dd:
            if vel_ok:
                would_trigger = True
                trigger_kind = "dynamic_trailing_stop"
                tier_lbl = (
                    f"tier>={active_tier[0]:.0f}%->base{active_tier[1]:.1f}%"
                    if active_tier
                    else f"base{base_ts_dd:.1f}%"
                )
                trigger_reason = (
                    f"dynamic_ratchet_ts(peak={pk_pnl:+.2f}%,pnl={cur_pnl:+.2f}%,"
                    f"dd={dd_pct:.2f}%>{eff_ts_dd:.2f}%,{tier_lbl},x{adapt_mult:.2f})"
                )
                status = "WOULD_EXIT" if eff_mode != "view_and_act" else "TRIGGERED"
            else:
                status = "RATCHET_HOLD_VEL"

    if not would_trigger and breakeven_armed and cur_pnl is not None:
        if cur_pnl <= be_floor_pct:
            if vel_ok:
                would_trigger = True
                trigger_kind = "dynamic_breakeven"
                trigger_reason = (
                    f"dynamic_breakeven(peak={pk_pnl:+.2f}%>={be_act_pct:.1f}%,"
                    f"pnl={cur_pnl:+.2f}%<=+{be_floor_pct:.1f}%)"
                )
                status = "WOULD_EXIT" if eff_mode != "view_and_act" else "TRIGGERED"
            elif status == "UNARMED":
                status = "BE_HOLD_VEL"
        elif status == "UNARMED":
            status = "BE_ARMED"

    # Check adaptive soft stop-loss breach status (informational / active)
    dyn_sl_breached = bool(
        eff_sl_pct > 0 and cur_pnl is not None and cur_pnl < -eff_sl_pct
    )
    in_hold_grace = static_min_hold > 0 and float(hold_minutes or 0.0) < static_min_hold
    if not would_trigger and dyn_sl_breached:
        if status == "UNARMED":
            status = "SL_GRACE" if in_hold_grace else (
                "SL_WATCH" if loss_streak < static_sl_mins else "SL_READY"
            )

    tier_ladder = [
        {
            "peak_pct": t_pk,
            "base_dd_pct": t_dd,
            "eff_dd_pct": round(max(1.5, spread_dd_floor, min(15.0, t_dd * adapt_mult)), 2),
            "active": bool(active_tier is not None and active_tier[0] == t_pk),
            "reached": bool(pk_pnl is not None and pk_pnl >= t_pk),
        }
        for t_pk, t_dd in tiers
    ]

    return {
        "mode": eff_mode,
        "status": status,
        "pnl_pct": round(cur_pnl, 2) if cur_pnl is not None else None,
        "peak_pnl_pct": round(pk_pnl, 2) if pk_pnl is not None else None,
        "drawdown_pct": round(dd_pct, 2),
        "hold_minutes": round(float(hold_minutes or 0.0), 2),
        "samples": sample_count,
        "vol_sigma_pct": vol_sigma_pct,
        "spread_pct": round(spr_val, 2) if spr_val is not None else None,
        "vol_adapt_enabled": vol_adapt_on,
        "adapt_mult": adapt_mult,
        "static_ts_activation_pct": round(static_ts_act, 2),
        "static_ts_drawdown_pct": round(static_ts_dd, 2),
        "eff_ts_activation_pct": round(eff_ts_act, 2),
        "eff_ts_drawdown_pct": round(eff_ts_dd, 2),
        "active_ratchet_tier": (
            {"peak_pct": active_tier[0], "base_dd_pct": active_tier[1]}
            if active_tier is not None
            else None
        ),
        "tier_ladder": tier_ladder,
        "ratchet_armed": ratchet_armed,
        "breakeven_activation_pct": round(be_act_pct, 2),
        "breakeven_floor_pct": be_floor_pct,
        "breakeven_armed": breakeven_armed,
        "static_sl_pct": round(static_sl_pct, 2),
        "eff_sl_pct": round(eff_sl_pct, 2),
        "dyn_sl_breached": dyn_sl_breached,
        "underlying_v": round(vel_val, 4) if vel_val is not None else None,
        "require_neg_vel": static_ts_req_v,
        "vel_ok": vel_ok,
        "would_trigger": would_trigger,
        "trigger_kind": trigger_kind,
        "trigger_reason": trigger_reason,
    }


def _replay_dynamic_exit_rules_timeline(
    ordered_points: list,
    entry_price: float,
    exit_price: Optional[float],
    qty: int,
    actual_pnl_pct: Optional[float],
    actual_pnl_dollars: Optional[float],
    is_open: bool,
    static_params: Optional[dict] = None,
    mode: Optional[str] = None,
) -> dict:
    """Causally replay Dynamic Exit Rules bar-by-bar over a contract's Find Best timeline
    to locate the exact first bar where Peak-Ratcheting Trailing Stop, Breakeven Profit Lock,
    or Vol/Spread-Adaptive Soft Stop-Loss would have triggered an exit, together with the
    simulated sell price, simulated P/L (% and $), and dollar/pct delta vs actual exit/mark."""
    sp = static_params or {}
    sl_enabled = bool(sp.get("stop_loss_enabled", _cfg.OPTION_SELL_STOP_LOSS_ENABLED))
    sl_mins = max(
        1,
        int(sp.get("stop_loss_consecutive_minutes", _cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES) or 5),
    )
    sl_req_kin = bool(sp.get("stop_loss_require_kinematics", _cfg.OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS))
    min_hold = max(0, int(sp.get("min_hold_minutes", _cfg.OPTION_SELL_MIN_HOLD_MINUTES) or 0))
    eff_qty = max(1, int(qty or 1))
    eff_entry = _opt_safe_float(entry_price, None)

    valid_points = [
        p for p in (ordered_points or [])
        if isinstance(p, dict) and _opt_safe_float(p.get("pnl_pct"), None) is not None
    ]
    total_bars = len(valid_points)

    # Reference actual exit (closed trade) or latest mark (open trade)
    last_pt = valid_points[-1] if valid_points else None
    ref_exit_price = _opt_safe_float(exit_price, None)
    if ref_exit_price is None and last_pt is not None:
        ref_exit_price = _opt_safe_float(last_pt.get("price"), None)
    ref_pnl_pct = _opt_safe_float(actual_pnl_pct, None)
    if ref_pnl_pct is None and last_pt is not None:
        ref_pnl_pct = _opt_safe_float(last_pt.get("pnl_pct"), None)
    ref_pnl_dollars = _opt_safe_float(actual_pnl_dollars, None)
    if ref_pnl_dollars is None and ref_exit_price is not None and eff_entry is not None:
        ref_pnl_dollars = round((ref_exit_price - eff_entry) * eff_qty * 100.0, 2)
    elif ref_pnl_dollars is None and last_pt is not None:
        ref_pnl_dollars = _opt_safe_float(last_pt.get("pnl_dollars"), None)

    base_out = {
        "triggered": False,
        "bars_evaluated": total_bars,
        "bar_index": None,
        "timestamp_utc": None,
        "timestamp_epoch_ms": None,
        "minutes_after_buy": None,
        "source": None,
        "trigger_kind": None,
        "trigger_reason": None,
        "sim_exit_price": None,
        "sim_pnl_pct": None,
        "sim_pnl_dollars": None,
        "actual_exit_price": round(ref_exit_price, 4) if ref_exit_price is not None else None,
        "actual_pnl_pct": round(ref_pnl_pct, 2) if ref_pnl_pct is not None else None,
        "actual_pnl_dollars": round(ref_pnl_dollars, 2) if ref_pnl_dollars is not None else None,
        "delta_vs_actual_dollars": None,
        "delta_vs_actual_pct": None,
        "peak_pnl_pct_at_trigger": None,
        "drawdown_pct_at_trigger": None,
        "eff_ts_drawdown_pct_at_trigger": None,
        "eff_sl_pct_at_trigger": None,
        "adapt_mult_at_trigger": None,
        "underlying_v_at_trigger": None,
        "active_ratchet_tier_at_trigger": None,
        "is_open": bool(is_open),
    }
    if total_bars == 0:
        return base_out

    pnl_seq_so_far: list = []
    last_vol_min: Optional[int] = None
    running_peak_pnl: Optional[float] = None
    latest_spread_pct: Optional[float] = None
    sl_streak = 0
    last_sl_min: Optional[int] = None

    for idx, pt in enumerate(valid_points):
        try:
            p_pnl = _opt_safe_float(pt.get("pnl_pct"), None)
            if p_pnl is None:
                continue
            p_price = _opt_safe_float(pt.get("price"), None)
            p_epoch = pt.get("timestamp_epoch_ms")
            min_bucket = int(p_epoch // 60000) if isinstance(p_epoch, (int, float)) else None
            if min_bucket is not None and min_bucket == last_vol_min and pnl_seq_so_far:
                pnl_seq_so_far[-1] = p_pnl
            else:
                pnl_seq_so_far.append(p_pnl)
                last_vol_min = min_bucket

            if running_peak_pnl is None or p_pnl > running_peak_pnl:
                running_peak_pnl = p_pnl
            pf = 1.0 + (running_peak_pnl / 100.0)
            cf = 1.0 + (p_pnl / 100.0)
            dd_pct = ((pf - cf) / pf) * 100.0 if (pf > 0 and cf < pf) else 0.0

            p_spr = _opt_safe_float(pt.get("spread_pct"), None)
            if p_spr is not None and 0.0 <= p_spr <= 100.0:
                latest_spread_pct = p_spr
            p_hold = max(0.0, _opt_safe_float(pt.get("minutes_after_buy"), 0.0) or 0.0)
            p_v = _opt_safe_float(pt.get("v"), None)

            bar_eval = _evaluate_dynamic_contract_rules(
                pnl_pct=p_pnl,
                peak_pnl_pct=running_peak_pnl,
                drawdown_pct=dd_pct,
                pnl_series=pnl_seq_so_far,
                spread_pct=latest_spread_pct,
                hold_minutes=p_hold,
                underlying_v=p_v,
                loss_streak=sl_streak,
                static_params=sp,
                mode=mode,
            )

            eff_sl = _opt_safe_float(bar_eval.get("eff_sl_pct"), 0.0) or 0.0
            if eff_sl > 0 and p_pnl < -eff_sl:
                if min_bucket is None or min_bucket != last_sl_min:
                    sl_streak += 1
                    last_sl_min = min_bucket
            else:
                sl_streak = 0
                last_sl_min = None

            trig_kind = None
            trig_reason = None
            if bar_eval.get("would_trigger"):
                trig_kind = bar_eval.get("trigger_kind")
                trig_reason = bar_eval.get("trigger_reason")
            elif (
                sl_enabled
                and eff_sl > 0
                and p_pnl < -eff_sl
                and (min_hold <= 0 or p_hold >= min_hold)
                and sl_streak >= sl_mins
                and ((not sl_req_kin) or (p_v is not None and p_v < 0))
            ):
                trig_kind = "dynamic_adaptive_sl"
                trig_reason = (
                    f"dynamic_adaptive_sl(pnl={p_pnl:+.2f}%<-{eff_sl:.2f}%,"
                    f"streak={sl_streak}/{sl_mins},x{float(bar_eval.get('adapt_mult') or 1.0):.2f})"
                )

            if trig_kind:
                sim_price = (
                    round(p_price, 4)
                    if (p_price is not None and p_price > 0)
                    else (
                        round(eff_entry * (1.0 + p_pnl / 100.0), 4)
                        if (eff_entry is not None and eff_entry > 0)
                        else None
                    )
                )
                sim_pnl_pct = round(p_pnl, 2)
                if sim_price is not None and eff_entry is not None:
                    sim_pnl_dollars = round((sim_price - eff_entry) * eff_qty * 100.0, 2)
                else:
                    sim_pnl_dollars = _opt_safe_float(pt.get("pnl_dollars"), None)
                    if sim_pnl_dollars is not None:
                        sim_pnl_dollars = round(sim_pnl_dollars, 2)

                delta_dollars = (
                    round(sim_pnl_dollars - ref_pnl_dollars, 2)
                    if (sim_pnl_dollars is not None and ref_pnl_dollars is not None)
                    else None
                )
                delta_pct = (
                    round(sim_pnl_pct - ref_pnl_pct, 2)
                    if (sim_pnl_pct is not None and ref_pnl_pct is not None)
                    else None
                )
                base_out.update({
                    "triggered": True,
                    "bar_index": idx,
                    "timestamp_utc": pt.get("timestamp_utc"),
                    "timestamp_epoch_ms": p_epoch,
                    "minutes_after_buy": round(p_hold, 2),
                    "source": pt.get("source"),
                    "trigger_kind": trig_kind,
                    "trigger_reason": trig_reason,
                    "sim_exit_price": sim_price,
                    "sim_pnl_pct": sim_pnl_pct,
                    "sim_pnl_dollars": sim_pnl_dollars,
                    "delta_vs_actual_dollars": delta_dollars,
                    "delta_vs_actual_pct": delta_pct,
                    "peak_pnl_pct_at_trigger": round(running_peak_pnl, 2),
                    "drawdown_pct_at_trigger": round(dd_pct, 2),
                    "eff_ts_drawdown_pct_at_trigger": bar_eval.get("eff_ts_drawdown_pct"),
                    "eff_sl_pct_at_trigger": bar_eval.get("eff_sl_pct"),
                    "adapt_mult_at_trigger": bar_eval.get("adapt_mult"),
                    "underlying_v_at_trigger": round(p_v, 4) if p_v is not None else None,
                    "active_ratchet_tier_at_trigger": bar_eval.get("active_ratchet_tier"),
                })
                break
        except Exception:
            continue

    return base_out

# Chart capture, broker routing, dashboard & feature toggle defaults live in lib/multistream/config.py

# TradingView payload validators live in lib/multistream/engine/providers.py.


# Broker client factories (build_trading_client, build_option_chain_client,
# diagnose_trading_client_config, _unpack_pruned_option_chain_result, etc.)
# live in lib/multistream/brokers/alpaca_factory.py.


def _has_complete_kinematics(entry):
    """Return True iff entry contains finite rsi, velocity, and acceleration."""
    if not entry:
        return False
    rsi = entry.get("rsi")
    if rsi is None or isinstance(rsi, bool):
        return False
    vel = (
        entry.get("smoothed_velocity")
        if entry.get("smoothed_velocity") is not None
        else entry.get("price_velocity")
    )
    acc = (
        entry.get("smoothed_acceleration")
        if entry.get("smoothed_acceleration") is not None
        else entry.get("price_acceleration")
    )
    if vel is None or acc is None or isinstance(vel, bool) or isinstance(acc, bool):
        return False
    try:
        return (
            math.isfinite(float(rsi))
            and math.isfinite(float(vel))
            and math.isfinite(float(acc))
        )
    except (TypeError, ValueError):
        return False


def _has_finite_field(entry, *keys):
    if not isinstance(entry, dict):
        return False
    for k in keys:
        val = entry.get(k)
        if val is None or isinstance(val, bool):
            continue
        try:
            if math.isfinite(float(val)):
                return True
        except (TypeError, ValueError):
            continue
    return False


def _kinematics_entry_rank(provider, entry, *, is_current=True, is_recent=True, is_connected=True):
    """Rank kinematics entry by freshness, completeness, health, and [market_signal_providers] priority."""
    if not isinstance(entry, dict):
        return (-1, 0, 0, 0, 0, 0, 0, 0, 0, 0, "")
    prio_score = _provider_priority_score(provider)
    has_complete = _has_complete_kinematics(entry)
    has_rsi = _has_finite_field(entry, "rsi")
    has_vel = _has_finite_field(entry, "smoothed_velocity", "price_velocity")
    has_close = _has_finite_field(entry, "close")
    changes = entry.get("rsi_changes")
    changes_val = (
        int(changes)
        if isinstance(changes, (int, float)) and not isinstance(changes, bool)
        else -1
    )
    ts = str(entry.get("timestamp") or "")
    if has_complete:
        tier = 3
    elif has_rsi:
        tier = 2
    elif has_close or has_vel:
        tier = 1
    else:
        tier = 0
    cur_flag = 1 if is_current else 0
    rec_flag = 1 if is_recent else 0
    conn_flag = 1 if is_connected else 0
    return (
        1 if (tier >= 3 and cur_flag) else 0,
        1 if (tier >= 3 and rec_flag) else 0,
        tier,
        cur_flag,
        rec_flag,
        conn_flag,
        prio_score,
        1 if has_vel else 0,
        changes_val,
        1 if has_close else 0,
        ts,
    )


def _select_best_kinematics_entry(coordinator, symbol):
    """Return (provider, latest_entry) prioritizing healthy, fresh bars in [market_signal_providers] priority order."""
    candidates = []
    for (provider, sym), hist in coordinator.kinematics_history.items():
        if sym != symbol or not hist:
            continue
        cand = hist[-1]
        cand_min = _hist_minute_utc(cand)
        candidates.append((provider, cand, cand_min))
    if not candidates:
        return None, None

    ref_min = getattr(coordinator, "last_finalized", None)
    if ref_min is not None:
        ref_min = minute_utc(as_utc(ref_min))
    else:
        valid_mins = [
            cm for _, c, cm in candidates if cm is not None and _has_complete_kinematics(c)
        ] or [cm for _, _, cm in candidates if cm is not None]
        ref_min = max(valid_mins) if valid_mins else None

    connected_map = getattr(coordinator, "connected", None) or {}
    best_provider = None
    best_entry = None
    best_rank = None
    for provider, cand, cand_min in candidates:
        if ref_min is not None and cand_min is not None:
            is_current = cand_min >= ref_min
            is_recent = cand_min >= (ref_min - MINUTE)
        else:
            is_current = True
            is_recent = True
        is_connected = bool(connected_map.get(provider, True))
        rank = _kinematics_entry_rank(
            provider,
            cand,
            is_current=is_current,
            is_recent=is_recent,
            is_connected=is_connected,
        )
        if best_rank is None or rank > best_rank:
            best_rank = rank
            best_provider = provider
            best_entry = cand
    return best_provider, best_entry


def _format_rsi_unavailable_reason(entry):
    """Build a concise, informative rsi_unavailable reason preserving the prefix."""
    if not isinstance(entry, dict):
        return "rsi_unavailable"
    changes = entry.get("rsi_changes")
    period = entry.get("rsi_period")
    if (
        isinstance(changes, (int, float))
        and not isinstance(changes, bool)
        and isinstance(period, (int, float))
        and not isinstance(period, bool)
        and int(period) > 0
        and int(changes) < int(period)
    ):
        return f"rsi_unavailable(warming={int(changes)}/{int(period)})"
    close_val = entry.get("close")
    if close_val is not None and not isinstance(close_val, bool):
        try:
            cf = float(close_val)
            if math.isfinite(cf):
                return f"rsi_unavailable(close={cf:.2f})"
        except (TypeError, ValueError):
            pass
    return "rsi_unavailable"


def _extract_account_field_num(obj, *attrs, default=None):
    """Safely extract the first finite float from an account object, dict, or .raw dict."""
    raw_map = getattr(obj, "raw", None)
    if not isinstance(raw_map, dict):
        raw_map = obj if isinstance(obj, dict) else {}
    for attr in attrs:
        val = obj.get(attr) if isinstance(obj, dict) else getattr(obj, attr, None)
        if val is None and isinstance(raw_map, dict):
            val = raw_map.get(attr)
        if val is None or isinstance(val, bool):
            continue
        try:
            fval = float(val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(fval):
            return fval
    return default


def _fetch_alpaca_portfolio_history(credentials, paper=None, timeout=8.0):
    """Fetch Alpaca account portfolio history (period=all, timeframe=1D) via
    GET /v2/account/portfolio/history to determine true account base_value for Overall P/L."""
    keys = credentials if isinstance(credentials, dict) else {}
    api_key = str(keys.get("alpaca_key") or "").strip()
    api_secret = str(keys.get("alpaca_secret") or "").strip()
    if not api_key or not api_secret:
        return None
    use_paper = _cfg.ALPACA_PAPER if paper is None else bool(paper)
    base_url = (
        "https://paper-api.alpaca.markets"
        if use_paper
        else "https://api.alpaca.markets"
    )
    url = f"{base_url}/v2/account/portfolio/history?period=all&timeframe=1D"
    req = urllib.request.Request(
        url,
        headers={
            "APCA-API-KEY-ID": api_key,
            "APCA-API-SECRET-KEY": api_secret,
            "Accept": "application/json",
            "User-Agent": "JBOA-RSI/1.0",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=float(timeout)) as resp:
        raw_body = resp.read().decode("utf-8", errors="replace")
    data = json.loads(raw_body)
    if not isinstance(data, dict):
        return None
    base_val = _opt_safe_float(data.get("base_value"), None)
    if base_val is None or base_val <= 0:
        eq_list = data.get("equity") or []
        for eq_item in eq_list:
            ev = _opt_safe_float(eq_item, None)
            if ev is not None and ev > 0:
                base_val = ev
                break
    return {
        "base_value": round(base_val, 2) if (base_val is not None and base_val > 0) else None,
        "timeframe": data.get("timeframe"),
        "fetched_utc": datetime.now(timezone.utc).isoformat(),
    }


def extract_account_snapshot(
    account,
    positions=None,
    provider=None,
    env_label=None,
    coordinator=None,
    day_baseline_map=None,
    now_utc=None,
    portfolio_history=None,
    market_clock=None,
):
    """Normalize account balances & P/L across Alpaca and Tastytrade providers."""
    prov = str(provider or _cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
    if env_label is None:
        if prov == "tastytrade":
            env_label = str(_cfg.TASTYTRADE_TRANSACTION_ENV or "sandbox").strip().lower()
        else:
            env_label = "paper" if _cfg.ALPACA_PAPER else "live"
    poll_dt = now_utc or datetime.now(timezone.utc)
    raw_map = getattr(account, "raw", None)
    if not isinstance(raw_map, dict):
        raw_map = account if isinstance(account, dict) else {}

    acct_num = ""
    for k in ("account_number", "account-number", "id"):
        v = account.get(k) if isinstance(account, dict) else getattr(account, k, None)
        if v is None and isinstance(raw_map, dict):
            v = raw_map.get(k)
        if v is not None and str(v).strip():
            acct_num = str(v).strip()
            break

    equity = round(
        _extract_account_field_num(
            account, "equity", "net-liquidating-value", default=0.0
        )
        or 0.0,
        2,
    )
    cash = round(
        _extract_account_field_num(account, "cash", "cash-balance", default=0.0) or 0.0,
        2,
    )
    buying_power = round(
        _extract_account_field_num(
            account,
            "buying_power",
            "derivative-buying-power",
            "equity-buying-power",
            default=0.0,
        )
        or 0.0,
        2,
    )
    available_to_invest_source = "broker"
    if prov == "tastytrade":
        # Tastytrade cash & sandbox accounts frequently report derivative-buying-power=0.0
        # even when cash-balance / equity-buying-power is funded (e.g., $100,000.00).
        # Select the first strictly positive field in priority order rather than short-circuiting on 0.0.
        tt_avail_candidates = (
            ("derivative_buying_power", ("options_buying_power", "derivative-buying-power")),
            ("equity_buying_power", ("equity_buying_power", "equity-buying-power")),
            ("cash_available_to_withdraw", ("cash_available_to_withdraw", "cash-available-to-withdraw")),
            ("cash_balance", ("cash", "cash-balance")),
            ("buying_power", ("buying_power",)),
        )
        avail_raw = 0.0
        available_to_invest_source = "zero"
        for src_label, field_names in tt_avail_candidates:
            cand = _extract_account_field_num(account, *field_names, default=None)
            if cand is not None and cand > 0.0:
                avail_raw = cand
                available_to_invest_source = src_label
                break
    else:
        avail_raw = _extract_account_field_num(
            account,
            "options_buying_power",
            "non_marginable_buying_power",
            "cash",
            "buying_power",
            default=0.0,
        )
        available_to_invest_source = "alpaca_buying_power"
    available_to_invest = round(max(0.0, avail_raw or 0.0), 2)

    long_mv = abs(
        _extract_account_field_num(account, "long_market_value", default=0.0) or 0.0
    )
    short_mv = abs(
        _extract_account_field_num(account, "short_market_value", default=0.0) or 0.0
    )
    acct_invested = round(long_mv + short_mv, 2)

    pos_list = list(positions or [])
    pos_invested = 0.0
    open_unrealized_pl = 0.0
    open_cost_basis = 0.0
    intraday_pl_vals = []
    for p in pos_list:
        mv = abs(_extract_account_field_num(p, "market_value", default=0.0) or 0.0)
        cb = abs(_extract_account_field_num(p, "cost_basis", default=0.0) or 0.0)
        pos_invested += mv if mv > 0 else cb
        open_unrealized_pl += (
            _extract_account_field_num(p, "unrealized_pl", default=0.0) or 0.0
        )
        open_cost_basis += cb
        ipl = _extract_account_field_num(p, "unrealized_intraday_pl", default=None)
        if ipl is not None:
            intraday_pl_vals.append(ipl)
    pos_invested = round(pos_invested, 2)
    open_unrealized_pl = round(open_unrealized_pl, 2)
    open_cost_basis = round(open_cost_basis, 2)

    balance_invested = acct_invested if acct_invested > 0 else pos_invested

    # Buffer / investable capital calculations
    withhold_pct = min(100.0, max(0.0, float(_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT)))
    single_trade_cap = max(0.0, float(_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS))
    investable_total_base = round(available_to_invest + balance_invested, 2)
    max_investable_balance = round(
        investable_total_base * (1.0 - withhold_pct / 100.0), 2
    )
    remaining_investable_budget = round(
        max(0.0, min(available_to_invest, max_investable_balance - balance_invested)),
        2,
    )

    # Closed option history P/L (for Overall P/L and Today's P/L fallback)
    closed_realized_pl = 0.0
    closed_cost_basis = 0.0
    closed_today_pl = 0.0
    et_today = poll_dt.astimezone(MARKET_TZ).date()
    if coordinator is not None and hasattr(coordinator, "option_history"):
        try:
            seller_sum = coordinator.option_history.get_seller_summary() or {}
            closed_realized_pl = round(
                _opt_safe_float(seller_sum.get("total_pnl_dollars"), 0.0) or 0.0, 2
            )
            closed_cost_basis = round(
                abs(_opt_safe_float(seller_sum.get("total_cost_basis"), 0.0) or 0.0), 2
            )
            with coordinator.option_history._lock:
                for rec in list(coordinator.option_history.closed_contracts):
                    s_dt = _opt_parse_utc(rec.get("sold_at_utc"))
                    if s_dt is not None and s_dt.astimezone(MARKET_TZ).date() == et_today:
                        closed_today_pl += (
                            _opt_safe_float(rec.get("total_pnl_dollars"), 0.0) or 0.0
                        )
            closed_today_pl = round(closed_today_pl, 2)
        except Exception:
            pass

    # Determine if US equity/options market is closed for the entire calendar day
    # (weekend, NYSE holiday via broker clock, or weekday before 04:00 ET daily reset).
    now_et = poll_dt.astimezone(MARKET_TZ)
    closed_day_reason = None
    if now_et.weekday() >= 5:
        closed_day_reason = "weekend"
    elif now_et.hour < 4:
        closed_day_reason = "pre_session_reset"
    elif market_clock is not None:
        try:
            clk_open = bool(
                market_clock.get("is_open")
                if isinstance(market_clock, dict)
                else getattr(market_clock, "is_open", False)
            )
            clk_next_open = (
                market_clock.get("next_open")
                if isinstance(market_clock, dict)
                else getattr(market_clock, "next_open", None)
            )
            if not clk_open and clk_next_open is not None and now_et.hour < 16:
                next_dt = (
                    clk_next_open
                    if isinstance(clk_next_open, datetime)
                    else _opt_parse_utc(str(clk_next_open))
                )
                if next_dt is not None:
                    if next_dt.tzinfo is None:
                        next_dt = next_dt.replace(tzinfo=UTC)
                    if next_dt.astimezone(MARKET_TZ).date() > now_et.date():
                        closed_day_reason = "market_holiday"
        except Exception:
            pass

    # Today's P/L (broker equity delta -> Tastytrade realized day gain + intraday -> intraday/baseline)
    today_pl = None
    today_pl_pct = None
    today_pl_source = "unavailable"
    last_session_pl = None
    last_session_pl_pct = None
    last_equity = _extract_account_field_num(account, "last_equity", default=None)
    if last_equity is not None and last_equity > 0:
        raw_sess_pl = round(equity - last_equity, 2)
        raw_sess_pct = round((raw_sess_pl / last_equity) * 100.0, 2)
        last_session_pl = raw_sess_pl
        last_session_pl_pct = raw_sess_pct
        if closed_day_reason and closed_today_pl == 0.0:
            today_pl = 0.0
            today_pl_pct = 0.0
            today_pl_source = closed_day_reason
        else:
            today_pl = raw_sess_pl
            today_pl_pct = raw_sess_pct
            today_pl_source = "broker_equity"
    else:
        realized_day_gain = _extract_account_field_num(
            account, "realized_day_gain", "realized-day-gain", default=None
        )
        if closed_day_reason and closed_today_pl == 0.0 and not realized_day_gain:
            today_pl = 0.0
            today_pl_pct = 0.0
            today_pl_source = closed_day_reason
        elif realized_day_gain is not None or intraday_pl_vals:
            day_open_pl = round(sum(intraday_pl_vals), 2)
            day_real_pl = (
                round(realized_day_gain, 2)
                if realized_day_gain is not None
                else closed_today_pl
            )
            today_pl = round(day_real_pl + day_open_pl, 2)
            prior_eq = equity - today_pl
            today_pl_pct = (
                round((today_pl / prior_eq) * 100.0, 2) if prior_eq > 0 else 0.0
            )
            today_pl_source = (
                "broker_day_gain" if realized_day_gain is not None else "positions_intraday"
            )
        elif closed_today_pl != 0.0:
            today_pl = closed_today_pl
            prior_eq = equity - today_pl
            today_pl_pct = (
                round((today_pl / prior_eq) * 100.0, 2) if prior_eq > 0 else 0.0
            )
            today_pl_source = "closed_today"
        elif day_baseline_map is not None and equity > 0:
            base_key = (prov, acct_num or "default", et_today.isoformat())
            if base_key not in day_baseline_map:
                day_baseline_map[base_key] = equity
            base_eq = day_baseline_map[base_key]
            today_pl = round(equity - base_eq, 2)
            today_pl_pct = (
                round((today_pl / base_eq) * 100.0, 2) if base_eq > 0 else 0.0
            )
            today_pl_source = "session_baseline"

    # Overall P/L: prefer Alpaca GET /v2/account/portfolio/history base_value when available;
    # otherwise fall back to open unrealized + closed option ledger realized P/L.
    pf_base = None
    if isinstance(portfolio_history, dict):
        pf_base = _opt_safe_float(portfolio_history.get("base_value"), None)
    if pf_base is not None and pf_base > 0 and equity > 0:
        overall_pl = round(equity - pf_base, 2)
        overall_pl_pct = round((overall_pl / pf_base) * 100.0, 2)
        overall_pl_source = "alpaca_portfolio_history"
        overall_base_value = round(pf_base, 2)
    else:
        overall_pl = round(open_unrealized_pl + closed_realized_pl, 2)
        total_basis = round(open_cost_basis + closed_cost_basis, 2)
        overall_pl_pct = (
            round((overall_pl / total_basis) * 100.0, 2) if total_basis > 0 else 0.0
        )
        overall_pl_source = "ledger_open_plus_closed"
        overall_base_value = total_basis if total_basis > 0 else None

    return {
        "provider": prov,
        "env": env_label,
        "account_number": acct_num or "--",
        "equity": equity,
        "cash": cash,
        "buying_power": buying_power,
        "available_to_invest": available_to_invest,
        "available_to_invest_source": available_to_invest_source,
        "balance_invested": balance_invested,
        "investable_total_base": investable_total_base,
        "max_single_trade_dollars": single_trade_cap,
        "invest_buffer_withhold_pct": withhold_pct,
        "max_investable_balance": max_investable_balance,
        "remaining_investable_budget": remaining_investable_budget,
        "today_pl": today_pl,
        "today_pl_pct": today_pl_pct,
        "today_pl_source": today_pl_source,
        "last_session_pl": last_session_pl,
        "last_session_pl_pct": last_session_pl_pct,
        "overall_pl": overall_pl,
        "overall_pl_pct": overall_pl_pct,
        "overall_pl_source": overall_pl_source,
        "overall_base_value": overall_base_value,
        "open_unrealized_pl": open_unrealized_pl,
        "closed_realized_pl": closed_realized_pl,
        "updated_utc": poll_dt.isoformat(),
    }


def _calculate_budget_scaled_qty(
    desired_qty,
    unit_price,
    *,
    max_single_trade_dollars=0.0,
    invest_buffer_withhold_pct=0.0,
    available_to_invest=None,
    balance_invested=None,
    spent_this_cycle=0.0,
    multiplier=100.0,
):
    """Auto-scale option contract qty (whole integer >= 1) to stay within both
    max_single_trade_dollars and the invest_buffer_withhold_pct capital ceiling.

    Returns (effective_qty, reject_reason, details_dict).
    If even 1 contract exceeds a configured limit, returns (0, reason, details_dict).
    """
    orig_qty = max(1, int(desired_qty or 1))
    cap_single = max(0.0, float(max_single_trade_dollars or 0.0))
    withhold_pct = min(100.0, max(0.0, float(invest_buffer_withhold_pct or 0.0)))
    spent = max(0.0, float(spent_this_cycle or 0.0))
    details = {
        "original_qty": orig_qty,
        "scaled_qty": orig_qty,
        "scaled_down": False,
        "scale_reason": None,
        "contract_cost": None,
        "max_single_trade_dollars": cap_single,
        "invest_buffer_withhold_pct": withhold_pct,
        "max_investable_balance": None,
        "remaining_investable_budget": None,
        "single_trade_max_qty": orig_qty,
        "buffer_max_qty": orig_qty,
    }

    if unit_price is None or isinstance(unit_price, bool):
        if cap_single > 0 or withhold_pct > 0:
            return 0, "missing_price_for_budget_check", details
        return orig_qty, None, details
    try:
        up = float(unit_price)
    except (TypeError, ValueError):
        if cap_single > 0 or withhold_pct > 0:
            return 0, "missing_price_for_budget_check", details
        return orig_qty, None, details
    if not math.isfinite(up) or up <= 0:
        if cap_single > 0 or withhold_pct > 0:
            return 0, "missing_price_for_budget_check", details
        return orig_qty, None, details

    contract_cost = round(up * float(multiplier), 2)
    details["contract_cost"] = contract_cost
    if contract_cost <= 0:
        return 0, "missing_price_for_budget_check", details

    # 1) Single-trade dollar cap
    if cap_single > 0:
        s_qty = int(math.floor((cap_single + 1e-9) / contract_cost))
        while s_qty > 0 and round(s_qty * contract_cost, 2) > round(cap_single, 2):
            s_qty -= 1
        single_max_qty = max(0, s_qty)
    else:
        single_max_qty = orig_qty
    details["single_trade_max_qty"] = single_max_qty

    # 2) Investable balance buffer ceiling (available + invested) * (1 - withhold_pct/100)
    if available_to_invest is not None and balance_invested is not None:
        adj_avail = max(0.0, float(available_to_invest) - spent)
        adj_inv = max(0.0, float(balance_invested) + spent)
        total_base = round(adj_avail + adj_inv, 2)
        max_investable = round(total_base * (1.0 - withhold_pct / 100.0), 2)
        remaining_budget = round(
            max(0.0, min(adj_avail, max_investable - adj_inv)), 2
        )
        details["max_investable_balance"] = max_investable
        details["remaining_investable_budget"] = remaining_budget
        b_qty = int(math.floor((remaining_budget + 1e-9) / contract_cost))
        while b_qty > 0 and round(b_qty * contract_cost, 2) > remaining_budget:
            b_qty -= 1
        buffer_max_qty = max(0, b_qty)
    elif withhold_pct > 0:
        return 0, "account_balance_unavailable", details
    else:
        buffer_max_qty = orig_qty
    details["buffer_max_qty"] = buffer_max_qty

    effective_qty = int(min(orig_qty, single_max_qty, buffer_max_qty))
    details["scaled_qty"] = effective_qty

    if effective_qty < 1:
        if single_max_qty < 1 and (cap_single > 0):
            return 0, "max_single_trade_exceeded", details
        return 0, "invest_buffer_exceeded", details

    if effective_qty < orig_qty:
        details["scaled_down"] = True
        hit_single = cap_single > 0 and single_max_qty < orig_qty and single_max_qty <= buffer_max_qty
        hit_buffer = buffer_max_qty < orig_qty and buffer_max_qty <= single_max_qty
        if hit_single and hit_buffer:
            details["scale_reason"] = "max_single_trade_and_invest_buffer"
        elif hit_single:
            details["scale_reason"] = "max_single_trade_cap"
        else:
            details["scale_reason"] = "invest_buffer_cap"
    return effective_qty, None, details


def _compute_max_single_contract_budget(
    *,
    max_single_trade_dollars=0.0,
    invest_buffer_withhold_pct=0.0,
    available_to_invest=None,
    balance_invested=None,
    spent_this_cycle=0.0,
):
    """Compute the maximum dollar budget available for a single 1-contract option purchase.

    Matches the exact capital math in _calculate_budget_scaled_qty().
    Returns None when no budget ceiling is active.
    """
    cap_single = max(0.0, _opt_safe_float(max_single_trade_dollars, 0.0) or 0.0)
    withhold_pct = min(
        100.0, max(0.0, _opt_safe_float(invest_buffer_withhold_pct, 0.0) or 0.0)
    )
    spent = max(0.0, _opt_safe_float(spent_this_cycle, 0.0) or 0.0)

    bounds = []
    if cap_single > 0.0:
        bounds.append(cap_single)
    raw_avail = _opt_safe_float(available_to_invest, None)
    raw_inv = _opt_safe_float(balance_invested, None)
    if withhold_pct > 0.0 and raw_avail is not None and raw_inv is not None:
        raw_avail = max(0.0, raw_avail)
        raw_inv = max(0.0, raw_inv)
        total_investable = raw_avail + raw_inv
        max_allowed_invested = total_investable * max(0.0, (100.0 - withhold_pct) / 100.0)
        rem_budget = max(0.0, min(raw_avail, max_allowed_invested - raw_inv)) - spent
        bounds.append(max(0.0, rem_budget))
    if not bounds:
        return None
    return min(bounds)


def _assign_chain_otm_ranks(chain_snapshot, spot_price, desired_right="CALL"):
    """Assign exact findthewinners.py OTM ranks to a pruned chain_snapshot list.

    For CALL: strike <= spot sorted descending gets 0 (ATM), -1 (1 ITM), -2 (2 ITM), ...
              strike > spot sorted ascending gets +1 (1 OTM), +2 (2 OTM), +3, +4, ...
    For PUT:  strike >= spot sorted ascending gets 0 (ATM), -1 (1 ITM), -2 (2 ITM), ...
              strike < spot sorted descending gets +1 (1 OTM), +2 (2 OTM), +3, +4, ...
    Returns a list of normalized candidate dicts sorted by otm_rank ascending.
    """
    right_norm = str(desired_right or "CALL").strip().upper()
    if right_norm not in {"CALL", "PUT"}:
        right_norm = "CALL"
    spot = _opt_safe_float(spot_price, None)
    if not isinstance(chain_snapshot, list) or not chain_snapshot or spot is None or spot <= 0:
        return []

    valid_rows = []
    for raw in chain_snapshot:
        if not isinstance(raw, dict):
            continue
        con = str(raw.get("contract") or raw.get("symbol") or "").strip().upper()
        if not con:
            continue
        is_occ, _, parsed_right, parsed_strike, _ = _parse_occ_contract(con)
        strike = _opt_safe_float(raw.get("strike"), parsed_strike)
        if strike is None or strike <= 0:
            continue
        item_right = parsed_right if (is_occ and parsed_right in {"CALL", "PUT"}) else None
        bid = _opt_safe_float(raw.get("bid"), None)
        ask = _opt_safe_float(raw.get("ask"), None)
        if bid is not None and bid <= 0:
            bid = None
        if ask is not None and ask <= 0:
            ask = None
        mid = _opt_safe_float(raw.get("mid"), None)
        if (mid is None or mid <= 0) and bid is not None and ask is not None and ask >= bid:
            mid = round((bid + ask) / 2.0, 4)
        spread_pct = _opt_safe_float(raw.get("spread_pct"), None)
        if spread_pct is None and bid is not None and ask is not None and mid is not None and mid > 0 and ask >= bid:
            spread_pct = round(((ask - bid) / mid) * 100.0, 2)
        delta = _opt_safe_float(raw.get("delta"), None)
        theta = _opt_safe_float(raw.get("theta"), None)
        iv = _opt_safe_float(raw.get("iv"), None)
        oi_raw = _opt_safe_float(raw.get("open_interest"), None)
        vol_raw = _opt_safe_float(raw.get("volume"), None)
        valid_rows.append(
            {
                "raw": raw,
                "contract": con,
                "right": item_right,
                "strike": float(strike),
                "bid": bid,
                "ask": ask,
                "mid": mid,
                "spread_pct": spread_pct,
                "delta": delta,
                "abs_delta": abs(delta) if delta is not None else None,
                "theta": theta,
                "iv": iv,
                "open_interest": int(oi_raw) if oi_raw is not None and oi_raw >= 0 else None,
                "volume": int(vol_raw) if vol_raw is not None and vol_raw >= 0 else None,
            }
        )

    if right_norm == "CALL":
        itm_atm = sorted(
            [c for c in valid_rows if c["strike"] <= spot],
            key=lambda c: c["strike"],
            reverse=True,
        )
        otm = sorted(
            [c for c in valid_rows if c["strike"] > spot],
            key=lambda c: c["strike"],
        )
    else:
        itm_atm = sorted(
            [c for c in valid_rows if c["strike"] >= spot],
            key=lambda c: c["strike"],
        )
        otm = sorted(
            [c for c in valid_rows if c["strike"] < spot],
            key=lambda c: c["strike"],
            reverse=True,
        )

    ranked = []
    for idx, c in enumerate(itm_atm):
        row = dict(c)
        row["otm_rank"] = -idx
        ranked.append(row)
    for idx, c in enumerate(otm, start=1):
        row = dict(c)
        row["otm_rank"] = idx
        ranked.append(row)
    ranked.sort(key=lambda c: c["otm_rank"])
    return ranked


def _select_ex_ante_option_contract(
    clean_payload,
    *,
    mode="atm_itm_low_spread",
    desired_right="CALL",
    spot_hint=None,
    max_spread_pct=5.0,
    target_delta=0.55,
    delta_min=0.45,
    delta_max=0.70,
    min_open_interest=0,
    min_volume=0,
    max_contract_dollars=None,
    budget_stepdown=True,
    limit_aggression=0.25,
    order_type="limit",
    open_contracts=None,
    require_right_match=True,
):
    """Select an option contract from clean_payload using strictly live, zero-hindsight ex-ante rules.

    Mirrors findthewinners.py :: _pick_ex_ante_candidate() plus live liquidity and budget step-down.
    Returns (selected_raw_dict_or_None, metadata_dict, reject_reason_or_None).
    """
    sel_mode = str(mode or "plus2_otm").strip().lower()
    right_norm = str(desired_right or "CALL").strip().upper()
    held_set = {str(s).strip().upper() for s in (open_contracts or ())}

    payload = None
    if isinstance(clean_payload, dict):
        payload = clean_payload
    elif isinstance(clean_payload, str) and clean_payload.strip():
        try:
            parsed = json.loads(clean_payload)
            if isinstance(parsed, dict):
                payload = parsed
        except Exception:
            payload = None

    if not isinstance(payload, dict):
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=no_chain_payload)"

    chain = payload.get("chain_snapshot")
    if not isinstance(chain, list) or not chain:
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=empty_chain_snapshot)"

    spot = _opt_safe_float(payload.get("spot_ask_price"), None)
    if spot is None or spot <= 0:
        spot = _opt_safe_float(spot_hint, None)
    if spot is None or spot <= 0:
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=no_spot_price)"

    ranked = _assign_chain_otm_ranks(chain, spot, desired_right=right_norm)
    if not ranked:
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=no_rankable_strikes)"

    # Helper to estimate 1-contract cost using the exact same pricing rule as evaluate_and_buy()
    def _est_1ct_cost(cand):
        b, a = cand.get("bid"), cand.get("ask")
        if b is None or a is None or b <= 0 or a < b:
            return None
        if str(order_type or "limit").strip().lower() == "limit":
            raw_lp = b + (a - b) * min(1.0, max(0.0, float(limit_aggression)))
            px = round(max(0.01, min(a, max(b, raw_lp))), 2)
        else:
            px = a
        return px * 100.0

    # Stage 1: Hard ex-ante quality & liquidity filters (pre-budget)
    pre_budget_pool = []
    counts = {
        "total": len(ranked),
        "right": 0,
        "held": 0,
        "quote": 0,
        "spread": 0,
        "oi": 0,
        "vol": 0,
        "budget": 0,
    }
    max_spr = max(0.0, float(max_spread_pct or 0.0))
    min_oi = max(0, int(min_open_interest or 0))
    min_vol = max(0, int(min_volume or 0))

    for c in ranked:
        if require_right_match and c["right"] is not None and c["right"] != right_norm:
            counts["right"] += 1
            continue
        if c["contract"] in held_set:
            counts["held"] += 1
            continue
        if c["bid"] is None or c["ask"] is None or c["bid"] <= 0 or c["ask"] < c["bid"]:
            counts["quote"] += 1
            continue
        if max_spr > 0 and (c["spread_pct"] is None or c["spread_pct"] > max_spr):
            counts["spread"] += 1
            continue
        if min_oi > 0 and (c["open_interest"] is None or c["open_interest"] < min_oi):
            counts["oi"] += 1
            continue
        if min_vol > 0 and (c["volume"] is None or c["volume"] < min_vol):
            counts["vol"] += 1
            continue
        c["est_1ct_cost"] = _est_1ct_cost(c)
        pre_budget_pool.append(c)

    if not pre_budget_pool:
        return (
            None,
            {"mode": sel_mode, "counts": counts},
            (
                f"no_candidate_matched(mode={sel_mode},total={counts['total']},"
                f"bad_quote={counts['quote']},wide_spr={counts['spread']},"
                f"low_oi={counts['oi']},low_vol={counts['vol']},held={counts['held']})"
            ),
        )

    # Stage 2: Budget filter (when budget_stepdown is True and max_contract_dollars is active)
    budget_cap = _opt_safe_float(max_contract_dollars, None)
    if budget_stepdown and budget_cap is not None:
        pool = []
        for c in pre_budget_pool:
            cost = c.get("est_1ct_cost")
            if cost is not None and cost <= budget_cap + 1e-6:
                pool.append(c)
            else:
                counts["budget"] += 1
    else:
        pool = list(pre_budget_pool)

    if not pool:
        return (
            None,
            {"mode": sel_mode, "counts": counts, "budget_cap": budget_cap},
            (
                f"no_candidate_matched(mode={sel_mode},reason=all_over_budget,"
                f"pre_budget={len(pre_budget_pool)},budget_cap=${budget_cap:.2f})"
                if budget_cap is not None
                else f"no_candidate_matched(mode={sel_mode},reason=empty_pool)"
            ),
        )

    def _spr_key(c):
        return c["spread_pct"] if c["spread_pct"] is not None else 999.0

    def _near_window(cands):
        w = [c for c in cands if -2 <= c["otm_rank"] <= 4]
        return w if w else cands

    chosen = None
    stepped_down = False
    score_val = None

    fixed_rank_map = {
        "itm2": -2,
        "itm1": -1,
        "atm": 0,
        "otm1": 1,
        "plus2_otm": 2,
    }
    if sel_mode in fixed_rank_map:
        target_rk = fixed_rank_map[sel_mode]
        chosen = next((c for c in pool if c["otm_rank"] == target_rk), None)
        if chosen is None and budget_stepdown and budget_cap is not None:
            # Step down outward only if the target rank existed pre-budget and was dropped for cost
            had_pre_budget = any(c["otm_rank"] == target_rk for c in pre_budget_pool)
            if had_pre_budget:
                cheaper = [c for c in pool if target_rk < c["otm_rank"] <= 4]
                if cheaper:
                    chosen = min(cheaper, key=lambda c: (c["otm_rank"], _spr_key(c)))
                    stepped_down = True

    elif sel_mode == "atm_itm_low_spread":
        primary = [c for c in pool if c["otm_rank"] in (-1, 0)]
        if primary:
            chosen = min(primary, key=lambda c: (_spr_key(c), abs(c["otm_rank"])))
        elif budget_stepdown and budget_cap is not None:
            had_pre_budget = any(c["otm_rank"] in (-1, 0) for c in pre_budget_pool)
            if had_pre_budget:
                cheaper = [c for c in pool if 1 <= c["otm_rank"] <= 4]
                if cheaper:
                    chosen = min(cheaper, key=lambda c: (c["otm_rank"], _spr_key(c)))
                    stepped_down = True

    elif sel_mode == "delta_mid":
        d_lo = min(float(delta_min), float(delta_max))
        d_hi = max(float(delta_min), float(delta_max))
        t_d = float(target_delta)
        in_band = [
            c for c in pool if c["abs_delta"] is not None and d_lo <= c["abs_delta"] <= d_hi
        ]
        if in_band:
            chosen = min(
                in_band,
                key=lambda c: (abs(c["abs_delta"] - t_d), _spr_key(c), abs(c["otm_rank"])),
            )
        else:
            with_delta = [c for c in _near_window(pool) if c["abs_delta"] is not None]
            if with_delta:
                chosen = min(
                    with_delta,
                    key=lambda c: (abs(c["abs_delta"] - t_d), _spr_key(c), abs(c["otm_rank"])),
                )
                if budget_stepdown and budget_cap is not None:
                    had_pre_band = any(
                        c["abs_delta"] is not None and d_lo <= c["abs_delta"] <= d_hi
                        for c in pre_budget_pool
                    )
                    if had_pre_band:
                        stepped_down = True

    elif sel_mode == "delta_itm_low_spread":
        d_floor = max(0.55, float(delta_min))
        d_ceil = max(0.85, float(delta_max))
        t_d = float(target_delta)
        itm_delta = [
            c
            for c in pool
            if c["abs_delta"] is not None and d_floor <= c["abs_delta"] <= d_ceil
        ]
        if itm_delta:
            chosen = min(
                itm_delta,
                key=lambda c: (_spr_key(c), abs(c["abs_delta"] - t_d), abs(c["otm_rank"])),
            )
        elif budget_stepdown and budget_cap is not None:
            had_pre_itm = any(
                c["abs_delta"] is not None and d_floor <= c["abs_delta"] <= d_ceil
                for c in pre_budget_pool
            )
            if had_pre_itm:
                fallback_d = [
                    c for c in _near_window(pool) if c["abs_delta"] is not None and c["abs_delta"] >= 0.35
                ]
                if fallback_d:
                    chosen = min(
                        fallback_d,
                        key=lambda c: (abs(c["abs_delta"] - t_d), _spr_key(c), abs(c["otm_rank"])),
                    )
                    stepped_down = True

    elif sel_mode == "composite_score":
        near = _near_window(pool)
        t_d = float(target_delta)
        spr_scale = max(max_spr, 5.0)
        best_pair = None
        for c in near:
            spr = _spr_key(c)
            spread_score = max(0.0, 1.0 - (spr / spr_scale))
            if c["abs_delta"] is not None:
                delta_score = max(0.0, 1.0 - (abs(c["abs_delta"] - t_d) / 0.35))
            else:
                delta_score = max(0.0, 1.0 - (abs(c["otm_rank"] + 0.5) / 4.0))
            if c["volume"] is not None or c["open_interest"] is not None:
                liq_raw = float(c["volume"] or 0) + 0.25 * float(c["open_interest"] or 0)
                liq_score = min(1.0, math.log1p(max(0.0, liq_raw)) / math.log1p(1000.0))
            else:
                liq_score = 0.5
            if c["theta"] is not None and c["mid"] is not None and c["mid"] > 0:
                theta_ratio = abs(c["theta"]) / c["mid"]
                theta_score = max(0.0, 1.0 - (theta_ratio / 0.15))
            else:
                theta_score = 0.5
            comp = (
                0.45 * spread_score
                + 0.35 * delta_score
                + 0.15 * liq_score
                + 0.05 * theta_score
            )
            # Higher composite score wins; tie-break by lower spread, then closer to ATM
            sort_key = (round(comp, 6), -spr, -abs(c["otm_rank"]))
            if best_pair is None or sort_key > best_pair[0]:
                best_pair = (sort_key, c, comp)
        if best_pair is not None:
            chosen = best_pair[1]
            score_val = round(best_pair[2], 3)

    if chosen is None:
        return (
            None,
            {"mode": sel_mode, "counts": counts, "pool_size": len(pool)},
            f"no_candidate_matched(mode={sel_mode},pool={len(pool)},wide_spr={counts['spread']},over_budget={counts['budget']})",
        )

    meta = {
        "mode": sel_mode,
        "contract": chosen["contract"],
        "strike": chosen["strike"],
        "otm_rank": chosen["otm_rank"],
        "spread_pct": chosen["spread_pct"],
        "delta": chosen["delta"],
        "open_interest": chosen["open_interest"],
        "volume": chosen["volume"],
        "est_1ct_cost": chosen.get("est_1ct_cost"),
        "stepped_down": stepped_down,
        "score": score_val,
        "pool_size": len(pool),
    }
    return dict(chosen["raw"]), meta, None


class PositionMonitor:
    """Poll account positions every minute and log option holdings."""

    def __init__(self, keys, coordinator=None):
        self.provider = "POSITIONS"
        self.credentials = dict(keys or {})
        self.coordinator = coordinator
        self.transaction_provider = (
            str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = _create_logger("POSITIONS", self.transaction_provider.upper())
        self.client = build_trading_client(self.credentials)
        # --- Status & Account Telemetry State Variables ---
        self.last_poll_utc = None
        self.last_status = "uninitialized"
        self.last_error_detail = (
            diagnose_trading_client_config(self.credentials)
            if self.client is None
            else None
        )
        self.position_count = 0
        self.equity_count = 0
        self.option_count = 0
        self.poll_count = 0
        self.last_poll_duration_ms = None
        self.poll_interval_seconds = max(
            5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or 15))
        )
        self.account_snapshot = None
        self._day_equity_baselines = {}
        self._portfolio_history_cache = None
        self._portfolio_history_fetched_mono = 0.0
        self._market_clock_cache = None
        self._market_clock_fetched_mono = 0.0
        self._last_logged_minute = None
        self._last_logged_sig = None

    @staticmethod
    def _num(obj, attr, default=0.0):
        """Safely extract a finite float attribute or dict key from an Alpaca model."""
        raw = obj.get(attr) if isinstance(obj, dict) else getattr(obj, attr, None)
        if raw is None or isinstance(raw, bool):
            return default
        try:
            val = float(raw)
        except (TypeError, ValueError):
            return default
        return val if math.isfinite(val) else default

    @staticmethod
    def _is_option(position):
        """Return True if an Alpaca position represents an options contract."""
        raw_ac = (
            position.get("asset_class")
            if isinstance(position, dict)
            else getattr(position, "asset_class", None)
        )
        if raw_ac is not None:
            ac_val = getattr(raw_ac, "value", raw_ac)
            if "option" in str(ac_val).lower():
                return True
        sym = (
            position.get("symbol")
            if isinstance(position, dict)
            else getattr(position, "symbol", "")
        ) or ""
        import re

        return bool(re.match(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$", str(sym).strip().upper()))

    def _format_option(self, position):
        """Format an Alpaca option position into key=value log fields."""
        import re

        sym = str(
            (
                position.get("symbol")
                if isinstance(position, dict)
                else getattr(position, "symbol", "?")
            )
            or "?"
        ).strip()
        raw_side = (
            position.get("side")
            if isinstance(position, dict)
            else getattr(position, "side", None)
        )
        side = str(getattr(raw_side, "value", raw_side) or "unknown").lower()

        occ = re.match(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$", sym.upper())
        if occ:
            underlying, yy, mm, dd, cp, strike_raw = occ.groups()
            contract_meta = (
                f"underlying={underlying} "
                f"right={'CALL' if cp == 'C' else 'PUT'} "
                f"strike={int(strike_raw) / 1000.0:.2f} "
                f"exp=20{yy}-{mm}-{dd} "
            )
        else:
            contract_meta = ""

        return (
            f"symbol={sym} {contract_meta}side={side} "
            f"qty={self._num(position, 'qty'):.4g} "
            f"avg_entry={self._num(position, 'avg_entry_price'):.4f} "
            f"current_price={self._num(position, 'current_price'):.4f} "
            f"market_value={self._num(position, 'market_value'):.2f} "
            f"unrealized_pl={self._num(position, 'unrealized_pl'):.2f}"
        )

    def poll(self):
        """Fetch account + positions and log the snapshot (blocking)."""
        self.last_status = "polling"
        t0 = time.monotonic()
        account = self.client.get_account()
        positions = list(self.client.get_all_positions() or [])
        options = [p for p in positions if self._is_option(p)]
        equities = [p for p in positions if not self._is_option(p)]

        poll_now_dt = datetime.now(timezone.utc)
        self.position_count = len(positions)
        self.equity_count = len(equities)
        self.option_count = len(options)
        self.last_poll_utc = poll_now_dt.isoformat()
        self.poll_count += 1
        self.poll_interval_seconds = max(
            5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or 15))
        )

        if self.coordinator is not None and hasattr(self.coordinator, "option_history"):
            self.coordinator.option_history.record_positions_snapshot(
                positions, timestamp=self.last_poll_utc
            )

        # Refresh Alpaca portfolio history (5m cache) and broker market clock (60s cache)
        now_mono = time.monotonic()
        if self.transaction_provider == "alpaca":
            if (
                self._portfolio_history_cache is None
                or (now_mono - self._portfolio_history_fetched_mono) >= 300.0
            ):
                self._portfolio_history_fetched_mono = now_mono
                try:
                    pf_hist = _fetch_alpaca_portfolio_history(
                        self.credentials, paper=_cfg.ALPACA_PAPER
                    )
                    if isinstance(pf_hist, dict):
                        self._portfolio_history_cache = pf_hist
                except Exception as pf_exc:
                    self.logger.warning(
                        "ALPACA_PORTFOLIO_HISTORY_WARN error_type=%s detail=%s",
                        type(pf_exc).__name__,
                        pf_exc,
                    )
            if (
                self._market_clock_cache is None
                or (now_mono - self._market_clock_fetched_mono) >= 60.0
            ):
                self._market_clock_fetched_mono = now_mono
                try:
                    if hasattr(self.client, "get_clock"):
                        self._market_clock_cache = self.client.get_clock()
                except Exception as clk_exc:
                    self.logger.warning(
                        "ALPACA_CLOCK_WARN error_type=%s detail=%s",
                        type(clk_exc).__name__,
                        clk_exc,
                    )

        try:
            self.account_snapshot = extract_account_snapshot(
                account,
                positions=positions,
                provider=self.transaction_provider,
                coordinator=self.coordinator,
                day_baseline_map=self._day_equity_baselines,
                now_utc=poll_now_dt,
                portfolio_history=self._portfolio_history_cache,
                market_clock=self._market_clock_cache,
            )
        except Exception as acct_exc:
            self.logger.warning(
                "ACCOUNT_SNAPSHOT_WARN provider=%s error_type=%s detail=%s",
                self.transaction_provider,
                type(acct_exc).__name__,
                acct_exc,
            )

        self.last_poll_duration_ms = int(round((time.monotonic() - t0) * 1000.0))
        self.last_status = "healthy"
        self.last_error_detail = None

        cur_min = minute_utc(poll_now_dt)
        opt_sig = tuple(
            sorted(
                (
                    str(
                        (p.get("symbol") if isinstance(p, dict) else getattr(p, "symbol", ""))
                        or ""
                    ).strip().upper(),
                    round(self._num(p, "current_price", 0.0), 2),
                )
                for p in options
            )
        )
        cur_sig = (len(positions), len(options), opt_sig)
        should_log = (
            self._last_logged_minute != cur_min or self._last_logged_sig != cur_sig
        )
        if should_log:
            self._last_logged_minute = cur_min
            self._last_logged_sig = cur_sig
            snap = self.account_snapshot or {}
            self.logger.info(
                "POSITIONS_SNAPSHOT provider=%s account=%s equity=%.2f cash=%.2f buying_power=%.2f "
                "available=%.2f invested=%.2f today_pl=%s overall_pl=%s "
                "long_market_value=%.2f short_market_value=%.2f positions=%d options=%d duration_ms=%s",
                self.transaction_provider,
                snap.get("account_number", "--"),
                self._num(account, "equity", 0.0),
                self._num(account, "cash", 0.0),
                self._num(account, "buying_power", 0.0),
                float(snap.get("available_to_invest", 0.0) or 0.0),
                float(snap.get("balance_invested", 0.0) or 0.0),
                f"{snap['today_pl']:.2f}" if snap.get("today_pl") is not None else "n/a",
                f"{snap['overall_pl']:.2f}" if snap.get("overall_pl") is not None else "n/a",
                self._num(account, "long_market_value", 0.0),
                self._num(account, "short_market_value", 0.0),
                len(positions),
                len(options),
                self.last_poll_duration_ms,
            )

            for position in positions:
                if self._is_option(position):
                    self.logger.info("OPTION_POSITION %s", self._format_option(position))
                else:
                    pos_sym = (
                        position.get("symbol")
                        if isinstance(position, dict)
                        else getattr(position, "symbol", "?")
                    ) or "?"
                    self.logger.info(
                        "HOLDING type=equity symbol=%s qty=%.4g avg_entry=%.4f "
                        "current_price=%.4f market_value=%.2f unrealized_pl=%.2f",
                        pos_sym,
                        self._num(position, "qty"),
                        self._num(position, "avg_entry_price"),
                        self._num(position, "current_price"),
                        self._num(position, "market_value"),
                        self._num(position, "unrealized_pl"),
                    )

            if not options:
                self.logger.info("OPTIONS_POSITIONS none")

    @staticmethod
    def _next_poll_target_utc(now_utc, interval_seconds):
        """Return next aligned UTC poll timestamp (:02, :17, :32, :47 for 15s cadence)."""
        interval = max(5, min(60, int(interval_seconds or 15)))
        base_min = now_utc.replace(second=0, microsecond=0)
        offset = 2
        while offset < 60:
            cand = base_min + timedelta(seconds=offset)
            if cand > now_utc + timedelta(milliseconds=250):
                return cand
            offset += interval
        return base_min + MINUTE + timedelta(seconds=2)

    async def run(self):
        if self.client is None:
            self.last_status = "disabled"
            self.last_error_detail = (
                diagnose_trading_client_config(self.credentials)
                or "missing_credentials"
            )
            self.logger.warning(
                "POSITION_MONITOR_DISABLED provider=%s reason=%s",
                self.transaction_provider,
                self.last_error_detail,
            )
            return
        poll_sec = max(5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or 15)))
        self.logger.info("POSITION_MONITOR_START cadence=%ds", poll_sec)
        logging.info(
            "POSITION_MONITOR_START provider=POSITIONS cadence=%ds log=%s",
            poll_sec,
            self.logger.handlers[0].baseFilename if self.logger.handlers else "n/a",
        )
        while True:
            try:
                await asyncio.to_thread(self.poll)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_status = f"error: {type(exc).__name__}"
                self.last_error_detail = f"{type(exc).__name__}: {str(exc)[:420]}"
                self.logger.warning(
                    "POSITION_MONITOR_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
            # Sleep until next minute-aligned slot (:02, :17, :32, :47 for 15s cadence).
            now = datetime.now(UTC)
            target = self._next_poll_target_utc(now, _cfg.OPTION_POSITION_POLL_SECONDS)
            await asyncio.sleep(max(1.0, (target - now).total_seconds()))


# Backwards-compatible alias for external scripts importing legacy class name
AlpacaPositionMonitor = PositionMonitor
