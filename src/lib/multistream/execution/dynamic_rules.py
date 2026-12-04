"""Zero-hindsight dynamic exit rule evaluator and causal bar-by-bar timeline replay.

Extracted from ``lib/multistream/execution/position_monitor.py`` with zero changes
to peak-ratcheting trailing stops, breakeven profit locks, or volatility/spread
adaptation formulas.
"""

import math
from typing import Optional

from lib.multistream import config as _cfg
from lib.multistream.config import _normalize_dynamic_rules_mode
from lib.multistream.occ_utils import _opt_safe_float

__all__ = [
    "_evaluate_dynamic_contract_rules",
    "_replay_dynamic_exit_rules_timeline",
]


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
            if p_hold < 1.0:
                sl_streak = 0
                last_sl_min = None
            elif eff_sl > 0 and p_pnl < -eff_sl:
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
