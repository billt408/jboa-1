"""Whole-day trade diagnostics and optimal parameter synthesizer.

Extracted from multiStreamRSI.py (Step 9 — Analytics & Web Server).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``.
"""

import logging
import math
from datetime import datetime, timedelta
from typing import Optional

from lib.multistream import config as _cfg
from lib.multistream.analytics.strike_analysis import (
    _load_minute_summary_kinematics_index,
    analyze_findbest_contract,
)
from lib.multistream.config import _capture_active_trade_parms_snapshot
from lib.multistream.indicators import compute_smoothed_series
from lib.multistream.occ_utils import _opt_safe_float
from lib.multistream.time_utils import (
    MARKET_TZ,
    _opt_parse_utc,
    as_utc,
    minute_utc,
)

__all__ = [
    "_ANALYZE_DAY_MAX_SPREAD_FLOOR_CAP_PCT",
    "_ANALYZE_DAY_MIN_TRAILING_DD_PCT",
    "_ANALYZE_DAY_PARM_META",
    "_ANALYZE_DAY_SMOOTH_METHODS",
    "_ANALYZE_DAY_SMOOTH_PERIODS",
    "_eval_day_parms_portfolio",
    "_is_safe_day_parms_candidate",
    "_min_realistic_trailing_dd_pct",
    "_precompute_trade_smoothed_velocities",
    "_simulate_trade_with_parms",
    "_synthesize_optimal_day_parms",
    "analyze_day_trades",
]


_ANALYZE_DAY_PARM_META = (
    ("nasdaq_must_be_positive", "general", "nasdaq_must_be_positive", "Require NASDAQ change > 0 vs previous trading day's close before entry"),
    ("rsi_30d_enabled", "general", "rsi_30d_enabled", "Enable 30-day daily Wilder RSI minimum entry gate"),
    ("rsi_30d_min", "general", "rsi_30d_min", "Minimum 30-day daily RSI required strictly above threshold on entry"),
    ("smooth_method", "kinematics", "smooth_method", "Underlying price smoothing method for kinematics velocity (hma, ema, none)"),
    ("smooth_period", "kinematics", "smooth_period", "Underlying price smoothing lookback period (bars) for kinematics velocity"),
    ("buy_max_spread_pct", "option_buyer", "max_spread_pct", "Maximum option bid-ask spread % allowed on entry"),
    ("profit_target_enabled", "option_seller", "profit_target_enabled", "Enable/disable Tier 1 fixed profit target"),
    ("profit_target_pct", "option_seller", "profit_target_pct", "Tier 1 fixed profit target %"),
    ("rsi_high", "option_seller", "rsi_high", "Tier 2 overbought RSI exit threshold"),
    ("take_profit_require_profit", "option_seller", "take_profit_require_profit", "Require positive P/L on Tier 2 RSI take-profit"),
    ("take_profit_min_pnl_pct", "option_seller", "take_profit_min_pnl_pct", "Minimum P/L % floor for Tier 2 RSI take-profit"),
    ("trailing_stop_enabled", "option_seller", "trailing_stop_enabled", "Enable/disable Tier 3 peak-profit trailing stop"),
    ("trailing_activation_pct", "option_seller", "trailing_activation_pct", "Peak P/L % required to arm Tier 3 trailing stop"),
    ("trailing_drawdown_pct", "option_seller", "trailing_drawdown_pct", "Compound drawdown % from peak to trigger Tier 3 trailing stop"),
    ("trailing_require_negative_velocity", "option_seller", "trailing_require_negative_velocity", "Require negative underlying velocity (v < 0) on Tier 3 trailing stop"),
    ("stop_loss_enabled", "option_seller", "stop_loss_enabled", "Enable/disable Tier 4 stop-loss guard"),
    ("stop_loss_pct", "option_seller", "stop_loss_pct", "Tier 4b soft stop-loss breach threshold %"),
    ("stop_loss_consecutive_minutes", "option_seller", "stop_loss_consecutive_minutes", "Contiguous minutes below -stop_loss_pct before Tier 4b fires"),
    ("stop_loss_require_kinematics", "option_seller", "stop_loss_require_kinematics", "Require downward underlying kinematics on Tier 4b soft stop"),
    ("stop_loss_hard_pct", "option_seller", "stop_loss_hard_pct", "Tier 4a immediate hard stop-loss floor %"),
    ("min_hold_minutes", "option_seller", "min_hold_minutes", "Minimum holding grace period (minutes) for Tiers 2 & 4"),
)

_ANALYZE_DAY_SMOOTH_METHODS = ("hma", "ema", "none")
_ANALYZE_DAY_SMOOTH_PERIODS = (5, 7, 9, 10, 12, 14, 18, 21)
_ANALYZE_DAY_MIN_TRAILING_DD_PCT = 2.5
_ANALYZE_DAY_MAX_SPREAD_FLOOR_CAP_PCT = 4.0


def _min_realistic_trailing_dd_pct(params: dict) -> float:
    """Return the minimum live-realistic trailing drawdown % for a candidate config.

    Prevents Analyze Day from recommending sub-spread trailing drawdowns (e.g. 0.5–1.5%)
    that look artificially profitable on clean historical bars but trigger immediately on
    live bid-ask noise.
    """
    try:
        spread = float(params.get("buy_max_spread_pct") or 0.0)
    except (TypeError, ValueError):
        spread = 0.0
    spread_floor = min(spread, _ANALYZE_DAY_MAX_SPREAD_FLOOR_CAP_PCT) if spread > 0.0 else 0.0
    return round(max(_ANALYZE_DAY_MIN_TRAILING_DD_PCT, spread_floor), 2)


def _is_safe_day_parms_candidate(cand: dict, original_params: dict) -> bool:
    """Enforce live-trading risk & execution-realism guardrails on Analyze Day candidates.

    1. Stop-loss preservation: Never disable stop_loss_enabled when baseline has it enabled
       (disabling stops exploits simulator fallback to actual_close with zero simulated tail
       risk). Require a positive soft or hard stop threshold, and enforce
       stop_loss_hard_pct >= stop_loss_pct whenever stop-loss settings are modified.
    2. Upside exit guard: Never disable both profit_target_enabled and trailing_stop_enabled
       simultaneously when at least one was enabled in the baseline.
    3. Realistic trailing stop geometry: When trailing_stop_enabled is True, require
       trailing_drawdown_pct < trailing_activation_pct (when activation > 0) and require
       trailing_drawdown_pct >= _min_realistic_trailing_dd_pct(cand) whenever the optimizer
       modifies trailing_drawdown_pct or enables trailing_stop_enabled.
    """
    orig_sl_on = bool(original_params.get("stop_loss_enabled", True))
    cand_sl_on = bool(cand.get("stop_loss_enabled", True))
    if orig_sl_on and not cand_sl_on:
        return False

    if cand_sl_on:
        try:
            sl_pct = float(cand.get("stop_loss_pct") or 0.0)
            sl_hard = float(cand.get("stop_loss_hard_pct") or 0.0)
        except (TypeError, ValueError):
            return False
        if sl_pct <= 0.0 and sl_hard <= 0.0:
            return False
        if sl_pct > 0.0 and sl_hard > 0.0 and sl_hard < sl_pct:
            try:
                orig_sl_pct = float(original_params.get("stop_loss_pct") or 0.0)
                orig_sl_hard = float(original_params.get("stop_loss_hard_pct") or 0.0)
            except (TypeError, ValueError):
                orig_sl_pct, orig_sl_hard = 0.0, 0.0
            if not (sl_pct == orig_sl_pct and sl_hard == orig_sl_hard):
                return False

    orig_pt_on = bool(original_params.get("profit_target_enabled", True))
    orig_ts_on = bool(original_params.get("trailing_stop_enabled", True))
    cand_pt_on = bool(cand.get("profit_target_enabled", True))
    cand_ts_on = bool(cand.get("trailing_stop_enabled", True))
    if (orig_pt_on or orig_ts_on) and (not cand_pt_on and not cand_ts_on):
        return False

    if cand_ts_on:
        try:
            ts_act = float(cand.get("trailing_activation_pct") or 0.0)
            ts_dd = float(cand.get("trailing_drawdown_pct") or 0.0)
        except (TypeError, ValueError):
            return False
        if ts_dd <= 0.0:
            return False
        try:
            orig_act = float(original_params.get("trailing_activation_pct") or 0.0)
            orig_dd = float(original_params.get("trailing_drawdown_pct") or 0.0)
        except (TypeError, ValueError):
            orig_act, orig_dd = 0.0, 0.0
        if ts_act > 0.0 and ts_dd >= ts_act:
            if not (ts_act == orig_act and ts_dd == orig_dd):
                return False
        min_dd = _min_realistic_trailing_dd_pct(cand)
        dd_changed = (ts_dd != orig_dd) or (not orig_ts_on)
        if dd_changed and ts_dd < (min_dd - 1e-9):
            return False

    return True


def _precompute_trade_smoothed_velocities(
    trade_ctx: dict,
    kin_index: dict,
    smooth_periods,
    baseline_smooth_cfg=None,
):
    """Precompute strictly causal underlying smoothed velocity arrays for candidate
    [kinematics] (smooth_method, smooth_period) pairs using minute-summary closes + trade stock prices."""
    pts = trade_ctx.get("points") or []
    sym_u = str(trade_ctx.get("underlying") or "").strip().upper()
    buy_dt = _opt_parse_utc(trade_ctx.get("buy_utc"))
    sell_dt = _opt_parse_utc(trade_ctx.get("sell_utc"))
    if not pts or buy_dt is None or sell_dt is None:
        trade_ctx["smoothed_v_by_cfg"] = {}
        trade_ctx["has_smooth_series"] = False
        return

    win_lo = minute_utc(as_utc(buy_dt)) - timedelta(minutes=120)
    win_hi = minute_utc(as_utc(sell_dt)) + timedelta(minutes=1)

    close_by_min = {}
    if sym_u and isinstance(kin_index, dict):
        for (min_iso, k_sym), entry in kin_index.items():
            if k_sym != sym_u or not isinstance(entry, dict):
                continue
            c_val = _opt_safe_float(entry.get("close"), None)
            if c_val is None or c_val <= 0:
                continue
            m_dt = _opt_parse_utc(min_iso)
            if m_dt is not None and win_lo <= m_dt <= win_hi:
                close_by_min[min_iso] = c_val

    pt_min_isos = []
    for p in pts:
        p_dt = _opt_parse_utc(p.get("timestamp_utc"))
        if p_dt is not None:
            m_iso = minute_utc(as_utc(p_dt)).isoformat()
            pt_min_isos.append(m_iso)
            if m_iso not in close_by_min:
                sp_val = _opt_safe_float(p.get("stock_price"), None)
                if sp_val is not None and sp_val > 0:
                    close_by_min[m_iso] = sp_val
        else:
            pt_min_isos.append(None)

    if len(close_by_min) < 3:
        trade_ctx["smoothed_v_by_cfg"] = {}
        trade_ctx["has_smooth_series"] = False
        return

    sorted_mins = sorted(close_by_min.keys())
    min_to_idx = {m_iso: i for i, m_iso in enumerate(sorted_mins)}
    closes = [close_by_min[m_iso] for m_iso in sorted_mins]

    cfgs = [("none", 0)]
    for m_name in ("hma", "ema"):
        for p_len in smooth_periods:
            cfgs.append((m_name, int(p_len)))

    v_map = {}
    for m_name, p_len in cfgs:
        sm_vals = compute_smoothed_series(closes, period=(p_len if p_len >= 2 else 2), method=m_name)
        arr = []
        for p, m_iso in zip(pts, pt_min_isos):
            idx_k = min_to_idx.get(m_iso) if m_iso is not None else None
            if idx_k is not None and idx_k >= 1 and idx_k < len(sm_vals):
                arr.append(round(sm_vals[idx_k] - sm_vals[idx_k - 1], 4))
            else:
                arr.append(p.get("v"))
        v_map[(m_name, p_len)] = arr

    trade_ctx["smoothed_v_by_cfg"] = v_map
    trade_ctx["baseline_smooth_cfg"] = baseline_smooth_cfg
    trade_ctx["has_smooth_series"] = True


def _simulate_trade_with_parms(trade_ctx: dict, params: dict):
    """Simulate a single closed trade timeline through [general] entry gates (NASDAQ, 30D RSI),
    [option_buyer] spread gate, [kinematics] smoothing velocity, and [option_seller] 4-tier exit waterfall."""
    actual_pnl_d = float(trade_ctx["actual_pnl_dollars"])
    actual_pnl_p = float(trade_ctx["actual_pnl_pct"])
    actual_exit_px = float(trade_ctx["actual_exit_price"])

    # Entry Gate 1: [general] nasdaq_must_be_positive
    if bool(params.get("nasdaq_must_be_positive", False)):
        if trade_ctx.get("entry_nasdaq_is_positive") is False:
            return {
                "pnl_dollars": 0.0,
                "pnl_pct": 0.0,
                "exit_price": None,
                "trigger": "filtered_nasdaq",
                "exit_utc": None,
                "exit_minutes": 0.0,
                "skipped": True,
            }

    # Entry Gate 2: [general] rsi_30d_enabled & rsi_30d_min (live gate requires strictly > rsi_30d_min)
    if bool(params.get("rsi_30d_enabled", False)):
        entry_r30 = trade_ctx.get("entry_rsi_30d")
        r30_min = float(params.get("rsi_30d_min") or 0.0)
        if entry_r30 is not None and float(entry_r30) <= r30_min:
            return {
                "pnl_dollars": 0.0,
                "pnl_pct": 0.0,
                "exit_price": None,
                "trigger": "filtered_rsi_30d",
                "exit_utc": None,
                "exit_minutes": 0.0,
                "skipped": True,
            }

    # Entry Gate 3: [option_buyer] max_spread_pct
    entry_spread = trade_ctx.get("entry_spread_pct")
    max_spr = float(params.get("buy_max_spread_pct") or 0.0)
    if max_spr > 0 and entry_spread is not None and entry_spread > max_spr:
        return {
            "pnl_dollars": 0.0,
            "pnl_pct": 0.0,
            "exit_price": None,
            "trigger": "filtered_spread",
            "exit_utc": None,
            "exit_minutes": 0.0,
            "skipped": True,
        }

    # Kinematics velocity override when [kinematics] smooth_method / smooth_period differs from baseline
    sm_method = str(params.get("smooth_method") or _cfg.KINEMATICS_SMOOTH_METHOD).strip().lower()
    if sm_method not in {"hma", "ema", "none"}:
        sm_method = "hma"
    sm_period = max(2, int(params.get("smooth_period") or _cfg.KINEMATICS_SMOOTH_PERIOD))
    sm_key = ("none", 0) if sm_method == "none" else (sm_method, sm_period)
    base_sm_cfg = trade_ctx.get("baseline_smooth_cfg")
    v_override_arr = None
    if trade_ctx.get("has_smooth_series"):
        v_map = trade_ctx.get("smoothed_v_by_cfg") or {}
        if base_sm_cfg is None or sm_key != base_sm_cfg:
            v_override_arr = v_map.get(sm_key)

    pt_on = bool(params.get("profit_target_enabled", True))
    pt_pct = float(params.get("profit_target_pct") or 0.0)
    rsi_hi = float(params.get("rsi_high") or 65.0)
    tp_req_prof = bool(params.get("take_profit_require_profit", True))
    tp_min_pnl = float(params.get("take_profit_min_pnl_pct") or 0.0)
    ts_on = bool(params.get("trailing_stop_enabled", True))
    ts_act = float(params.get("trailing_activation_pct") or 10.0)
    ts_dd = float(params.get("trailing_drawdown_pct") or 5.0)
    ts_vel = bool(params.get("trailing_require_negative_velocity", True))
    sl_on = bool(params.get("stop_loss_enabled", True))
    sl_pct = float(params.get("stop_loss_pct") or 0.0)
    sl_mins = max(1, int(params.get("stop_loss_consecutive_minutes") or 1))
    sl_kin = bool(params.get("stop_loss_require_kinematics", True))
    sl_hard = float(params.get("stop_loss_hard_pct") or 0.0)
    min_hold = max(0, int(params.get("min_hold_minutes") or 0))

    peak_pnl = None
    loss_streak = 0
    for idx_p, p in enumerate(trade_ctx["points"]):
        pnl_p = p["pnl_pct"]
        hold_m = p["minutes_after_buy"] if p.get("minutes_after_buy") is not None else 0.0
        v_val = v_override_arr[idx_p] if (v_override_arr is not None and idx_p < len(v_override_arr)) else p.get("v")
        rsi_val = p.get("rsi")

        if peak_pnl is None or pnl_p > peak_pnl:
            peak_pnl = pnl_p

        if sl_on and sl_pct > 0 and pnl_p < -sl_pct:
            loss_streak += 1
        else:
            loss_streak = 0

        trig = None
        # Tier 1: Fixed Profit Target
        if pt_on and pt_pct > 0 and pnl_p >= pt_pct:
            trig = "profit_target"
        # Tier 2: Overbought RSI Take-Profit
        elif (
            hold_m >= min_hold
            and rsi_val is not None
            and rsi_val >= rsi_hi
            and (v_val is None or v_val < 0)
            and (
                not tp_req_prof
                or (pnl_p >= tp_min_pnl if tp_min_pnl > 0 else pnl_p > 0.0)
            )
        ):
            trig = "take_profit"
        # Tier 3: Trailing Stop
        elif ts_on and peak_pnl is not None and peak_pnl >= ts_act:
            pf = 1.0 + (peak_pnl / 100.0)
            cf = 1.0 + (pnl_p / 100.0)
            dd = ((pf - cf) / pf) * 100.0 if (pf > 0 and cf < pf) else 0.0
            if dd > ts_dd and (not ts_vel or (v_val is not None and v_val < 0)):
                trig = "trailing_stop"
        # Tier 4a: Hard Emergency Stop-Loss
        if (
            trig is None
            and sl_on
            and sl_hard > 0
            and hold_m >= min_hold
            and pnl_p < -sl_hard
        ):
            trig = "hard_stop_loss"
        # Tier 4b: Soft Consecutive Stop-Loss
        elif (
            trig is None
            and sl_on
            and sl_pct > 0
            and loss_streak >= sl_mins
            and hold_m >= min_hold
            and (not sl_kin or v_val is None or v_val < 0)
        ):
            trig = "stop_loss"

        if trig is not None:
            return {
                "pnl_dollars": float(p["pnl_dollars"]),
                "pnl_pct": float(pnl_p),
                "exit_price": float(p["price"]),
                "trigger": trig,
                "exit_utc": p.get("timestamp_utc"),
                "exit_minutes": float(hold_m),
                "skipped": False,
            }

    return {
        "pnl_dollars": actual_pnl_d,
        "pnl_pct": actual_pnl_p,
        "exit_price": actual_exit_px,
        "trigger": "actual_close",
        "exit_utc": trade_ctx.get("sell_utc"),
        "exit_minutes": float(trade_ctx.get("hold_minutes") or 0.0),
        "skipped": False,
    }


def _eval_day_parms_portfolio(trade_contexts: list, params: dict, original_params: dict):
    """Return (total_pnl_dollars, wins, -changed_count) score tuple + per-trade simulation results."""
    total_d = 0.0
    wins = 0
    results = []
    for ctx in trade_contexts:
        sim = _simulate_trade_with_parms(ctx, params)
        total_d += sim["pnl_dollars"]
        if (not sim["skipped"]) and sim["pnl_dollars"] > 0:
            wins += 1
        results.append(sim)
    changed_cnt = sum(1 for k, v in original_params.items() if params.get(k) != v)
    return (round(total_d, 2), wins, -changed_cnt), results


def _synthesize_optimal_day_parms(
    trade_contexts: list,
    original_params: dict,
    actual_total_pnl: Optional[float] = None,
):
    """Find a single minimal-diff lib/parms.ini parameter set strictly beating Actual Combined P/L
    across all trades in scope, evaluating [general], [kinematics], [option_buyer], and [option_seller].

    Returns (best_params, best_results, improved_over_actual).
    Never recommends parameter changes unless synthesized combined P/L strictly exceeds Actual Combined P/L.
    """
    if not trade_contexts:
        return dict(original_params), [], False

    if actual_total_pnl is None:
        actual_total_pnl = round(sum(float(c.get("actual_pnl_dollars") or 0.0) for c in trade_contexts), 2)
    else:
        actual_total_pnl = round(float(actual_total_pnl), 2)

    has_any_spread = any(ctx.get("entry_spread_pct") is not None for ctx in trade_contexts)
    has_any_nasdaq = any(ctx.get("entry_nasdaq_is_positive") is not None for ctx in trade_contexts)
    has_any_rsi30d = any(ctx.get("entry_rsi_30d") is not None for ctx in trade_contexts)
    has_any_smooth = any(ctx.get("has_smooth_series") for ctx in trade_contexts)

    observed_peaks = sorted(
        {
            round(float(ctx["best_peak_pnl_pct"]), 1)
            for ctx in trade_contexts
            if ctx.get("best_peak_pnl_pct") is not None and float(ctx["best_peak_pnl_pct"]) >= 3.0
        }
    )
    observed_loser_r30 = sorted(
        {
            float(math.floor(float(ctx["entry_rsi_30d"])))
            for ctx in trade_contexts
            if ctx.get("entry_rsi_30d") is not None
            and float(ctx.get("actual_pnl_dollars") or 0.0) < 0
            and 15.0 <= float(ctx["entry_rsi_30d"]) <= 75.0
        }
    )

    def _uniq_nums(base_vals, cur_val, extra=None, is_int=False):
        vals = list(base_vals) + [cur_val] + list(extra or [])
        cleaned = []
        for v in vals:
            try:
                nv = int(round(float(v))) if is_int else round(float(v), 2)
            except (TypeError, ValueError):
                continue
            if nv not in cleaned:
                cleaned.append(nv)
        return sorted(cleaned)

    peak_floors = [float(math.floor(p)) for p in observed_peaks if 3.0 <= p <= 80.0]
    peak_minus_one = [float(max(1, math.floor(p) - 1)) for p in observed_peaks if 3.0 <= p <= 80.0]

    pt_grid = _uniq_nums(
        [5.0, 8.0, 10.0, 12.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0],
        original_params["profit_target_pct"],
        extra=peak_floors,
    )
    ts_act_grid = _uniq_nums(
        [2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 12.0, 14.0, 15.0, 18.0, 20.0, 25.0],
        original_params["trailing_activation_pct"],
        extra=peak_floors + peak_minus_one,
    )
    ts_dd_grid = _uniq_nums(
        [2.5, 3.0, 3.5, 4.0, 5.0, 6.0, 7.0, 8.0, 10.0],
        original_params["trailing_drawdown_pct"],
    )
    sl_pct_grid = _uniq_nums(
        [5.0, 7.0, 8.0, 10.0, 12.0, 15.0, 20.0, 25.0],
        original_params["stop_loss_pct"],
    )
    sl_mins_grid = _uniq_nums(
        [1, 2, 3, 5, 8],
        original_params["stop_loss_consecutive_minutes"],
        is_int=True,
    )
    sl_hard_grid = _uniq_nums(
        [10.0, 12.0, 15.0, 18.0, 20.0, 25.0, 30.0, 40.0],
        original_params["stop_loss_hard_pct"],
    )
    min_hold_grid = _uniq_nums(
        [0, 1, 2, 3, 5, 10],
        original_params["min_hold_minutes"],
        is_int=True,
    )
    rsi_high_grid = _uniq_nums(
        [55.0, 60.0, 65.0, 70.0, 75.0, 80.0, 85.0, 90.0, 95.0],
        original_params["rsi_high"],
    )
    tp_min_grid = _uniq_nums(
        [0.0, 2.0, 5.0, 8.0, 10.0, 15.0, 20.0, 30.0],
        original_params["take_profit_min_pnl_pct"],
    )
    spread_grid = (
        _uniq_nums(
            [2.0, 3.0, 4.0, 5.0, 8.0, 10.0, 15.0],
            original_params["buy_max_spread_pct"],
        )
        if has_any_spread
        else [original_params["buy_max_spread_pct"]]
    )
    rsi_30d_min_grid = (
        _uniq_nums(
            [25.0, 30.0, 35.0, 40.0, 45.0, 50.0, 55.0, 60.0],
            original_params["rsi_30d_min"],
            extra=observed_loser_r30,
        )
        if has_any_rsi30d
        else [original_params["rsi_30d_min"]]
    )
    smooth_period_grid = _uniq_nums(
        list(_ANALYZE_DAY_SMOOTH_PERIODS),
        original_params["smooth_period"],
        is_int=True,
    )

    base_score, _ = _eval_day_parms_portfolio(trade_contexts, original_params, original_params)

    # Stage 1: Joint coarse grid across Profit Target + Trailing Stop + Pure Trailing (PT off & relaxed RSI)
    coarse_pt = _uniq_nums([8.0, 12.0, 15.0, 20.0, 25.0, 35.0, 50.0], original_params["profit_target_pct"], extra=peak_floors[:4])
    coarse_act = _uniq_nums([3.0, 5.0, 8.0, 10.0, 12.0, 15.0, 20.0], original_params["trailing_activation_pct"], extra=peak_minus_one[:4])
    coarse_dd = _uniq_nums([2.5, 3.0, 4.0, 5.0, 8.0], original_params["trailing_drawdown_pct"])

    top_seeds = [(base_score, dict(original_params))]

    def _push_seed(sc_val, cand_dict):
        if sc_val > top_seeds[-1][0] or len(top_seeds) < 10:
            top_seeds.append((sc_val, cand_dict))
            top_seeds.sort(key=lambda x: x[0], reverse=True)
            del top_seeds[10:]

    # 1a) Joint Profit Target + Trailing Stop seeds
    for pt_v in coarse_pt:
        for act_v in coarse_act:
            for dd_v in coarse_dd:
                if dd_v >= act_v and act_v > 0:
                    continue
                for req_v in (original_params["trailing_require_negative_velocity"], not original_params["trailing_require_negative_velocity"]):
                    cand = dict(original_params)
                    cand["profit_target_enabled"] = True
                    cand["profit_target_pct"] = pt_v
                    cand["trailing_stop_enabled"] = True
                    cand["trailing_activation_pct"] = act_v
                    cand["trailing_drawdown_pct"] = dd_v
                    cand["trailing_require_negative_velocity"] = req_v
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    _push_seed(sc, cand)

    # 1b) Pure Trailing Stop seeds (profit_target_enabled = False, relaxed RSI so winners can run)
    for act_v in ts_act_grid:
        for dd_v in coarse_dd:
            if dd_v >= act_v and act_v > 0:
                continue
            for req_v in (False, True):
                for rsi_v in (original_params["rsi_high"], 90.0):
                    cand = dict(original_params)
                    cand["profit_target_enabled"] = False
                    cand["trailing_stop_enabled"] = True
                    cand["trailing_activation_pct"] = act_v
                    cand["trailing_drawdown_pct"] = dd_v
                    cand["trailing_require_negative_velocity"] = req_v
                    cand["rsi_high"] = rsi_v
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    _push_seed(sc, cand)

    # 1c) Seed entry-gate, smoothing & realistic wider stop-loss variations off the baseline
    if has_any_nasdaq:
        for nq_v in (True, False):
            if nq_v == original_params["nasdaq_must_be_positive"]:
                continue
            cand = dict(original_params)
            cand["nasdaq_must_be_positive"] = nq_v
            if not _is_safe_day_parms_candidate(cand, original_params):
                continue
            sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
            _push_seed(sc, cand)
    if has_any_rsi30d:
        for r30_v in rsi_30d_min_grid:
            cand = dict(original_params)
            cand["rsi_30d_enabled"] = True
            cand["rsi_30d_min"] = r30_v
            if not _is_safe_day_parms_candidate(cand, original_params):
                continue
            sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
            _push_seed(sc, cand)
    if has_any_smooth:
        for m_name in _ANALYZE_DAY_SMOOTH_METHODS:
            periods_to_try = [original_params["smooth_period"]] if m_name == "none" else smooth_period_grid
            for p_len in periods_to_try:
                cand = dict(original_params)
                cand["smooth_method"] = m_name
                cand["smooth_period"] = p_len
                if not _is_safe_day_parms_candidate(cand, original_params):
                    continue
                sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                _push_seed(sc, cand)
    if original_params.get("stop_loss_enabled", True):
        for sl_soft_v, sl_hard_v in ((8.0, 15.0), (10.0, 18.0), (12.0, 20.0), (15.0, 25.0), (20.0, 30.0)):
            cand = dict(original_params)
            cand["stop_loss_enabled"] = True
            cand["stop_loss_pct"] = sl_soft_v
            cand["stop_loss_hard_pct"] = sl_hard_v
            if not _is_safe_day_parms_candidate(cand, original_params):
                continue
            sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
            _push_seed(sc, cand)

    # Stage 2: Multi-start coordinate ascent over all tunable parameters (2 passes per seed)
    single_grids = [
        ("profit_target_pct", pt_grid),
        ("profit_target_enabled", [True, False]),
        ("trailing_stop_enabled", [True, False]),
        ("trailing_require_negative_velocity", [True, False]),
        ("stop_loss_hard_pct", sl_hard_grid),
        ("stop_loss_require_kinematics", [True, False]),
        ("min_hold_minutes", min_hold_grid),
        ("rsi_high", rsi_high_grid),
        ("take_profit_require_profit", [True, False]),
        ("take_profit_min_pnl_pct", tp_min_grid),
    ]
    # Only allow toggling stop_loss_enabled if baseline had it disabled (can enable, never disable)
    if not original_params.get("stop_loss_enabled", True):
        single_grids.insert(4, ("stop_loss_enabled", [True, False]))
    if has_any_spread:
        single_grids.append(("buy_max_spread_pct", spread_grid))
    if has_any_nasdaq:
        single_grids.append(("nasdaq_must_be_positive", [False, True]))

    best_score = base_score
    best_params = dict(original_params)

    for _, seed in top_seeds:
        cur = dict(seed)
        cur_sc, _ = _eval_day_parms_portfolio(trade_contexts, cur, original_params)
        for _ in range(2):
            improved = False
            # Coupled block A: trailing (activation, drawdown)
            best_ts_sc, best_ts_pair = cur_sc, (cur["trailing_activation_pct"], cur["trailing_drawdown_pct"])
            for act_v in ts_act_grid:
                for dd_v in ts_dd_grid:
                    cand = dict(cur)
                    cand["trailing_activation_pct"] = act_v
                    cand["trailing_drawdown_pct"] = dd_v
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    if sc > best_ts_sc:
                        best_ts_sc = sc
                        best_ts_pair = (act_v, dd_v)
            if best_ts_sc > cur_sc:
                cur["trailing_activation_pct"], cur["trailing_drawdown_pct"] = best_ts_pair
                cur_sc = best_ts_sc
                improved = True

            # Coupled block B1: stop-loss widening (soft pct, hard pct) with hard >= soft invariant
            if cur.get("stop_loss_enabled", True):
                best_slh_sc, best_slh_pair = cur_sc, (cur["stop_loss_pct"], cur["stop_loss_hard_pct"])
                for sl_v in sl_pct_grid:
                    for sl_h in sl_hard_grid:
                        cand = dict(cur)
                        cand["stop_loss_pct"] = sl_v
                        cand["stop_loss_hard_pct"] = sl_h
                        if not _is_safe_day_parms_candidate(cand, original_params):
                            continue
                        sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                        if sc > best_slh_sc:
                            best_slh_sc = sc
                            best_slh_pair = (sl_v, sl_h)
                if best_slh_sc > cur_sc:
                    cur["stop_loss_pct"], cur["stop_loss_hard_pct"] = best_slh_pair
                    cur_sc = best_slh_sc
                    improved = True

            # Coupled block B2: soft stop-loss (pct, consecutive_minutes)
            best_sl_sc, best_sl_pair = cur_sc, (cur["stop_loss_pct"], cur["stop_loss_consecutive_minutes"])
            for sl_v in sl_pct_grid:
                for sl_m in sl_mins_grid:
                    cand = dict(cur)
                    cand["stop_loss_pct"] = sl_v
                    cand["stop_loss_consecutive_minutes"] = sl_m
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    if sc > best_sl_sc:
                        best_sl_sc = sc
                        best_sl_pair = (sl_v, sl_m)
            if best_sl_sc > cur_sc:
                cur["stop_loss_pct"], cur["stop_loss_consecutive_minutes"] = best_sl_pair
                cur_sc = best_sl_sc
                improved = True

            # Coupled block C: [general] 30D RSI entry gate (rsi_30d_enabled, rsi_30d_min)
            if has_any_rsi30d:
                best_r30_sc, best_r30_pair = cur_sc, (cur["rsi_30d_enabled"], cur["rsi_30d_min"])
                r30_cands = [(False, original_params["rsi_30d_min"])] + [(True, r_v) for r_v in rsi_30d_min_grid]
                for r_en, r_min in r30_cands:
                    cand = dict(cur)
                    cand["rsi_30d_enabled"] = r_en
                    cand["rsi_30d_min"] = r_min
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    if sc > best_r30_sc:
                        best_r30_sc = sc
                        best_r30_pair = (r_en, r_min)
                if best_r30_sc > cur_sc:
                    cur["rsi_30d_enabled"], cur["rsi_30d_min"] = best_r30_pair
                    cur_sc = best_r30_sc
                    improved = True

            # Coupled block D: [kinematics] smoothing (smooth_method, smooth_period)
            if has_any_smooth:
                best_sm_sc, best_sm_pair = cur_sc, (cur["smooth_method"], cur["smooth_period"])
                sm_cands = [("none", original_params["smooth_period"])]
                for m_name in ("hma", "ema"):
                    for p_len in smooth_period_grid:
                        sm_cands.append((m_name, p_len))
                for m_name, p_len in sm_cands:
                    cand = dict(cur)
                    cand["smooth_method"] = m_name
                    cand["smooth_period"] = p_len
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    if sc > best_sm_sc:
                        best_sm_sc = sc
                        best_sm_pair = (m_name, p_len)
                if best_sm_sc > cur_sc:
                    cur["smooth_method"], cur["smooth_period"] = best_sm_pair
                    cur_sc = best_sm_sc
                    improved = True

            # Single-parameter refinements
            for key, grid in single_grids:
                best_k_sc = cur_sc
                best_k_val = cur[key]
                for val in grid:
                    if val == cur[key]:
                        continue
                    cand = dict(cur)
                    cand[key] = val
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    if sc > best_k_sc:
                        best_k_sc = sc
                        best_k_val = val
                if best_k_sc > cur_sc:
                    cur[key] = best_k_val
                    cur_sc = best_k_sc
                    improved = True
            if not improved:
                break

        if cur_sc > best_score and _is_safe_day_parms_candidate(cur, original_params):
            best_score = cur_sc
            best_params = dict(cur)

    # Stage 3: Strict improvement floor & parsimony pruning
    # NEVER recommend parameter changes unless synthesized combined P/L strictly beats BOTH
    # Actual Combined P/L AND the baseline replay P/L.
    min_required_pnl = max(actual_total_pnl, float(base_score[0]))
    if float(best_score[0]) <= min_required_pnl + 0.01:
        actual_passthrough = [
            {
                "pnl_dollars": float(ctx["actual_pnl_dollars"]),
                "pnl_pct": float(ctx["actual_pnl_pct"]),
                "exit_price": float(ctx["actual_exit_price"]),
                "trigger": "actual_close",
                "exit_utc": ctx.get("sell_utc"),
                "exit_minutes": float(ctx.get("hold_minutes") or 0.0),
                "skipped": False,
            }
            for ctx in trade_contexts
        ]
        return dict(original_params), actual_passthrough, False

    # Normalize inactive sub-parameters before pruning so dead child knobs are never recommended
    if not best_params.get("rsi_30d_enabled"):
        best_params["rsi_30d_min"] = original_params["rsi_30d_min"]
    if best_params.get("smooth_method") == "none":
        best_params["smooth_period"] = original_params["smooth_period"]
    if not best_params.get("profit_target_enabled"):
        best_params["profit_target_pct"] = original_params["profit_target_pct"]
    if not best_params.get("trailing_stop_enabled"):
        best_params["trailing_activation_pct"] = original_params["trailing_activation_pct"]
        best_params["trailing_drawdown_pct"] = original_params["trailing_drawdown_pct"]
        best_params["trailing_require_negative_velocity"] = original_params["trailing_require_negative_velocity"]
    if not best_params.get("stop_loss_enabled"):
        best_params["stop_loss_pct"] = original_params["stop_loss_pct"]
        best_params["stop_loss_consecutive_minutes"] = original_params["stop_loss_consecutive_minutes"]
        best_params["stop_loss_require_kinematics"] = original_params["stop_loss_require_kinematics"]
        best_params["stop_loss_hard_pct"] = original_params["stop_loss_hard_pct"]

    changed_pruned = True
    while changed_pruned:
        changed_pruned = False
        cur_total = _eval_day_parms_portfolio(trade_contexts, best_params, original_params)[0][0]
        for key, orig_val in original_params.items():
            if best_params.get(key) == orig_val:
                continue
            trial = dict(best_params)
            trial[key] = orig_val
            if not _is_safe_day_parms_candidate(trial, original_params):
                continue
            trial_total = _eval_day_parms_portfolio(trade_contexts, trial, original_params)[0][0]
            if trial_total >= cur_total - 0.01:
                best_params[key] = orig_val
                changed_pruned = True

    final_score, best_results = _eval_day_parms_portfolio(trade_contexts, best_params, original_params)
    if float(final_score[0]) <= min_required_pnl + 0.01:
        actual_passthrough = [
            {
                "pnl_dollars": float(ctx["actual_pnl_dollars"]),
                "pnl_pct": float(ctx["actual_pnl_pct"]),
                "exit_price": float(ctx["actual_exit_price"]),
                "trigger": "actual_close",
                "exit_utc": ctx.get("sell_utc"),
                "exit_minutes": float(ctx.get("hold_minutes") or 0.0),
                "skipped": False,
            }
            for ctx in trade_contexts
        ]
        return dict(original_params), actual_passthrough, False

    return best_params, best_results, True


def analyze_day_trades(
    coordinator=None,
    date_str: str = "",
    from_date_str: str = "",
    to_date_str: str = "",
    list_dates_only: bool = False,
):
    """Analyze all closed trades fully executed (opened & closed) within a trading date
    or date range [from_date, to_date] in US/Eastern using Find Best logic, and synthesize
    a minimal changed lib/parms.ini parameter set maximizing combined profit."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is None:
        raise ValueError("OptionContractHistoryTracker is unavailable.")

    with oh._lock:
        closed_pool = [dict(c) for c in (oh.closed_contracts or []) if isinstance(c, dict)]

    today_market = datetime.now(MARKET_TZ).date().isoformat()

    # Collect all non-dry-run closed trades with US/Eastern open & close calendar dates
    closed_with_days = []
    by_same_day = {}
    min_buy_day = None
    max_sell_day = None
    for c in closed_pool:
        if c.get("dry_run"):
            continue
        b_dt = _opt_parse_utc(c.get("purchased_at_utc"))
        s_dt = _opt_parse_utc(c.get("sold_at_utc"))
        if b_dt is None or s_dt is None:
            continue
        b_day = b_dt.astimezone(MARKET_TZ).date()
        s_day = s_dt.astimezone(MARKET_TZ).date()
        closed_with_days.append((c, b_day, s_day))
        if min_buy_day is None or b_day < min_buy_day:
            min_buy_day = b_day
        if max_sell_day is None or s_day > max_sell_day:
            max_sell_day = s_day
        if b_day == s_day:
            by_same_day.setdefault(b_day.isoformat(), []).append(c)

    available_dates = []
    for dk in sorted(by_same_day.keys(), reverse=True):
        day_trades = by_same_day[dk]
        tot_pnl = 0.0
        for rec in day_trades:
            ep = _opt_safe_float(rec.get("entry_price"), 0.0) or 0.0
            xp = _opt_safe_float(rec.get("exit_price"), 0.0) or 0.0
            q = max(1, int(_opt_safe_float(rec.get("qty"), 1.0) or 1))
            pnl_d = _opt_safe_float(rec.get("total_pnl_dollars"), None)
            if pnl_d is None and ep > 0 and xp > 0:
                pnl_d = (xp - ep) * q * 100.0
            tot_pnl += float(pnl_d or 0.0)
        available_dates.append({
            "date": dk,
            "trade_count": len(day_trades),
            "actual_pnl_dollars": round(tot_pnl, 2),
        })

    overall_date_bounds = {
        "min_date": min_buy_day.isoformat() if min_buy_day is not None else None,
        "max_date": max_sell_day.isoformat() if max_sell_day is not None else None,
        "total_closed_trades": len(closed_with_days),
    }

    if list_dates_only:
        return {
            "date": today_market,
            "from_date": today_market,
            "to_date": today_market,
            "is_range": False,
            "today_market_date": today_market,
            "market_tz": "US/Eastern",
            "available_dates": available_dates,
            "overall_date_bounds": overall_date_bounds,
            "trade_count": 0,
            "parms_snapshot_coverage": {"recorded_count": 0, "total_count": 0, "status": "none_recorded", "snapshot_ids": []},
            "summary": {},
            "daily_breakdown": [],
            "changed_parms": [],
            "changed_ini_snippet": "",
            "trades": [],
        }

    # Resolve From / To date range (backward-compatible with single date_str; defaults to today)
    raw_from = str(from_date_str or "").strip()
    raw_to = str(to_date_str or "").strip()
    raw_single = str(date_str or "").strip()
    if raw_from or raw_to:
        start_str = raw_from or raw_to
        end_str = raw_to or raw_from
    elif raw_single:
        start_str = raw_single
        end_str = raw_single
    else:
        start_str = today_market
        end_str = today_market

    try:
        start_d = datetime.strptime(start_str, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"Invalid from_date {start_str!r}; expected YYYY-MM-DD (no time).")
    try:
        end_d = datetime.strptime(end_str, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"Invalid to_date {end_str!r}; expected YYYY-MM-DD (no time).")

    if start_d > end_d:
        start_d, end_d = end_d, start_d

    from_iso = start_d.isoformat()
    to_iso = end_d.isoformat()
    is_range = start_d != end_d
    scope_date_label = from_iso if not is_range else f"{from_iso} to {to_iso}"

    live_snapshot = _capture_active_trade_parms_snapshot()
    live_base_params = {
        pkey: live_snapshot[pkey]
        for pkey, _, _, _ in _ANALYZE_DAY_PARM_META
    }

    # Include every closed trade whose open (buy) and close (sell) both lie within [start_d, end_d]
    range_entries = [
        (rec, b_day, s_day)
        for rec, b_day, s_day in closed_with_days
        if (b_day >= start_d and s_day <= end_d)
    ]
    range_entries.sort(key=lambda item: str(item[0].get("purchased_at_utc") or ""))

    if not range_entries:
        return {
            "date": scope_date_label,
            "from_date": from_iso,
            "to_date": to_iso,
            "is_range": is_range,
            "today_market_date": today_market,
            "market_tz": "US/Eastern",
            "available_dates": available_dates,
            "overall_date_bounds": overall_date_bounds,
            "trade_count": 0,
            "parms_snapshot_coverage": {"recorded_count": 0, "total_count": 0, "status": "none_recorded", "snapshot_ids": []},
            "summary": {
                "total_cost_basis": 0.0,
                "actual_pnl_dollars": 0.0,
                "actual_pnl_pct": 0.0,
                "actual_wins": 0,
                "actual_losses": 0,
                "actual_win_rate_pct": 0.0,
                "simulated_pnl_dollars": 0.0,
                "simulated_pnl_pct": 0.0,
                "simulated_wins": 0,
                "simulated_losses": 0,
                "simulated_win_rate_pct": 0.0,
                "baseline_original_parms_pnl_dollars": 0.0,
                "pnl_improvement_dollars": 0.0,
                "pnl_improvement_pct_points": 0.0,
                "theoretical_peak_pnl_dollars": 0.0,
                "trading_days_count": 0,
                "multiday_trade_count": 0,
                "no_improvement_over_actual": False,
            },
            "daily_breakdown": [],
            "changed_parms": [],
            "changed_ini_snippet": "",
            "trades": [],
        }

    kin_index = _load_minute_summary_kinematics_index()
    trade_contexts = []
    recorded_snaps = []
    for rec, b_day, s_day in range_entries:
        try:
            fb = analyze_findbest_contract(
                coordinator=coordinator,
                trade_id=str(rec.get("trade_id") or "").strip(),
                contract=str(rec.get("contract") or "").strip().upper(),
                underlying=str(rec.get("underlying") or "").strip().upper(),
                buy_utc=str(rec.get("purchased_at_utc") or "").strip(),
                sell_utc=str(rec.get("sold_at_utc") or "").strip(),
                entry_price=rec.get("entry_price"),
                exit_price=rec.get("exit_price"),
                qty=rec.get("qty"),
                is_open=False,
                kin_index=kin_index,
            )
        except Exception as exc:
            logging.warning(
                "ANALYZE_DAY_TRADE_SKIP contract=%s detail=%s",
                rec.get("contract"),
                exc,
            )
            continue

        tr = fb["trade"]
        comb = (fb.get("views") or {}).get("combined") or {}
        pts = list(comb.get("points") or [])
        best_pt = comb.get("best_point")
        ep = float(tr["entry_price"])
        xp = float(tr["exit_price"]) if tr.get("exit_price") is not None else ep
        q = int(tr.get("qty") or 1)
        cost_basis = round(ep * q * 100.0, 2)
        act_pnl_d = (
            float(tr["actual_pnl_dollars"])
            if tr.get("actual_pnl_dollars") is not None
            else round((xp - ep) * q * 100.0, 2)
        )
        act_pnl_p = (
            float(tr["actual_pnl_pct"])
            if tr.get("actual_pnl_pct") is not None
            else (round(((xp - ep) / ep) * 100.0, 2) if ep > 0 else 0.0)
        )

        # Measure entry spread if captured within first 2 minutes
        entry_spread = None
        for pt in pts:
            if pt.get("spread_pct") is not None and (pt.get("minutes_after_buy") or 0.0) <= 2.0:
                entry_spread = float(pt["spread_pct"])
                break

        # Extract entry-time NASDAQ (QQQ) direction & underlying 30-day daily RSI from trade record or minute-summary index
        entry_nasdaq_is_positive = None
        entry_nasdaq_diff_pct = None
        entry_rsi_30d = _opt_safe_float(rec.get("rsi_30d"), None)
        rec_nq = rec.get("nasdaq_market") if isinstance(rec.get("nasdaq_market"), dict) else None
        if isinstance(rec_nq, dict) and isinstance(rec_nq.get("is_positive"), bool):
            entry_nasdaq_is_positive = rec_nq["is_positive"]
            entry_nasdaq_diff_pct = _opt_safe_float(rec_nq.get("diff_pct"), None)
        elif isinstance(rec.get("nasdaq_is_positive"), bool):
            entry_nasdaq_is_positive = rec["nasdaq_is_positive"]
            entry_nasdaq_diff_pct = _opt_safe_float(rec.get("nasdaq_diff_pct"), None)

        buy_dt_parsed = _opt_parse_utc(tr.get("buy_utc"))
        if buy_dt_parsed is not None and isinstance(kin_index, dict):
            base_buy_m = minute_utc(as_utc(buy_dt_parsed))
            und_u = str(tr.get("underlying") or "").strip().upper()
            if entry_nasdaq_is_positive is None:
                for off in (0, -1, 1, -2, 2):
                    m_key = (base_buy_m + timedelta(minutes=off)).isoformat()
                    nq_e = kin_index.get((m_key, "__NASDAQ__"))
                    if isinstance(nq_e, dict) and isinstance(nq_e.get("is_positive"), bool):
                        entry_nasdaq_is_positive = nq_e["is_positive"]
                        entry_nasdaq_diff_pct = _opt_safe_float(nq_e.get("diff_pct"), None)
                        break
                    sym_e = kin_index.get((m_key, und_u)) if und_u else None
                    if isinstance(sym_e, dict) and isinstance(sym_e.get("nasdaq_is_positive"), bool):
                        entry_nasdaq_is_positive = sym_e["nasdaq_is_positive"]
                        entry_nasdaq_diff_pct = _opt_safe_float(sym_e.get("nasdaq_diff_pct"), None)
                        break
            if entry_rsi_30d is None and und_u:
                for off in (0, -1, 1, -2, 2, -3, 3, -5, 5):
                    m_key = (base_buy_m + timedelta(minutes=off)).isoformat()
                    sym_e = kin_index.get((m_key, und_u))
                    if isinstance(sym_e, dict) and sym_e.get("rsi_30d") is not None:
                        entry_rsi_30d = _opt_safe_float(sym_e.get("rsi_30d"), None)
                        if entry_rsi_30d is not None:
                            break

        best_peak_d = (
            float(best_pt["pnl_dollars"])
            if (best_pt and best_pt.get("pnl_dollars") is not None)
            else max(0.0, act_pnl_d)
        )
        best_peak_p = (
            float(best_pt["pnl_pct"])
            if (best_pt and best_pt.get("pnl_pct") is not None)
            else max(0.0, act_pnl_p)
        )
        tr_parms_src = str(fb.get("parms_source") or "current_parms_fallback")
        tr_snap_id = fb.get("parms_snapshot_id") if tr_parms_src == "recorded_at_trade" else None
        if tr_parms_src == "recorded_at_trade" and isinstance(fb.get("current_parms"), dict):
            recorded_snaps.append(fb["current_parms"])

        trade_contexts.append({
            "trade_id": tr.get("trade_id"),
            "contract": tr["contract"],
            "underlying": tr["underlying"],
            "qty": q,
            "buy_utc": tr["buy_utc"],
            "sell_utc": tr["sell_utc"],
            "buy_date": b_day.isoformat(),
            "sell_date": s_day.isoformat(),
            "is_multiday": b_day != s_day,
            "hold_minutes": float(tr.get("hold_minutes") or 0.0),
            "entry_price": ep,
            "actual_exit_price": xp,
            "cost_basis": cost_basis,
            "actual_pnl_dollars": act_pnl_d,
            "actual_pnl_pct": act_pnl_p,
            "best_peak_pnl_dollars": round(best_peak_d, 2),
            "best_peak_pnl_pct": round(best_peak_p, 2),
            "entry_spread_pct": round(entry_spread, 2) if entry_spread is not None else None,
            "entry_nasdaq_is_positive": entry_nasdaq_is_positive,
            "entry_nasdaq_diff_pct": round(entry_nasdaq_diff_pct, 4) if entry_nasdaq_diff_pct is not None else None,
            "entry_rsi_30d": round(entry_rsi_30d, 2) if entry_rsi_30d is not None else None,
            "parms_source": tr_parms_src,
            "parms_snapshot_id": tr_snap_id,
            "points": pts,
        })

    if not trade_contexts:
        return {
            "date": scope_date_label,
            "from_date": from_iso,
            "to_date": to_iso,
            "is_range": is_range,
            "today_market_date": today_market,
            "market_tz": "US/Eastern",
            "available_dates": available_dates,
            "overall_date_bounds": overall_date_bounds,
            "trade_count": 0,
            "parms_snapshot_coverage": {"recorded_count": 0, "total_count": 0, "status": "none_recorded", "snapshot_ids": []},
            "telemetry_coverage": {"total_trades": 0, "spread_count": 0, "nasdaq_count": 0, "rsi_30d_count": 0, "smooth_series_count": 0},
            "summary": {},
            "daily_breakdown": [],
            "changed_parms": [],
            "changed_ini_snippet": "",
            "trades": [],
        }

    # Determine reference baseline params: use recorded trade snapshot when all trades recorded one;
    # otherwise fall back to current live lib/parms.ini and flag transparently in parms_snapshot_coverage.
    rec_cnt = len(recorded_snaps)
    tot_cnt = len(trade_contexts)
    unique_snap_ids = []
    for ctx_item in trade_contexts:
        sid = ctx_item.get("parms_snapshot_id")
        if sid and sid not in unique_snap_ids:
            unique_snap_ids.append(sid)
    if rec_cnt == tot_cnt and tot_cnt > 0:
        cov_status = "all_recorded"
        latest_rec_snap = recorded_snaps[-1]
        original_params = {
            pkey: latest_rec_snap.get(pkey, live_base_params[pkey])
            for pkey, _, _, _ in _ANALYZE_DAY_PARM_META
        }
    elif rec_cnt > 0:
        cov_status = "partial_recorded"
        original_params = dict(live_base_params)
    else:
        cov_status = "none_recorded"
        original_params = dict(live_base_params)

    # Precompute causal underlying smoothed velocities across candidate [kinematics] smooth_method/smooth_period
    orig_sm_method = str(original_params.get("smooth_method") or _cfg.KINEMATICS_SMOOTH_METHOD).strip().lower()
    if orig_sm_method not in {"hma", "ema", "none"}:
        orig_sm_method = "hma"
    orig_sm_period = max(2, int(original_params.get("smooth_period") or _cfg.KINEMATICS_SMOOTH_PERIOD))
    original_params["smooth_method"] = orig_sm_method
    original_params["smooth_period"] = orig_sm_period
    baseline_sm_cfg = ("none", 0) if orig_sm_method == "none" else (orig_sm_method, orig_sm_period)
    smooth_periods_all = sorted(set(list(_ANALYZE_DAY_SMOOTH_PERIODS) + [orig_sm_period]))
    for ctx_item in trade_contexts:
        _precompute_trade_smoothed_velocities(
            ctx_item,
            kin_index,
            smooth_periods=smooth_periods_all,
            baseline_smooth_cfg=baseline_sm_cfg,
        )

    actual_total_d = round(sum(c["actual_pnl_dollars"] for c in trade_contexts), 2)
    base_score, _ = _eval_day_parms_portfolio(trade_contexts, original_params, original_params)
    best_params, best_sim_results, improved_over_actual = _synthesize_optimal_day_parms(
        trade_contexts, original_params, actual_total_pnl=actual_total_d
    )

    # Build changed-only parameter list & INI snippet (guaranteed empty unless strictly > Actual P/L)
    def _ini_fmt(val):
        if isinstance(val, bool):
            return "true" if val else "false"
        if isinstance(val, float):
            return f"{val:g}" if val.is_integer() else f"{val:.2f}".rstrip("0").rstrip(".")
        return str(val)

    changed_parms = []
    by_section = {}
    if improved_over_actual:
        for pkey, sec, ini_key, desc in _ANALYZE_DAY_PARM_META:
            orig_v = original_params.get(pkey)
            rec_v = best_params.get(pkey)
            if orig_v != rec_v:
                changed_parms.append({
                    "section": sec,
                    "key": ini_key,
                    "original": orig_v,
                    "recommended": rec_v,
                    "reason": desc,
                })
                by_section.setdefault(sec, []).append((ini_key, orig_v, rec_v))

    ini_lines = []
    for sec in ("general", "kinematics", "option_buyer", "option_seller"):
        entries = by_section.get(sec)
        if not entries:
            continue
        if ini_lines:
            ini_lines.append("")
        ini_lines.append(f"[{sec}]")
        for ini_key, orig_v, rec_v in entries:
            ini_lines.append(f"{ini_key} = {_ini_fmt(rec_v)}  ; was {_ini_fmt(orig_v)}")
    changed_ini_snippet = "\n".join(ini_lines)

    total_cost = round(sum(c["cost_basis"] for c in trade_contexts), 2)
    actual_total_p = round((actual_total_d / total_cost) * 100.0, 2) if total_cost > 0 else 0.0
    actual_wins = sum(1 for c in trade_contexts if c["actual_pnl_dollars"] > 0)
    actual_losses = len(trade_contexts) - actual_wins

    sim_total_d = round(sum(r["pnl_dollars"] for r in best_sim_results), 2)
    sim_active_cost = round(
        sum(c["cost_basis"] for c, r in zip(trade_contexts, best_sim_results) if not r["skipped"]),
        2,
    )
    sim_total_p = (
        round((sim_total_d / total_cost) * 100.0, 2)
        if total_cost > 0
        else 0.0
    )
    sim_wins = sum(1 for r in best_sim_results if (not r["skipped"]) and r["pnl_dollars"] > 0)
    sim_losses = sum(1 for r in best_sim_results if (not r["skipped"]) and r["pnl_dollars"] <= 0)
    sim_active_cnt = sim_wins + sim_losses
    peak_total_d = round(sum(max(0.0, c["best_peak_pnl_dollars"]) for c in trade_contexts), 2)

    trades_out = []
    daily_agg = {}
    for ctx, sim in zip(trade_contexts, best_sim_results):
        delta_d = round(sim["pnl_dollars"] - ctx["actual_pnl_dollars"], 2)
        t_out = {
            "trade_id": ctx["trade_id"],
            "contract": ctx["contract"],
            "underlying": ctx["underlying"],
            "qty": ctx["qty"],
            "buy_utc": ctx["buy_utc"],
            "sell_utc": ctx["sell_utc"],
            "buy_date": ctx["buy_date"],
            "sell_date": ctx["sell_date"],
            "is_multiday": bool(ctx["is_multiday"]),
            "hold_minutes": round(ctx["hold_minutes"], 2),
            "entry_price": round(ctx["entry_price"], 4),
            "actual_exit_price": round(ctx["actual_exit_price"], 4),
            "cost_basis": ctx["cost_basis"],
            "actual_pnl_dollars": round(ctx["actual_pnl_dollars"], 2),
            "actual_pnl_pct": round(ctx["actual_pnl_pct"], 2),
            "simulated_exit_price": round(sim["exit_price"], 4) if sim["exit_price"] is not None else None,
            "simulated_pnl_dollars": round(sim["pnl_dollars"], 2),
            "simulated_pnl_pct": round(sim["pnl_pct"], 2),
            "delta_dollars": delta_d,
            "simulated_trigger": sim["trigger"],
            "simulated_exit_utc": sim["exit_utc"],
            "simulated_exit_minutes": round(sim["exit_minutes"], 2) if sim["exit_minutes"] is not None else None,
            "skipped_by_spread_filter": bool(sim["skipped"] and sim["trigger"] == "filtered_spread"),
            "skipped_by_entry_filter": bool(sim["skipped"]),
            "best_peak_pnl_dollars": ctx["best_peak_pnl_dollars"],
            "best_peak_pnl_pct": ctx["best_peak_pnl_pct"],
            "entry_spread_pct": ctx["entry_spread_pct"],
            "entry_nasdaq_is_positive": ctx["entry_nasdaq_is_positive"],
            "entry_nasdaq_diff_pct": ctx["entry_nasdaq_diff_pct"],
            "entry_rsi_30d": ctx["entry_rsi_30d"],
            "parms_source": ctx["parms_source"],
            "parms_snapshot_id": ctx.get("parms_snapshot_id"),
            "points_count": len(ctx["points"]),
        }
        trades_out.append(t_out)

        dkey = ctx["sell_date"]
        bucket = daily_agg.setdefault(dkey, {
            "date": dkey,
            "trade_count": 0,
            "cost_basis": 0.0,
            "actual_pnl_dollars": 0.0,
            "simulated_pnl_dollars": 0.0,
            "actual_wins": 0,
            "simulated_wins": 0,
        })
        bucket["trade_count"] += 1
        bucket["cost_basis"] += float(ctx["cost_basis"] or 0.0)
        bucket["actual_pnl_dollars"] += float(ctx["actual_pnl_dollars"] or 0.0)
        bucket["simulated_pnl_dollars"] += float(sim["pnl_dollars"] or 0.0)
        if ctx["actual_pnl_dollars"] > 0:
            bucket["actual_wins"] += 1
        if (not sim["skipped"]) and sim["pnl_dollars"] > 0:
            bucket["simulated_wins"] += 1

    daily_breakdown = []
    for dkey in sorted(daily_agg.keys()):
        b = daily_agg[dkey]
        act_b = round(b["actual_pnl_dollars"], 2)
        sim_b = round(b["simulated_pnl_dollars"], 2)
        daily_breakdown.append({
            "date": b["date"],
            "trade_count": b["trade_count"],
            "cost_basis": round(b["cost_basis"], 2),
            "actual_pnl_dollars": act_b,
            "simulated_pnl_dollars": sim_b,
            "delta_dollars": round(sim_b - act_b, 2),
            "actual_wins": b["actual_wins"],
            "simulated_wins": b["simulated_wins"],
        })

    multiday_count = sum(1 for t in trades_out if t["is_multiday"])
    telemetry_coverage = {
        "total_trades": tot_cnt,
        "spread_count": sum(1 for c in trade_contexts if c.get("entry_spread_pct") is not None),
        "nasdaq_count": sum(1 for c in trade_contexts if c.get("entry_nasdaq_is_positive") is not None),
        "rsi_30d_count": sum(1 for c in trade_contexts if c.get("entry_rsi_30d") is not None),
        "smooth_series_count": sum(1 for c in trade_contexts if c.get("has_smooth_series")),
    }

    return {
        "date": scope_date_label,
        "from_date": from_iso,
        "to_date": to_iso,
        "is_range": is_range,
        "today_market_date": today_market,
        "market_tz": "US/Eastern",
        "available_dates": available_dates,
        "overall_date_bounds": overall_date_bounds,
        "trade_count": len(trades_out),
        "parms_snapshot_coverage": {
            "recorded_count": rec_cnt,
            "total_count": tot_cnt,
            "status": cov_status,
            "snapshot_ids": unique_snap_ids,
        },
        "telemetry_coverage": telemetry_coverage,
        "optimizer_guardrails": {
            "stop_loss_protected": bool(original_params.get("stop_loss_enabled", True)),
            "min_trailing_drawdown_pct": _min_realistic_trailing_dd_pct(best_params),
            "require_hard_ge_soft_stop": True,
            "require_upside_exit_guard": bool(
                original_params.get("profit_target_enabled", True)
                or original_params.get("trailing_stop_enabled", True)
            ),
        },
        "summary": {
            "total_cost_basis": total_cost,
            "simulated_active_cost_basis": sim_active_cost,
            "actual_pnl_dollars": actual_total_d,
            "actual_pnl_pct": actual_total_p,
            "actual_wins": actual_wins,
            "actual_losses": actual_losses,
            "actual_win_rate_pct": round((actual_wins / len(trades_out)) * 100.0, 1) if trades_out else 0.0,
            "simulated_pnl_dollars": sim_total_d,
            "simulated_pnl_pct": sim_total_p,
            "simulated_wins": sim_wins,
            "simulated_losses": sim_losses,
            "simulated_win_rate_pct": round((sim_wins / sim_active_cnt) * 100.0, 1) if sim_active_cnt > 0 else 0.0,
            "baseline_original_parms_pnl_dollars": round(base_score[0], 2),
            "pnl_improvement_dollars": round(sim_total_d - actual_total_d, 2),
            "pnl_improvement_pct_points": round(sim_total_p - actual_total_p, 2),
            "theoretical_peak_pnl_dollars": peak_total_d,
            "trading_days_count": len(daily_breakdown),
            "multiday_trade_count": multiday_count,
            "no_improvement_over_actual": not improved_over_actual,
        },
        "daily_breakdown": daily_breakdown,
        "changed_parms": changed_parms,
        "changed_ini_snippet": changed_ini_snippet,
        "trades": trades_out,
    }
