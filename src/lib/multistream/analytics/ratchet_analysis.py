"""Dynamic Ratchet optimization and boundary distribution analyzer.

Evaluates Peak-Ratcheting Trailing Stops, Dynamic Breakeven Profit Locks, and
Volatility/Spread Adaptation across either:
  - ``trades_only``: executed closed round-trip trades in [from_date, to_date] (US/Eastern)
  - ``all_contract_data``: executed trades, open positions, persisted option-price caches,
    captured option-chain trajectories, and minute-summary intraday price windows in range.

Produces optimal [option_seller] dynamic ratchet settings alongside structured scatter
boundary and sample coordinates for interactive visualization.
"""

from __future__ import annotations

import concurrent.futures
import json
import logging
import math
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

from lib.multistream import config as _cfg
from lib.multistream.analytics.strike_analysis import (
    _fetch_strike_option_bars_cached,
    _infer_spot_from_chain_snapshot,
    _load_minute_summary_kinematics_index,
    _parse_optionchain_file_meta,
)
from lib.multistream.config import (
    _capture_active_trade_parms_snapshot,
    _load_parms_snapshot_by_id,
)
from lib.multistream.occ_utils import _opt_safe_float, _parse_occ_contract
from lib.multistream.time_utils import (
    MARKET_TZ,
    UTC,
    _opt_parse_utc,
    as_utc,
    minute_utc,
)

__all__ = [
    "analyze_day_ratchet",
]

_MIN_RATCHET_DD_FLOOR_PCT = 1.5
_MAX_CLOUD_POINTS = 420
_DEFAULT_OPTION_BETA = 10.0
_REMOTE_BARS_TIMEOUT_SECONDS = 6.0


def _format_tiers_str(tiers) -> str:
    parts = []
    for pk, dd in tiers or ():
        pk_s = f"{float(pk):g}" if float(pk).is_integer() else f"{float(pk):.2f}".rstrip("0").rstrip(".")
        dd_s = f"{float(dd):g}" if float(dd).is_integer() else f"{float(dd):.2f}".rstrip("0").rstrip(".")
        parts.append(f"{pk_s}:{dd_s}")
    return ",".join(parts)


def _normalize_tiers(tiers) -> tuple:
    cleaned = []
    for item in tiers or ():
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        try:
            pk = round(float(item[0]), 2)
            dd = round(float(item[1]), 2)
        except (TypeError, ValueError):
            continue
        if pk > 0.0 and dd > 0.0:
            cleaned.append((pk, dd))
    cleaned.sort(key=lambda x: x[0])
    out = []
    prev_dd = None
    for pk, dd in cleaned:
        if out and pk <= out[-1][0]:
            continue
        eff_dd = dd if prev_dd is None else min(prev_dd, dd)
        out.append((pk, round(eff_dd, 2)))
        prev_dd = eff_dd
    return tuple(out)


def _parse_tiers_any(raw_tiers) -> tuple:
    if isinstance(raw_tiers, (list, tuple)):
        return _normalize_tiers(raw_tiers)
    txt = str(raw_tiers or "").strip()
    if not txt:
        return ((5.0, 4.0), (10.0, 3.0), (20.0, 2.0))
    parsed = []
    for seg in txt.split(","):
        seg = seg.strip()
        if ":" not in seg:
            continue
        a, b = seg.split(":", 1)
        try:
            parsed.append((float(a.strip()), float(b.strip())))
        except ValueError:
            continue
    norm = _normalize_tiers(parsed)
    return norm if norm else ((5.0, 4.0), (10.0, 3.0), (20.0, 2.0))


def _compound_drawdown_pct(peak_pnl: float, cur_pnl: float) -> float:
    pf = 1.0 + (peak_pnl / 100.0)
    cf = 1.0 + (cur_pnl / 100.0)
    if pf > 0.0 and cf < pf:
        return ((pf - cf) / pf) * 100.0
    return 0.0


def _compound_floor_pnl_pct(peak_pnl: float, eff_dd_pct: float) -> float:
    pf = 1.0 + (peak_pnl / 100.0)
    cf = pf * (1.0 - (eff_dd_pct / 100.0))
    return (cf - 1.0) * 100.0


def _compute_vol_adapt_state_sequence(pts: list[dict], vol_adapt_on: bool, min_samples: int):
    """O(B) causal sequence yielding per-bar (running_peak, dd_pct, vol_sigma_pct, adapt_mult, spread_dd_floor, latest_spread) matching dynamic_rules.py exactly."""
    pnl_seq_so_far: list[float] = []
    last_vol_min: Optional[int] = None
    running_peak: Optional[float] = None
    latest_spread: Optional[float] = None

    # Welford running stats over per-bar P/L deltas; updates when new minute appended,
    # falls back cleanly to O(1) incremental delta adjustment if same-minute point updates.
    w_n = 0
    w_mean = 0.0
    w_m2 = 0.0
    prev_last_pnl = None

    out = []
    for pt in pts:
        p_pnl = pt.get("pnl_pct")
        if p_pnl is None:
            continue
        p_pnl = float(p_pnl)
        min_bucket = pt.get("_min_bucket")

        if min_bucket is not None and min_bucket == last_vol_min and pnl_seq_so_far:
            pnl_seq_so_far[-1] = p_pnl
            # Same-minute overwrite occurs rarely (sub-minute cache merges); recompute small window cleanly
            if len(pnl_seq_so_far) >= 2:
                w_n = 0
                w_mean = 0.0
                w_m2 = 0.0
                for j in range(1, len(pnl_seq_so_far)):
                    d = pnl_seq_so_far[j] - pnl_seq_so_far[j - 1]
                    w_n += 1
                    d1 = d - w_mean
                    w_mean += d1 / w_n
                    w_m2 += d1 * (d - w_mean)
            prev_last_pnl = p_pnl
        else:
            if prev_last_pnl is not None:
                d = p_pnl - prev_last_pnl
                w_n += 1
                d1 = d - w_mean
                w_mean += d1 / w_n
                w_m2 += d1 * (d - w_mean)
            pnl_seq_so_far.append(p_pnl)
            prev_last_pnl = p_pnl
            last_vol_min = min_bucket

        if running_peak is None or p_pnl > running_peak:
            running_peak = p_pnl
        dd_pct = _compound_drawdown_pct(running_peak, p_pnl)

        p_spr = pt.get("spread_pct")
        if p_spr is not None and 0.0 <= float(p_spr) <= 100.0:
            latest_spread = float(p_spr)

        vol_sigma_pct = None
        vol_mult = 1.0
        if vol_adapt_on and len(pnl_seq_so_far) >= min_samples and w_n > 0:
            var_d = max(0.0, w_m2 / w_n)
            vol_sigma_pct = math.sqrt(var_d)
            vol_mult = min(1.40, max(0.80, vol_sigma_pct / 2.0)) if vol_sigma_pct > 0 else 0.85

        spread_mult = 1.0
        if vol_adapt_on and latest_spread is not None and latest_spread > 2.0:
            spread_mult = min(1.35, 1.0 + ((latest_spread - 2.0) / 10.0))
        adapt_mult = round(min(1.50, max(0.75, max(vol_mult, spread_mult))) if vol_adapt_on else 1.0, 2)
        spread_dd_floor = round(latest_spread * 0.60, 2) if (vol_adapt_on and latest_spread is not None) else 0.0

        out.append((
            pt,
            p_pnl,
            running_peak,
            dd_pct,
            vol_sigma_pct,
            adapt_mult,
            spread_dd_floor,
            latest_spread,
        ))
    return out


def _precompute_traj_grid_contexts(trajectories: list[dict], static_params: dict, vol_keys: tuple[tuple[bool, int], ...]):
    """Precompute flat tuple contexts per (trajectory, vol_adapt_on, min_samples) for sub-100ms grid search."""
    static_sl_on = bool(static_params.get("stop_loss_enabled", True))
    static_sl_pct = float(static_params.get("stop_loss_pct") or 0.0)
    static_sl_hard = float(static_params.get("stop_loss_hard_pct") or 0.0)
    static_sl_mins = max(1, int(static_params.get("stop_loss_consecutive_minutes") or 5))
    static_sl_req_kin = bool(static_params.get("stop_loss_require_kinematics", True))
    static_min_hold = max(0, int(static_params.get("min_hold_minutes") or 0))
    static_pt_on = bool(static_params.get("profit_target_enabled", True))
    static_pt_pct = float(static_params.get("profit_target_pct") or 0.0)

    compiled = {vk: [] for vk in vol_keys}
    for trj in trajectories:
        pts = trj.get("points") or []
        cost_basis = float(trj.get("cost_basis") or 500.0)
        fb_pct = float(trj.get("actual_pnl_pct") or 0.0)
        fb_dol = float(trj.get("actual_pnl_dollars") or 0.0)
        is_exec = trj.get("source_kind") == "executed_trade"

        for vk in vol_keys:
            vol_adapt_on, min_samples = vk
            seq = _compute_vol_adapt_state_sequence(pts, vol_adapt_on, min_samples)
            sl_streak = 0
            last_sl_min = None
            bars = []
            for pt, p_pnl, pk, dd, _vsig, amult, sfloor, lspr in seq:
                p_hold = max(0.0, float(pt.get("minutes_after_buy") or 0.0))
                p_v = pt.get("v")
                is_nv = bool(p_v is not None and float(p_v) < 0)
                min_bucket = pt.get("_min_bucket")

                eff_sl_pct = 0.0
                if static_sl_pct > 0:
                    raw_dyn_sl = static_sl_pct * amult
                    if vol_adapt_on and lspr is not None:
                        raw_dyn_sl = max(raw_dyn_sl, lspr * 1.25)
                    if static_sl_hard > 0:
                        raw_dyn_sl = min(raw_dyn_sl, max(1.0, static_sl_hard - 1.0))
                    eff_sl_pct = round(max(2.0, raw_dyn_sl), 2)

                if p_hold < 1.0:
                    sl_streak = 0
                    last_sl_min = None
                elif eff_sl_pct > 0 and p_pnl < -eff_sl_pct:
                    if min_bucket is None or min_bucket != last_sl_min:
                        sl_streak += 1
                        last_sl_min = min_bucket
                else:
                    sl_streak = 0
                    last_sl_min = None

                # static exit code: 1 = profit_target, 4 = hard_sl, 5 = adaptive_sl, 0 = none
                scode = 0
                if static_pt_on and static_pt_pct > 0 and p_pnl >= static_pt_pct:
                    scode = 1
                elif static_sl_on and static_sl_hard > 0 and p_hold >= static_min_hold and p_pnl < -static_sl_hard:
                    scode = 4
                elif (
                    static_sl_on
                    and eff_sl_pct > 0
                    and p_pnl < -eff_sl_pct
                    and p_hold >= static_min_hold
                    and sl_streak >= static_sl_mins
                    and ((not static_sl_req_kin) or is_nv)
                ):
                    scode = 5

                bars.append((p_pnl, pk, dd, is_nv, amult, sfloor, scode))

            compiled[vk].append((tuple(bars), cost_basis, fb_pct, fb_dol, is_exec))
    return compiled


def _fast_score_compiled(
    compiled_trajs: list[tuple],
    tiers: tuple,
    be_act_pct: float,
    req_neg_vel: bool,
    static_ts_act: float,
    static_ts_dd: float,
    pos_mfe_sum: float,
    baseline_cfg: dict,
    vol_adapt_on: bool,
    min_samples: int,
):
    lowest_tier_act = tiers[0][0] if tiers else static_ts_act
    eff_ts_act = min(static_ts_act, lowest_tier_act) if static_ts_act > 0 else lowest_tier_act

    tot_d = 0.0
    pct_sum = 0.0
    wins = 0
    pos_captured_d = 0.0
    n = len(compiled_trajs)

    for bars, cost_basis, fb_pct, fb_dol, _is_exec in compiled_trajs:
        exit_p = None
        for p_pnl, pk, dd, is_nv, amult, sfloor, scode in bars:
            if scode == 1:
                exit_p = p_pnl
                break

            base_dd = static_ts_dd
            for t_pk, t_dd in tiers:
                if pk >= t_pk:
                    base_dd = t_dd
                else:
                    break
            eff_dd = round(max(_MIN_RATCHET_DD_FLOOR_PCT, sfloor, min(15.0, base_dd * amult)), 2) if base_dd > 0 else static_ts_dd

            if pk >= eff_ts_act and eff_dd > 0 and dd > eff_dd and (not req_neg_vel or is_nv):
                exit_p = p_pnl
                break

            if be_act_pct > 0.0 and pk >= be_act_pct and p_pnl <= 0.5 and (not req_neg_vel or is_nv):
                exit_p = p_pnl
                break

            if scode >= 4:
                exit_p = p_pnl
                break

        if exit_p is None:
            res_p = fb_pct
            res_d = fb_dol
        else:
            res_p = round(exit_p, 2)
            res_d = round(cost_basis * (exit_p / 100.0), 2)

        tot_d += res_d
        pct_sum += res_p
        if res_p > 0:
            wins += 1
            if res_d > 0:
                pos_captured_d += res_d

    avg_p = pct_sum / n if n else 0.0
    win_rate = (wins / n) * 100.0 if n else 0.0
    cap_eff = (pos_captured_d / pos_mfe_sum) * 100.0 if pos_mfe_sum > 0 else 0.0

    diffs = 0
    if tiers != baseline_cfg["tiers"]:
        diffs += 1
    if abs(be_act_pct - baseline_cfg["breakeven_activation_pct"]) > 1e-6:
        diffs += 1
    if bool(vol_adapt_on) != bool(baseline_cfg["vol_adapt_enabled"]):
        diffs += 1
    if int(min_samples) != int(baseline_cfg["min_samples"]):
        diffs += 1
    if bool(req_neg_vel) != bool(baseline_cfg["require_neg_vel"]):
        diffs += 1

    score_key = (
        round(tot_d, 2),
        round(avg_p, 2),
        wins,
        round(cap_eff, 1),
        -diffs,
    )
    return score_key, {
        "total_pnl_dollars": round(tot_d, 2),
        "mean_pnl_pct": round(avg_p, 2),
        "wins": wins,
        "losses": n - wins,
        "win_rate_pct": round(win_rate, 1),
        "capture_efficiency_pct": round(cap_eff, 1),
        "diffs": diffs,
    }


def _simulate_ratchet_trajectory(
    traj: dict,
    ratchet_cfg: dict,
    static_params: dict,
    collect_cloud: bool = False,
) -> dict:
    """Thread-safe causal bar-by-bar simulation matching dynamic_rules.py math exactly."""
    pts = traj.get("points") or []
    ep = float(traj.get("entry_price") or 1.0)
    cost_basis = float(traj.get("cost_basis") or 500.0)
    fallback_pnl_pct = float(traj.get("actual_pnl_pct") or 0.0)
    fallback_pnl_dollars = float(traj.get("actual_pnl_dollars") or 0.0)
    fallback_hold = float(traj.get("hold_minutes") or 0.0)
    fallback_utc = traj.get("sell_utc")

    tiers = ratchet_cfg["tiers"]
    be_act_pct = float(ratchet_cfg.get("breakeven_activation_pct") or 0.0)
    be_floor_pct = 0.5
    vol_adapt_on = bool(ratchet_cfg.get("vol_adapt_enabled", True))
    min_samples = max(2, int(ratchet_cfg.get("min_samples") or 3))
    req_neg_vel = bool(ratchet_cfg.get("require_neg_vel", False))

    static_ts_act = float(static_params.get("trailing_activation_pct") or 0.0)
    static_ts_dd = float(static_params.get("trailing_drawdown_pct") or 0.0)
    static_sl_on = bool(static_params.get("stop_loss_enabled", True))
    static_sl_pct = float(static_params.get("stop_loss_pct") or 0.0)
    static_sl_hard = float(static_params.get("stop_loss_hard_pct") or 0.0)
    static_sl_mins = max(1, int(static_params.get("stop_loss_consecutive_minutes") or 5))
    static_sl_req_kin = bool(static_params.get("stop_loss_require_kinematics", True))
    static_min_hold = max(0, int(static_params.get("min_hold_minutes") or 0))
    static_pt_on = bool(static_params.get("profit_target_enabled", True))
    static_pt_pct = float(static_params.get("profit_target_pct") or 0.0)

    lowest_tier_act = tiers[0][0] if tiers else static_ts_act
    eff_ts_act = min(static_ts_act, lowest_tier_act) if static_ts_act > 0 else lowest_tier_act

    seq = _compute_vol_adapt_state_sequence(pts, vol_adapt_on, min_samples)
    sl_streak = 0
    last_sl_min: Optional[int] = None

    max_mfe = None
    max_mae = None
    exit_result = None
    cloud_samples = []
    final_running_peak = None

    for idx, (pt, p_pnl, running_peak, dd_pct, vol_sigma_pct, adapt_mult, spread_dd_floor, latest_spread) in enumerate(seq):
        final_running_peak = running_peak
        if max_mfe is None or p_pnl > max_mfe:
            max_mfe = p_pnl
        if max_mae is None or p_pnl < max_mae:
            max_mae = p_pnl

        min_bucket = pt.get("_min_bucket")
        p_hold = max(0.0, float(pt.get("minutes_after_buy") or 0.0))
        p_v = pt.get("v")

        active_tier_idx = None
        active_tier = None
        base_ts_dd = static_ts_dd
        for t_idx, (t_pk, t_dd) in enumerate(tiers):
            if running_peak >= t_pk:
                active_tier_idx = t_idx
                active_tier = (t_pk, t_dd)
                base_ts_dd = t_dd
            else:
                break

        eff_ts_dd = round(max(_MIN_RATCHET_DD_FLOOR_PCT, spread_dd_floor, min(15.0, base_ts_dd * adapt_mult)), 2) if base_ts_dd > 0 else static_ts_dd

        eff_sl_pct = 0.0
        if static_sl_pct > 0:
            raw_dyn_sl = static_sl_pct * adapt_mult
            if vol_adapt_on and latest_spread is not None:
                raw_dyn_sl = max(raw_dyn_sl, latest_spread * 1.25)
            if static_sl_hard > 0:
                raw_dyn_sl = min(raw_dyn_sl, max(1.0, static_sl_hard - 1.0))
            eff_sl_pct = round(max(2.0, raw_dyn_sl), 2)

        if p_hold < 1.0:
            sl_streak = 0
            last_sl_min = None
        elif eff_sl_pct > 0 and p_pnl < -eff_sl_pct:
            if min_bucket is None or min_bucket != last_sl_min:
                sl_streak += 1
                last_sl_min = min_bucket
        else:
            sl_streak = 0
            last_sl_min = None

        ratchet_armed = bool(running_peak >= eff_ts_act and eff_ts_dd > 0)
        breakeven_armed = bool(be_act_pct > 0 and running_peak >= be_act_pct)
        vel_ok = (not req_neg_vel) or (p_v is not None and float(p_v) < 0)

        trig_kind = None
        trig_zone = None

        if static_pt_on and static_pt_pct > 0 and p_pnl >= static_pt_pct:
            trig_kind = "profit_target"
            trig_zone = "profit_target"
        elif ratchet_armed and dd_pct > eff_ts_dd and vel_ok:
            trig_kind = "dynamic_trailing_stop"
            trig_zone = "ratchet_triggered"
        elif breakeven_armed and p_pnl <= be_floor_pct and vel_ok:
            trig_kind = "dynamic_breakeven"
            trig_zone = "breakeven_locked"
        elif static_sl_on and static_sl_hard > 0 and p_hold >= static_min_hold and p_pnl < -static_sl_hard:
            trig_kind = "hard_stop_loss"
            trig_zone = "stop_loss"
        elif (
            static_sl_on
            and eff_sl_pct > 0
            and p_pnl < -eff_sl_pct
            and p_hold >= static_min_hold
            and sl_streak >= static_sl_mins
            and ((not static_sl_req_kin) or (p_v is not None and float(p_v) < 0))
        ):
            trig_kind = "dynamic_adaptive_sl"
            trig_zone = "stop_loss"

        if collect_cloud and idx > 0 and running_peak > 0.0:
            cloud_samples.append({
                "traj_id": traj.get("id"),
                "contract": traj.get("contract"),
                "underlying": traj.get("underlying"),
                "source_kind": traj.get("source_kind"),
                "timestamp_utc": pt.get("timestamp_utc"),
                "peak_pnl_pct": round(running_peak, 2),
                "dd_pct": round(dd_pct, 2),
                "pnl_pct": round(p_pnl, 2),
                "triggered": bool(trig_kind is not None),
                "trigger_kind": trig_kind,
                "active_tier_idx": active_tier_idx,
            })

        if trig_kind is not None and exit_result is None:
            sim_d = round(cost_basis * (p_pnl / 100.0), 2)
            tier_lbl = f"T{active_tier_idx + 1} (>={active_tier[0]:g}%:{active_tier[1]:g}%)" if active_tier else None
            exit_result = {
                "triggered": True,
                "bar_index": idx,
                "timestamp_utc": pt.get("timestamp_utc"),
                "minutes_after_buy": round(p_hold, 2),
                "trigger_kind": trig_kind,
                "zone": trig_zone,
                "pnl_pct": round(p_pnl, 2),
                "pnl_dollars": sim_d,
                "exit_price": round(ep * (1.0 + p_pnl / 100.0), 4),
                "peak_at_exit_pct": round(running_peak, 2),
                "dd_at_exit_pct": round(dd_pct, 2),
                "eff_ts_dd_at_exit": round(eff_ts_dd, 2),
                "adapt_mult": adapt_mult,
                "vol_sigma_pct": round(vol_sigma_pct, 2) if vol_sigma_pct is not None else None,
                "spread_pct": round(latest_spread, 2) if latest_spread is not None else None,
                "underlying_v": round(float(p_v), 4) if p_v is not None else None,
                "triggered_tier_idx": active_tier_idx,
                "triggered_tier_label": tier_lbl,
            }
            break

    if exit_result is None:
        end_dd = _compound_drawdown_pct(final_running_peak, fallback_pnl_pct) if final_running_peak is not None else 0.0
        end_zone = "held_safe" if fallback_pnl_pct >= 0 else "unarmed_loss"
        end_tier_idx = None
        end_tier_lbl = None
        if final_running_peak is not None:
            for t_idx, (t_pk, t_dd) in enumerate(tiers):
                if final_running_peak >= t_pk:
                    end_tier_idx = t_idx
                    end_tier_lbl = f"T{t_idx + 1} (>={t_pk:g}%:{t_dd:g}%)"
        exit_result = {
            "triggered": False,
            "bar_index": len(pts) - 1 if pts else None,
            "timestamp_utc": fallback_utc,
            "minutes_after_buy": round(fallback_hold, 2),
            "trigger_kind": "actual_close" if traj.get("source_kind") == "executed_trade" else "window_close",
            "zone": end_zone,
            "pnl_pct": round(fallback_pnl_pct, 2),
            "pnl_dollars": round(fallback_pnl_dollars, 2),
            "exit_price": traj.get("actual_exit_price"),
            "peak_at_exit_pct": round(final_running_peak, 2) if final_running_peak is not None else round(max(0.0, fallback_pnl_pct), 2),
            "dd_at_exit_pct": round(end_dd, 2),
            "eff_ts_dd_at_exit": None,
            "adapt_mult": 1.0,
            "vol_sigma_pct": None,
            "spread_pct": traj.get("entry_spread_pct"),
            "underlying_v": None,
            "triggered_tier_idx": end_tier_idx,
            "triggered_tier_label": end_tier_lbl,
        }

    exit_result["max_mfe_pct"] = round(max_mfe if max_mfe is not None else fallback_pnl_pct, 2)
    exit_result["max_mae_pct"] = round(max_mae if max_mae is not None else fallback_pnl_pct, 2)
    if collect_cloud:
        exit_result["cloud_samples"] = cloud_samples
    return exit_result


def _load_recorded_snap_from_trade_record(rec: dict):
    recorded_snap = None
    recorded_snap_id = rec.get("parms_snapshot_id") or rec.get("parms_snapshot_buy_id")
    for snap_key in ("parms_snapshot", "parms_snapshot_buy"):
        cand_snap = rec.get(snap_key)
        if isinstance(cand_snap, dict) and cand_snap:
            recorded_snap = dict(cand_snap)
            if not recorded_snap_id:
                recorded_snap_id = cand_snap.get("parms_snapshot_id")
            break
    if recorded_snap is None and recorded_snap_id:
        try:
            full_loaded = _load_parms_snapshot_by_id(recorded_snap_id)
            if isinstance(full_loaded, dict) and isinstance(full_loaded.get("active_trading_parms"), dict):
                recorded_snap = dict(full_loaded["active_trading_parms"])
                recorded_snap["parms_snapshot_id"] = recorded_snap_id
        except Exception:
            pass
    return recorded_snap, recorded_snap_id


def _index_optionchains_once(
    start_d,
    end_d,
    target_contracts: Optional[set[str]] = None,
    target_underlyings: Optional[set[str]] = None,
    collect_buy_events: bool = False,
    kin_index: Optional[dict] = None,
):
    """Single-pass filename-filtered reader over logs/optionchains/*.json.

    Avoids the O(N_trades * N_files) scan of analyze_findbest_contract().
    """
    chain_dir = _cfg.LOG_ROOT / "optionchains"
    by_contract: dict[str, list[tuple]] = {}
    buy_events: list[tuple] = []
    if not chain_dir.exists() or not chain_dir.is_dir():
        return by_contract, buy_events

    min_dt_guard = datetime.combine(start_d - timedelta(days=1), datetime.min.time(), tzinfo=MARKET_TZ).astimezone(UTC)
    max_dt_guard = datetime.combine(end_d + timedelta(days=1), datetime.max.time(), tzinfo=MARKET_TZ).astimezone(UTC)

    for path in sorted(chain_dir.glob("*.json")):
        if not path.is_file():
            continue
        # Parse symbol + timestamp directly from filename before reading disk
        fn_meta = _parse_optionchain_file_meta(path, {})
        fn_dt = fn_meta.get("dt_utc")
        fn_sym = str(fn_meta.get("symbol") or "").strip().upper()
        if fn_dt is not None and (fn_dt < min_dt_guard or fn_dt > max_dt_guard):
            continue
        if (not collect_buy_events) and target_underlyings is not None and fn_sym and fn_sym not in target_underlyings:
            continue

        try:
            payload = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        except Exception:
            continue
        if not isinstance(payload, dict) or payload.get("error"):
            continue
        meta = _parse_optionchain_file_meta(path, payload)
        dt_u = meta.get("dt_utc")
        if dt_u is None:
            continue
        dt_utc = as_utc(dt_u)
        d_et = dt_utc.astimezone(MARKET_TZ).date()
        if not (start_d - timedelta(days=1) <= d_et <= end_d + timedelta(days=1)):
            continue
        sym_u = str(meta.get("symbol") or "").strip().upper()
        if (not collect_buy_events) and target_underlyings is not None and sym_u and sym_u not in target_underlyings:
            continue

        snap = payload.get("chain_snapshot") or []
        for row in snap:
            if not isinstance(row, dict):
                continue
            c_u = str(row.get("contract") or row.get("symbol") or "").strip().upper()
            if not c_u:
                continue
            if (not collect_buy_events) and target_contracts is not None and c_u not in target_contracts:
                continue
            bid_v = _opt_safe_float(row.get("bid"), None)
            ask_v = _opt_safe_float(row.get("ask"), None)
            mid_v = _opt_safe_float(row.get("mid"), None)
            if mid_v is None and bid_v and ask_v and bid_v > 0 and ask_v >= bid_v:
                mid_v = (bid_v + ask_v) / 2.0
            last_v = _opt_safe_float(
                row.get("last_price") if row.get("last_price") is not None else row.get("last"),
                None,
            )
            px = None
            for cand_px in (bid_v, mid_v, last_v, ask_v):
                if cand_px is not None and cand_px > 0:
                    px = float(cand_px)
                    break
            if px is None:
                continue
            spr = _opt_safe_float(row.get("spread_pct"), None)
            if spr is None and bid_v and ask_v and mid_v and mid_v > 0 and ask_v >= bid_v:
                spr = round(((ask_v - bid_v) / mid_v) * 100.0, 2)
            by_contract.setdefault(c_u, []).append((dt_utc, px, spr, sym_u, d_et.isoformat()))

        if collect_buy_events and (start_d <= d_et <= end_d) and meta.get("signal") == "BUY" and sym_u:
            spot, _ = _infer_spot_from_chain_snapshot(payload, dt_utc, sym_u, kin_index or {})
            if spot and spot > 0:
                buy_events.append((dt_utc, sym_u, float(spot), payload, d_et.isoformat()))

    return by_contract, buy_events


def _build_trade_points_fast(
    rec: dict,
    con_u: str,
    und_u: str,
    entry_price: float,
    buy_dt: datetime,
    sell_dt: datetime,
    chain_snaps: list[tuple],
    kin_index: dict,
) -> list[dict]:
    """Build causal combined points (optionchains + contract history) matching Find Best without redundant disk I/O."""
    win_start = buy_dt - timedelta(seconds=60)
    win_end = sell_dt + timedelta(seconds=60)
    pts_by_min: dict[datetime, tuple] = {}

    # 1. History marks from OptionContractHistoryTracker record
    for pt in rec.get("history") or []:
        if not isinstance(pt, dict) or pt.get("pre_entry"):
            continue
        pt_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc"))
        if pt_dt is None:
            continue
        pt_utc = as_utc(pt_dt)
        if pt_utc < win_start or pt_utc > win_end:
            continue
        bid_v = _opt_safe_float(pt.get("bid"), None)
        ask_v = _opt_safe_float(pt.get("ask"), None)
        mid_v = _opt_safe_float(pt.get("mid"), None)
        if mid_v is None and bid_v and ask_v and bid_v > 0 and ask_v >= bid_v:
            mid_v = (bid_v + ask_v) / 2.0
        spr_v = _opt_safe_float(pt.get("spread_pct"), None)
        if spr_v is None and bid_v and ask_v and mid_v and mid_v > 0 and ask_v >= bid_v:
            spr_v = round(((ask_v - bid_v) / mid_v) * 100.0, 2)
        raw_px = _opt_safe_float(pt.get("price"), None)
        pt_px = bid_v if (bid_v and bid_v > 0) else (mid_v if (mid_v and mid_v > 0) else raw_px)
        if pt_px is None or pt_px <= 0:
            continue
        pts_by_min[minute_utc(pt_utc)] = (pt_utc, float(pt_px), spr_v)

    # 2. Overlay optionchain snapshots (higher priority per minute)
    for c_dt, c_px, c_spr, _sym, _diso in chain_snaps or ():
        if win_start <= c_dt <= win_end:
            pts_by_min[minute_utc(c_dt)] = (c_dt, c_px, c_spr)

    ordered = sorted(pts_by_min.values(), key=lambda x: x[0])
    out = []
    for dt_i, px_i, spr_i in ordered:
        base_m = minute_utc(dt_i)
        kin = None
        if und_u:
            for off in (0, -1, 1):
                kin = kin_index.get(((base_m + timedelta(minutes=off)).isoformat(), und_u))
                if kin is not None:
                    break
        ep_ms = int(round(dt_i.timestamp() * 1000.0))
        out.append({
            "timestamp_utc": dt_i.isoformat(),
            "_min_bucket": ep_ms // 60000,
            "minutes_after_buy": round((dt_i - buy_dt).total_seconds() / 60.0, 2),
            "pnl_pct": round(((px_i - entry_price) / entry_price) * 100.0, 2) if entry_price > 0 else 0.0,
            "price": round(px_i, 4),
            "spread_pct": spr_i,
            "v": kin.get("v") if kin else None,
            "rsi": kin.get("rsi") if kin else None,
        })
    return out


def _collect_trades_and_all_contract_trajectories(
    coordinator,
    start_d,
    end_d,
    scope: str,
):
    """Gather causal normalized trajectories for ``trades_only`` or ``all_contract_data``."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    kin_index = _load_minute_summary_kinematics_index()
    live_kin_extra = {}
    if coordinator is not None and isinstance(getattr(coordinator, "kinematics_history", None), dict):
        for (_prov, sym), hist in list(coordinator.kinematics_history.items()):
            sym_u = str(sym or "").strip().upper()
            if not sym_u:
                continue
            for h in hist or []:
                if not isinstance(h, dict):
                    continue
                h_dt = _opt_parse_utc(h.get("minute_utc") or h.get("minute_start_utc") or h.get("timestamp"))
                c_val = _opt_safe_float(h.get("close"), None)
                if h_dt is None or c_val is None or c_val <= 0:
                    continue
                m_iso = minute_utc(as_utc(h_dt)).isoformat()
                key = (m_iso, sym_u)
                if key not in kin_index:
                    live_kin_extra[key] = {
                        "provider": str(_prov).upper(),
                        "close": c_val,
                        "rsi": _opt_safe_float(h.get("rsi"), None),
                        "rsi_30d": _opt_safe_float(h.get("rsi_30d"), None),
                        "v": _opt_safe_float(h.get("smoothed_velocity") if h.get("smoothed_velocity") is not None else h.get("price_velocity"), None),
                        "a": _opt_safe_float(h.get("smoothed_acceleration") if h.get("smoothed_acceleration") is not None else h.get("price_acceleration"), None),
                        "regime": h.get("regime"),
                    }
    if live_kin_extra:
        merged_kin = dict(kin_index)
        merged_kin.update(live_kin_extra)
        kin_index = merged_kin

    closed_pool = []
    open_pool = []
    if oh is not None:
        with oh._lock:
            closed_pool = [dict(c) for c in (oh.closed_contracts or []) if isinstance(c, dict)]
            open_pool = [dict(c) for c in (oh.open_contracts or {}).values() if isinstance(c, dict)]

    today_market = datetime.now(MARKET_TZ).date().isoformat()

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

    min_summary_day = min_buy_day
    max_summary_day = max_sell_day
    if scope == "all_contract_data":
        for (m_iso, sym_u) in kin_index.keys():
            if sym_u == "__NASDAQ__":
                continue
            m_dt = _opt_parse_utc(m_iso)
            if m_dt is None:
                continue
            d_et = m_dt.astimezone(MARKET_TZ).date()
            if min_summary_day is None or d_et < min_summary_day:
                min_summary_day = d_et
            if max_summary_day is None or d_et > max_summary_day:
                max_summary_day = d_et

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

    range_closed = [
        (rec, b_day, s_day)
        for rec, b_day, s_day in closed_with_days
        if (b_day >= start_d and s_day <= end_d)
    ]
    range_closed.sort(key=lambda item: str(item[0].get("purchased_at_utc") or ""))

    range_open = []
    if scope == "all_contract_data":
        for rec in open_pool:
            if rec.get("dry_run"):
                continue
            b_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
            if b_dt is None:
                continue
            b_day = b_dt.astimezone(MARKET_TZ).date()
            if start_d <= b_day <= end_d:
                range_open.append((rec, b_day))

    target_contracts = set()
    target_underlyings = set()
    for rec, _, _ in range_closed:
        c_u = str(rec.get("contract") or "").strip().upper()
        u_u = str(rec.get("underlying") or "").strip().upper()
        if c_u:
            target_contracts.add(c_u)
            if not u_u:
                _, pu, _, _, _ = _parse_occ_contract(c_u)
                u_u = pu or ""
        if u_u:
            target_underlyings.add(u_u)
    for rec, _ in range_open:
        c_u = str(rec.get("contract") or "").strip().upper()
        u_u = str(rec.get("underlying") or "").strip().upper()
        if c_u:
            target_contracts.add(c_u)
        if u_u:
            target_underlyings.add(u_u)

    # Single-pass optionchain scan (avoids N_trades * N_files quadratic disk reads)
    con_snapshots, chain_events = _index_optionchains_once(
        start_d=start_d,
        end_d=end_d,
        target_contracts=(None if scope == "all_contract_data" else target_contracts),
        target_underlyings=(None if scope == "all_contract_data" else target_underlyings),
        collect_buy_events=(scope == "all_contract_data"),
        kin_index=kin_index,
    )

    trajectories = []
    seen_contract_windows = set()
    recorded_snaps = []
    source_counts = {
        "executed_trade": 0,
        "open_position": 0,
        "tracked_price_cache": 0,
        "optionchain_contract": 0,
        "minute_summary_window": 0,
        "minute_summary_bars": 0,
    }

    # 1. Executed Closed Trades in [start_d, end_d]
    for rec, b_day, s_day in range_closed:
        con_u = str(rec.get("contract") or "").strip().upper()
        und_u = str(rec.get("underlying") or "").strip().upper()
        if not und_u and con_u:
            _, pu, _, _, _ = _parse_occ_contract(con_u)
            und_u = pu or ""
        buy_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
        sell_dt = _opt_parse_utc(rec.get("sold_at_utc"))
        ep = _opt_safe_float(rec.get("entry_price"), None)
        xp = _opt_safe_float(rec.get("exit_price"), None)
        if not con_u or buy_dt is None or sell_dt is None or ep is None or ep <= 0:
            continue
        buy_dt = as_utc(buy_dt)
        sell_dt = as_utc(sell_dt)
        if sell_dt < buy_dt:
            buy_dt, sell_dt = sell_dt, buy_dt
        xp_eff = float(xp) if (xp is not None and xp > 0) else float(ep)
        q = max(1, int(_opt_safe_float(rec.get("qty"), 1.0) or 1))
        cost_basis = round(float(ep) * q * 100.0, 2)
        act_d = _opt_safe_float(rec.get("total_pnl_dollars"), None)
        if act_d is None:
            act_d = round((xp_eff - float(ep)) * q * 100.0, 2)
        act_p = round(((xp_eff - float(ep)) / float(ep)) * 100.0, 2) if float(ep) > 0 else 0.0

        pts = _build_trade_points_fast(
            rec=rec,
            con_u=con_u,
            und_u=und_u,
            entry_price=float(ep),
            buy_dt=buy_dt,
            sell_dt=sell_dt,
            chain_snaps=con_snapshots.get(con_u) or [],
            kin_index=kin_index,
        )
        rec_snap, rec_snap_id = _load_recorded_snap_from_trade_record(rec)
        if isinstance(rec_snap, dict):
            recorded_snaps.append(rec_snap)

        entry_spread = None
        for pt in pts:
            if pt.get("spread_pct") is not None and pt["minutes_after_buy"] <= 2.0:
                entry_spread = pt["spread_pct"]
                break

        seen_contract_windows.add((con_u, b_day.isoformat()))
        source_counts["executed_trade"] += 1
        trajectories.append({
            "id": str(rec.get("trade_id") or f"{con_u}_{buy_dt.isoformat()}"),
            "trade_id": rec.get("trade_id"),
            "contract": con_u,
            "underlying": und_u,
            "source_kind": "executed_trade",
            "source_label": "Executed Trade",
            "qty": q,
            "buy_utc": buy_dt.isoformat(),
            "sell_utc": sell_dt.isoformat(),
            "trade_date": s_day.isoformat(),
            "hold_minutes": round(max(0.0, (sell_dt - buy_dt).total_seconds() / 60.0), 2),
            "entry_price": round(float(ep), 4),
            "actual_exit_price": round(xp_eff, 4),
            "cost_basis": cost_basis,
            "actual_pnl_dollars": round(float(act_d), 2),
            "actual_pnl_pct": round(act_p, 2),
            "entry_spread_pct": entry_spread,
            "parms_snapshot_id": rec_snap_id,
            "points": pts,
        })

    if scope == "all_contract_data":
        now_utc = datetime.now(UTC)
        end_utc_bound = datetime.combine(end_d, datetime.max.time(), tzinfo=MARKET_TZ).astimezone(UTC)
        eval_end_utc = min(now_utc, end_utc_bound)
        # 2. Open positions entered in [start_d, end_d] (marks strictly bounded to <= eval_end_utc)
        for rec, b_day in range_open:
            con_u = str(rec.get("contract") or "").strip().upper()
            und_u = str(rec.get("underlying") or "").strip().upper()
            if not und_u and con_u:
                _, pu, _, _, _ = _parse_occ_contract(con_u)
                und_u = pu or ""
            b_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
            ep = _opt_safe_float(rec.get("entry_price"), None)
            if not con_u or b_dt is None or ep is None or ep <= 0:
                continue
            b_dt = as_utc(b_dt)
            if b_dt > eval_end_utc:
                continue
            pts = _build_trade_points_fast(
                rec=rec,
                con_u=con_u,
                und_u=und_u,
                entry_price=float(ep),
                buy_dt=b_dt,
                sell_dt=eval_end_utc,
                chain_snaps=con_snapshots.get(con_u) or [],
                kin_index=kin_index,
            )
            if len(pts) < 2:
                continue
            use_live_mark = end_utc_bound >= now_utc
            xp = (
                (_opt_safe_float(rec.get("current_price"), None) if use_live_mark else None)
                or pts[-1]["price"]
            )
            q = max(1, int(_opt_safe_float(rec.get("qty"), 1.0) or 1))
            cost_basis = round(float(ep) * q * 100.0, 2)
            act_d = round((float(xp) - float(ep)) * q * 100.0, 2)
            act_p = round(((float(xp) - float(ep)) / float(ep)) * 100.0, 2) if float(ep) > 0 else 0.0
            seen_contract_windows.add((con_u, b_day.isoformat()))
            source_counts["open_position"] += 1
            trajectories.append({
                "id": f"OPEN_{con_u}_{b_dt.isoformat()}",
                "trade_id": None,
                "contract": con_u,
                "underlying": und_u,
                "source_kind": "open_position",
                "source_label": "Open Position",
                "qty": q,
                "buy_utc": b_dt.isoformat(),
                "sell_utc": eval_end_utc.isoformat(),
                "trade_date": b_day.isoformat(),
                "hold_minutes": round(max(0.0, (eval_end_utc - b_dt).total_seconds() / 60.0), 2),
                "entry_price": round(float(ep), 4),
                "actual_exit_price": round(float(xp), 4),
                "cost_basis": cost_basis,
                "actual_pnl_dollars": act_d,
                "actual_pnl_pct": act_p,
                "entry_spread_pct": pts[0].get("spread_pct") if pts else None,
                "parms_snapshot_id": rec.get("parms_snapshot_id"),
                "points": pts,
            })

        # 3. Persisted option_history_prices_*.json contract minute caches
        price_files = sorted(
            [p for p in _cfg.LOG_ROOT.glob("option_history_prices*.json") if p.is_file()]
        )
        for p_file in price_files:
            try:
                raw_map = json.loads(p_file.read_text(encoding="utf-8", errors="replace"))
            except Exception:
                continue
            if not isinstance(raw_map, dict):
                continue
            for con_k, marks in raw_map.items():
                if not isinstance(marks, dict):
                    continue
                con_u = str(con_k).strip().upper()
                _, parsed_und, _, _, _ = _parse_occ_contract(con_u)
                und_u = parsed_und or con_u[:4]
                by_day_pts = {}
                for ts_iso, px_raw in marks.items():
                    dt_u = _opt_parse_utc(ts_iso)
                    px_v = _opt_safe_float(px_raw, None)
                    if dt_u is None or px_v is None or px_v <= 0:
                        continue
                    dt_utc = as_utc(dt_u)
                    d_et = dt_utc.astimezone(MARKET_TZ).date()
                    if start_d <= d_et <= end_d:
                        by_day_pts.setdefault(d_et.isoformat(), []).append((dt_utc, float(px_v)))
                for d_iso, pairs in by_day_pts.items():
                    if (con_u, d_iso) in seen_contract_windows or len(pairs) < 3:
                        continue
                    pairs.sort(key=lambda x: x[0])
                    entry_dt, ep = pairs[0]
                    last_dt, xp = pairs[-1]
                    if ep <= 0:
                        continue
                    pts = []
                    for dt_i, px_i in pairs:
                        m_iso = minute_utc(dt_i).isoformat()
                        kin = kin_index.get((m_iso, und_u)) or {}
                        pnl_p = round(((px_i - ep) / ep) * 100.0, 2)
                        ep_ms = int(round(dt_i.timestamp() * 1000.0))
                        pts.append({
                            "timestamp_utc": dt_i.isoformat(),
                            "_min_bucket": ep_ms // 60000,
                            "minutes_after_buy": round((dt_i - entry_dt).total_seconds() / 60.0, 2),
                            "pnl_pct": pnl_p,
                            "price": round(px_i, 4),
                            "spread_pct": None,
                            "v": kin.get("v"),
                            "rsi": kin.get("rsi"),
                        })
                    act_p = round(((xp - ep) / ep) * 100.0, 2)
                    cost_basis = round(ep * 100.0, 2)
                    act_d = round((xp - ep) * 100.0, 2)
                    seen_contract_windows.add((con_u, d_iso))
                    source_counts["tracked_price_cache"] += 1
                    trajectories.append({
                        "id": f"CACHE_{con_u}_{d_iso}",
                        "trade_id": None,
                        "contract": con_u,
                        "underlying": und_u,
                        "source_kind": "tracked_price_cache",
                        "source_label": "Contract Price Series",
                        "qty": 1,
                        "buy_utc": entry_dt.isoformat(),
                        "sell_utc": last_dt.isoformat(),
                        "trade_date": d_iso,
                        "hold_minutes": round((last_dt - entry_dt).total_seconds() / 60.0, 2),
                        "entry_price": round(ep, 4),
                        "actual_exit_price": round(xp, 4),
                        "cost_basis": cost_basis,
                        "actual_pnl_dollars": act_d,
                        "actual_pnl_pct": act_p,
                        "entry_spread_pct": None,
                        "parms_snapshot_id": None,
                        "points": pts,
                    })

        # 4. OptionChain BUY signal contract trajectories (strictly time-bounded remote bar fetch)
        bar_reqs = {}
        chosen_cands = []
        for dt_u, sym_u, spot, payload, d_iso in chain_events[:15]:
            raw_right = str(payload.get("option_type") or "").strip().upper()
            right = "PUT" if raw_right == "PUT" else "CALL"
            chain = [
                r for r in (payload.get("chain_snapshot") or [])
                if isinstance(r, dict) and _opt_safe_float(r.get("strike"), None) is not None and r.get("contract")
            ]
            if right == "CALL":
                otm = sorted([r for r in chain if float(r["strike"]) > spot], key=lambda r: float(r["strike"]))
                atm = sorted([r for r in chain if float(r["strike"]) <= spot], key=lambda r: float(r["strike"]), reverse=True)
            else:
                otm = sorted([r for r in chain if float(r["strike"]) < spot], key=lambda r: float(r["strike"]), reverse=True)
                atm = sorted([r for r in chain if float(r["strike"]) >= spot], key=lambda r: float(r["strike"]))
            picks = []
            if len(otm) >= 2:
                picks.append(otm[1])
            if atm:
                picks.append(atm[0])
            for r in picks:
                con_u = str(r["contract"]).strip().upper()
                if (con_u, d_iso) in seen_contract_windows:
                    continue
                ask_v = _opt_safe_float(r.get("ask"), None) or _opt_safe_float(r.get("mid"), None) or _opt_safe_float(r.get("bid"), None)
                if not ask_v or ask_v <= 0:
                    continue
                end_w = min(minute_utc(dt_u) + timedelta(minutes=60), end_utc_bound)
                bar_reqs[con_u] = (minute_utc(dt_u), end_w)
                chosen_cands.append((con_u, sym_u, dt_u, float(ask_v), _opt_safe_float(r.get("spread_pct"), None), d_iso))
                if len(bar_reqs) >= 8:
                    break
            if len(bar_reqs) >= 8:
                break

        bars_map = {}
        if bar_reqs:
            try:
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
                    fut = ex.submit(_fetch_strike_option_bars_cached, bar_reqs, coordinator, False)
                    bars_map, _, _ = fut.result(timeout=_REMOTE_BARS_TIMEOUT_SECONDS)
            except Exception:
                bars_map = {}

        for con_u, sym_u, entry_dt, ep, spr_entry, d_iso in chosen_cands:
            if (con_u, d_iso) in seen_contract_windows:
                continue
            con_bars = bars_map.get(con_u) or {}
            snaps = con_snapshots.get(con_u) or []
            pts_by_min = {}
            max_bar_dt = min(entry_dt + timedelta(minutes=90), end_utc_bound)
            for bm, bval in con_bars.items():
                bm_utc = as_utc(bm)
                bm_day = bm_utc.astimezone(MARKET_TZ).date()
                if entry_dt <= bm_utc <= max_bar_dt and start_d <= bm_day <= end_d:
                    px = _opt_safe_float(bval.get("c"), None)
                    if px and px > 0:
                        pts_by_min[minute_utc(bm_utc)] = (bm_utc, px, spr_entry)
            for s_dt, s_px, s_spr, _, s_diso in snaps:
                if s_diso == d_iso and entry_dt <= s_dt <= max_bar_dt:
                    pts_by_min[minute_utc(s_dt)] = (s_dt, s_px, s_spr)
            if len(pts_by_min) < 3:
                continue
            ordered_mins = sorted(pts_by_min.values(), key=lambda x: x[0])
            pts = []
            for dt_i, px_i, spr_i in ordered_mins:
                kin = kin_index.get((minute_utc(dt_i).isoformat(), sym_u)) or {}
                ep_ms = int(round(dt_i.timestamp() * 1000.0))
                pts.append({
                    "timestamp_utc": dt_i.isoformat(),
                    "_min_bucket": ep_ms // 60000,
                    "minutes_after_buy": round((dt_i - entry_dt).total_seconds() / 60.0, 2),
                    "pnl_pct": round(((px_i - ep) / ep) * 100.0, 2),
                    "price": round(px_i, 4),
                    "spread_pct": spr_i,
                    "v": kin.get("v"),
                    "rsi": kin.get("rsi"),
                })
            xp = ordered_mins[-1][1]
            act_p = round(((xp - ep) / ep) * 100.0, 2)
            cost_basis = round(ep * 100.0, 2)
            act_d = round((xp - ep) * 100.0, 2)
            seen_contract_windows.add((con_u, d_iso))
            source_counts["optionchain_contract"] += 1
            trajectories.append({
                "id": f"CHAIN_{con_u}_{d_iso}",
                "trade_id": None,
                "contract": con_u,
                "underlying": sym_u,
                "source_kind": "optionchain_contract",
                "source_label": "OptionChain Bar",
                "qty": 1,
                "buy_utc": entry_dt.isoformat(),
                "sell_utc": ordered_mins[-1][0].isoformat(),
                "trade_date": d_iso,
                "hold_minutes": round((ordered_mins[-1][0] - entry_dt).total_seconds() / 60.0, 2),
                "entry_price": round(ep, 4),
                "actual_exit_price": round(xp, 4),
                "cost_basis": cost_basis,
                "actual_pnl_dollars": act_d,
                "actual_pnl_pct": act_p,
                "entry_spread_pct": spr_entry,
                "parms_snapshot_id": None,
                "points": pts,
            })

        # 5. Minute-Summary Intraday Price Data across all tracked symbols in [start_d, end_d]
        empirical_ratios = []
        for tr_item in trajectories:
            if tr_item["source_kind"] == "executed_trade" and tr_item.get("points"):
                b_parsed = _opt_parse_utc(tr_item["buy_utc"])
                s_parsed = _opt_parse_utc(tr_item["sell_utc"])
                first_m = minute_utc(as_utc(b_parsed)).isoformat() if b_parsed else None
                last_m = minute_utc(as_utc(s_parsed)).isoformat() if s_parsed else None
                u_sym = tr_item["underlying"]
                k0 = kin_index.get((first_m, u_sym)) if first_m else None
                k1 = kin_index.get((last_m, u_sym)) if last_m else None
                if k0 and k1 and k0.get("close") and k1.get("close") and k0["close"] > 0:
                    stk_ret = abs((k1["close"] - k0["close"]) / k0["close"]) * 100.0
                    opt_ret = abs(float(tr_item.get("actual_pnl_pct") or 0.0))
                    if stk_ret >= 0.15 and opt_ret > 0.5:
                        empirical_ratios.append(opt_ret / stk_ret)
        eff_beta = (
            round(min(14.0, max(6.0, sum(empirical_ratios) / len(empirical_ratios))), 2)
            if empirical_ratios
            else _DEFAULT_OPTION_BETA
        )

        by_sym_day = {}
        for (m_iso, sym_u), entry in kin_index.items():
            if sym_u == "__NASDAQ__" or not isinstance(entry, dict):
                continue
            c_val = _opt_safe_float(entry.get("close"), None)
            if c_val is None or c_val <= 0:
                continue
            m_dt = _opt_parse_utc(m_iso)
            if m_dt is None:
                continue
            dt_et = as_utc(m_dt).astimezone(MARKET_TZ)
            d_et = dt_et.date()
            if not (start_d <= d_et <= end_d):
                continue
            source_counts["minute_summary_bars"] += 1
            by_sym_day.setdefault((d_et.isoformat(), sym_u), []).append((as_utc(m_dt), c_val, entry))

        ms_candidate_windows = []
        rsi_low_ref = float(_cfg.OPTION_CHAIN_RSI_LOW or 35.0)
        for (d_iso, sym_u), bars in sorted(by_sym_day.items()):
            bars.sort(key=lambda x: x[0])
            if len(bars) < 6:
                continue
            win_starts = []
            last_idx = -20
            for i in range(len(bars) - 5):
                if i - last_idx < 25:
                    continue
                _, _, ent = bars[i]
                rsi_i = _opt_safe_float(ent.get("rsi"), None)
                v_i = _opt_safe_float(ent.get("v"), None)
                a_i = _opt_safe_float(ent.get("a"), None)
                is_sig = (rsi_i is not None and rsi_i <= rsi_low_ref + 8.0) or (v_i is not None and a_i is not None and a_i > 0 and v_i > -0.15)
                if is_sig or (i - last_idx >= 45):
                    win_starts.append(i)
                    last_idx = i
                    if len(win_starts) >= 3:
                        break
            if not win_starts:
                win_starts = [0]

            for w_idx, s_i in enumerate(win_starts):
                sub = bars[s_i : min(len(bars), s_i + 45)]
                if len(sub) < 5:
                    continue
                entry_dt, entry_close, _ = sub[0]
                if entry_close <= 0:
                    continue
                pts = []
                max_abs_opt_move = 0.0
                for dt_k, cls_k, ent_k in sub:
                    und_ret = ((cls_k - entry_close) / entry_close) * 100.0
                    opt_eq_pnl = round(und_ret * eff_beta, 2)
                    max_abs_opt_move = max(max_abs_opt_move, abs(opt_eq_pnl))
                    ep_ms = int(round(dt_k.timestamp() * 1000.0))
                    pts.append({
                        "timestamp_utc": dt_k.isoformat(),
                        "_min_bucket": ep_ms // 60000,
                        "minutes_after_buy": round((dt_k - entry_dt).total_seconds() / 60.0, 2),
                        "pnl_pct": opt_eq_pnl,
                        "price": round(5.0 * (1.0 + opt_eq_pnl / 100.0), 4),
                        "spread_pct": None,
                        "v": ent_k.get("v"),
                        "rsi": ent_k.get("rsi"),
                    })
                last_dt = sub[-1][0]
                end_pnl_p = pts[-1]["pnl_pct"]
                nom_cost = 500.0
                ms_candidate_windows.append((
                    max_abs_opt_move,
                    {
                        "id": f"MS_{sym_u}_{d_iso}_{w_idx}",
                        "trade_id": None,
                        "contract": f"{sym_u}@{entry_dt.astimezone(MARKET_TZ).strftime('%H:%M')} (MinSum {eff_beta:g}x)",
                        "underlying": sym_u,
                        "source_kind": "minute_summary_window",
                        "source_label": f"Min-Summary ({eff_beta:g}x)",
                        "qty": 1,
                        "buy_utc": entry_dt.isoformat(),
                        "sell_utc": last_dt.isoformat(),
                        "trade_date": d_iso,
                        "hold_minutes": round((last_dt - entry_dt).total_seconds() / 60.0, 2),
                        "entry_price": 5.0,
                        "actual_exit_price": round(5.0 * (1.0 + end_pnl_p / 100.0), 4),
                        "cost_basis": nom_cost,
                        "actual_pnl_dollars": round(nom_cost * (end_pnl_p / 100.0), 2),
                        "actual_pnl_pct": end_pnl_p,
                        "entry_spread_pct": None,
                        "parms_snapshot_id": None,
                        "points": pts,
                    },
                ))
        ms_candidate_windows.sort(key=lambda x: x[0], reverse=True)
        for _, item in ms_candidate_windows[:60]:
            source_counts["minute_summary_window"] += 1
            trajectories.append(item)

    return {
        "trajectories": trajectories,
        "available_dates": available_dates,
        "overall_date_bounds": overall_date_bounds,
        "today_market_date": today_market,
        "recorded_snaps": recorded_snaps,
        "source_counts": source_counts,
        "kin_index": kin_index,
    }


def _build_candidate_tier_ladders(observed_peaks: list[float], baseline_tiers: tuple) -> list[tuple]:
    """Generate realistic monotonic peak_pct:drawdown_pct Dynamic Ratchet ladders."""
    cands = [baseline_tiers]

    presets = [
        ((3.0, 2.5), (6.0, 2.0), (12.0, 1.5)),
        ((3.0, 3.0), (8.0, 2.2), (15.0, 1.8), (25.0, 1.5)),
        ((4.0, 3.0), (8.0, 2.5), (15.0, 1.8)),
        ((4.0, 2.5), (10.0, 2.0), (20.0, 1.5)),
        ((4.0, 3.5), (10.0, 2.5), (18.0, 1.8)),
        ((5.0, 3.0), (10.0, 2.0), (20.0, 1.5)),
        ((5.0, 3.5), (12.0, 2.5), (20.0, 1.8)),
        ((5.0, 4.0), (10.0, 3.0), (20.0, 2.0)),
        ((5.0, 4.0), (12.0, 2.5), (25.0, 1.8)),
        ((5.0, 2.5), (10.0, 2.0), (15.0, 1.5)),
        ((5.0, 2.2), (8.0, 2.0), (12.0, 1.8), (20.0, 1.5), (35.0, 1.5)),
        ((6.0, 3.5), (12.0, 2.5), (22.0, 1.8)),
        ((6.0, 4.0), (15.0, 3.0), (25.0, 2.0)),
        ((7.0, 3.0), (14.0, 2.2), (22.0, 1.6)),
        ((8.0, 4.0), (15.0, 3.0), (25.0, 2.0)),
        ((8.0, 3.0), (16.0, 2.0), (25.0, 1.5)),
        ((10.0, 4.0), (20.0, 2.5), (30.0, 1.8)),
        ((10.0, 3.5), (18.0, 2.5), (30.0, 1.8)),
        ((3.0, 2.0), (7.0, 1.5)),
        ((4.0, 2.0), (9.0, 1.5)),
        ((5.0, 2.5), (12.0, 1.8)),
        ((6.0, 3.0), (15.0, 2.0)),
        ((8.0, 3.5), (18.0, 2.0)),
        ((10.0, 4.5), (20.0, 3.0)),
    ]
    cands.extend(presets)

    pos_peaks = sorted([p for p in observed_peaks if p >= 3.0])
    if pos_peaks:
        def _q(frac):
            idx = min(len(pos_peaks) - 1, max(0, int(round(frac * (len(pos_peaks) - 1)))))
            return max(3.0, float(round(pos_peaks[idx])))

        p25, p50, p75, p90 = _q(0.25), _q(0.50), _q(0.75), _q(0.90)
        anchors = sorted({3.0, 4.0, 5.0, p25, p50, p75, p90})
        if len(anchors) >= 3:
            for d1, d2, d3 in ((3.5, 2.5, 1.8), (3.0, 2.0, 1.5), (4.0, 3.0, 2.0), (2.5, 2.0, 1.5)):
                a1, a2, a3 = p25, max(p25 + 2.0, p50), max(p50 + 3.0, p75)
                cands.append(((a1, d1), (a2, d2), (a3, d3)))
                if p90 > a3 + 3.0:
                    cands.append(((a1, d1), (a2, d2), (a3, d3), (p90, 1.5)))

    uniq = []
    seen = set()
    for t in cands:
        norm = _normalize_tiers(t)
        if not norm or norm in seen:
            continue
        if norm != baseline_tiers and any(dd < _MIN_RATCHET_DD_FLOOR_PCT for _, dd in norm):
            continue
        seen.add(norm)
        uniq.append(norm)
    return uniq


def _build_boundary_steps(tiers: tuple, max_peak_x: float) -> list[dict]:
    steps = []
    if not tiers:
        return steps
    for i, (pk, dd) in enumerate(tiers):
        next_pk = tiers[i + 1][0] if (i + 1) < len(tiers) else max(max_peak_x, pk + 5.0)
        eff_dd = round(max(_MIN_RATCHET_DD_FLOOR_PCT, float(dd)), 2)
        steps.append({
            "tier_index": i,
            "label": f"Tier {i + 1}",
            "peak_min": round(float(pk), 2),
            "peak_max": round(float(next_pk), 2),
            "base_dd_pct": round(float(dd), 2),
            "eff_dd_pct": eff_dd,
            "compound_floor_at_min_pct": round(_compound_floor_pnl_pct(float(pk), eff_dd), 2),
            "compound_floor_at_max_pct": round(_compound_floor_pnl_pct(float(next_pk), eff_dd), 2),
        })
    return steps


def analyze_day_ratchet(
    coordinator=None,
    date_str: str = "",
    from_date_str: str = "",
    to_date_str: str = "",
    scope: str = "trades_only",
):
    """Optimize Dynamic Ratchet [option_seller] settings and emit scatter boundary plot data."""
    eff_scope = str(scope or "trades_only").strip().lower()
    if eff_scope not in {"trades_only", "all_contract_data"}:
        eff_scope = "trades_only"

    today_market = datetime.now(MARKET_TZ).date().isoformat()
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
        raise ValueError(f"Invalid from_date {start_str!r}; expected YYYY-MM-DD.")
    try:
        end_d = datetime.strptime(end_str, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"Invalid to_date {end_str!r}; expected YYYY-MM-DD.")

    if start_d > end_d:
        start_d, end_d = end_d, start_d

    from_iso = start_d.isoformat()
    to_iso = end_d.isoformat()
    is_range = start_d != end_d
    scope_date_label = from_iso if not is_range else f"{from_iso} to {to_iso}"

    data_bundle = _collect_trades_and_all_contract_trajectories(
        coordinator=coordinator,
        start_d=start_d,
        end_d=end_d,
        scope=eff_scope,
    )
    trajectories = data_bundle["trajectories"]

    live_snap = _capture_active_trade_parms_snapshot()
    ref_snap = (
        dict(data_bundle["recorded_snaps"][-1])
        if (data_bundle["recorded_snaps"] and len(data_bundle["recorded_snaps"]) == len(trajectories))
        else live_snap
    )
    static_params = {
        "profit_target_enabled": bool(ref_snap.get("profit_target_enabled", True)),
        "profit_target_pct": float(ref_snap.get("profit_target_pct") or 25.0),
        "trailing_activation_pct": float(ref_snap.get("trailing_activation_pct") or 10.0),
        "trailing_drawdown_pct": float(ref_snap.get("trailing_drawdown_pct") or 5.0),
        "stop_loss_enabled": bool(ref_snap.get("stop_loss_enabled", True)),
        "stop_loss_pct": float(ref_snap.get("stop_loss_pct") or 10.0),
        "stop_loss_consecutive_minutes": int(ref_snap.get("stop_loss_consecutive_minutes") or 5),
        "stop_loss_require_kinematics": bool(ref_snap.get("stop_loss_require_kinematics", True)),
        "stop_loss_hard_pct": float(ref_snap.get("stop_loss_hard_pct") or 25.0),
        "min_hold_minutes": int(ref_snap.get("min_hold_minutes") or 5),
    }

    baseline_cfg = {
        "mode": str(ref_snap.get("dynamic_rules_mode") or _cfg.OPTION_SELL_DYNAMIC_RULES_MODE or "off"),
        "tiers": _parse_tiers_any(ref_snap.get("dynamic_ratchet_tiers") or _cfg.OPTION_SELL_DYNAMIC_RATCHET_TIERS),
        "breakeven_activation_pct": float(
            ref_snap.get("dynamic_breakeven_activation_pct")
            if ref_snap.get("dynamic_breakeven_activation_pct") is not None
            else (_cfg.OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT or 8.0)
        ),
        "vol_adapt_enabled": bool(
            ref_snap.get("dynamic_vol_adapt_enabled")
            if ref_snap.get("dynamic_vol_adapt_enabled") is not None
            else _cfg.OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED
        ),
        "min_samples": int(
            ref_snap.get("dynamic_min_samples")
            if ref_snap.get("dynamic_min_samples") is not None
            else (_cfg.OPTION_SELL_DYNAMIC_MIN_SAMPLES or 3)
        ),
        "require_neg_vel": bool(
            ref_snap.get("trailing_require_negative_velocity")
            if ref_snap.get("trailing_require_negative_velocity") is not None
            else _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY
        ),
    }

    if not trajectories:
        return {
            "date": scope_date_label,
            "from_date": from_iso,
            "to_date": to_iso,
            "is_range": is_range,
            "today_market_date": data_bundle["today_market_date"],
            "market_tz": "US/Eastern",
            "scope": eff_scope,
            "available_dates": data_bundle["available_dates"],
            "overall_date_bounds": data_bundle["overall_date_bounds"],
            "source_counts": data_bundle["source_counts"],
            "sample_count": 0,
            "summary": {},
            "baseline_config": {
                **baseline_cfg,
                "tiers_str": _format_tiers_str(baseline_cfg["tiers"]),
                "tiers_list": [list(t) for t in baseline_cfg["tiers"]],
                "breakeven_floor_pct": 0.5,
                "noise_floor_pct": _MIN_RATCHET_DD_FLOOR_PCT,
            },
            "optimal_config": {
                **baseline_cfg,
                "tiers_str": _format_tiers_str(baseline_cfg["tiers"]),
                "tiers_list": [list(t) for t in baseline_cfg["tiers"]],
                "breakeven_floor_pct": 0.5,
                "noise_floor_pct": _MIN_RATCHET_DD_FLOOR_PCT,
            },
            "changed_parms": [],
            "changed_ini_snippet": "",
            "top_candidates": [],
            "scatter": {"boundaries": {}, "points": [], "sample_cloud": [], "base_sample_cloud": []},
            "rows": [],
        }

    mfe_list = []
    for trj in trajectories:
        pts = trj.get("points") or []
        pk = max([float(p["pnl_pct"]) for p in pts] + [float(trj.get("actual_pnl_pct") or 0.0)]) if pts else float(trj.get("actual_pnl_pct") or 0.0)
        trj["_max_mfe_pct"] = pk
        mfe_list.append(pk)

    pos_mfe_sum = sum(max(0.0, float(trj["cost_basis"]) * (max(0.0, trj["_max_mfe_pct"]) / 100.0)) for trj in trajectories)

    base_ms = max(2, int(baseline_cfg["min_samples"]))
    vol_keys = tuple(sorted({
        (bool(baseline_cfg["vol_adapt_enabled"]), base_ms),
        (True, 2),
        (True, 3),
        (True, 4),
        (False, base_ms),
    }))
    compiled_by_vk = _precompute_traj_grid_contexts(trajectories, static_params, vol_keys)
    static_ts_act = float(static_params.get("trailing_activation_pct") or 0.0)
    static_ts_dd = float(static_params.get("trailing_drawdown_pct") or 0.0)

    # Baseline replay
    base_vk = (bool(baseline_cfg["vol_adapt_enabled"]), base_ms)
    base_score, base_eval = _fast_score_compiled(
        compiled_by_vk[base_vk],
        baseline_cfg["tiers"],
        float(baseline_cfg["breakeven_activation_pct"]),
        bool(baseline_cfg["require_neg_vel"]),
        static_ts_act,
        static_ts_dd,
        pos_mfe_sum,
        baseline_cfg,
        bool(baseline_cfg["vol_adapt_enabled"]),
        base_ms,
    )

    # Stage 1 search: ladders x vol_adapt x neg_vel x key BE levels
    ladders = _build_candidate_tier_ladders(mfe_list, baseline_cfg["tiers"])
    stage1_be = sorted({0.0, 6.0, 8.0, 12.0, baseline_cfg["breakeven_activation_pct"]})
    stage1_results = []
    for lad in ladders:
        for be_v in stage1_be:
            for vol_v in (True, False):
                vk = (vol_v, base_ms)
                comp_list = compiled_by_vk[vk]
                for neg_v in (True, False):
                    skey, seval = _fast_score_compiled(
                        comp_list, lad, float(be_v), neg_v,
                        static_ts_act, static_ts_dd, pos_mfe_sum, baseline_cfg,
                        vol_v, base_ms,
                    )
                    cand = {
                        "mode": "view_and_act",
                        "tiers": lad,
                        "breakeven_activation_pct": float(be_v),
                        "vol_adapt_enabled": vol_v,
                        "min_samples": base_ms,
                        "require_neg_vel": neg_v,
                    }
                    stage1_results.append((skey, cand, seval))

    stage1_results.sort(key=lambda x: x[0], reverse=True)
    top_ladders = [baseline_cfg["tiers"]]
    for _, cand, _ in stage1_results:
        if cand["tiers"] not in top_ladders:
            top_ladders.append(cand["tiers"])
            if len(top_ladders) >= 12:
                break

    # Stage 2 fine refinement across full BE grid + min_samples
    full_be = sorted({0.0, 4.0, 5.0, 6.0, 8.0, 10.0, 12.0, 15.0, baseline_cfg["breakeven_activation_pct"]})
    all_evals = {}
    for lad in top_ladders:
        for be_v in full_be:
            for vol_v in (True, False):
                min_samp_choices = (2, 3, 4) if vol_v else (base_ms,)
                for ms_v in min_samp_choices:
                    comp_list = compiled_by_vk[(bool(vol_v), int(ms_v))]
                    for neg_v in (True, False):
                        key_sig = (lad, float(be_v), bool(vol_v), int(ms_v), bool(neg_v))
                        if key_sig in all_evals:
                            continue
                        skey, seval = _fast_score_compiled(
                            comp_list, lad, float(be_v), bool(neg_v),
                            static_ts_act, static_ts_dd, pos_mfe_sum, baseline_cfg,
                            bool(vol_v), int(ms_v),
                        )
                        cand = {
                            "mode": "view_and_act",
                            "tiers": lad,
                            "breakeven_activation_pct": float(be_v),
                            "vol_adapt_enabled": bool(vol_v),
                            "min_samples": int(ms_v),
                            "require_neg_vel": bool(neg_v),
                        }
                        all_evals[key_sig] = (skey, cand, seval)

    ranked = sorted(all_evals.values(), key=lambda x: x[0], reverse=True)
    best_score, best_cfg, _ = ranked[0] if ranked else (base_score, dict(baseline_cfg), base_eval)

    # Single final detailed simulation pass for baseline + optimal (both with sample_cloud)
    def _downsample_cloud(raw_list):
        triggered_c = [c for c in raw_list if c.get("triggered")]
        quiet_c = [c for c in raw_list if not c.get("triggered")]
        out = list(triggered_c[:220])
        remain = _MAX_CLOUD_POINTS - len(out)
        if remain > 0 and quiet_c:
            step = max(1, len(quiet_c) // remain)
            out.extend(quiet_c[::step][:remain])
        return out

    baseline_sims = []
    base_raw_cloud = []
    for trj in trajectories:
        bres = _simulate_ratchet_trajectory(trj, baseline_cfg, static_params, collect_cloud=True)
        base_raw_cloud.extend(bres.pop("cloud_samples", []))
        baseline_sims.append(bres)
    base_sample_cloud = _downsample_cloud(base_raw_cloud)

    detailed_sims = []
    raw_cloud = []
    for trj in trajectories:
        res = _simulate_ratchet_trajectory(trj, best_cfg, static_params, collect_cloud=True)
        raw_cloud.extend(res.pop("cloud_samples", []))
        detailed_sims.append(res)
    sample_cloud = _downsample_cloud(raw_cloud)

    top_candidates = []
    seen_tier_be = set()
    for skey, cand, seval in ranked:
        tb_key = (cand["tiers"], cand["breakeven_activation_pct"], cand["vol_adapt_enabled"], cand["require_neg_vel"])
        if tb_key in seen_tier_be:
            continue
        seen_tier_be.add(tb_key)
        top_candidates.append({
            "rank": len(top_candidates) + 1,
            "tiers_str": _format_tiers_str(cand["tiers"]),
            "breakeven_activation_pct": cand["breakeven_activation_pct"],
            "vol_adapt_enabled": cand["vol_adapt_enabled"],
            "min_samples": cand["min_samples"],
            "require_neg_vel": cand["require_neg_vel"],
            "total_pnl_dollars": seval["total_pnl_dollars"],
            "mean_pnl_pct": seval["mean_pnl_pct"],
            "win_rate_pct": seval["win_rate_pct"],
            "capture_efficiency_pct": seval["capture_efficiency_pct"],
            "delta_vs_baseline_dollars": round(seval["total_pnl_dollars"] - base_eval["total_pnl_dollars"], 2),
        })
        if len(top_candidates) >= 6:
            break

    changed_parms = []
    if str(baseline_cfg["mode"]).lower() != "view_and_act":
        changed_parms.append({
            "section": "option_seller",
            "key": "dynamic_rules_mode",
            "original": baseline_cfg["mode"],
            "recommended": "view_and_act",
            "reason": "Enable live execution of optimized Dynamic Ratchet tiers & breakeven lock",
        })
    if best_cfg["tiers"] != baseline_cfg["tiers"]:
        changed_parms.append({
            "section": "option_seller",
            "key": "dynamic_ratchet_tiers",
            "original": _format_tiers_str(baseline_cfg["tiers"]),
            "recommended": _format_tiers_str(best_cfg["tiers"]),
            "reason": "Peak P/L % : Drawdown % tightening ladder tailored to timeframe peaks",
        })
    if abs(best_cfg["breakeven_activation_pct"] - baseline_cfg["breakeven_activation_pct"]) > 1e-6:
        changed_parms.append({
            "section": "option_seller",
            "key": "dynamic_breakeven_activation_pct",
            "original": baseline_cfg["breakeven_activation_pct"],
            "recommended": best_cfg["breakeven_activation_pct"],
            "reason": "Peak P/L % threshold that arms the +0.5% dynamic breakeven lock",
        })
    if bool(best_cfg["vol_adapt_enabled"]) != bool(baseline_cfg["vol_adapt_enabled"]):
        changed_parms.append({
            "section": "option_seller",
            "key": "dynamic_vol_adapt_enabled",
            "original": baseline_cfg["vol_adapt_enabled"],
            "recommended": best_cfg["vol_adapt_enabled"],
            "reason": "Scale ratchet drawdown by 1m P/L volatility & bid/ask spread",
        })
    if int(best_cfg["min_samples"]) != int(baseline_cfg["min_samples"]) and best_cfg["vol_adapt_enabled"]:
        changed_parms.append({
            "section": "option_seller",
            "key": "dynamic_min_samples",
            "original": baseline_cfg["min_samples"],
            "recommended": best_cfg["min_samples"],
            "reason": "Minimum 1m P/L bars before volatility adaptation activates",
        })
    if bool(best_cfg["require_neg_vel"]) != bool(baseline_cfg["require_neg_vel"]):
        changed_parms.append({
            "section": "option_seller",
            "key": "trailing_require_negative_velocity",
            "original": baseline_cfg["require_neg_vel"],
            "recommended": best_cfg["require_neg_vel"],
            "reason": "Require negative underlying velocity (v < 0) before ratchet fires",
        })

    def _fmt_ini(v):
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, float):
            return f"{v:g}" if v.is_integer() else f"{v:.2f}".rstrip("0").rstrip(".")
        return str(v)

    ini_lines = []
    if changed_parms:
        ini_lines.append("[option_seller]")
        for cp in changed_parms:
            ini_lines.append(f"{cp['key']} = {_fmt_ini(cp['recommended'])}  ; was {_fmt_ini(cp['original'])}")
    changed_ini_snippet = "\n".join(ini_lines)

    scatter_points = []
    rows_out = []
    actual_total_d = round(sum(float(t["actual_pnl_dollars"]) for t in trajectories), 2)
    actual_wins = sum(1 for t in trajectories if float(t["actual_pnl_pct"]) > 0)
    total_cost = round(sum(float(t["cost_basis"]) for t in trajectories), 2)

    opt_total_d = round(sum(s["pnl_dollars"] for s in detailed_sims), 2)
    opt_wins = sum(1 for s in detailed_sims if s["pnl_pct"] > 0)
    base_wins = sum(1 for b in baseline_sims if b["pnl_pct"] > 0)
    opt_pos_cap_d = sum(max(0.0, s["pnl_dollars"]) for s in detailed_sims if s["pnl_pct"] > 0)
    capture_eff = round((opt_pos_cap_d / pos_mfe_sum) * 100.0, 1) if pos_mfe_sum > 0 else 0.0

    exec_pairs = [(t, s, b) for t, s, b in zip(trajectories, detailed_sims, baseline_sims) if t["source_kind"] == "executed_trade"]
    exec_actual_d = round(sum(t["actual_pnl_dollars"] for t, _, _ in exec_pairs), 2)
    exec_opt_d = round(sum(s["pnl_dollars"] for _, s, _ in exec_pairs), 2)
    exec_base_d = round(sum(b["pnl_dollars"] for _, _, b in exec_pairs), 2)

    max_peak_x = max(
        [t["_max_mfe_pct"] for t in trajectories]
        + [t[0] for t in best_cfg["tiers"]]
        + [t[0] for t in baseline_cfg["tiers"]]
        + [25.0]
    )
    max_dd_y = max(
        [s["dd_at_exit_pct"] for s in detailed_sims]
        + [b["dd_at_exit_pct"] for b in baseline_sims]
        + [c["dd_pct"] for c in sample_cloud]
        + [c["dd_pct"] for c in base_sample_cloud]
        + [t[1] for t in best_cfg["tiers"]]
        + [t[1] for t in baseline_cfg["tiers"]]
        + [8.0]
    )

    for idx, (trj, sim, bsim) in enumerate(zip(trajectories, detailed_sims, baseline_sims)):
        act_post_dd = _compound_drawdown_pct(trj["_max_mfe_pct"], trj["actual_pnl_pct"])
        peak_for_plot = float(sim["peak_at_exit_pct"] if sim["triggered"] else trj["_max_mfe_pct"])
        base_peak_for_plot = float(bsim["peak_at_exit_pct"] if bsim["triggered"] else trj["_max_mfe_pct"])
        scatter_points.append({
            "index": idx,
            "id": trj["id"],
            "trade_id": trj.get("trade_id"),
            "contract": trj["contract"],
            "underlying": trj["underlying"],
            "source_kind": trj["source_kind"],
            "source_label": trj["source_label"],
            "buy_utc": trj["buy_utc"],
            "sell_utc": sim["timestamp_utc"] or trj["sell_utc"],
            "base_sell_utc": bsim["timestamp_utc"] or trj["sell_utc"],
            "hold_minutes": trj["hold_minutes"],
            "peak_pnl_pct": round(peak_for_plot, 2),
            "base_peak_pnl_pct": round(base_peak_for_plot, 2),
            "max_mfe_pct": round(trj["_max_mfe_pct"], 2),
            "dd_at_exit_pct": round(sim["dd_at_exit_pct"], 2),
            "base_dd_at_exit_pct": round(bsim["dd_at_exit_pct"], 2),
            "actual_post_peak_dd_pct": round(act_post_dd, 2),
            "opt_pnl_pct": sim["pnl_pct"],
            "opt_pnl_dollars": sim["pnl_dollars"],
            "opt_trigger_kind": sim["trigger_kind"],
            "opt_triggered_tier_idx": sim.get("triggered_tier_idx"),
            "opt_triggered_tier_label": sim.get("triggered_tier_label"),
            "zone": sim["zone"],
            "base_pnl_pct": bsim["pnl_pct"],
            "base_pnl_dollars": bsim["pnl_dollars"],
            "base_trigger_kind": bsim["trigger_kind"],
            "base_triggered_tier_idx": bsim.get("triggered_tier_idx"),
            "base_triggered_tier_label": bsim.get("triggered_tier_label"),
            "base_zone": bsim["zone"],
            "actual_pnl_pct": trj["actual_pnl_pct"],
            "actual_pnl_dollars": trj["actual_pnl_dollars"],
            "delta_vs_actual_dollars": round(sim["pnl_dollars"] - trj["actual_pnl_dollars"], 2),
            "delta_vs_baseline_dollars": round(sim["pnl_dollars"] - bsim["pnl_dollars"], 2),
            "vol_sigma_pct": sim.get("vol_sigma_pct"),
            "spread_pct": sim.get("spread_pct"),
            "adapt_mult": sim.get("adapt_mult"),
            "underlying_v": sim.get("underlying_v"),
            "base_vol_sigma_pct": bsim.get("vol_sigma_pct"),
            "base_adapt_mult": bsim.get("adapt_mult"),
            "base_exit_price": bsim.get("exit_price"),
            "base_exit_minutes": bsim.get("minutes_after_buy"),
        })
        raw_pts = trj.get("points") or []
        hist_pts = []
        run_pk = None
        for pt in raw_pts:
            p_pnl = pt.get("pnl_pct")
            if p_pnl is None:
                continue
            p_pnl_f = float(p_pnl)
            run_pk = p_pnl_f if run_pk is None else max(run_pk, p_pnl_f)
            dd_f = _compound_drawdown_pct(run_pk, p_pnl_f)
            hist_pts.append({
                "timestamp": pt.get("timestamp_utc"),
                "pnl_pct": round(p_pnl_f, 2),
                "price": pt.get("price"),
                "peak_pnl_pct": round(run_pk, 2),
                "dd_pct": round(dd_f, 2),
            })
        if len(hist_pts) > 240:
            step_h = max(1, len(hist_pts) // 238)
            sampled_h = hist_pts[::step_h]
            if sampled_h[-1] is not hist_pts[-1]:
                sampled_h.append(hist_pts[-1])
            hist_pts = sampled_h

        rows_out.append({
            **scatter_points[-1],
            "cost_basis": trj["cost_basis"],
            "qty": trj["qty"],
            "entry_price": trj["entry_price"],
            "actual_exit_price": trj["actual_exit_price"],
            "opt_exit_price": sim.get("exit_price"),
            "opt_exit_minutes": sim.get("minutes_after_buy"),
            "bars_count": len(trj["points"]),
            "parms_snapshot_id": trj.get("parms_snapshot_id"),
            "history": hist_pts,
        })

    n_tot = len(trajectories)
    return {
        "date": scope_date_label,
        "from_date": from_iso,
        "to_date": to_iso,
        "is_range": is_range,
        "today_market_date": data_bundle["today_market_date"],
        "market_tz": "US/Eastern",
        "scope": eff_scope,
        "available_dates": data_bundle["available_dates"],
        "overall_date_bounds": data_bundle["overall_date_bounds"],
        "source_counts": data_bundle["source_counts"],
        "sample_count": n_tot,
        "summary": {
            "sample_count": n_tot,
            "executed_trades_count": len(exec_pairs),
            "total_cost_basis": total_cost,
            "actual_pnl_dollars": actual_total_d,
            "actual_pnl_pct": round((actual_total_d / total_cost) * 100.0, 2) if total_cost > 0 else 0.0,
            "actual_wins": actual_wins,
            "actual_losses": n_tot - actual_wins,
            "actual_win_rate_pct": round((actual_wins / n_tot) * 100.0, 1) if n_tot else 0.0,
            "baseline_pnl_dollars": base_eval["total_pnl_dollars"],
            "baseline_pnl_pct": round((base_eval["total_pnl_dollars"] / total_cost) * 100.0, 2) if total_cost > 0 else 0.0,
            "baseline_mean_pnl_pct": base_eval["mean_pnl_pct"],
            "baseline_wins": base_wins,
            "baseline_losses": n_tot - base_wins,
            "baseline_win_rate_pct": base_eval["win_rate_pct"],
            "baseline_capture_efficiency_pct": base_eval["capture_efficiency_pct"],
            "optimal_pnl_dollars": opt_total_d,
            "optimal_pnl_pct": round((opt_total_d / total_cost) * 100.0, 2) if total_cost > 0 else 0.0,
            "optimal_mean_pnl_pct": round(sum(s["pnl_pct"] for s in detailed_sims) / n_tot, 2) if n_tot else 0.0,
            "optimal_wins": opt_wins,
            "optimal_losses": n_tot - opt_wins,
            "optimal_win_rate_pct": round((opt_wins / n_tot) * 100.0, 1) if n_tot else 0.0,
            "capture_efficiency_pct": capture_eff,
            "delta_vs_actual_dollars": round(opt_total_d - actual_total_d, 2),
            "delta_vs_baseline_dollars": round(opt_total_d - base_eval["total_pnl_dollars"], 2),
            "theoretical_peak_pnl_dollars": round(pos_mfe_sum, 2),
            "executed_actual_pnl_dollars": exec_actual_d,
            "executed_optimal_pnl_dollars": exec_opt_d,
            "executed_baseline_pnl_dollars": exec_base_d,
            "candidates_evaluated": len(all_evals),
        },
        "baseline_config": {
            **baseline_cfg,
            "tiers_str": _format_tiers_str(baseline_cfg["tiers"]),
            "tiers_list": [list(t) for t in baseline_cfg["tiers"]],
            "breakeven_floor_pct": 0.5,
            "noise_floor_pct": _MIN_RATCHET_DD_FLOOR_PCT,
        },
        "optimal_config": {
            **best_cfg,
            "tiers_str": _format_tiers_str(best_cfg["tiers"]),
            "tiers_list": [list(t) for t in best_cfg["tiers"]],
            "breakeven_floor_pct": 0.5,
            "noise_floor_pct": _MIN_RATCHET_DD_FLOOR_PCT,
        },
        "changed_parms": changed_parms,
        "changed_ini_snippet": changed_ini_snippet,
        "top_candidates": top_candidates,
        "scatter": {
            "boundaries": {
                "optimal_steps": _build_boundary_steps(best_cfg["tiers"], max_peak_x),
                "baseline_steps": _build_boundary_steps(baseline_cfg["tiers"], max_peak_x),
                "breakeven_activation_pct": best_cfg["breakeven_activation_pct"],
                "baseline_breakeven_activation_pct": baseline_cfg["breakeven_activation_pct"],
                "breakeven_floor_pct": 0.5,
                "noise_floor_pct": _MIN_RATCHET_DD_FLOOR_PCT,
                "max_peak_x": round(max_peak_x, 2),
                "max_dd_y": round(max_dd_y, 2),
            },
            "points": scatter_points,
            "sample_cloud": sample_cloud,
            "base_sample_cloud": base_sample_cloud,
        },
        "rows": rows_out,
    }
