"""Whole-day trade diagnostics and optimal parameter synthesizer.

Extracted from multiStreamRSI.py (Step 9 — Analytics & Web Server) and expanded
with selectable parameter groups, min-kept-trade guardrails, objective modes,
Dynamic Ratchet/Breakeven/Stagnant/Time-Window simulation, and solo-group +
marginal parameter attribution feedback.
All mutable INI/env settings are read dynamically through ``lib.multistream.config``.
"""

from functools import lru_cache
import logging
import math
from datetime import datetime, timedelta
from typing import Optional

from lib.multistream import config as _cfg
from lib.multistream.analytics.ratchet_analysis import (
    _compound_drawdown_pct,
    _compute_vol_adapt_state_sequence,
    _format_tiers_str,
    _parse_tiers_any,
)
from lib.multistream.analytics.strike_analysis import (
    _load_minute_summary_kinematics_index,
    analyze_findbest_contract,
)
from lib.multistream.config import (
    _capture_active_trade_parms_snapshot,
    _normalize_dynamic_rules_mode,
)
from lib.multistream.indicators import compute_smoothed_series
from lib.multistream.occ_utils import _opt_safe_float, _parse_occ_contract
from lib.multistream.time_utils import (
    MARKET_TZ,
    _opt_parse_utc,
    as_utc,
    minute_utc,
)

__all__ = [
    "_ANALYZE_DAY_MAX_SPREAD_FLOOR_CAP_PCT",
    "_ANALYZE_DAY_MIN_TRAILING_DD_PCT",
    "_ANALYZE_DAY_PARAM_GROUPS",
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
    "build_day_analysis_param_catalog",
]


_ANALYZE_DAY_PARAM_GROUPS = (
    {
        "id": "exits_static",
        "label": "Static Profit & Trailing Exits",
        "short_label": "Static Exits",
        "sections": ["option_seller"],
        "accent": "amber",
        "can_skip_trades": False,
        "description": "Tiers 1–3 fixed profit target, overbought RSI take-profit, static trailing stop, and hold grace.",
    },
    {
        "id": "dynamic_ratchet",
        "label": "Dynamic Ratchet, Breakeven & Stagnant",
        "short_label": "Ratchet & BE",
        "sections": ["option_seller"],
        "accent": "emerald",
        "can_skip_trades": False,
        "description": "Peak-ratcheting drawdown ladder, dynamic +0.5% breakeven lock, volatility scaling, and Tier 5 stagnant exit.",
    },
    {
        "id": "stop_loss",
        "label": "Downside Stop-Loss Geometry",
        "short_label": "Stop-Loss",
        "sections": ["option_seller"],
        "accent": "rose",
        "can_skip_trades": False,
        "description": "Tier 4a hard emergency stop and Tier 4b soft stop-loss threshold, consecutive bars, and kinematics check.",
    },
    {
        "id": "entry_gates",
        "label": "Macro & Liquidity Entry Gates",
        "short_label": "Entry Gates",
        "sections": ["general", "option_buyer"],
        "accent": "violet",
        "can_skip_trades": True,
        "description": "NASDAQ (QQQ) direction gate, 30-day daily Wilder RSI minimum, and max entry bid-ask spread filter.",
    },
    {
        "id": "time_window",
        "label": "Trading Time Window & EOD Flatten",
        "short_label": "Time Window",
        "sections": ["option_buyer", "option_seller"],
        "accent": "sky",
        "can_skip_trades": True,
        "description": "US/Eastern entry start/end cutoffs (avoiding open chop or late decay) plus End-of-Day flatten rule.",
    },
    {
        "id": "kinematics",
        "label": "Kinematics Smoothing",
        "short_label": "Kinematics",
        "sections": ["kinematics"],
        "accent": "cyan",
        "can_skip_trades": False,
        "description": "Underlying price smoothing kernel (HMA/EMA/None) and lookback period driving exit velocity checks.",
    },
)


_ANALYZE_DAY_PARM_META = (
    # Entry Gates
    ("nasdaq_must_be_positive", "general", "nasdaq_must_be_positive", "Require NASDAQ change > 0 vs previous trading day's close before entry"),
    ("rsi_30d_enabled", "general", "rsi_30d_enabled", "Enable 30-day daily Wilder RSI minimum entry gate"),
    ("rsi_30d_min", "general", "rsi_30d_min", "Minimum 30-day daily RSI required strictly above threshold on entry"),
    ("buy_max_spread_pct", "option_buyer", "max_spread_pct", "Maximum option bid-ask spread % allowed on entry"),
    # Time Window & EOD Flatten
    ("entry_window_start_et", "option_buyer", "entry_window_start_et", "Earliest US/Eastern entry time (HH:MM) — blank allows 09:30 open"),
    ("entry_window_end_et", "option_buyer", "entry_window_end_et", "Latest US/Eastern entry time (HH:MM) — blank allows until close"),
    ("eod_flatten_enabled", "option_seller", "eod_flatten_enabled", "Flatten open contracts before the closing bell to avoid overnight risk"),
    ("eod_flatten_time_et", "option_seller", "eod_flatten_time_et", "US/Eastern cutoff time (HH:MM) to flatten open positions"),
    # Kinematics Smoothing
    ("smooth_method", "kinematics", "smooth_method", "Underlying price smoothing method for kinematics velocity (hma, ema, none)"),
    ("smooth_period", "kinematics", "smooth_period", "Underlying price smoothing lookback period (bars) for kinematics velocity"),
    # Static Exits (Tiers 1-3)
    ("profit_target_enabled", "option_seller", "profit_target_enabled", "Enable/disable Tier 1 fixed profit target"),
    ("profit_target_pct", "option_seller", "profit_target_pct", "Tier 1 fixed profit target %"),
    ("rsi_high", "option_seller", "rsi_high", "Tier 2 overbought RSI exit threshold"),
    ("take_profit_require_profit", "option_seller", "take_profit_require_profit", "Require positive P/L on Tier 2 RSI take-profit"),
    ("take_profit_min_pnl_pct", "option_seller", "take_profit_min_pnl_pct", "Minimum P/L % floor for Tier 2 RSI take-profit"),
    ("trailing_stop_enabled", "option_seller", "trailing_stop_enabled", "Enable/disable Tier 3 peak-profit trailing stop"),
    ("trailing_activation_pct", "option_seller", "trailing_activation_pct", "Peak P/L % required to arm Tier 3 trailing stop"),
    ("trailing_drawdown_pct", "option_seller", "trailing_drawdown_pct", "Compound drawdown % from peak to trigger Tier 3 trailing stop"),
    ("trailing_require_negative_velocity", "option_seller", "trailing_require_negative_velocity", "Require negative underlying velocity (v < 0) on Tier 3 trailing stop"),
    ("min_hold_minutes", "option_seller", "min_hold_minutes", "Minimum holding grace period (minutes) for Tiers 2 & 4"),
    # Dynamic Ratchet, Breakeven & Stagnant (Tier 5)
    ("dynamic_rules_mode", "option_seller", "dynamic_rules_mode", "Enable view_and_act peak-ratcheting trailing stops & breakeven lock"),
    ("dynamic_ratchet_tiers", "option_seller", "dynamic_ratchet_tiers", "Peak:drawdown ratchet ladder tightening drawdown as peak P/L climbs"),
    ("dynamic_breakeven_activation_pct", "option_seller", "dynamic_breakeven_activation_pct", "Arm +0.5% breakeven profit floor once peak P/L reaches threshold %"),
    ("dynamic_vol_adapt_enabled", "option_seller", "dynamic_vol_adapt_enabled", "Scale dynamic drawdown & soft stop-loss by realized 1m sigma & spread %"),
    ("stagnant_exit_enabled", "option_seller", "stagnant_exit_enabled", "Enable Tier 5 theta/dead-money time-stop for flat stalled contracts"),
    ("stagnant_exit_minutes", "option_seller", "stagnant_exit_minutes", "Minimum hold minutes before Tier 5 stagnant exit can fire"),
    ("stagnant_exit_min_pnl_pct", "option_seller", "stagnant_exit_min_pnl_pct", "Lower P/L % bound of the stagnant flat holding band"),
    ("stagnant_exit_max_pnl_pct", "option_seller", "stagnant_exit_max_pnl_pct", "Upper P/L % bound of the stagnant flat holding band"),
    ("stagnant_exit_require_nonpositive_velocity", "option_seller", "stagnant_exit_require_nonpositive_velocity", "Require velocity v <= 0 before Tier 5 stagnant exit triggers"),
    # Stop-Loss Geometry (Tier 4)
    ("stop_loss_enabled", "option_seller", "stop_loss_enabled", "Enable/disable Tier 4 stop-loss guard"),
    ("stop_loss_pct", "option_seller", "stop_loss_pct", "Tier 4b soft stop-loss breach threshold %"),
    ("stop_loss_consecutive_minutes", "option_seller", "stop_loss_consecutive_minutes", "Contiguous minutes below -stop_loss_pct before Tier 4b fires"),
    ("stop_loss_require_kinematics", "option_seller", "stop_loss_require_kinematics", "Require downward underlying kinematics on Tier 4b soft stop"),
    ("stop_loss_hard_pct", "option_seller", "stop_loss_hard_pct", "Tier 4a immediate hard stop-loss floor %"),
)

_ANALYZE_DAY_PARM_GROUP_BY_KEY = {
    "nasdaq_must_be_positive": "entry_gates",
    "rsi_30d_enabled": "entry_gates",
    "rsi_30d_min": "entry_gates",
    "buy_max_spread_pct": "entry_gates",
    "entry_window_start_et": "time_window",
    "entry_window_end_et": "time_window",
    "eod_flatten_enabled": "time_window",
    "eod_flatten_time_et": "time_window",
    "smooth_method": "kinematics",
    "smooth_period": "kinematics",
    "profit_target_enabled": "exits_static",
    "profit_target_pct": "exits_static",
    "rsi_high": "exits_static",
    "take_profit_require_profit": "exits_static",
    "take_profit_min_pnl_pct": "exits_static",
    "trailing_stop_enabled": "exits_static",
    "trailing_activation_pct": "exits_static",
    "trailing_drawdown_pct": "exits_static",
    "trailing_require_negative_velocity": "exits_static",
    "min_hold_minutes": "exits_static",
    "dynamic_rules_mode": "dynamic_ratchet",
    "dynamic_ratchet_tiers": "dynamic_ratchet",
    "dynamic_breakeven_activation_pct": "dynamic_ratchet",
    "dynamic_vol_adapt_enabled": "dynamic_ratchet",
    "stagnant_exit_enabled": "dynamic_ratchet",
    "stagnant_exit_minutes": "dynamic_ratchet",
    "stagnant_exit_min_pnl_pct": "dynamic_ratchet",
    "stagnant_exit_max_pnl_pct": "dynamic_ratchet",
    "stagnant_exit_require_nonpositive_velocity": "dynamic_ratchet",
    "stop_loss_enabled": "stop_loss",
    "stop_loss_pct": "stop_loss",
    "stop_loss_consecutive_minutes": "stop_loss",
    "stop_loss_require_kinematics": "stop_loss",
    "stop_loss_hard_pct": "stop_loss",
}

_ALL_PARAM_KEYS = tuple(pkey for pkey, _, _, _ in _ANALYZE_DAY_PARM_META)
_ALL_PARAM_KEY_SET = frozenset(_ALL_PARAM_KEYS)
_VALID_OBJECTIVES = ("total_pnl", "expectancy", "risk_adjusted", "profit_factor")

_ANALYZE_DAY_SMOOTH_METHODS = ("hma", "ema", "none")
_ANALYZE_DAY_SMOOTH_PERIODS = (5, 7, 9, 10, 12, 14, 18, 21)
_ANALYZE_DAY_MIN_TRAILING_DD_PCT = 2.5
_ANALYZE_DAY_MAX_SPREAD_FLOOR_CAP_PCT = 4.0

_RATCHET_CANDIDATE_TIERS = (
    "4:3.0,8:2.5,15:2.0",
    "5:4.0,10:3.0,20:2.0",
    "5:2.5,10:2.0,18:1.5",
    "6:3.5,12:2.5,20:1.8",
    "8:4.0,15:3.0,25:2.0",
    "10:5.0,20:3.0,30:2.0",
)


@lru_cache(maxsize=256)
def _parse_hhmm_cached(txt: str) -> Optional[int]:
    if not txt or ":" not in txt:
        return None
    parts = txt.split(":", 1)
    try:
        hh = int(parts[0])
        mm = int(parts[1])
    except ValueError:
        return None
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return None
    return hh * 60 + mm


def _hhmm_to_mod(raw_val) -> Optional[int]:
    if raw_val is None or raw_val == "":
        return None
    return _parse_hhmm_cached(str(raw_val).strip())


@lru_cache(maxsize=256)
def _parse_tiers_cached(txt: str) -> tuple:
    return tuple(_parse_tiers_any(txt))


def _mod_to_hhmm(mod_val: Optional[int]) -> str:
    if mod_val is None:
        return ""
    hh = max(0, min(23, int(mod_val) // 60))
    mm = max(0, min(59, int(mod_val) % 60))
    return f"{hh:02d}:{mm:02d}"


def _coerce_param_value(pkey: str, raw_val, fallback_val=None):
    if raw_val is None:
        return fallback_val
    if pkey in (
        "nasdaq_must_be_positive",
        "rsi_30d_enabled",
        "take_profit_require_profit",
        "trailing_stop_enabled",
        "trailing_require_negative_velocity",
        "profit_target_enabled",
        "stop_loss_enabled",
        "stop_loss_require_kinematics",
        "dynamic_vol_adapt_enabled",
        "stagnant_exit_enabled",
        "stagnant_exit_require_nonpositive_velocity",
        "eod_flatten_enabled",
    ):
        return bool(raw_val)
    if pkey in (
        "smooth_period",
        "min_hold_minutes",
        "stop_loss_consecutive_minutes",
        "stagnant_exit_minutes",
    ):
        try:
            return int(round(float(raw_val)))
        except (TypeError, ValueError):
            return fallback_val
    if pkey == "smooth_method":
        m = str(raw_val or "").strip().lower()
        return m if m in {"hma", "ema", "none"} else (fallback_val or "hma")
    if pkey == "dynamic_rules_mode":
        norm = _normalize_dynamic_rules_mode(raw_val)
        return norm or (fallback_val or "off")
    if pkey == "dynamic_ratchet_tiers":
        return _format_tiers_str(_parse_tiers_any(raw_val))
    if pkey in ("entry_window_start_et", "entry_window_end_et", "eod_flatten_time_et"):
        mod = _hhmm_to_mod(raw_val)
        if mod is not None:
            return _mod_to_hhmm(mod)
        return "" if pkey != "eod_flatten_time_et" else (fallback_val or "15:45")
    try:
        return round(float(raw_val), 2)
    except (TypeError, ValueError):
        return fallback_val


def build_day_analysis_param_catalog(baseline_params: Optional[dict] = None) -> dict:
    """Return structured parameter groups + live/baseline defaults for the UI popup & API."""
    if baseline_params is None:
        live_snap = _capture_active_trade_parms_snapshot()
        ref = {
            pkey: _coerce_param_value(pkey, live_snap.get(pkey), live_snap.get(pkey))
            for pkey, _, _, _ in _ANALYZE_DAY_PARM_META
        }
    else:
        ref = dict(baseline_params)

    params_by_group = {}
    for pkey, sec, ini_key, desc in _ANALYZE_DAY_PARM_META:
        gid = _ANALYZE_DAY_PARM_GROUP_BY_KEY.get(pkey, "exits_static")
        params_by_group.setdefault(gid, []).append({
            "key": pkey,
            "section": sec,
            "ini_key": ini_key,
            "group_id": gid,
            "description": desc,
            "current_value": ref.get(pkey),
        })

    groups_out = []
    for g in _ANALYZE_DAY_PARAM_GROUPS:
        gid = g["id"]
        groups_out.append({
            **g,
            "params": params_by_group.get(gid, []),
            "param_count": len(params_by_group.get(gid, [])),
        })

    return {
        "groups": groups_out,
        "all_keys": list(_ALL_PARAM_KEYS),
        "total_params": len(_ALL_PARAM_KEYS),
        "default_min_kept_pct": 40,
        "default_objective": "total_pnl",
    }


def _resolve_selected_param_keys(selected_parms_raw) -> set:
    """Parse requested parameter keys/groups; defaults to ALL parameter keys enabled."""
    if selected_parms_raw is None:
        return set(_ALL_PARAM_KEY_SET)
    if isinstance(selected_parms_raw, str):
        txt = selected_parms_raw.strip()
        if not txt or txt.lower() == "all":
            return set(_ALL_PARAM_KEY_SET)
        if txt.lower() == "none":
            return set()
        tokens = [t.strip() for t in txt.split(",") if t.strip()]
    elif isinstance(selected_parms_raw, (list, tuple, set)):
        tokens = [str(t).strip() for t in selected_parms_raw if str(t).strip()]
    else:
        return set(_ALL_PARAM_KEY_SET)

    out = set()
    group_map = {}
    for pkey, _, _, _ in _ANALYZE_DAY_PARM_META:
        group_map.setdefault(_ANALYZE_DAY_PARM_GROUP_BY_KEY[pkey], set()).add(pkey)
    for tok in tokens:
        if tok in _ALL_PARAM_KEY_SET:
            out.add(tok)
        elif tok in group_map:
            out.update(group_map[tok])
    return out


def _min_realistic_trailing_dd_pct(params: dict) -> float:
    """Return the minimum live-realistic trailing drawdown % for a candidate config."""
    try:
        spread = float(params.get("buy_max_spread_pct") or 0.0)
    except (TypeError, ValueError):
        spread = 0.0
    spread_floor = min(spread, _ANALYZE_DAY_MAX_SPREAD_FLOOR_CAP_PCT) if spread > 0.0 else 0.0
    return round(max(_ANALYZE_DAY_MIN_TRAILING_DD_PCT, spread_floor), 2)


def _is_safe_day_parms_candidate(cand: dict, original_params: dict) -> bool:
    """Enforce live-trading risk & execution-realism guardrails on Overall Analysis candidates."""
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

    if bool(cand.get("stagnant_exit_enabled", False)):
        try:
            st_min_m = int(cand.get("stagnant_exit_minutes") or 0)
            st_lo = float(cand.get("stagnant_exit_min_pnl_pct") or 0.0)
            st_hi = float(cand.get("stagnant_exit_max_pnl_pct") or 0.0)
        except (TypeError, ValueError):
            return False
        if st_min_m < 10 or st_lo >= st_hi or st_hi > 10.0 or st_lo < -15.0:
            return False

    s_mod = _hhmm_to_mod(cand.get("entry_window_start_et"))
    e_mod = _hhmm_to_mod(cand.get("entry_window_end_et"))
    if s_mod is not None and e_mod is not None:
        if (s_mod != _hhmm_to_mod(original_params.get("entry_window_start_et")) or e_mod != _hhmm_to_mod(original_params.get("entry_window_end_et"))):
            if (e_mod - s_mod) < 30:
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


def _precompute_trade_timeline_caches(trade_ctx: dict, dyn_min_samples: int = 3) -> None:
    """Precompute US/Eastern time-of-day minutes and O(B) causal vol/spread adaptation states."""
    pts = trade_ctx.get("points") or []
    b_dt = _opt_parse_utc(trade_ctx.get("buy_utc"))
    if b_dt is not None:
        b_et = b_dt.astimezone(MARKET_TZ)
        trade_ctx["buy_et_mod"] = b_et.hour * 60 + b_et.minute
        trade_ctx["buy_et_hhmm"] = f"{b_et.hour:02d}:{b_et.minute:02d}"
    else:
        trade_ctx["buy_et_mod"] = None
        trade_ctx["buy_et_hhmm"] = None

    valid_pts = []
    for p in pts:
        ts_dt = _opt_parse_utc(p.get("timestamp_utc"))
        if ts_dt is not None:
            p_et = ts_dt.astimezone(MARKET_TZ)
            p["_et_mod"] = p_et.hour * 60 + p_et.minute
            p["_min_bucket"] = int(ts_dt.timestamp() // 60)
        else:
            p["_et_mod"] = None
            p["_min_bucket"] = None
        if p.get("pnl_pct") is not None:
            valid_pts.append(p)

    # Precompute causal adapt_mult & spread_dd_floor sequences per point for vol_adapt=True/False
    min_s = max(2, int(dyn_min_samples or 3))
    dyn_map = {}
    for vol_on in (True, False):
        seq = _compute_vol_adapt_state_sequence(valid_pts, vol_on, min_s)
        by_idx = {}
        for pt_ref, _p_pnl, _pk, _dd, _sig, adapt_mult, spread_dd_floor, spr_val in seq:
            by_idx[id(pt_ref)] = (adapt_mult, spread_dd_floor, spr_val)
        dyn_map[vol_on] = by_idx
    trade_ctx["_dyn_adapt_by_vol"] = dyn_map

    # Flatten immutable per-bar tuples so tight simulation loops avoid dict.get() overhead
    base_sim_pts = []
    for p in pts:
        pnl_p = p.get("pnl_pct")
        if pnl_p is None:
            continue
        hold_m = p["minutes_after_buy"] if p.get("minutes_after_buy") is not None else 0.0
        v_val = p.get("v")
        rsi_val = p.get("rsi")
        et_mod = p.get("_et_mod")
        pnl_d = float(p["pnl_dollars"])
        px = float(p["price"])
        ts_utc = p.get("timestamp_utc")
        ad_t = dyn_map[True].get(id(p), (1.0, 0.0, None))
        ad_f = dyn_map[False].get(id(p), (1.0, 0.0, None))
        base_sim_pts.append((float(pnl_p), float(hold_m), v_val, rsi_val, et_mod, pnl_d, px, ts_utc, ad_t, ad_f))
    trade_ctx["_sim_pts_base"] = tuple(base_sim_pts)

    sm_sim_map = {}
    v_map = trade_ctx.get("smoothed_v_by_cfg") or {}
    base_sm_cfg = trade_ctx.get("baseline_smooth_cfg")
    if trade_ctx.get("has_smooth_series") and v_map:
        for sm_key, v_arr in v_map.items():
            if base_sm_cfg is not None and sm_key == base_sm_cfg:
                continue
            ov_list = []
            for idx_p, p in enumerate(pts):
                pnl_p = p.get("pnl_pct")
                if pnl_p is None:
                    continue
                hold_m = p["minutes_after_buy"] if p.get("minutes_after_buy") is not None else 0.0
                v_val = v_arr[idx_p] if idx_p < len(v_arr) else p.get("v")
                rsi_val = p.get("rsi")
                et_mod = p.get("_et_mod")
                pnl_d = float(p["pnl_dollars"])
                px = float(p["price"])
                ts_utc = p.get("timestamp_utc")
                ad_t = dyn_map[True].get(id(p), (1.0, 0.0, None))
                ad_f = dyn_map[False].get(id(p), (1.0, 0.0, None))
                ov_list.append((float(pnl_p), float(hold_m), v_val, rsi_val, et_mod, pnl_d, px, ts_utc, ad_t, ad_f))
            sm_sim_map[sm_key] = tuple(ov_list)
    trade_ctx["_sim_pts_by_sm"] = sm_sim_map


def _simulate_trade_with_parms(trade_ctx: dict, params: dict):
    """Simulate a single closed trade timeline through entry gates, time windows, kinematics
    smoothing velocity, static Tiers 1–4, dynamic ratchet/breakeven, stagnant exit, and EOD flatten."""
    actual_pnl_d = float(trade_ctx["actual_pnl_dollars"])
    actual_pnl_p = float(trade_ctx["actual_pnl_pct"])
    actual_exit_px = float(trade_ctx["actual_exit_price"])

    # Entry Gate 1: [general] nasdaq_must_be_positive
    if params.get("nasdaq_must_be_positive", False):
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

    # Entry Gate 2: [general] rsi_30d_enabled & rsi_30d_min
    if params.get("rsi_30d_enabled", False):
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

    # Entry Gate 4: [option_buyer] entry_window_start_et / entry_window_end_et
    buy_et_mod = trade_ctx.get("buy_et_mod")
    if buy_et_mod is not None:
        win_s = _hhmm_to_mod(params.get("entry_window_start_et"))
        win_e = _hhmm_to_mod(params.get("entry_window_end_et"))
        if (win_s is not None and buy_et_mod < win_s) or (win_e is not None and buy_et_mod > win_e):
            return {
                "pnl_dollars": 0.0,
                "pnl_pct": 0.0,
                "exit_price": None,
                "trigger": "filtered_window",
                "exit_utc": None,
                "exit_minutes": 0.0,
                "skipped": True,
            }

    # Precomputed flat point stream (with optional smoothing velocity override)
    sim_pts = trade_ctx.get("_sim_pts_base")
    if sim_pts is None:
        # Defensive fallback when unit tests call _simulate_trade_with_parms directly without precompute
        _precompute_trade_timeline_caches(trade_ctx)
        sim_pts = trade_ctx.get("_sim_pts_base") or ()

    if trade_ctx.get("has_smooth_series"):
        sm_method = str(params.get("smooth_method") or _cfg.KINEMATICS_SMOOTH_METHOD).strip().lower()
        if sm_method not in {"hma", "ema", "none"}:
            sm_method = "hma"
        sm_period = max(2, int(params.get("smooth_period") or _cfg.KINEMATICS_SMOOTH_PERIOD))
        sm_key = ("none", 0) if sm_method == "none" else (sm_method, sm_period)
        base_sm_cfg = trade_ctx.get("baseline_smooth_cfg")
        if base_sm_cfg is None or sm_key != base_sm_cfg:
            ov = (trade_ctx.get("_sim_pts_by_sm") or {}).get(sm_key)
            if ov is not None:
                sim_pts = ov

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

    dyn_mode = _normalize_dynamic_rules_mode(params.get("dynamic_rules_mode")) or "off"
    dyn_active = dyn_mode == "view_and_act"
    if dyn_active:
        raw_tiers = params.get("dynamic_ratchet_tiers")
        dyn_tiers = _parse_tiers_cached(str(raw_tiers)) if isinstance(raw_tiers, str) else tuple(_parse_tiers_any(raw_tiers))
        dyn_be_act = float(params.get("dynamic_breakeven_activation_pct") or 0.0)
        dyn_vol_on = bool(params.get("dynamic_vol_adapt_enabled", True))
        lowest_tier_act = dyn_tiers[0][0] if dyn_tiers else ts_act
        eff_ts_act = min(ts_act, lowest_tier_act) if ts_act > 0 else lowest_tier_act
    else:
        dyn_tiers = ()
        dyn_be_act = 0.0
        dyn_vol_on = False
        eff_ts_act = ts_act

    stag_on = bool(params.get("stagnant_exit_enabled", False))
    stag_mins = max(5, int(params.get("stagnant_exit_minutes") or 60)) if stag_on else 60
    stag_lo = float(params.get("stagnant_exit_min_pnl_pct") or -3.0) if stag_on else -3.0
    stag_hi = float(params.get("stagnant_exit_max_pnl_pct") or 3.0) if stag_on else 3.0
    stag_nonpos_v = bool(params.get("stagnant_exit_require_nonpositive_velocity", True)) if stag_on else True

    eod_on = bool(params.get("eod_flatten_enabled", False))
    eod_mod = _hhmm_to_mod(params.get("eod_flatten_time_et") or "15:45") if eod_on else None

    peak_pnl = None
    loss_streak = 0
    for pnl_p, hold_m, v_val, rsi_val, et_mod, pnl_d, px, ts_utc, ad_t, ad_f in sim_pts:
        if peak_pnl is None or pnl_p > peak_pnl:
            peak_pnl = pnl_p

        eff_sl_pct = sl_pct
        eff_dyn_dd = ts_dd
        if dyn_active:
            adapt_mult, spread_dd_floor, spr_val = ad_t if dyn_vol_on else ad_f
            base_ts_dd = ts_dd
            for t_pk, t_dd in dyn_tiers:
                if peak_pnl >= t_pk:
                    base_ts_dd = t_dd
            if base_ts_dd > 0:
                raw_dyn_dd = base_ts_dd * adapt_mult
                clamped_dd = 1.5 if raw_dyn_dd < 1.5 else (15.0 if raw_dyn_dd > 15.0 else raw_dyn_dd)
                if spread_dd_floor > clamped_dd:
                    clamped_dd = spread_dd_floor
                eff_dyn_dd = round(clamped_dd, 2)
            if sl_on and sl_pct > 0:
                raw_dyn_sl = sl_pct * adapt_mult
                if dyn_vol_on and spr_val is not None:
                    sp_floor = spr_val * 1.25
                    if sp_floor > raw_dyn_sl:
                        raw_dyn_sl = sp_floor
                if sl_hard > 0:
                    cap_sl = sl_hard - 1.0
                    if cap_sl < 1.0:
                        cap_sl = 1.0
                    if raw_dyn_sl > cap_sl:
                        raw_dyn_sl = cap_sl
                eff_sl_pct = round(raw_dyn_sl if raw_dyn_sl > 2.0 else 2.0, 2)

        if sl_on and eff_sl_pct > 0 and pnl_p < -eff_sl_pct:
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
        # Tier 3: Trailing Stop (Dynamic Ratchet/Breakeven when active, else Static)
        elif dyn_active:
            dd = _compound_drawdown_pct(peak_pnl, pnl_p)
            vel_ok = (not ts_vel) or (v_val is not None and v_val < 0)
            if peak_pnl >= eff_ts_act and eff_dyn_dd > 0 and dd > eff_dyn_dd and vel_ok:
                trig = "dynamic_ratchet"
            elif dyn_be_act > 0 and peak_pnl >= dyn_be_act and pnl_p <= 0.5 and vel_ok:
                trig = "dynamic_breakeven"
        elif ts_on and peak_pnl >= ts_act:
            dd = _compound_drawdown_pct(peak_pnl, pnl_p)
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
        # Tier 4b: Soft Consecutive Stop-Loss (static or vol-adaptive)
        elif (
            trig is None
            and sl_on
            and eff_sl_pct > 0
            and loss_streak >= sl_mins
            and hold_m >= min_hold
            and (not sl_kin or v_val is None or v_val < 0)
        ):
            trig = "stop_loss"
        # Tier 5: Stagnant / Theta Time-Stop
        elif (
            trig is None
            and stag_on
            and hold_m >= stag_mins
            and stag_lo <= pnl_p <= stag_hi
            and (not stag_nonpos_v or v_val is None or v_val <= 0)
        ):
            trig = "stagnant_exit"
        # Tier 6: End-of-Day Flatten
        elif (
            trig is None
            and eod_on
            and eod_mod is not None
            and et_mod is not None
            and et_mod >= eod_mod
        ):
            trig = "eod_flatten"

        if trig is not None:
            return {
                "pnl_dollars": pnl_d,
                "pnl_pct": pnl_p,
                "exit_price": px,
                "trigger": trig,
                "exit_utc": ts_utc,
                "exit_minutes": hold_m,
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


def _score_portfolio_metrics(
    tot_r: float,
    kept_cnt: int,
    wins: int,
    gross_win: float,
    gross_loss: float,
    max_dd_d: float,
    changed_cnt: int,
    min_kept_count: int = 0,
    objective: str = "total_pnl",
) -> tuple:
    valid = kept_cnt >= int(min_kept_count or 0)
    obj = objective if objective in _VALID_OBJECTIVES else "total_pnl"
    if not valid:
        primary = -1e9 + (kept_cnt * 1000.0) + tot_r
        return (0, round(primary, 2), wins, -changed_cnt)
    if obj == "expectancy":
        exp_d = (tot_r / kept_cnt) if kept_cnt > 0 else -1e9
        return (1, round(exp_d, 2), tot_r, kept_cnt, wins, -changed_cnt)
    if obj == "risk_adjusted":
        ra = tot_r - (0.5 * max_dd_d)
        return (1, round(ra, 2), tot_r, kept_cnt, wins, -changed_cnt)
    if obj == "profit_factor":
        pf = (gross_win / gross_loss) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)
        return (1, round(pf, 3), tot_r, kept_cnt, wins, -changed_cnt)
    return (1, tot_r, kept_cnt, wins, -changed_cnt)


def _eval_day_parms_portfolio(
    trade_contexts: list,
    params: dict,
    original_params: dict,
    min_kept_count: int = 0,
    objective: str = "total_pnl",
    sim_cache: Optional[dict] = None,
):
    """Evaluate portfolio performance under ``params``, respecting ``min_kept_count`` and ``objective``."""
    cache_key = None
    if sim_cache is not None:
        cache_key = tuple(params.get(k) for k in _ALL_PARAM_KEYS)
        cached = sim_cache.get(cache_key)
        if cached is not None:
            tot_r, kept_cnt, wins, gross_win, gross_loss, max_dd_d, changed_cnt, results = cached
            sc = _score_portfolio_metrics(
                tot_r, kept_cnt, wins, gross_win, gross_loss, max_dd_d, changed_cnt,
                min_kept_count=min_kept_count, objective=objective,
            )
            return sc, results

    total_d = 0.0
    wins = 0
    kept_cnt = 0
    gross_win = 0.0
    gross_loss = 0.0
    cum_d = 0.0
    peak_cum_d = 0.0
    max_dd_d = 0.0
    results = []
    for ctx in trade_contexts:
        sim = _simulate_trade_with_parms(ctx, params)
        d_val = float(sim["pnl_dollars"] or 0.0)
        total_d += d_val
        if not sim["skipped"]:
            kept_cnt += 1
            if d_val > 0:
                wins += 1
                gross_win += d_val
            elif d_val < 0:
                gross_loss += abs(d_val)
            cum_d += d_val
            if cum_d > peak_cum_d:
                peak_cum_d = cum_d
            dd_here = peak_cum_d - cum_d
            if dd_here > max_dd_d:
                max_dd_d = dd_here
        results.append(sim)

    changed_cnt = sum(1 for k, v in original_params.items() if params.get(k) != v)
    tot_r = round(total_d, 2)
    if sim_cache is not None and cache_key is not None:
        sim_cache[cache_key] = (tot_r, kept_cnt, wins, gross_win, gross_loss, max_dd_d, changed_cnt, results)

    score = _score_portfolio_metrics(
        tot_r, kept_cnt, wins, gross_win, gross_loss, max_dd_d, changed_cnt,
        min_kept_count=min_kept_count, objective=objective,
    )
    return score, results


def _normalize_dead_subparms(params: dict, original_params: dict) -> dict:
    """Revert inactive child settings back to baseline so dead knobs never appear as recommendations."""
    out = dict(params)
    if not out.get("rsi_30d_enabled"):
        out["rsi_30d_min"] = original_params["rsi_30d_min"]
    if out.get("smooth_method") == "none":
        out["smooth_period"] = original_params["smooth_period"]
    if not out.get("profit_target_enabled"):
        out["profit_target_pct"] = original_params["profit_target_pct"]
    if not out.get("trailing_stop_enabled") and _normalize_dynamic_rules_mode(out.get("dynamic_rules_mode")) != "view_and_act":
        out["trailing_activation_pct"] = original_params["trailing_activation_pct"]
        out["trailing_drawdown_pct"] = original_params["trailing_drawdown_pct"]
        out["trailing_require_negative_velocity"] = original_params["trailing_require_negative_velocity"]
    if not out.get("stop_loss_enabled"):
        out["stop_loss_pct"] = original_params["stop_loss_pct"]
        out["stop_loss_consecutive_minutes"] = original_params["stop_loss_consecutive_minutes"]
        out["stop_loss_require_kinematics"] = original_params["stop_loss_require_kinematics"]
        out["stop_loss_hard_pct"] = original_params["stop_loss_hard_pct"]
    if _normalize_dynamic_rules_mode(out.get("dynamic_rules_mode")) != "view_and_act":
        out["dynamic_rules_mode"] = original_params["dynamic_rules_mode"]
        out["dynamic_ratchet_tiers"] = original_params["dynamic_ratchet_tiers"]
        out["dynamic_breakeven_activation_pct"] = original_params["dynamic_breakeven_activation_pct"]
        out["dynamic_vol_adapt_enabled"] = original_params["dynamic_vol_adapt_enabled"]
    if not out.get("stagnant_exit_enabled"):
        out["stagnant_exit_minutes"] = original_params["stagnant_exit_minutes"]
        out["stagnant_exit_min_pnl_pct"] = original_params["stagnant_exit_min_pnl_pct"]
        out["stagnant_exit_max_pnl_pct"] = original_params["stagnant_exit_max_pnl_pct"]
        out["stagnant_exit_require_nonpositive_velocity"] = original_params["stagnant_exit_require_nonpositive_velocity"]
    if not out.get("eod_flatten_enabled"):
        out["eod_flatten_time_et"] = original_params["eod_flatten_time_et"]
    return out


def _synthesize_optimal_day_parms(
    trade_contexts: list,
    original_params: dict,
    actual_total_pnl: Optional[float] = None,
    selected_keys: Optional[set] = None,
    min_kept_count: int = 0,
    objective: str = "total_pnl",
    sim_cache: Optional[dict] = None,
):
    """Synthesize a minimal-diff parameter set within ``selected_keys`` that strictly beats
    Actual Combined P/L while keeping at least ``min_kept_count`` trades active."""
    if not trade_contexts:
        return dict(original_params), [], False

    allowed = set(_ALL_PARAM_KEY_SET) if selected_keys is None else (set(selected_keys) & _ALL_PARAM_KEY_SET)
    if sim_cache is None:
        sim_cache = {}

    if actual_total_pnl is None:
        actual_total_pnl = round(sum(float(c.get("actual_pnl_dollars") or 0.0) for c in trade_contexts), 2)
    else:
        actual_total_pnl = round(float(actual_total_pnl), 2)

    if not allowed:
        base_sc, base_res = _eval_day_parms_portfolio(
            trade_contexts, original_params, original_params, min_kept_count=min_kept_count, objective=objective, sim_cache=sim_cache
        )
        return dict(original_params), base_res, False

    has_any_spread = any(ctx.get("entry_spread_pct") is not None for ctx in trade_contexts)
    has_any_nasdaq = any(ctx.get("entry_nasdaq_is_positive") is not None for ctx in trade_contexts)
    has_any_rsi30d = any(ctx.get("entry_rsi_30d") is not None for ctx in trade_contexts)
    has_any_smooth = any(ctx.get("has_smooth_series") for ctx in trade_contexts)
    has_any_buy_et = any(ctx.get("buy_et_mod") is not None for ctx in trade_contexts)

    observed_peaks = sorted(
        {
            round(float(ctx["best_peak_pnl_pct"]), 1)
            for ctx in trade_contexts
            if ctx.get("best_peak_pnl_pct") is not None and float(ctx["best_peak_pnl_pct"]) >= 3.0
        }
    )
    if len(observed_peaks) > 6:
        step_p = (len(observed_peaks) - 1) / 5.0
        observed_peaks = [observed_peaks[int(round(i * step_p))] for i in range(6)]

    observed_loser_r30 = sorted(
        {
            float(math.floor(float(ctx["entry_rsi_30d"])))
            for ctx in trade_contexts
            if ctx.get("entry_rsi_30d") is not None
            and float(ctx.get("actual_pnl_dollars") or 0.0) < 0
            and 15.0 <= float(ctx["entry_rsi_30d"]) <= 75.0
        }
    )
    if len(observed_loser_r30) > 6:
        step_r = (len(observed_loser_r30) - 1) / 5.0
        observed_loser_r30 = [observed_loser_r30[int(round(i * step_r))] for i in range(6)]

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

    def _grid_for(key, grid):
        return grid if key in allowed else [original_params[key]]

    peak_floors = [float(math.floor(p)) for p in observed_peaks if 3.0 <= p <= 80.0]
    peak_minus_one = [float(max(1, math.floor(p) - 1)) for p in observed_peaks if 3.0 <= p <= 80.0]

    pt_grid = _grid_for("profit_target_pct", _uniq_nums(
        [5.0, 8.0, 10.0, 12.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0],
        original_params["profit_target_pct"],
        extra=peak_floors,
    ))
    ts_act_grid = _grid_for("trailing_activation_pct", _uniq_nums(
        [2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 12.0, 15.0, 20.0, 25.0],
        original_params["trailing_activation_pct"],
        extra=peak_minus_one,
    ))
    ts_dd_grid = _grid_for("trailing_drawdown_pct", _uniq_nums(
        [2.5, 3.0, 3.5, 4.0, 5.0, 6.0, 8.0, 10.0],
        original_params["trailing_drawdown_pct"],
    ))
    sl_pct_grid = _grid_for("stop_loss_pct", _uniq_nums(
        [4.0, 5.0, 7.0, 8.0, 10.0, 12.0, 15.0, 20.0, 25.0],
        original_params["stop_loss_pct"],
    ))
    sl_mins_grid = _grid_for("stop_loss_consecutive_minutes", _uniq_nums(
        [1, 2, 3, 5, 8],
        original_params["stop_loss_consecutive_minutes"],
        is_int=True,
    ))
    sl_hard_grid = _grid_for("stop_loss_hard_pct", _uniq_nums(
        [8.0, 10.0, 12.0, 15.0, 20.0, 25.0, 35.0],
        original_params["stop_loss_hard_pct"],
    ))
    min_hold_grid = _grid_for("min_hold_minutes", _uniq_nums(
        [0, 1, 2, 3, 5, 10],
        original_params["min_hold_minutes"],
        is_int=True,
    ))
    rsi_high_grid = _grid_for("rsi_high", _uniq_nums(
        [55.0, 60.0, 65.0, 70.0, 75.0, 80.0, 85.0, 90.0],
        original_params["rsi_high"],
    ))
    tp_min_grid = _grid_for("take_profit_min_pnl_pct", _uniq_nums(
        [0.0, 2.0, 5.0, 8.0, 10.0, 15.0, 20.0],
        original_params["take_profit_min_pnl_pct"],
    ))
    spread_grid = _grid_for("buy_max_spread_pct", (
        _uniq_nums([2.0, 3.0, 4.0, 5.0, 8.0, 10.0, 15.0], original_params["buy_max_spread_pct"])
        if has_any_spread
        else [original_params["buy_max_spread_pct"]]
    ))
    rsi_30d_min_grid = _grid_for("rsi_30d_min", (
        _uniq_nums([25.0, 30.0, 35.0, 40.0, 45.0, 50.0, 55.0, 60.0], original_params["rsi_30d_min"], extra=observed_loser_r30)
        if has_any_rsi30d
        else [original_params["rsi_30d_min"]]
    ))
    smooth_period_grid = _grid_for("smooth_period", _uniq_nums(
        list(_ANALYZE_DAY_SMOOTH_PERIODS),
        original_params["smooth_period"],
        is_int=True,
    ))

    # Dynamic Ratchet / Breakeven / Stagnant grids
    dyn_tiers_grid = _grid_for("dynamic_ratchet_tiers", list(dict.fromkeys([original_params["dynamic_ratchet_tiers"], *_RATCHET_CANDIDATE_TIERS])))
    dyn_be_grid = _grid_for("dynamic_breakeven_activation_pct", _uniq_nums(
        [0.0, 3.0, 5.0, 8.0, 10.0, 12.0],
        original_params["dynamic_breakeven_activation_pct"],
    ))
    stag_mins_grid = _grid_for("stagnant_exit_minutes", _uniq_nums([20, 30, 45, 60, 90], original_params["stagnant_exit_minutes"], is_int=True))
    stag_lo_grid = _grid_for("stagnant_exit_min_pnl_pct", _uniq_nums([-5.0, -3.0, -2.0], original_params["stagnant_exit_min_pnl_pct"]))
    stag_hi_grid = _grid_for("stagnant_exit_max_pnl_pct", _uniq_nums([2.0, 3.0, 5.0], original_params["stagnant_exit_max_pnl_pct"]))

    win_start_grid = _grid_for("entry_window_start_et", list(dict.fromkeys([original_params["entry_window_start_et"], "", "09:40", "09:45", "10:00", "10:30"])))
    win_end_grid = _grid_for("entry_window_end_et", list(dict.fromkeys([original_params["entry_window_end_et"], "", "15:30", "15:00", "14:30", "14:00"])))
    eod_time_grid = _grid_for("eod_flatten_time_et", list(dict.fromkeys([original_params["eod_flatten_time_et"], "15:45", "15:30", "15:50"])))

    base_score, base_res = _eval_day_parms_portfolio(
        trade_contexts, original_params, original_params, min_kept_count=min_kept_count, objective=objective, sim_cache=sim_cache
    )
    seed_pool = [(base_score, dict(original_params))]

    def _push_seed(sc_val, cand_dict):
        seed_pool.append((sc_val, cand_dict))

    def _eval(cand_dict):
        return _eval_day_parms_portfolio(
            trade_contexts, cand_dict, original_params, min_kept_count=min_kept_count, objective=objective, sim_cache=sim_cache
        )

    # Stage 1a: Decoupled Profit Target & Trailing Stop seeds + compact joint seeds
    if any(k in allowed for k in ("profit_target_enabled", "profit_target_pct", "trailing_stop_enabled", "trailing_activation_pct", "trailing_drawdown_pct", "trailing_require_negative_velocity")):
        coarse_pt = _uniq_nums([8.0, 12.0, 15.0, 20.0, 25.0, 35.0, 50.0], original_params["profit_target_pct"], extra=peak_floors[:3]) if "profit_target_pct" in allowed else [original_params["profit_target_pct"]]
        coarse_act = _uniq_nums([3.0, 5.0, 8.0, 10.0, 15.0, 20.0], original_params["trailing_activation_pct"], extra=peak_minus_one[:2]) if "trailing_activation_pct" in allowed else [original_params["trailing_activation_pct"]]
        coarse_dd = _uniq_nums([2.5, 3.0, 4.0, 5.0, 8.0], original_params["trailing_drawdown_pct"]) if "trailing_drawdown_pct" in allowed else [original_params["trailing_drawdown_pct"]]
        req_v_opts = [False, True] if "trailing_require_negative_velocity" in allowed else [original_params["trailing_require_negative_velocity"]]

        if "profit_target_enabled" in allowed or "profit_target_pct" in allowed:
            for pt_v in coarse_pt:
                cand = dict(original_params)
                if "profit_target_enabled" in allowed:
                    cand["profit_target_enabled"] = True
                cand["profit_target_pct"] = pt_v
                if _is_safe_day_parms_candidate(cand, original_params):
                    _push_seed(_eval(cand)[0], cand)

        ts_toggle_opts = [True] if "trailing_stop_enabled" in allowed else [original_params["trailing_stop_enabled"]]
        pt_off_opts = [False, original_params["profit_target_enabled"]] if "profit_target_enabled" in allowed else [original_params["profit_target_enabled"]]
        for pt_on_v in dict.fromkeys(pt_off_opts):
            for ts_on_v in ts_toggle_opts:
                for act_v in (coarse_act if ts_on_v else [original_params["trailing_activation_pct"]]):
                    for dd_v in (coarse_dd if ts_on_v else [original_params["trailing_drawdown_pct"]]):
                        for req_v in (req_v_opts if ts_on_v else [original_params["trailing_require_negative_velocity"]]):
                            cand = dict(original_params)
                            cand["profit_target_enabled"] = pt_on_v
                            cand["trailing_stop_enabled"] = ts_on_v
                            cand["trailing_activation_pct"] = act_v
                            cand["trailing_drawdown_pct"] = dd_v
                            cand["trailing_require_negative_velocity"] = req_v
                            if _is_safe_day_parms_candidate(cand, original_params):
                                _push_seed(_eval(cand)[0], cand)

    # Stage 1b: Dynamic Ratchet + Breakeven + Stagnant Exit seeds
    if any(k in allowed for k in ("dynamic_rules_mode", "dynamic_ratchet_tiers", "dynamic_breakeven_activation_pct", "dynamic_vol_adapt_enabled")):
        mode_opts = ["view_and_act", original_params["dynamic_rules_mode"]] if "dynamic_rules_mode" in allowed else [original_params["dynamic_rules_mode"]]
        vol_opts = [True, False] if "dynamic_vol_adapt_enabled" in allowed else [original_params["dynamic_vol_adapt_enabled"]]
        for dm in dict.fromkeys(mode_opts):
            if _normalize_dynamic_rules_mode(dm) != "view_and_act":
                continue
            for t_str in dyn_tiers_grid:
                for be_v in dyn_be_grid[:4]:
                    for vol_v in vol_opts:
                        cand = dict(original_params)
                        cand["dynamic_rules_mode"] = dm
                        cand["dynamic_ratchet_tiers"] = t_str
                        cand["dynamic_breakeven_activation_pct"] = be_v
                        cand["dynamic_vol_adapt_enabled"] = vol_v
                        if _is_safe_day_parms_candidate(cand, original_params):
                            _push_seed(_eval(cand)[0], cand)

    if any(k in allowed for k in ("stagnant_exit_enabled", "stagnant_exit_minutes", "stagnant_exit_min_pnl_pct", "stagnant_exit_max_pnl_pct")):
        stag_opts = [True] if "stagnant_exit_enabled" in allowed else [original_params["stagnant_exit_enabled"]]
        for st_en in stag_opts:
            if not st_en:
                continue
            for sm_v in stag_mins_grid[:4]:
                for lo_v in stag_lo_grid:
                    for hi_v in stag_hi_grid:
                        cand = dict(original_params)
                        cand["stagnant_exit_enabled"] = True
                        cand["stagnant_exit_minutes"] = sm_v
                        cand["stagnant_exit_min_pnl_pct"] = lo_v
                        cand["stagnant_exit_max_pnl_pct"] = hi_v
                        if _is_safe_day_parms_candidate(cand, original_params):
                            _push_seed(_eval(cand)[0], cand)

    # Stage 1c: Entry gates, Time window, Smoothing & Stop-Loss seeds
    if has_any_nasdaq and "nasdaq_must_be_positive" in allowed:
        for nq_v in (True, False):
            cand = dict(original_params)
            cand["nasdaq_must_be_positive"] = nq_v
            if _is_safe_day_parms_candidate(cand, original_params):
                _push_seed(_eval(cand)[0], cand)
    if has_any_rsi30d and ("rsi_30d_enabled" in allowed or "rsi_30d_min" in allowed):
        en_opts = [True, False] if "rsi_30d_enabled" in allowed else [original_params["rsi_30d_enabled"]]
        for r_en in en_opts:
            for r30_v in (rsi_30d_min_grid if r_en else [original_params["rsi_30d_min"]]):
                cand = dict(original_params)
                cand["rsi_30d_enabled"] = r_en
                cand["rsi_30d_min"] = r30_v
                if _is_safe_day_parms_candidate(cand, original_params):
                    _push_seed(_eval(cand)[0], cand)
    if has_any_buy_et and ("entry_window_start_et" in allowed or "entry_window_end_et" in allowed):
        for ws in win_start_grid:
            for we in win_end_grid:
                cand = dict(original_params)
                cand["entry_window_start_et"] = ws
                cand["entry_window_end_et"] = we
                if _is_safe_day_parms_candidate(cand, original_params):
                    _push_seed(_eval(cand)[0], cand)
    if has_any_smooth and ("smooth_method" in allowed or "smooth_period" in allowed):
        m_opts = _ANALYZE_DAY_SMOOTH_METHODS if "smooth_method" in allowed else [original_params["smooth_method"]]
        for m_name in m_opts:
            periods_to_try = [original_params["smooth_period"]] if m_name == "none" else smooth_period_grid
            for p_len in periods_to_try:
                cand = dict(original_params)
                cand["smooth_method"] = m_name
                cand["smooth_period"] = p_len
                if _is_safe_day_parms_candidate(cand, original_params):
                    _push_seed(_eval(cand)[0], cand)
    if original_params.get("stop_loss_enabled", True) and ("stop_loss_pct" in allowed or "stop_loss_hard_pct" in allowed):
        for sl_soft_v in sl_pct_grid:
            for sl_hard_v in sl_hard_grid:
                cand = dict(original_params)
                cand["stop_loss_enabled"] = True
                cand["stop_loss_pct"] = sl_soft_v
                cand["stop_loss_hard_pct"] = sl_hard_v
                if _is_safe_day_parms_candidate(cand, original_params):
                    _push_seed(_eval(cand)[0], cand)

    # Select up to 5 top diverse seeds (by objective score + rule signature) for Stage 2 refinement
    seed_pool.sort(key=lambda x: x[0], reverse=True)
    top_seeds = [(base_score, dict(original_params))]
    seen_sigs = {
        (
            base_score[0],
            round(float(base_score[1]), 2),
            bool(original_params.get("profit_target_enabled")),
            bool(original_params.get("trailing_stop_enabled")),
            _normalize_dynamic_rules_mode(original_params.get("dynamic_rules_mode")),
            bool(original_params.get("rsi_30d_enabled")),
            bool(original_params.get("stagnant_exit_enabled")),
            str(original_params.get("entry_window_start_et") or ""),
            str(original_params.get("entry_window_end_et") or ""),
        )
    }
    for sc_val, s_cand in seed_pool:
        sig = (
            sc_val[0],
            round(float(sc_val[1]), 2),
            bool(s_cand.get("profit_target_enabled")),
            bool(s_cand.get("trailing_stop_enabled")),
            _normalize_dynamic_rules_mode(s_cand.get("dynamic_rules_mode")),
            bool(s_cand.get("rsi_30d_enabled")),
            bool(s_cand.get("stagnant_exit_enabled")),
            str(s_cand.get("entry_window_start_et") or ""),
            str(s_cand.get("entry_window_end_et") or ""),
        )
        if sig in seen_sigs:
            continue
        seen_sigs.add(sig)
        top_seeds.append((sc_val, s_cand))
        if len(top_seeds) >= 5:
            break

    # Stage 2: Multi-start coordinate ascent strictly over `allowed` parameters
    single_grids = []
    def _add_single(key, grid):
        if key in allowed:
            single_grids.append((key, grid))

    _add_single("profit_target_pct", pt_grid)
    _add_single("profit_target_enabled", [True, False])
    _add_single("trailing_stop_enabled", [True, False])
    _add_single("trailing_require_negative_velocity", [True, False])
    _add_single("dynamic_rules_mode", ["view_and_act", original_params["dynamic_rules_mode"]] if _normalize_dynamic_rules_mode(original_params["dynamic_rules_mode"]) != "view_and_act" else ["view_and_act", "off"])
    _add_single("dynamic_ratchet_tiers", dyn_tiers_grid)
    _add_single("dynamic_breakeven_activation_pct", dyn_be_grid)
    _add_single("dynamic_vol_adapt_enabled", [True, False])
    _add_single("stagnant_exit_enabled", [True, False])
    _add_single("stagnant_exit_minutes", stag_mins_grid)
    _add_single("stagnant_exit_require_nonpositive_velocity", [True, False])
    if not original_params.get("stop_loss_enabled", True):
        _add_single("stop_loss_enabled", [True, False])
    _add_single("stop_loss_hard_pct", sl_hard_grid)
    _add_single("stop_loss_require_kinematics", [True, False])
    _add_single("min_hold_minutes", min_hold_grid)
    _add_single("rsi_high", rsi_high_grid)
    _add_single("take_profit_require_profit", [True, False])
    _add_single("take_profit_min_pnl_pct", tp_min_grid)
    if has_any_spread:
        _add_single("buy_max_spread_pct", spread_grid)
    if has_any_nasdaq:
        _add_single("nasdaq_must_be_positive", [False, True])
    if "eod_flatten_enabled" in allowed:
        _add_single("eod_flatten_enabled", [False, True])
    if "eod_flatten_time_et" in allowed:
        _add_single("eod_flatten_time_et", eod_time_grid)

    best_score = base_score
    best_params = dict(original_params)
    converged_stage2_keys = set()

    for _, seed in top_seeds:
        cur = dict(seed)
        seed_sig = tuple(cur.get(k) for k in _ALL_PARAM_KEYS)
        if seed_sig in converged_stage2_keys:
            continue
        cur_sc, _ = _eval(cur)
        for _ in range(2):
            improved = False

            # Coupled block A: static trailing (activation, drawdown) — skip when trailing & ratchet both off
            if (cur.get("trailing_stop_enabled") or _normalize_dynamic_rules_mode(cur.get("dynamic_rules_mode")) == "view_and_act") and (
                "trailing_activation_pct" in allowed or "trailing_drawdown_pct" in allowed
            ):
                best_ts_sc, best_ts_pair = cur_sc, (cur["trailing_activation_pct"], cur["trailing_drawdown_pct"])
                for act_v in (_grid_for("trailing_activation_pct", ts_act_grid) if "trailing_activation_pct" in allowed else [cur["trailing_activation_pct"]]):
                    for dd_v in (_grid_for("trailing_drawdown_pct", ts_dd_grid) if "trailing_drawdown_pct" in allowed else [cur["trailing_drawdown_pct"]]):
                        cand = dict(cur)
                        cand["trailing_activation_pct"] = act_v
                        cand["trailing_drawdown_pct"] = dd_v
                        if not _is_safe_day_parms_candidate(cand, original_params):
                            continue
                        sc, _ = _eval(cand)
                        if sc > best_ts_sc:
                            best_ts_sc = sc
                            best_ts_pair = (act_v, dd_v)
                if best_ts_sc > cur_sc:
                    cur["trailing_activation_pct"], cur["trailing_drawdown_pct"] = best_ts_pair
                    cur_sc = best_ts_sc
                    improved = True

            # Coupled block B1: stop-loss (soft pct, hard pct)
            if cur.get("stop_loss_enabled", True) and ("stop_loss_pct" in allowed or "stop_loss_hard_pct" in allowed):
                best_slh_sc, best_slh_pair = cur_sc, (cur["stop_loss_pct"], cur["stop_loss_hard_pct"])
                for sl_v in (sl_pct_grid if "stop_loss_pct" in allowed else [cur["stop_loss_pct"]]):
                    for sl_h in (sl_hard_grid if "stop_loss_hard_pct" in allowed else [cur["stop_loss_hard_pct"]]):
                        cand = dict(cur)
                        cand["stop_loss_pct"] = sl_v
                        cand["stop_loss_hard_pct"] = sl_h
                        if not _is_safe_day_parms_candidate(cand, original_params):
                            continue
                        sc, _ = _eval(cand)
                        if sc > best_slh_sc:
                            best_slh_sc = sc
                            best_slh_pair = (sl_v, sl_h)
                if best_slh_sc > cur_sc:
                    cur["stop_loss_pct"], cur["stop_loss_hard_pct"] = best_slh_pair
                    cur_sc = best_slh_sc
                    improved = True

            # Coupled block B2: soft stop-loss (pct, consecutive_minutes)
            if cur.get("stop_loss_enabled", True) and ("stop_loss_pct" in allowed or "stop_loss_consecutive_minutes" in allowed):
                best_sl_sc, best_sl_pair = cur_sc, (cur["stop_loss_pct"], cur["stop_loss_consecutive_minutes"])
                for sl_v in (sl_pct_grid if "stop_loss_pct" in allowed else [cur["stop_loss_pct"]]):
                    for sl_m in (sl_mins_grid if "stop_loss_consecutive_minutes" in allowed else [cur["stop_loss_consecutive_minutes"]]):
                        cand = dict(cur)
                        cand["stop_loss_pct"] = sl_v
                        cand["stop_loss_consecutive_minutes"] = sl_m
                        if not _is_safe_day_parms_candidate(cand, original_params):
                            continue
                        sc, _ = _eval(cand)
                        if sc > best_sl_sc:
                            best_sl_sc = sc
                            best_sl_pair = (sl_v, sl_m)
                if best_sl_sc > cur_sc:
                    cur["stop_loss_pct"], cur["stop_loss_consecutive_minutes"] = best_sl_pair
                    cur_sc = best_sl_sc
                    improved = True

            # Coupled block C: 30D RSI gate
            if has_any_rsi30d and ("rsi_30d_enabled" in allowed or "rsi_30d_min" in allowed):
                best_r30_sc, best_r30_pair = cur_sc, (cur["rsi_30d_enabled"], cur["rsi_30d_min"])
                en_opts = [False, True] if "rsi_30d_enabled" in allowed else [cur["rsi_30d_enabled"]]
                r30_cands = []
                for r_en in en_opts:
                    if not r_en:
                        r30_cands.append((False, original_params["rsi_30d_min"]))
                    else:
                        for r_v in (rsi_30d_min_grid if "rsi_30d_min" in allowed else [cur["rsi_30d_min"]]):
                            r30_cands.append((True, r_v))
                for r_en, r_min in r30_cands:
                    cand = dict(cur)
                    cand["rsi_30d_enabled"] = r_en
                    cand["rsi_30d_min"] = r_min
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval(cand)
                    if sc > best_r30_sc:
                        best_r30_sc = sc
                        best_r30_pair = (r_en, r_min)
                if best_r30_sc > cur_sc:
                    cur["rsi_30d_enabled"], cur["rsi_30d_min"] = best_r30_pair
                    cur_sc = best_r30_sc
                    improved = True

            # Coupled block D: [kinematics] smoothing
            if has_any_smooth and ("smooth_method" in allowed or "smooth_period" in allowed):
                best_sm_sc, best_sm_pair = cur_sc, (cur["smooth_method"], cur["smooth_period"])
                m_opts = ("none", "hma", "ema") if "smooth_method" in allowed else [cur["smooth_method"]]
                sm_cands = []
                for m_name in m_opts:
                    if m_name == "none":
                        sm_cands.append(("none", original_params["smooth_period"]))
                    else:
                        for p_len in (smooth_period_grid if "smooth_period" in allowed else [cur["smooth_period"]]):
                            sm_cands.append((m_name, p_len))
                for m_name, p_len in sm_cands:
                    cand = dict(cur)
                    cand["smooth_method"] = m_name
                    cand["smooth_period"] = p_len
                    if not _is_safe_day_parms_candidate(cand, original_params):
                        continue
                    sc, _ = _eval(cand)
                    if sc > best_sm_sc:
                        best_sm_sc = sc
                        best_sm_pair = (m_name, p_len)
                if best_sm_sc > cur_sc:
                    cur["smooth_method"], cur["smooth_period"] = best_sm_pair
                    cur_sc = best_sm_sc
                    improved = True

            # Coupled block E: Entry window (start, end)
            if has_any_buy_et and ("entry_window_start_et" in allowed or "entry_window_end_et" in allowed):
                best_w_sc, best_w_pair = cur_sc, (cur["entry_window_start_et"], cur["entry_window_end_et"])
                for ws in (win_start_grid if "entry_window_start_et" in allowed else [cur["entry_window_start_et"]]):
                    for we in (win_end_grid if "entry_window_end_et" in allowed else [cur["entry_window_end_et"]]):
                        cand = dict(cur)
                        cand["entry_window_start_et"] = ws
                        cand["entry_window_end_et"] = we
                        if not _is_safe_day_parms_candidate(cand, original_params):
                            continue
                        sc, _ = _eval(cand)
                        if sc > best_w_sc:
                            best_w_sc = sc
                            best_w_pair = (ws, we)
                if best_w_sc > cur_sc:
                    cur["entry_window_start_et"], cur["entry_window_end_et"] = best_w_pair
                    cur_sc = best_w_sc
                    improved = True

            # Coupled block F: Dynamic Ratchet (mode, tiers, breakeven)
            if any(k in allowed for k in ("dynamic_rules_mode", "dynamic_ratchet_tiers", "dynamic_breakeven_activation_pct")):
                best_dr_sc = cur_sc
                best_dr_tpl = (cur["dynamic_rules_mode"], cur["dynamic_ratchet_tiers"], cur["dynamic_breakeven_activation_pct"])
                m_cands = ["view_and_act", original_params["dynamic_rules_mode"]] if "dynamic_rules_mode" in allowed else [cur["dynamic_rules_mode"]]
                for dm in dict.fromkeys(m_cands):
                    if _normalize_dynamic_rules_mode(dm) != "view_and_act":
                        cand = dict(cur)
                        cand["dynamic_rules_mode"] = dm
                        if _is_safe_day_parms_candidate(cand, original_params):
                            sc, _ = _eval(cand)
                            if sc > best_dr_sc:
                                best_dr_sc = sc
                                best_dr_tpl = (dm, cur["dynamic_ratchet_tiers"], cur["dynamic_breakeven_activation_pct"])
                        continue
                    for t_str in (dyn_tiers_grid if "dynamic_ratchet_tiers" in allowed else [cur["dynamic_ratchet_tiers"]]):
                        for be_v in (dyn_be_grid if "dynamic_breakeven_activation_pct" in allowed else [cur["dynamic_breakeven_activation_pct"]]):
                            cand = dict(cur)
                            cand["dynamic_rules_mode"] = dm
                            cand["dynamic_ratchet_tiers"] = t_str
                            cand["dynamic_breakeven_activation_pct"] = be_v
                            if not _is_safe_day_parms_candidate(cand, original_params):
                                continue
                            sc, _ = _eval(cand)
                            if sc > best_dr_sc:
                                best_dr_sc = sc
                                best_dr_tpl = (dm, t_str, be_v)
                if best_dr_sc > cur_sc:
                    cur["dynamic_rules_mode"], cur["dynamic_ratchet_tiers"], cur["dynamic_breakeven_activation_pct"] = best_dr_tpl
                    cur_sc = best_dr_sc
                    improved = True

            # Coupled block G: Stagnant Exit band
            if any(k in allowed for k in ("stagnant_exit_enabled", "stagnant_exit_min_pnl_pct", "stagnant_exit_max_pnl_pct")):
                best_st_sc = cur_sc
                best_st_tpl = (cur["stagnant_exit_enabled"], cur["stagnant_exit_min_pnl_pct"], cur["stagnant_exit_max_pnl_pct"])
                en_opts = [False, True] if "stagnant_exit_enabled" in allowed else [cur["stagnant_exit_enabled"]]
                for st_en in en_opts:
                    if not st_en:
                        cand = dict(cur)
                        cand["stagnant_exit_enabled"] = False
                        if _is_safe_day_parms_candidate(cand, original_params):
                            sc, _ = _eval(cand)
                            if sc > best_st_sc:
                                best_st_sc = sc
                                best_st_tpl = (False, cur["stagnant_exit_min_pnl_pct"], cur["stagnant_exit_max_pnl_pct"])
                        continue
                    for lo_v in (stag_lo_grid if "stagnant_exit_min_pnl_pct" in allowed else [cur["stagnant_exit_min_pnl_pct"]]):
                        for hi_v in (stag_hi_grid if "stagnant_exit_max_pnl_pct" in allowed else [cur["stagnant_exit_max_pnl_pct"]]):
                            cand = dict(cur)
                            cand["stagnant_exit_enabled"] = True
                            cand["stagnant_exit_min_pnl_pct"] = lo_v
                            cand["stagnant_exit_max_pnl_pct"] = hi_v
                            if not _is_safe_day_parms_candidate(cand, original_params):
                                continue
                            sc, _ = _eval(cand)
                            if sc > best_st_sc:
                                best_st_sc = sc
                                best_st_tpl = (True, lo_v, hi_v)
                if best_st_sc > cur_sc:
                    cur["stagnant_exit_enabled"], cur["stagnant_exit_min_pnl_pct"], cur["stagnant_exit_max_pnl_pct"] = best_st_tpl
                    cur_sc = best_st_sc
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
                    sc, _ = _eval(cand)
                    if sc > best_k_sc:
                        best_k_sc = sc
                        best_k_val = val
                if best_k_sc > cur_sc:
                    cur[key] = best_k_val
                    cur_sc = best_k_sc
                    improved = True
            if not improved:
                break

        converged_stage2_keys.add(tuple(cur.get(k) for k in _ALL_PARAM_KEYS))
        if cur_sc > best_score and _is_safe_day_parms_candidate(cur, original_params):
            best_score = cur_sc
            best_params = dict(cur)

    # Ensure best candidate is valid wrt min_kept_count & strictly beats Actual/Baseline P/L
    if best_score[0] != 1:
        return dict(original_params), base_res, False

    best_pnl_d = sum(float(r["pnl_dollars"] or 0.0) for r in _eval(best_params)[1])
    base_pnl_d = sum(float(r["pnl_dollars"] or 0.0) for r in base_res) if base_score[0] == 1 else actual_total_pnl
    min_required_pnl = max(actual_total_pnl, round(base_pnl_d, 2))
    if round(best_pnl_d, 2) <= min_required_pnl + 0.01:
        return dict(original_params), base_res, False

    best_params = _normalize_dead_subparms(best_params, original_params)

    # Parsimony pruning: revert redundant changed parameters
    changed_pruned = True
    while changed_pruned:
        changed_pruned = False
        cur_sc_p, cur_res_p = _eval(best_params)
        cur_pnl = round(sum(float(r["pnl_dollars"] or 0.0) for r in cur_res_p), 2)
        for key, orig_val in original_params.items():
            if best_params.get(key) == orig_val or key not in allowed:
                continue
            trial = _normalize_dead_subparms({**best_params, key: orig_val}, original_params)
            if not _is_safe_day_parms_candidate(trial, original_params):
                continue
            tr_sc, tr_res = _eval(trial)
            if tr_sc[0] != 1:
                continue
            tr_pnl = round(sum(float(r["pnl_dollars"] or 0.0) for r in tr_res), 2)
            if tr_pnl >= cur_pnl - 0.01 and tr_sc[1] >= cur_sc_p[1] - 1e-6:
                best_params = trial
                changed_pruned = True
                break

    final_score, best_results = _eval(best_params)
    final_pnl_d = round(sum(float(r["pnl_dollars"] or 0.0) for r in best_results), 2)
    if final_score[0] != 1 or final_pnl_d <= min_required_pnl + 0.01:
        return dict(original_params), base_res, False

    return best_params, best_results, True


def analyze_day_trades(
    coordinator=None,
    date_str: str = "",
    from_date_str: str = "",
    to_date_str: str = "",
    list_dates_only: bool = False,
    selected_parms=None,
    min_kept_pct: float = 40.0,
    objective: str = "total_pnl",
):
    """Analyze closed trades in a trading date or date range [from_date, to_date] in US/Eastern,
    optimizing only the selected parameter groups/keys with min-kept-trades and objective controls."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is None:
        raise ValueError("OptionContractHistoryTracker is unavailable.")

    with oh._lock:
        closed_pool = [dict(c) for c in (oh.closed_contracts or []) if isinstance(c, dict)]

    today_market = datetime.now(MARKET_TZ).date().isoformat()
    selected_keys = _resolve_selected_param_keys(selected_parms)
    try:
        eff_min_kept_pct = max(0.0, min(100.0, float(min_kept_pct if min_kept_pct is not None else 40.0)))
    except (TypeError, ValueError):
        eff_min_kept_pct = 40.0
    eff_objective = str(objective or "total_pnl").strip().lower()
    if eff_objective not in _VALID_OBJECTIVES:
        eff_objective = "total_pnl"

    # Collect all non-dry-run closed trades with US/Eastern open & close calendar dates
    closed_with_days = []
    by_same_day = {}
    by_close_day = {}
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
        by_close_day.setdefault(s_day.isoformat(), []).append((c, b_day, s_day))

    available_dates = []
    for dk in sorted(by_same_day.keys(), reverse=True):
        day_trades = by_same_day[dk]
        tot_pnl = 0.0
        for rec in day_trades:
            ep = _opt_safe_float(rec.get("entry_price"), 0.0) or 0.0
            xp_raw = _opt_safe_float(rec.get("exit_price"), None)
            q = max(1, int(_opt_safe_float(rec.get("qty"), 1.0) or 1))
            pnl_d = _opt_safe_float(rec.get("total_pnl_dollars"), None)
            if pnl_d is None and ep > 0 and xp_raw is not None and xp_raw >= 0:
                pnl_d = (float(xp_raw) - ep) * q * 100.0
            tot_pnl += float(pnl_d or 0.0)
        available_dates.append({
            "date": dk,
            "trade_count": len(day_trades),
            "actual_pnl_dollars": round(tot_pnl, 2),
        })

    daily_pnl_dates = []
    for dk in sorted(by_close_day.keys(), reverse=True):
        day_entries = sorted(
            by_close_day[dk],
            key=lambda item: str(item[0].get("purchased_at_utc") or ""),
        )
        tot_pnl = 0.0
        tot_cost = 0.0
        same_cnt = 0
        multi_cnt = 0
        win_cnt = 0
        loss_cnt = 0
        earliest_buy = None
        day_trade_items = []
        for rec, b_day, s_day in day_entries:
            ep = _opt_safe_float(rec.get("entry_price"), 0.0) or 0.0
            xp_raw = _opt_safe_float(rec.get("exit_price"), None)
            q = max(1, int(_opt_safe_float(rec.get("qty"), 1.0) or 1))
            cost_b = round(ep * q * 100.0, 2) if ep > 0 else 0.0
            pnl_d = _opt_safe_float(rec.get("total_pnl_dollars"), None)
            if pnl_d is None and ep > 0 and xp_raw is not None and xp_raw >= 0:
                pnl_d = (float(xp_raw) - ep) * q * 100.0
            pnl_d = float(pnl_d or 0.0)
            pnl_p = _opt_safe_float(rec.get("total_pnl_pct"), None)
            if pnl_p is None and cost_b > 0:
                pnl_p = (pnl_d / cost_b) * 100.0
            con_sym = str(rec.get("contract") or "").strip().upper()
            und_sym = str(rec.get("underlying") or "").strip().upper()
            if not und_sym and con_sym:
                und_sym = _parse_occ_contract(con_sym)[1] or con_sym
            is_multi = b_day != s_day
            if is_multi:
                multi_cnt += 1
            else:
                same_cnt += 1
            if earliest_buy is None or b_day < earliest_buy:
                earliest_buy = b_day
            tot_pnl += pnl_d
            tot_cost += cost_b
            if pnl_d > 0:
                win_cnt += 1
            else:
                loss_cnt += 1
            day_trade_items.append({
                "symbol": und_sym,
                "contract": con_sym,
                "qty": q,
                "buy_date": b_day.isoformat(),
                "sell_date": s_day.isoformat(),
                "is_multiday": is_multi,
                "entry_price": round(ep, 4) if ep > 0 else None,
                "exit_price": round(float(xp_raw), 4) if xp_raw is not None else None,
                "cost_basis": cost_b,
                "pnl_dollars": round(pnl_d, 2),
                "pnl_pct": round(float(pnl_p), 2) if pnl_p is not None else None,
                "exit_reason": str(rec.get("exit_reason") or "").strip() or None,
                "purchased_at_utc": rec.get("purchased_at_utc"),
                "sold_at_utc": rec.get("sold_at_utc"),
            })
        daily_pnl_dates.append({
            "date": dk,
            "range_from": earliest_buy.isoformat() if earliest_buy is not None else dk,
            "range_to": dk,
            "trade_count": len(day_entries),
            "same_day_count": same_cnt,
            "multiday_count": multi_cnt,
            "actual_pnl_dollars": round(tot_pnl, 2),
            "total_cost_basis": round(tot_cost, 2),
            "wins": win_cnt,
            "losses": loss_cnt,
            "trades": day_trade_items,
        })

    overall_date_bounds = {
        "min_date": min_buy_day.isoformat() if min_buy_day is not None else None,
        "max_date": max_sell_day.isoformat() if max_sell_day is not None else None,
        "total_closed_trades": len(closed_with_days),
    }

    live_snapshot = _capture_active_trade_parms_snapshot()
    live_base_params = {
        pkey: _coerce_param_value(pkey, live_snapshot.get(pkey), live_snapshot.get(pkey))
        for pkey, _, _, _ in _ANALYZE_DAY_PARM_META
    }
    param_catalog = build_day_analysis_param_catalog(live_base_params)

    if list_dates_only:
        return {
            "date": today_market,
            "from_date": today_market,
            "to_date": today_market,
            "is_range": False,
            "today_market_date": today_market,
            "market_tz": "US/Eastern",
            "available_dates": available_dates,
            "daily_pnl_dates": daily_pnl_dates,
            "overall_date_bounds": overall_date_bounds,
            "param_catalog": param_catalog,
            "trade_count": 0,
            "parms_snapshot_coverage": {"recorded_count": 0, "total_count": 0, "status": "none_recorded", "snapshot_ids": []},
            "summary": {},
            "daily_breakdown": [],
            "changed_parms": [],
            "changed_ini_snippet": "",
            "trades": [],
        }

    # Resolve From / To date range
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
            "daily_pnl_dates": daily_pnl_dates,
            "overall_date_bounds": overall_date_bounds,
            "param_catalog": param_catalog,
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

        entry_spread = None
        for pt in pts:
            if pt.get("spread_pct") is not None and (pt.get("minutes_after_buy") or 0.0) <= 2.0:
                entry_spread = float(pt["spread_pct"])
                break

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
            "param_catalog": param_catalog,
            "trade_count": 0,
            "parms_snapshot_coverage": {"recorded_count": 0, "total_count": 0, "status": "none_recorded", "snapshot_ids": []},
            "telemetry_coverage": {"total_trades": 0, "spread_count": 0, "nasdaq_count": 0, "rsi_30d_count": 0, "smooth_series_count": 0},
            "summary": {},
            "daily_breakdown": [],
            "changed_parms": [],
            "changed_ini_snippet": "",
            "trades": [],
        }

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
            pkey: _coerce_param_value(pkey, latest_rec_snap.get(pkey, live_base_params[pkey]), live_base_params[pkey])
            for pkey, _, _, _ in _ANALYZE_DAY_PARM_META
        }
    elif rec_cnt > 0:
        cov_status = "partial_recorded"
        original_params = dict(live_base_params)
    else:
        cov_status = "none_recorded"
        original_params = dict(live_base_params)

    baseline_catalog = build_day_analysis_param_catalog(original_params)

    # Precompute causal kinematics smoothing velocities + ET clocks + vol/spread adapt states
    orig_sm_method = str(original_params.get("smooth_method") or _cfg.KINEMATICS_SMOOTH_METHOD).strip().lower()
    if orig_sm_method not in {"hma", "ema", "none"}:
        orig_sm_method = "hma"
    orig_sm_period = max(2, int(original_params.get("smooth_period") or _cfg.KINEMATICS_SMOOTH_PERIOD))
    original_params["smooth_method"] = orig_sm_method
    original_params["smooth_period"] = orig_sm_period
    baseline_sm_cfg = ("none", 0) if orig_sm_method == "none" else (orig_sm_method, orig_sm_period)
    smooth_periods_all = sorted(set(list(_ANALYZE_DAY_SMOOTH_PERIODS) + [orig_sm_period]))
    dyn_min_s = int(live_snapshot.get("dynamic_min_samples") or _cfg.OPTION_SELL_DYNAMIC_MIN_SAMPLES or 3)
    for ctx_item in trade_contexts:
        _precompute_trade_smoothed_velocities(
            ctx_item,
            kin_index,
            smooth_periods=smooth_periods_all,
            baseline_smooth_cfg=baseline_sm_cfg,
        )
        _precompute_trade_timeline_caches(ctx_item, dyn_min_samples=dyn_min_s)

    shared_sim_cache = {}
    min_kept_count = min(tot_cnt, max(1, math.ceil(tot_cnt * (eff_min_kept_pct / 100.0)))) if (eff_min_kept_pct > 0 and tot_cnt > 0) else 0
    actual_total_d = round(sum(c["actual_pnl_dollars"] for c in trade_contexts), 2)
    base_score, base_sim_results = _eval_day_parms_portfolio(
        trade_contexts, original_params, original_params, min_kept_count=0, objective=eff_objective, sim_cache=shared_sim_cache
    )
    base_replay_pnl_d = round(sum(float(r["pnl_dollars"] or 0.0) for r in base_sim_results), 2)

    best_params, best_sim_results, improved_over_actual = _synthesize_optimal_day_parms(
        trade_contexts,
        original_params,
        actual_total_pnl=actual_total_d,
        selected_keys=selected_keys,
        min_kept_count=min_kept_count,
        objective=eff_objective,
        sim_cache=shared_sim_cache,
    )

    # Exits-Only (0 Skips) Benchmark across currently selected non-skipping keys
    exits_only_allowed = {
        k for k in selected_keys
        if _ANALYZE_DAY_PARM_GROUP_BY_KEY.get(k) not in {"entry_gates"} and k not in {"entry_window_start_et", "entry_window_end_et"}
    }
    if exits_only_allowed == selected_keys and min_kept_count == tot_cnt:
        eo_params, eo_results, eo_improved = best_params, best_sim_results, improved_over_actual
    else:
        eo_params, eo_results, eo_improved = _synthesize_optimal_day_parms(
            trade_contexts,
            original_params,
            actual_total_pnl=actual_total_d,
            selected_keys=exits_only_allowed,
            min_kept_count=tot_cnt,
            objective=eff_objective,
            sim_cache=shared_sim_cache,
        )
    eo_pnl_d = round(sum(float(r["pnl_dollars"] or 0.0) for r in eo_results), 2)
    eo_wins = sum(1 for r in eo_results if (not r["skipped"]) and r["pnl_dollars"] > 0)
    eo_kept = sum(1 for r in eo_results if not r["skipped"])
    eo_changed = [
        {
            "section": sec,
            "key": ini_key,
            "group_id": _ANALYZE_DAY_PARM_GROUP_BY_KEY.get(pkey),
            "original": original_params.get(pkey),
            "recommended": eo_params.get(pkey),
        }
        for pkey, sec, ini_key, _ in _ANALYZE_DAY_PARM_META
        if eo_improved and original_params.get(pkey) != eo_params.get(pkey)
    ]

    # Telemetry coverage & Readiness summary
    buy_et_vals = sorted([c["buy_et_hhmm"] for c in trade_contexts if c.get("buy_et_hhmm")])
    dyn_ready_cnt = sum(1 for c in trade_contexts if len([p for p in c["points"] if p.get("pnl_pct") is not None]) >= max(2, dyn_min_s))
    telemetry_coverage = {
        "total_trades": tot_cnt,
        "spread_count": sum(1 for c in trade_contexts if c.get("entry_spread_pct") is not None),
        "nasdaq_count": sum(1 for c in trade_contexts if c.get("entry_nasdaq_is_positive") is not None),
        "rsi_30d_count": sum(1 for c in trade_contexts if c.get("entry_rsi_30d") is not None),
        "smooth_series_count": sum(1 for c in trade_contexts if c.get("has_smooth_series")),
        "dyn_ready_count": dyn_ready_cnt,
        "time_span_et": f"{buy_et_vals[0]}–{buy_et_vals[-1]}" if buy_et_vals else "--",
    }

    # Solo-Group Impact Feedback across all 6 groups
    group_feedback = []
    for g in _ANALYZE_DAY_PARAM_GROUPS:
        gid = g["id"]
        g_all_keys = [k for k in _ALL_PARAM_KEYS if _ANALYZE_DAY_PARM_GROUP_BY_KEY[k] == gid]
        g_sel_keys = {k for k in g_all_keys if k in selected_keys}
        g_min_kept = min_kept_count if g["can_skip_trades"] else tot_cnt

        readiness = ""
        if gid == "entry_gates":
            readiness = f"NASDAQ {telemetry_coverage['nasdaq_count']}/{tot_cnt} · 30D RSI {telemetry_coverage['rsi_30d_count']}/{tot_cnt} · Spread {telemetry_coverage['spread_count']}/{tot_cnt}"
        elif gid == "time_window":
            readiness = f"Entries ET {telemetry_coverage['time_span_et']} · {sum(1 for c in trade_contexts if c['is_multiday'])} overnight"
        elif gid == "kinematics":
            readiness = f"Causal smooth series {telemetry_coverage['smooth_series_count']}/{tot_cnt}"
        elif gid == "dynamic_ratchet":
            readiness = f"{dyn_ready_cnt}/{tot_cnt} trades with >= {dyn_min_s} bars"
        else:
            readiness = f"{sum(1 for c in trade_contexts if len(c['points']) > 0)}/{tot_cnt} trade timelines"

        if not g_sel_keys:
            group_feedback.append({
                "group_id": gid,
                "label": g["label"],
                "short_label": g["short_label"],
                "sections": g["sections"],
                "accent": g["accent"],
                "enabled": False,
                "selected_count": 0,
                "total_count": len(g_all_keys),
                "status": "locked",
                "readiness": readiness,
                "solo_improved": False,
                "solo_pnl_dollars": round(base_replay_pnl_d, 2),
                "solo_delta_vs_actual_dollars": round(base_replay_pnl_d - actual_total_d, 2),
                "solo_kept_count": tot_cnt,
                "solo_wins": sum(1 for r in base_sim_results if not r["skipped"] and r["pnl_dollars"] > 0),
                "solo_changed_keys": [],
                "synth_changed_count": 0,
            })
            continue

        if g_sel_keys == selected_keys and g_min_kept == min_kept_count:
            s_params, s_res, s_imp = best_params, best_sim_results, improved_over_actual
        elif g_sel_keys == exits_only_allowed and g_min_kept == tot_cnt:
            s_params, s_res, s_imp = eo_params, eo_results, eo_improved
        else:
            s_params, s_res, s_imp = _synthesize_optimal_day_parms(
                trade_contexts,
                original_params,
                actual_total_pnl=actual_total_d,
                selected_keys=g_sel_keys,
                min_kept_count=g_min_kept,
                objective=eff_objective,
                sim_cache=shared_sim_cache,
            )
        s_pnl = round(sum(float(r["pnl_dollars"] or 0.0) for r in s_res), 2)
        s_kept = sum(1 for r in s_res if not r["skipped"])
        s_wins = sum(1 for r in s_res if (not r["skipped"]) and r["pnl_dollars"] > 0)
        s_changed_keys = [
            f"{ini_key}={s_params.get(pkey)}"
            for pkey, _, ini_key, _ in _ANALYZE_DAY_PARM_META
            if s_imp and _ANALYZE_DAY_PARM_GROUP_BY_KEY.get(pkey) == gid and original_params.get(pkey) != s_params.get(pkey)
        ]
        synth_chg_cnt = sum(
            1 for pkey in g_sel_keys
            if improved_over_actual and original_params.get(pkey) != best_params.get(pkey)
        )
        group_feedback.append({
            "group_id": gid,
            "label": g["label"],
            "short_label": g["short_label"],
            "sections": g["sections"],
            "accent": g["accent"],
            "enabled": True,
            "selected_count": len(g_sel_keys),
            "total_count": len(g_all_keys),
            "status": "improved" if s_imp else "tied",
            "readiness": readiness,
            "solo_improved": bool(s_imp),
            "solo_pnl_dollars": s_pnl,
            "solo_delta_vs_actual_dollars": round(s_pnl - actual_total_d, 2),
            "solo_kept_count": s_kept,
            "solo_wins": s_wins,
            "solo_changed_keys": s_changed_keys,
            "synth_changed_count": synth_chg_cnt,
        })

    # Build changed-only parameter list with leave-one-out marginal P/L & trades-affected attribution
    def _ini_fmt(val):
        if isinstance(val, bool):
            return "true" if val else "false"
        if isinstance(val, float):
            return f"{val:g}" if val.is_integer() else f"{val:.2f}".rstrip("0").rstrip(".")
        return str(val)

    sim_total_d = round(sum(r["pnl_dollars"] for r in best_sim_results), 2)
    changed_parms = []
    by_section = {}
    if improved_over_actual:
        for pkey, sec, ini_key, desc in _ANALYZE_DAY_PARM_META:
            orig_v = original_params.get(pkey)
            rec_v = best_params.get(pkey)
            if orig_v != rec_v:
                # Marginal contribution when reverting just this one key
                trial_one = _normalize_dead_subparms({**best_params, pkey: orig_v}, original_params)
                _, tr_res = _eval_day_parms_portfolio(
                    trade_contexts, trial_one, original_params, min_kept_count=0, objective=eff_objective, sim_cache=shared_sim_cache
                )
                tr_pnl = round(sum(float(r["pnl_dollars"] or 0.0) for r in tr_res), 2)
                marginal_d = round(sim_total_d - tr_pnl, 2)
                trades_aff = sum(
                    1
                    for a, b in zip(best_sim_results, tr_res)
                    if a.get("trigger") != b.get("trigger") or abs(float(a["pnl_dollars"]) - float(b["pnl_dollars"])) > 0.01
                )
                changed_parms.append({
                    "parm_key": pkey,
                    "group_id": _ANALYZE_DAY_PARM_GROUP_BY_KEY.get(pkey),
                    "section": sec,
                    "key": ini_key,
                    "original": orig_v,
                    "recommended": rec_v,
                    "reason": desc,
                    "marginal_delta_dollars": marginal_d,
                    "trades_affected": trades_aff,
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

    # MFE Peak-Giveback vs. Never-Green Diagnostic
    giveback_trades = [
        c for c in trade_contexts
        if float(c.get("best_peak_pnl_pct") or 0.0) >= 2.0
        and float(c["actual_pnl_dollars"]) < float(c.get("best_peak_pnl_dollars") or 0.0) - 1.0
    ]
    never_green_trades = [
        c for c in trade_contexts
        if float(c.get("best_peak_pnl_pct") or 0.0) < 2.0
        and float(c["actual_pnl_dollars"]) <= 0.0
    ]
    giveback_lost_d = round(
        sum(float(c["best_peak_pnl_dollars"]) - float(c["actual_pnl_dollars"]) for c in giveback_trades), 2
    )
    never_green_loss_d = round(sum(float(c["actual_pnl_dollars"]) for c in never_green_trades), 2)
    mfe_diagnostic = {
        "green_peak_giveback_count": len(giveback_trades),
        "green_peak_giveback_dollars": giveback_lost_d,
        "never_green_count": len(never_green_trades),
        "never_green_loss_dollars": never_green_loss_d,
        "held_winners_count": max(0, tot_cnt - len(giveback_trades) - len(never_green_trades)),
    }

    total_cost = round(sum(c["cost_basis"] for c in trade_contexts), 2)
    actual_total_p = round((actual_total_d / total_cost) * 100.0, 2) if total_cost > 0 else 0.0
    actual_wins = sum(1 for c in trade_contexts if c["actual_pnl_dollars"] > 0)
    actual_losses = len(trade_contexts) - actual_wins

    sim_active_cost = round(
        sum(c["cost_basis"] for c, r in zip(trade_contexts, best_sim_results) if not r["skipped"]),
        2,
    )
    sim_total_p = round((sim_total_d / total_cost) * 100.0, 2) if total_cost > 0 else 0.0
    sim_wins = sum(1 for r in best_sim_results if (not r["skipped"]) and r["pnl_dollars"] > 0)
    sim_losses = sum(1 for r in best_sim_results if (not r["skipped"]) and r["pnl_dollars"] <= 0)
    sim_skipped_cnt = sum(1 for r in best_sim_results if r["skipped"])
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
            "buy_et_hhmm": ctx.get("buy_et_hhmm"),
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

    return {
        "date": scope_date_label,
        "from_date": from_iso,
        "to_date": to_iso,
        "is_range": is_range,
        "today_market_date": today_market,
        "market_tz": "US/Eastern",
        "available_dates": available_dates,
        "daily_pnl_dates": daily_pnl_dates,
        "overall_date_bounds": overall_date_bounds,
        "param_catalog": baseline_catalog,
        "analysis_config": {
            "selected_parms": sorted(selected_keys),
            "selected_count": len(selected_keys),
            "total_count": len(_ALL_PARAM_KEYS),
            "selected_groups": [gf["group_id"] for gf in group_feedback if gf["enabled"]],
            "locked_groups": [gf["group_id"] for gf in group_feedback if not gf["enabled"]],
            "min_kept_pct": eff_min_kept_pct,
            "min_kept_count": min_kept_count,
            "objective": eff_objective,
        },
        "group_feedback": group_feedback,
        "exits_only_benchmark": {
            "improved": bool(eo_improved),
            "pnl_dollars": eo_pnl_d,
            "delta_dollars": round(eo_pnl_d - actual_total_d, 2),
            "wins": eo_wins,
            "losses": max(0, eo_kept - eo_wins),
            "kept_count": eo_kept,
            "changed_count": len(eo_changed),
            "changed_parms": eo_changed,
        },
        "mfe_diagnostic": mfe_diagnostic,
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
            "min_kept_trades_enforced": min_kept_count,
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
            "simulated_kept_count": sim_active_cnt,
            "simulated_skipped_count": sim_skipped_cnt,
            "simulated_win_rate_pct": round((sim_wins / sim_active_cnt) * 100.0, 1) if sim_active_cnt > 0 else 0.0,
            "baseline_original_parms_pnl_dollars": base_replay_pnl_d,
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
