"""Buy-side entry gate & minute-summary signal analyzer (Analyze - Buy Side).

Reads persisted ``logs/minute-summary-*.jsonl`` snapshots and historical
option trades to evaluate buy-side entry criteria (RSI threshold, entry mode,
positive velocity, projection alignment, oversold lookback, NASDAQ direction,
30-day RSI gate, and US/Eastern time-of-day windows), compute causal forward
return horizons (+5m, +10m, +15m, +30m, MFE/MAE), and attribute entry quality
across kinematics regimes, forecasts, QQQ state, 30D RSI bands, and tickers.
"""

from __future__ import annotations

import json
import math
import threading
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

from lib.multistream import config as _cfg
from lib.multistream.analytics.strike_analysis import (
    _load_minute_summary_kinematics_index,
)
from lib.multistream.occ_utils import _opt_safe_float
from lib.multistream.time_utils import MARKET_TZ, UTC, _opt_parse_utc, as_utc, minute_utc

_BUY_SUMMARY_CACHE = {"sig": None, "bars_by_day_sym": {}, "raw_files": 0}
_BUY_SUMMARY_CACHE_LOCK = threading.Lock()

_DEFAULT_OPTION_BETA = 10.0

_BUY_PARM_META = (
    ("rsi_low", "option_buyer", "rsi_low", "Oversold 1m RSI threshold triggering buy evaluation"),
    ("entry_mode", "option_buyer", "entry_mode", "kinematics_forecast (Taylor/accel) vs rsi_ex_ante"),
    ("require_positive_velocity", "option_buyer", "require_positive_velocity", "Require upward RSI/price velocity (v > 0) before buying"),
    ("require_projection_alignment", "option_buyer", "require_projection_alignment", "Require 1m projected delta > 0 alignment"),
    ("oversold_lookback_minutes", "option_buyer", "oversold_lookback_minutes", "Minutes to look back for oversold dip when buying bounce"),
    ("bounce_rsi_max", "option_buyer", "bounce_rsi_max", "Max RSI allowed on post-oversold bounce entry"),
    ("nasdaq_must_be_positive", "general", "nasdaq_must_be_positive", "Require QQQ > previous close at entry minute"),
    ("rsi_30d_enabled", "general", "rsi_30d_enabled", "Enable 30-day daily RSI buy filter"),
    ("rsi_30d_min", "general", "rsi_30d_min", "Minimum 30-day daily RSI required when enabled"),
    ("entry_window_start_et", "option_buyer", "entry_window_start_et", "Earliest US/Eastern HH:MM entry cutoff"),
    ("entry_window_end_et", "option_buyer", "entry_window_end_et", "Latest US/Eastern HH:MM entry cutoff"),
)


def _prov_rank_key(prov_name: str, prio_order: tuple[str, ...]) -> int:
    pu = str(prov_name or "").strip().upper()
    try:
        return prio_order.index(pu)
    except ValueError:
        return len(prio_order) + 1


def _load_rich_minute_summary_bars():
    """Load full buy-side telemetry per (et_date, symbol) from logs/minute-summary-*.jsonl."""
    if not _cfg.LOG_ROOT.exists() or not _cfg.LOG_ROOT.is_dir():
        return {}, 0

    files = []
    for p in sorted(_cfg.LOG_ROOT.glob("minute-summary-*.jsonl")):
        try:
            if not p.is_file():
                continue
            st = p.stat()
            files.append((p, (str(p), int(st.st_mtime_ns), int(st.st_size))))
        except OSError:
            continue

    sig = tuple(item[1] for item in files)
    with _BUY_SUMMARY_CACHE_LOCK:
        if _BUY_SUMMARY_CACHE["sig"] == sig:
            return _BUY_SUMMARY_CACHE["bars_by_day_sym"], _BUY_SUMMARY_CACHE["raw_files"]

    prio_order = tuple(str(x).upper() for x in (_cfg.PROVIDER_PRIORITY or ()))
    merged: dict[tuple[str, str], dict] = {}

    for path_obj, _ in files:
        try:
            with open(path_obj, "r", encoding="utf-8", errors="replace") as fh:
                for raw in fh:
                    line = raw.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    dt = _opt_parse_utc(
                        rec.get("minute_start_utc")
                        or rec.get("minute_utc")
                        or rec.get("minute")
                    )
                    if dt is None:
                        continue
                    m_utc = minute_utc(as_utc(dt))
                    min_iso = m_utc.isoformat()
                    et_dt = m_utc.astimezone(MARKET_TZ)
                    et_date = et_dt.date().isoformat()
                    et_hhmm = et_dt.strftime("%H:%M")
                    et_mod = et_dt.hour * 60 + et_dt.minute
                    # Restrict to regular US market hours (09:30 .. 16:00 ET) for clean intraday horizons
                    if et_mod < 570 or et_mod > 960:
                        continue

                    rec_provider = str(rec.get("provider") or "").strip().upper() or None
                    nq_block = rec.get("nasdaq_market") if isinstance(rec.get("nasdaq_market"), dict) else None
                    nq_pos = (
                        nq_block.get("is_positive")
                        if (isinstance(nq_block, dict) and isinstance(nq_block.get("is_positive"), bool))
                        else None
                    )
                    nq_diff_pct = (
                        _opt_safe_float(nq_block.get("diff_pct"), None)
                        if isinstance(nq_block, dict)
                        else None
                    )

                    syms_block = rec.get("symbols") if isinstance(rec.get("symbols"), dict) else {}
                    for sym_k, raw_val in syms_block.items():
                        if not isinstance(raw_val, dict):
                            continue
                        sym_u = str(sym_k).strip().upper()
                        if not sym_u:
                            continue

                        best_p = None
                        best_e = None
                        if rec_provider and any(
                            k in raw_val for k in ("close", "rsi", "rsi_30d", "kinematics", "status")
                        ):
                            kin_sub = raw_val.get("kinematics") if isinstance(raw_val.get("kinematics"), dict) else {}
                            merged_e = dict(kin_sub)
                            merged_e.update(raw_val)
                            best_p = rec_provider
                            best_e = merged_e
                        else:
                            for prov_name in prio_order:
                                cand = raw_val.get(prov_name)
                                if isinstance(cand, dict) and (
                                    _opt_safe_float(cand.get("close"), None) is not None
                                    or _opt_safe_float(cand.get("rsi"), None) is not None
                                ):
                                    kin_sub = cand.get("kinematics") if isinstance(cand.get("kinematics"), dict) else {}
                                    merged_e = dict(kin_sub)
                                    merged_e.update(cand)
                                    best_p, best_e = prov_name, merged_e
                                    if _opt_safe_float(cand.get("rsi"), None) is not None:
                                        break
                            if best_e is None:
                                for prov_name, cand in raw_val.items():
                                    if isinstance(cand, dict):
                                        kin_sub = cand.get("kinematics") if isinstance(cand.get("kinematics"), dict) else {}
                                        merged_e = dict(kin_sub)
                                        merged_e.update(cand)
                                        best_p, best_e = str(prov_name).upper(), merged_e
                                        break

                        if not isinstance(best_e, dict):
                            continue
                        close_v = _opt_safe_float(best_e.get("close"), None)
                        if close_v is None or close_v <= 0:
                            continue

                        rsi_v = _opt_safe_float(best_e.get("rsi"), None)
                        rsi_30d_v = _opt_safe_float(best_e.get("rsi_30d"), None)
                        v_val = _opt_safe_float(
                            best_e.get("smoothed_velocity")
                            if best_e.get("smoothed_velocity") is not None
                            else best_e.get("price_velocity"),
                            None,
                        )
                        a_val = _opt_safe_float(
                            best_e.get("smoothed_acceleration")
                            if best_e.get("smoothed_acceleration") is not None
                            else best_e.get("price_acceleration"),
                            None,
                        )
                        rv_val = _opt_safe_float(
                            best_e.get("rsi_velocity")
                            if best_e.get("rsi_velocity") is not None
                            else best_e.get("rsi_velocity_1m"),
                            None,
                        )
                        ra_val = _opt_safe_float(
                            best_e.get("rsi_acceleration")
                            if best_e.get("rsi_acceleration") is not None
                            else best_e.get("rsi_acceleration_1m"),
                            None,
                        )
                        pdelta = _opt_safe_float(best_e.get("projected_delta"), None)
                        pdelta_pct = _opt_safe_float(best_e.get("projected_delta_pct"), None)
                        forecast = str(best_e.get("forecast_direction") or "neutral").strip().lower() or "neutral"
                        crossover = str(best_e.get("crossover_signal") or "none").strip().lower() or "none"
                        regime = str(best_e.get("regime") or "neutral").strip().lower() or "neutral"

                        entry = {
                            "min_iso": min_iso,
                            "dt_utc": m_utc,
                            "et_date": et_date,
                            "et_hhmm": et_hhmm,
                            "et_mod": et_mod,
                            "symbol": sym_u,
                            "provider": best_p or "--",
                            "close": float(close_v),
                            "rsi": rsi_v,
                            "rsi_30d": rsi_30d_v,
                            "v": v_val,
                            "a": a_val,
                            "rsi_v": rv_val,
                            "rsi_a": ra_val,
                            "projected_delta": pdelta,
                            "projected_delta_pct": pdelta_pct,
                            "forecast": forecast,
                            "crossover": crossover,
                            "regime": regime,
                            "nasdaq_is_positive": nq_pos,
                            "nasdaq_diff_pct": nq_diff_pct,
                        }
                        m_key = (min_iso, sym_u)
                        prev = merged.get(m_key)
                        if prev is None:
                            merged[m_key] = entry
                        else:
                            new_sc = (
                                1 if rsi_v is not None else 0,
                                1 if (v_val is not None and a_val is not None) else 0,
                                -_prov_rank_key(best_p or "", prio_order),
                            )
                            old_sc = (
                                1 if prev.get("rsi") is not None else 0,
                                1 if (prev.get("v") is not None and prev.get("a") is not None) else 0,
                                -_prov_rank_key(prev.get("provider") or "", prio_order),
                            )
                            if new_sc > old_sc:
                                if entry["rsi_30d"] is None and prev.get("rsi_30d") is not None:
                                    entry["rsi_30d"] = prev["rsi_30d"]
                                if entry["nasdaq_is_positive"] is None and prev.get("nasdaq_is_positive") is not None:
                                    entry["nasdaq_is_positive"] = prev["nasdaq_is_positive"]
                                    entry["nasdaq_diff_pct"] = prev.get("nasdaq_diff_pct")
                                merged[m_key] = entry
                            else:
                                if prev.get("rsi_30d") is None and rsi_30d_v is not None:
                                    prev["rsi_30d"] = rsi_30d_v
                                if prev.get("nasdaq_is_positive") is None and nq_pos is not None:
                                    prev["nasdaq_is_positive"] = nq_pos
                                    prev["nasdaq_diff_pct"] = nq_diff_pct
        except OSError:
            continue

    bars_by_day_sym: dict[tuple[str, str], list[dict]] = {}
    for bar in merged.values():
        bars_by_day_sym.setdefault((bar["et_date"], bar["symbol"]), []).append(bar)
    for key in bars_by_day_sym:
        bars_by_day_sym[key].sort(key=lambda b: b["dt_utc"])

    with _BUY_SUMMARY_CACHE_LOCK:
        _BUY_SUMMARY_CACHE["sig"] = sig
        _BUY_SUMMARY_CACHE["bars_by_day_sym"] = bars_by_day_sym
        _BUY_SUMMARY_CACHE["raw_files"] = len(files)

    return bars_by_day_sym, len(files)


def _hhmm_to_minutes(hhmm: str) -> Optional[int]:
    txt = str(hhmm or "").strip()
    if not txt or ":" not in txt:
        return None
    parts = txt.split(":", 1)
    try:
        hh = int(parts[0])
        mm = int(parts[1])
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return hh * 60 + mm
    except (TypeError, ValueError):
        return None
    return None


def _compute_forward_outcomes_for_series(bars: list[dict], eff_beta: float) -> list[dict]:
    """Attach causal same-day forward return horizons (+5m, +10m, +15m, +30m, MFE, MAE) to each bar."""
    n = len(bars)
    if n == 0:
        return []
    enriched = []
    # Precompute suffix for min RSI in lookback window during evaluation
    for i, b in enumerate(bars):
        c0 = float(b["close"])
        t0 = b["dt_utc"]
        ret_5m = None
        ret_10m = None
        ret_15m = None
        ret_30m = None
        mfe_15 = None
        mae_15 = None
        mfe_30 = None
        mae_30 = None
        hit_win_before_loss = None
        seen_35 = False
        seen_neg5 = False

        for j in range(i + 1, n):
            bj = bars[j]
            mins = (bj["dt_utc"] - t0).total_seconds() / 60.0
            if mins > 31.0:
                break
            opt_ret = round((((float(bj["close"]) - c0) / c0) * 100.0) * eff_beta, 2)
            if mins <= 15.5:
                mfe_15 = opt_ret if mfe_15 is None else max(mfe_15, opt_ret)
                mae_15 = opt_ret if mae_15 is None else min(mae_15, opt_ret)
            mfe_30 = opt_ret if mfe_30 is None else max(mfe_30, opt_ret)
            mae_30 = opt_ret if mae_30 is None else min(mae_30, opt_ret)

            if not seen_35 and not seen_neg5:
                if opt_ret >= 3.5:
                    seen_35 = True
                    hit_win_before_loss = True
                elif opt_ret <= -5.0:
                    seen_neg5 = True
                    hit_win_before_loss = False

            if ret_5m is None and mins >= 4.5:
                ret_5m = opt_ret
            if ret_10m is None and mins >= 9.5:
                ret_10m = opt_ret
            if ret_15m is None and mins >= 14.5:
                ret_15m = opt_ret
            if ret_30m is None and mins >= 28.5:
                ret_30m = opt_ret

        if hit_win_before_loss is None and mfe_30 is not None:
            # Never hit +3.5% nor -5.0% within 30m: classify by primary 15m/30m outcome
            ref_r = ret_15m if ret_15m is not None else (ret_10m if ret_10m is not None else (ret_5m if ret_5m is not None else mfe_30))
            hit_win_before_loss = bool(ref_r is not None and ref_r > 0)

        immediate_red = bool(
            mfe_15 is not None
            and mae_15 is not None
            and mfe_15 < 3.0
            and mae_15 <= -3.0
        )

        # Track minimum RSI within past 1..10 bars for fast lookback gating
        prev_rsis = []
        for k in range(1, min(11, i + 1)):
            rk = bars[i - k].get("rsi")
            dk = (t0 - bars[i - k]["dt_utc"]).total_seconds() / 60.0
            if rk is not None and dk <= 10.5:
                prev_rsis.append((round(dk, 1), float(rk)))

        item = dict(b)
        item.update(
            {
                "ret_5m": ret_5m,
                "ret_10m": ret_10m,
                "ret_15m": ret_15m,
                "ret_30m": ret_30m,
                "mfe_15m": round(mfe_15, 2) if mfe_15 is not None else None,
                "mae_15m": round(mae_15, 2) if mae_15 is not None else None,
                "mfe_30m": round(mfe_30, 2) if mfe_30 is not None else None,
                "mae_30m": round(mae_30, 2) if mae_30 is not None else None,
                "hit_win_before_loss": hit_win_before_loss,
                "immediate_red": immediate_red,
                "prev_rsis": prev_rsis,
            }
        )
        enriched.append(item)
    return enriched


def _evaluate_bar_under_buy_params(bar: dict, params: dict, allowed_forecasts: set[str]) -> tuple[bool, str]:
    """Causal replica of OptionBuyer._evaluate_kinematics + QQQ + RSI30D + ET window gates."""
    et_mod = bar.get("et_mod")
    start_m = _hhmm_to_minutes(params.get("entry_window_start_et") or "")
    end_m = _hhmm_to_minutes(params.get("entry_window_end_et") or "")
    if et_mod is not None:
        if start_m is not None and et_mod < start_m:
            return False, f"before_window({params.get('entry_window_start_et')})"
        if end_m is not None and et_mod > end_m:
            return False, f"after_window({params.get('entry_window_end_et')})"

    rsi = bar.get("rsi")
    if rsi is None or not math.isfinite(float(rsi)):
        return False, "rsi_unavailable"
    rsi = float(rsi)

    rsi_low = float(params.get("rsi_low") or 35.0)
    lb_mins = int(params.get("oversold_lookback_minutes") or 0)
    bounce_cap = max(rsi_low, float(params.get("bounce_rsi_max") or 45.0))
    used_lookback = False

    if rsi <= rsi_low:
        pass
    elif lb_mins > 0 and rsi <= bounce_cap:
        prev_rsis = bar.get("prev_rsis") or []
        lb_ok = any(d_m <= lb_mins + 0.1 and r_p <= rsi_low for d_m, r_p in prev_rsis)
        if not lb_ok:
            return False, f"rsi>{rsi_low:g}(no_dip_in_{lb_mins}m)"
        used_lookback = True
    else:
        return False, f"rsi>{rsi_low:g}"

    v = bar.get("v")
    a = bar.get("a")
    entry_mode = str(params.get("entry_mode") or "kinematics_forecast").strip().lower()
    req_pos_v = bool(params.get("require_positive_velocity"))
    req_proj = bool(params.get("require_projection_alignment"))

    if entry_mode == "rsi_ex_ante":
        if used_lookback:
            if v is None or float(v) <= 0:
                return False, "bounce_v<=0"
        if req_pos_v:
            if v is None or float(v) <= 0:
                return False, "v<=0"
        elif v is not None and a is not None and float(v) < 0 and float(a) <= 0:
            return False, "accel_drop(v<0,a<=0)"
    else:
        if v is None or a is None:
            return False, "kinematics_unavailable"
        vf = float(v)
        af = float(a)
        if used_lookback and vf <= 0:
            return False, "bounce_v<=0"
        if req_pos_v and vf <= 0:
            return False, "v<=0"
        must_pos = req_pos_v or used_lookback
        fc = str(bar.get("forecast") or "").lower()
        cr = str(bar.get("crossover") or "none").lower()
        trig = (
            (vf > 0 and af > 0)
            or (not must_pos and vf < 0 and af > 0)
            or (cr in {"leading_bullish", "confirmed_bullish"} and af >= 0 and (not must_pos or vf > 0))
            or (fc in allowed_forecasts and af > 0 and (not must_pos or vf > 0))
        )
        if not trig:
            return False, f"kinematics_unfavorable(v={vf:+.3f},a={af:+.3f})"
        if req_proj and bar.get("projected_delta") is not None and float(bar["projected_delta"]) <= 0:
            return False, "proj_delta<=0"

    if params.get("nasdaq_must_be_positive"):
        nq_pos = bar.get("nasdaq_is_positive")
        if nq_pos is not True:
            return False, "qqq_not_positive"

    if params.get("rsi_30d_enabled"):
        r30 = bar.get("rsi_30d")
        r30_min = float(params.get("rsi_30d_min") or 30.0)
        if r30 is None or float(r30) <= r30_min:
            return False, f"rsi_30d<={r30_min:g}"

    return True, "qualified"


def _aggregate_cohort_stats(items: list[dict], label: str, key: str = "") -> dict:
    """Compute standardized return/win/MFE/MAE telemetry over a cohort of forward-scored bars."""
    n = len(items)
    if n == 0:
        return {
            "key": key or label,
            "label": label,
            "count": 0,
            "win_rate_pct": 0.0,
            "immediate_red_pct": 0.0,
            "avg_ret_5m_pct": 0.0,
            "avg_ret_10m_pct": 0.0,
            "avg_ret_15m_pct": 0.0,
            "avg_ret_30m_pct": 0.0,
            "avg_mfe_30m_pct": 0.0,
            "avg_mae_30m_pct": 0.0,
        }

    def _avg(field):
        vals = [float(x[field]) for x in items if x.get(field) is not None and math.isfinite(float(x[field]))]
        return round(sum(vals) / len(vals), 2) if vals else 0.0

    win_items = [x for x in items if x.get("hit_win_before_loss") is not None]
    wins = sum(1 for x in win_items if x["hit_win_before_loss"])
    im_items = [x for x in items if x.get("mfe_15m") is not None]
    im_red = sum(1 for x in im_items if x.get("immediate_red"))

    return {
        "key": key or label,
        "label": label,
        "count": n,
        "win_rate_pct": round((wins / len(win_items)) * 100.0, 1) if win_items else 0.0,
        "immediate_red_pct": round((im_red / len(im_items)) * 100.0, 1) if im_items else 0.0,
        "avg_ret_5m_pct": _avg("ret_5m"),
        "avg_ret_10m_pct": _avg("ret_10m"),
        "avg_ret_15m_pct": _avg("ret_15m"),
        "avg_ret_30m_pct": _avg("ret_30m"),
        "avg_mfe_30m_pct": _avg("mfe_30m"),
        "avg_mae_30m_pct": _avg("mae_30m"),
    }


def _dedupe_signals_with_cooldown(bars: list[dict], cooldown_mins: int = 15) -> list[dict]:
    """Deduplicate consecutive minute signals per (date, symbol) honoring buy cooldown."""
    kept = []
    last_by_key: dict[tuple[str, str], datetime] = {}
    for b in bars:
        k = (b["et_date"], b["symbol"])
        prev_dt = last_by_key.get(k)
        if prev_dt is not None and (b["dt_utc"] - prev_dt).total_seconds() < cooldown_mins * 60:
            continue
        last_by_key[k] = b["dt_utc"]
        kept.append(b)
    return kept


def _score_buy_candidate(
    all_bars: list[dict],
    params: dict,
    allowed_forecasts: set[str],
    cooldown_mins: int,
    exec_trade_bars: list[dict],
) -> dict:
    """Evaluate a candidate buy parameter config across minute-summary bars & executed trades."""
    raw_matches = [
        b
        for b in all_bars
        if _evaluate_bar_under_buy_params(b, params, allowed_forecasts)[0]
    ]
    sigs = _dedupe_signals_with_cooldown(raw_matches, cooldown_mins=cooldown_mins)
    sig_eval = [s for s in sigs if s.get("mfe_15m") is not None]
    stats = _aggregate_cohort_stats(sig_eval, "Candidate")

    # Audit against real executed trades in range
    kept_pnl = 0.0
    prevented_losses = 0
    prevented_loss_dollars = 0.0
    kept_count = 0
    for tr in exec_trade_bars:
        bar_m = tr.get("entry_bar")
        pnl_d = float(tr.get("actual_pnl_dollars") or 0.0)
        ok = True
        if bar_m is not None:
            ok, _ = _evaluate_bar_under_buy_params(bar_m, params, allowed_forecasts)
        if ok:
            kept_count += 1
            kept_pnl += pnl_d
        else:
            if pnl_d < 0:
                prevented_losses += 1
                prevented_loss_dollars += abs(pnl_d)

    # Risk-adjusted expectancy score
    n_sig = len(sig_eval)
    exp_15 = stats["avg_ret_15m_pct"]
    win_p = stats["win_rate_pct"]
    im_red_p = stats["immediate_red_pct"]
    score = (
        (exp_15 * 4.0)
        + ((win_p - 50.0) * 0.45)
        - (im_red_p * 0.50)
        + (prevented_loss_dollars * 0.03)
    )
    return {
        "params": dict(params),
        "raw_matches": len(raw_matches),
        "signals_count": n_sig,
        "stats": stats,
        "kept_exec_trades": kept_count,
        "kept_exec_pnl_dollars": round(kept_pnl, 2),
        "prevented_losses": prevented_losses,
        "prevented_loss_dollars": round(prevented_loss_dollars, 2),
        "score": round(score, 3),
    }


def _find_nearest_bar(day_sym_bars: list[dict], target_dt: datetime, max_sec: float = 95.0) -> Optional[dict]:
    best = None
    best_diff = max_sec
    for b in day_sym_bars:
        diff = abs((b["dt_utc"] - target_dt).total_seconds())
        if diff <= best_diff:
            best_diff = diff
            best = b
    return best


def analyze_buy_side(
    *,
    coordinator=None,
    date_str: str = "",
    from_date_str: str = "",
    to_date_str: str = "",
) -> dict:
    """Analyze buy-side signal quality from logs/minute-summary-*.jsonl & executed trades."""
    today_d = datetime.now(MARKET_TZ).date()

    def _parse_d(raw: str, name: str) -> Optional[date]:
        s = str(raw or "").strip()
        if not s:
            return None
        try:
            return date.fromisoformat(s)
        except ValueError as exc:
            raise ValueError(f"Invalid {name} date {s!r}; expected YYYY-MM-DD.") from exc

    single_d = _parse_d(date_str, "date")
    f_d = _parse_d(from_date_str, "from")
    t_d = _parse_d(to_date_str, "to")
    if f_d is None and t_d is None:
        start_d = single_d or today_d
        end_d = single_d or today_d
    else:
        start_d = f_d or t_d or today_d
        end_d = t_d or f_d or start_d
    if start_d > end_d:
        start_d, end_d = end_d, start_d

    bars_by_day_sym, raw_files = _load_rich_minute_summary_bars()
    kin_index = _load_minute_summary_kinematics_index()

    # Gather executed closed trades for empirical beta, trade audit & date range bounds
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    closed_pool = []
    if oh is not None:
        with oh._lock:
            closed_pool = [dict(c) for c in (oh.closed_contracts or []) if isinstance(c, dict)]

    # Compute available dates across BOTH minute-summary files and closed trades
    ms_dates = sorted({d_iso for (d_iso, _sym) in bars_by_day_sym.keys()})
    by_same_day = {}
    min_d = None
    max_d = None
    closed_with_days = []
    for c in closed_pool:
        if c.get("dry_run"):
            continue
        b_dt = _opt_parse_utc(c.get("purchased_at_utc"))
        s_dt = _opt_parse_utc(c.get("sold_at_utc"))
        if b_dt is None:
            continue
        b_day = as_utc(b_dt).astimezone(MARKET_TZ).date()
        s_day = as_utc(s_dt).astimezone(MARKET_TZ).date() if s_dt else b_day
        closed_with_days.append((c, b_day, s_day))
        min_d = b_day if (min_d is None or b_day < min_d) else min_d
        max_d = s_day if (max_d is None or s_day > max_d) else max_d
        if b_day == s_day:
            by_same_day.setdefault(b_day.isoformat(), []).append(c)

    if ms_dates:
        ms_min = date.fromisoformat(ms_dates[0])
        ms_max = date.fromisoformat(ms_dates[-1])
        min_d = ms_min if (min_d is None or ms_min < min_d) else min_d
        max_d = ms_max if (max_d is None or ms_max > max_d) else max_d

    available_dates = []
    for dk in sorted(set(list(by_same_day.keys()) + ms_dates), reverse=True):
        day_tr = by_same_day.get(dk, [])
        tot_p = sum(float(x.get("total_pnl_dollars") or 0.0) for x in day_tr)
        available_dates.append({
            "date": dk,
            "trade_count": len(day_tr),
            "actual_pnl_dollars": round(tot_p, 2),
        })

    # Filter closed trades inside [start_d, end_d] and compute empirical option beta
    range_trades = [
        (rec, b_d, s_d)
        for rec, b_d, s_d in closed_with_days
        if b_d >= start_d and s_d <= end_d
    ]
    range_trades.sort(key=lambda item: str(item[0].get("purchased_at_utc") or ""))

    emp_betas = []
    for rec, _, _ in closed_with_days:
        b_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
        s_dt = _opt_parse_utc(rec.get("sold_at_utc"))
        first_m = minute_utc(as_utc(b_dt)).isoformat() if b_dt else None
        last_m = minute_utc(as_utc(s_dt)).isoformat() if s_dt else None
        und_u = str(rec.get("underlying") or "").strip().upper()
        k0 = kin_index.get((first_m, und_u)) if (first_m and und_u) else None
        k1 = kin_index.get((last_m, und_u)) if (last_m and und_u) else None
        c0 = _opt_safe_float(k0.get("close"), None) if isinstance(k0, dict) else None
        c1 = _opt_safe_float(k1.get("close"), None) if isinstance(k1, dict) else None
        if c0 is not None and c1 is not None and c0 > 0:
            stk_ret = abs((c1 - c0) / c0) * 100.0
            opt_ret = abs(float(rec.get("total_pnl_pct") or 0.0))
            if stk_ret >= 0.15 and opt_ret > 0.5:
                emp_betas.append(opt_ret / stk_ret)
    eff_beta = (
        round(min(14.0, max(6.0, sum(emp_betas) / len(emp_betas))), 2)
        if emp_betas
        else _DEFAULT_OPTION_BETA
    )

    # Enrich minute-summary bars in [start_d, end_d] with causal forward horizons
    all_bars: list[dict] = []
    days_in_range: set[str] = set()
    syms_in_range: set[str] = set()
    for (d_iso, sym_u), raw_series in sorted(bars_by_day_sym.items()):
        try:
            d_obj = date.fromisoformat(d_iso)
        except ValueError:
            continue
        if not (start_d <= d_obj <= end_d):
            continue
        days_in_range.add(d_iso)
        syms_in_range.add(sym_u)
        all_bars.extend(_compute_forward_outcomes_for_series(raw_series, eff_beta))
    all_bars.sort(key=lambda b: (b["dt_utc"], b["symbol"]))

    # Current baseline [general] + [option_buyer] configuration
    allowed_forecasts = set(
        str(x).strip().lower()
        for x in (_cfg.OPTION_BUY_ALLOWED_FORECASTS or ("bullish_reversal", "bullish_continuation", "bullish_momentum"))
        if str(x).strip()
    )
    cooldown_mins = max(1, int(_cfg.OPTION_BUY_COOLDOWN_MINUTES or 15))
    baseline_params = {
        "rsi_low": float(_cfg.OPTION_CHAIN_RSI_LOW or 35.0),
        "entry_mode": str(_cfg.OPTION_BUY_ENTRY_MODE or "kinematics_forecast").strip().lower(),
        "require_positive_velocity": bool(_cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY),
        "require_projection_alignment": bool(_cfg.OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT),
        "oversold_lookback_minutes": int(_cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES or 0),
        "bounce_rsi_max": float(_cfg.OPTION_BUY_BOUNCE_RSI_MAX or 45.0),
        "nasdaq_must_be_positive": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
        "rsi_30d_enabled": bool(_cfg.RSI_30D_ENABLED),
        "rsi_30d_min": float(_cfg.RSI_30D_MIN or 30.0),
        "entry_window_start_et": str(_cfg.OPTION_BUY_ENTRY_WINDOW_START_ET or "").strip(),
        "entry_window_end_et": str(_cfg.OPTION_BUY_ENTRY_WINDOW_END_ET or "").strip(),
    }

    # Build executed-trade audit pairs linked to exact entry minute-summary snapshots
    enriched_bars_by_day_sym: dict[tuple[str, str], list[dict]] = {}
    for b in all_bars:
        enriched_bars_by_day_sym.setdefault((b["et_date"], b["symbol"]), []).append(b)

    exec_audit_items = []
    for rec, b_d, _ in range_trades:
        sym_u = str(rec.get("underlying") or "").strip().upper()
        b_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
        day_iso = b_d.isoformat()
        matched_bar = None
        if b_dt is not None:
            matched_bar = _find_nearest_bar(
                enriched_bars_by_day_sym.get((day_iso, sym_u), []),
                as_utc(b_dt),
                max_sec=95.0,
            )
        # Fallback: construct partial entry bar from trade record pre_entry_history if minute-summary missed it
        if matched_bar is None and b_dt is not None:
            pre_hist = rec.get("pre_entry_history") or []
            entry_h = pre_hist[-1] if (isinstance(pre_hist, list) and pre_hist) else None
            b_et = as_utc(b_dt).astimezone(MARKET_TZ)
            k_entry = kin_index.get((minute_utc(as_utc(b_dt)).isoformat(), sym_u)) or {}
            nq_entry = kin_index.get((minute_utc(as_utc(b_dt)).isoformat(), "__NASDAQ__")) or {}
            rsi_fb = _opt_safe_float(rec.get("entry_rsi") or (entry_h or {}).get("rsi") or k_entry.get("rsi"), None)
            v_fb = _opt_safe_float((entry_h or {}).get("v") or k_entry.get("v"), None)
            a_fb = _opt_safe_float((entry_h or {}).get("a") or k_entry.get("a"), None)
            r30_fb = _opt_safe_float(rec.get("entry_rsi_30d") or k_entry.get("rsi_30d"), None)
            if rsi_fb is not None or v_fb is not None:
                matched_bar = {
                    "min_iso": minute_utc(as_utc(b_dt)).isoformat(),
                    "dt_utc": as_utc(b_dt),
                    "et_date": day_iso,
                    "et_hhmm": b_et.strftime("%H:%M"),
                    "et_mod": b_et.hour * 60 + b_et.minute,
                    "symbol": sym_u,
                    "provider": "log_fallback",
                    "close": _opt_safe_float(k_entry.get("close"), 0.0) or 0.0,
                    "rsi": rsi_fb,
                    "rsi_30d": r30_fb,
                    "v": v_fb,
                    "a": a_fb,
                    "projected_delta": None,
                    "forecast": str(k_entry.get("forecast_direction") or "neutral").lower(),
                    "crossover": "none",
                    "regime": str(k_entry.get("regime") or "neutral").lower(),
                    "nasdaq_is_positive": nq_entry.get("is_positive") if isinstance(nq_entry, dict) else k_entry.get("nasdaq_is_positive"),
                    "nasdaq_diff_pct": nq_entry.get("diff_pct") if isinstance(nq_entry, dict) else k_entry.get("nasdaq_diff_pct"),
                    "prev_rsis": [],
                }

        # Peak MFE during real hold
        ep = float(rec.get("entry_price") or 0.0)
        act_pct = float(rec.get("total_pnl_pct") or 0.0)
        act_dol = float(rec.get("total_pnl_dollars") or 0.0)
        peak_mfe = act_pct
        for h in rec.get("history") or []:
            px_h = _opt_safe_float((h or {}).get("price"), None)
            if ep > 0 and px_h is not None and px_h > 0:
                peak_mfe = max(peak_mfe, ((px_h - ep) / ep) * 100.0)
        if ep > 0 and rec.get("exit_price"):
            peak_mfe = max(peak_mfe, act_pct)

        exec_audit_items.append({
            "trade_id": rec.get("trade_id"),
            "contract": rec.get("contract") or "--",
            "symbol": sym_u,
            "purchased_at_utc": rec.get("purchased_at_utc"),
            "sold_at_utc": rec.get("sold_at_utc"),
            "et_date": day_iso,
            "et_hhmm": as_utc(b_dt).astimezone(MARKET_TZ).strftime("%H:%M") if b_dt else "--",
            "actual_pnl_pct": round(act_pct, 2),
            "actual_pnl_dollars": round(act_dol, 2),
            "peak_mfe_pct": round(peak_mfe, 2),
            "reason": str(rec.get("reason") or "--"),
            "entry_bar": matched_bar,
        })

    # Score baseline config
    base_res = _score_buy_candidate(all_bars, baseline_params, allowed_forecasts, cooldown_mins, exec_audit_items)
    base_n = base_res["signals_count"]

    # Coordinate + structured grid search over candidate buy-side gates
    best_res = base_res
    top_candidates = [base_res]
    seen_keys = {json.dumps(baseline_params, sort_keys=True)}

    if all_bars:
        min_support = max(3, int(round(max(base_n, 4) * 0.25))) if base_n >= 4 else 1

        def _try_cand(cand_p: dict):
            k = json.dumps(cand_p, sort_keys=True)
            if k in seen_keys:
                return
            seen_keys.add(k)
            r = _score_buy_candidate(all_bars, cand_p, allowed_forecasts, cooldown_mins, exec_audit_items)
            if r["signals_count"] >= min_support:
                top_candidates.append(r)

        # Stage 1: Evaluate targeted presets + coordinate search around baseline
        rsi_choices = sorted({26.0, 28.0, 30.0, 32.0, 35.0, float(baseline_params["rsi_low"])})
        win_choices = [
            (baseline_params["entry_window_start_et"], baseline_params["entry_window_end_et"]),
            ("", ""),
            ("09:45", "15:30"),
            ("09:50", "15:15"),
            ("10:00", "15:00"),
        ]
        r30_choices = [
            (baseline_params["rsi_30d_enabled"], baseline_params["rsi_30d_min"]),
            (False, 30.0),
            (True, 30.0),
            (True, 35.0),
            (True, 40.0),
        ]

        # Seed combinations of key entry gates
        for rl in rsi_choices:
            for req_v in (True, False):
                for nq_pos in (True, False):
                    for mode in ("kinematics_forecast", "rsi_ex_ante"):
                        cand = dict(baseline_params)
                        cand["rsi_low"] = rl
                        cand["require_positive_velocity"] = req_v
                        cand["nasdaq_must_be_positive"] = nq_pos
                        cand["entry_mode"] = mode
                        _try_cand(cand)

        # Pick top 4 seeds and refine lookback, projection, rsi_30d, and ET time window
        ranked_seeds = sorted(top_candidates, key=lambda x: x["score"], reverse=True)[:4]
        for seed in ranked_seeds:
            sp = seed["params"]
            for lb in (0, 2, 3, 5):
                for req_p in (True, False):
                    for w_s, w_e in win_choices:
                        for r30_on, r30_min in r30_choices:
                            cand = dict(sp)
                            cand["oversold_lookback_minutes"] = lb
                            cand["require_projection_alignment"] = req_p
                            cand["entry_window_start_et"] = w_s
                            cand["entry_window_end_et"] = w_e
                            cand["rsi_30d_enabled"] = r30_on
                            cand["rsi_30d_min"] = r30_min
                            _try_cand(cand)

        top_candidates.sort(key=lambda x: (x["score"], x["stats"]["avg_ret_15m_pct"], x["signals_count"]), reverse=True)
        # Only adopt a different config if it strictly improves score over baseline by meaningful margin
        if top_candidates and (top_candidates[0]["score"] - base_res["score"] > 0.25):
            best_res = top_candidates[0]

    opt_params = best_res["params"]

    # Compute changed_parms + copyable INI snippet
    changed_parms = []
    ini_general = []
    ini_buyer = []
    for k, sec, ini_key, impact in _BUY_PARM_META:
        orig_v = baseline_params[k]
        rec_v = opt_params[k]
        if orig_v == rec_v:
            continue
        changed_parms.append({
            "key": k,
            "section": sec,
            "ini_key": ini_key,
            "original": orig_v,
            "recommended": rec_v,
            "reason": impact,
        })
        fmt_rec = str(rec_v).lower() if isinstance(rec_v, bool) else str(rec_v)
        fmt_orig = str(orig_v).lower() if isinstance(orig_v, bool) else str(orig_v)
        line = f"{ini_key} = {fmt_rec}  ; was {fmt_orig}"
        if sec == "general":
            ini_general.append(line)
        else:
            ini_buyer.append(line)

    snippet_parts = []
    if ini_general:
        snippet_parts.append("[general]\n" + "\n".join(ini_general))
    if ini_buyer:
        snippet_parts.append("[option_buyer]\n" + "\n".join(ini_buyer))
    changed_ini_snippet = "\n\n".join(snippet_parts)

    # Candidate RSI universe for feature attribution & Signal Map scatter (RSI <= max(45, rsi_low + 10))
    cand_rsi_cap = max(45.0, float(baseline_params["rsi_low"]) + 10.0)
    cand_bars = [
        b
        for b in all_bars
        if b.get("rsi") is not None and float(b["rsi"]) <= cand_rsi_cap and b.get("mfe_15m") is not None
    ]
    # Also dedupe on 5m cooldown for attribution so sustained drifts don't dominate a bucket 30x
    cand_cohorts = _dedupe_signals_with_cooldown(cand_bars, cooldown_mins=5)

    # Attribution tables
    def _build_dim_table(items: list[dict], buckets: list[tuple[str, str, callable]]) -> list[dict]:
        rows = []
        for b_key, b_lbl, pred in buckets:
            sub = [x for x in items if pred(x)]
            st = _aggregate_cohort_stats(sub, b_lbl, key=b_key)
            rows.append(st)
        return rows

    by_regime = _build_dim_table(cand_cohorts, [
        ("accelerating_bullish", "Accel Bullish (v>0, a>0)", lambda x: x.get("regime") == "accelerating_bullish"),
        ("decelerating_bullish", "Decel Bullish (v>0, a<=0)", lambda x: x.get("regime") == "decelerating_bullish"),
        ("decelerating_bearish", "Decel Bearish (v<0, a>0 Bottom)", lambda x: x.get("regime") == "decelerating_bearish"),
        ("accelerating_bearish", "Accel Bearish (Falling Knife)", lambda x: x.get("regime") == "accelerating_bearish"),
        ("neutral", "Neutral / Flat", lambda x: x.get("regime") not in {"accelerating_bullish", "decelerating_bullish", "decelerating_bearish", "accelerating_bearish"}),
    ])

    by_forecast = _build_dim_table(cand_cohorts, [
        ("bullish_reversal", "Bullish Reversal", lambda x: x.get("forecast") == "bullish_reversal"),
        ("bullish_continuation", "Bullish Continuation", lambda x: x.get("forecast") == "bullish_continuation"),
        ("bullish_momentum", "Bullish Momentum", lambda x: x.get("forecast") == "bullish_momentum"),
        ("cross_bullish", "Bullish Crossover", lambda x: x.get("crossover") in {"leading_bullish", "confirmed_bullish"}),
        ("bearish_or_neutral", "Bearish / Neutral Forecast", lambda x: x.get("forecast") not in {"bullish_reversal", "bullish_continuation", "bullish_momentum"}),
    ])

    by_time_of_day = _build_dim_table(cand_cohorts, [
        ("09:30-09:45", "09:30-09:45 (Open)", lambda x: 570 <= (x.get("et_mod") or 0) < 585),
        ("09:45-10:30", "09:45-10:30 (AM Drive)", lambda x: 585 <= (x.get("et_mod") or 0) < 630),
        ("10:30-12:00", "10:30-12:00 (Late AM)", lambda x: 630 <= (x.get("et_mod") or 0) < 720),
        ("12:00-14:00", "12:00-14:00 (Midday)", lambda x: 720 <= (x.get("et_mod") or 0) < 840),
        ("14:00-15:15", "14:00-15:15 (Afternoon)", lambda x: 840 <= (x.get("et_mod") or 0) < 915),
        ("15:15-16:00", "15:15-16:00 (Close)", lambda x: 915 <= (x.get("et_mod") or 0) <= 960),
    ])

    by_nasdaq = _build_dim_table(cand_cohorts, [
        ("qqq_pos", "NASDAQ (QQQ) > Prev Close", lambda x: x.get("nasdaq_is_positive") is True),
        ("qqq_neg", "NASDAQ (QQQ) <= Prev Close", lambda x: x.get("nasdaq_is_positive") is False),
        ("qqq_na", "NASDAQ N/A", lambda x: x.get("nasdaq_is_positive") is None),
    ])

    by_rsi_30d = _build_dim_table(cand_cohorts, [
        ("lt_30", "30D RSI < 30", lambda x: x.get("rsi_30d") is not None and float(x["rsi_30d"]) < 30.0),
        ("30_45", "30D RSI 30 - 45", lambda x: x.get("rsi_30d") is not None and 30.0 <= float(x["rsi_30d"]) < 45.0),
        ("45_60", "30D RSI 45 - 60", lambda x: x.get("rsi_30d") is not None and 45.0 <= float(x["rsi_30d"]) < 60.0),
        ("gte_60", "30D RSI >= 60", lambda x: x.get("rsi_30d") is not None and float(x["rsi_30d"]) >= 60.0),
        ("na", "30D RSI N/A", lambda x: x.get("rsi_30d") is None),
    ])

    by_symbol = []
    for sym_u in sorted({x["symbol"] for x in cand_cohorts}):
        sub = [x for x in cand_cohorts if x["symbol"] == sym_u]
        by_symbol.append(_aggregate_cohort_stats(sub, sym_u, key=sym_u))

    # Build Executed Trade Audit rows + Signal Table rows
    exec_audit_rows = []
    for tr in exec_audit_items:
        bm = tr.get("entry_bar")
        if bm is not None:
            b_ok, b_why = _evaluate_bar_under_buy_params(bm, baseline_params, allowed_forecasts)
            o_ok, o_why = _evaluate_bar_under_buy_params(bm, opt_params, allowed_forecasts)
        else:
            b_ok, b_why = True, "no_min_summary"
            o_ok, o_why = True, "no_min_summary"
        exec_audit_rows.append({
            "kind": "executed_trade",
            "trade_id": tr["trade_id"],
            "contract": tr["contract"],
            "symbol": tr["symbol"],
            "et_date": tr["et_date"],
            "et_hhmm": tr["et_hhmm"],
            "rsi": round(float(bm["rsi"]), 2) if (bm and bm.get("rsi") is not None) else None,
            "v": round(float(bm["v"]), 4) if (bm and bm.get("v") is not None) else None,
            "a": round(float(bm["a"]), 4) if (bm and bm.get("a") is not None) else None,
            "rsi_30d": round(float(bm["rsi_30d"]), 2) if (bm and bm.get("rsi_30d") is not None) else None,
            "qqq_positive": bm.get("nasdaq_is_positive") if bm else None,
            "qqq_diff_pct": bm.get("nasdaq_diff_pct") if bm else None,
            "regime": bm.get("regime") if bm else None,
            "forecast": bm.get("forecast") if bm else None,
            "actual_pnl_pct": tr["actual_pnl_pct"],
            "actual_pnl_dollars": tr["actual_pnl_dollars"],
            "peak_mfe_pct": tr["peak_mfe_pct"],
            "reason": tr["reason"],
            "base_pass": b_ok,
            "base_reason": b_why,
            "opt_pass": o_ok,
            "opt_reason": o_why,
        })

    # Qualifying minute-summary signals (deduplicated under baseline & optimal)
    base_sigs_dedup = _dedupe_signals_with_cooldown(
        [b for b in all_bars if _evaluate_bar_under_buy_params(b, baseline_params, allowed_forecasts)[0]],
        cooldown_mins=cooldown_mins,
    )
    opt_sigs_dedup = _dedupe_signals_with_cooldown(
        [b for b in all_bars if _evaluate_bar_under_buy_params(b, opt_params, allowed_forecasts)[0]],
        cooldown_mins=cooldown_mins,
    )
    sig_union_map = {}
    for b in base_sigs_dedup + opt_sigs_dedup:
        sig_union_map[(b["min_iso"], b["symbol"])] = b
    signal_rows = []
    for (_, _), b in sorted(sig_union_map.items(), reverse=True)[:120]:
        b_ok, b_why = _evaluate_bar_under_buy_params(b, baseline_params, allowed_forecasts)
        o_ok, o_why = _evaluate_bar_under_buy_params(b, opt_params, allowed_forecasts)
        signal_rows.append({
            "kind": "minute_signal",
            "min_iso": b["min_iso"],
            "symbol": b["symbol"],
            "et_date": b["et_date"],
            "et_hhmm": b["et_hhmm"],
            "rsi": round(float(b["rsi"]), 2) if b.get("rsi") is not None else None,
            "v": round(float(b["v"]), 4) if b.get("v") is not None else None,
            "a": round(float(b["a"]), 4) if b.get("a") is not None else None,
            "rsi_30d": round(float(b["rsi_30d"]), 2) if b.get("rsi_30d") is not None else None,
            "qqq_positive": b.get("nasdaq_is_positive"),
            "qqq_diff_pct": b.get("nasdaq_diff_pct"),
            "regime": b.get("regime"),
            "forecast": b.get("forecast"),
            "ret_5m": b.get("ret_5m"),
            "ret_10m": b.get("ret_10m"),
            "ret_15m": b.get("ret_15m"),
            "ret_30m": b.get("ret_30m"),
            "mfe_30m": b.get("mfe_30m"),
            "mae_30m": b.get("mae_30m"),
            "hit_win_before_loss": b.get("hit_win_before_loss"),
            "immediate_red": b.get("immediate_red"),
            "base_pass": b_ok,
            "base_reason": b_why,
            "opt_pass": o_ok,
            "opt_reason": o_why,
        })

    # Scatter plot points (sampled candidate oversold bars + all executed trade markers)
    sampled_cands = cand_cohorts
    if len(sampled_cands) > 420:
        stride = max(1, len(sampled_cands) // 420)
        sampled_cands = sampled_cands[::stride][:420]

    scatter_points = []
    for b in sampled_cands:
        b_ok, _ = _evaluate_bar_under_buy_params(b, baseline_params, allowed_forecasts)
        o_ok, _ = _evaluate_bar_under_buy_params(b, opt_params, allowed_forecasts)
        outcome = "winner" if b.get("hit_win_before_loss") else ("immediate_red" if b.get("immediate_red") else "mixed")
        scatter_points.append({
            "kind": "candidate_bar",
            "symbol": b["symbol"],
            "et_date": b["et_date"],
            "et_hhmm": b["et_hhmm"],
            "rsi": round(float(b["rsi"]), 2) if b.get("rsi") is not None else None,
            "v": round(float(b["v"]), 4) if b.get("v") is not None else 0.0,
            "a": round(float(b["a"]), 4) if b.get("a") is not None else None,
            "rsi_30d": round(float(b["rsi_30d"]), 2) if b.get("rsi_30d") is not None else None,
            "qqq_positive": b.get("nasdaq_is_positive"),
            "regime": b.get("regime"),
            "ret_15m": b.get("ret_15m"),
            "mfe_30m": b.get("mfe_30m"),
            "mae_30m": b.get("mae_30m"),
            "outcome": outcome,
            "base_pass": b_ok,
            "opt_pass": o_ok,
        })

    for er in exec_audit_rows:
        if er["rsi"] is None and er["v"] is None:
            continue
        scatter_points.append({
            "kind": "executed_trade",
            "contract": er["contract"],
            "symbol": er["symbol"],
            "et_date": er["et_date"],
            "et_hhmm": er["et_hhmm"],
            "rsi": er["rsi"] if er["rsi"] is not None else 35.0,
            "v": er["v"] if er["v"] is not None else 0.0,
            "a": er["a"],
            "rsi_30d": er["rsi_30d"],
            "qqq_positive": er["qqq_positive"],
            "regime": er["regime"],
            "actual_pnl_pct": er["actual_pnl_pct"],
            "actual_pnl_dollars": er["actual_pnl_dollars"],
            "peak_mfe_pct": er["peak_mfe_pct"],
            "outcome": "winner" if er["actual_pnl_pct"] > 0 else "loser",
            "base_pass": er["base_pass"],
            "opt_pass": er["opt_pass"],
            "opt_reason": er["opt_reason"],
        })

    # Top candidates summary (up to 6 unique configs)
    top_candidates_out = []
    for rk, cand in enumerate(top_candidates[:6], start=1):
        cp = cand["params"]
        top_candidates_out.append({
            "rank": rk,
            "rsi_low": cp["rsi_low"],
            "entry_mode": cp["entry_mode"],
            "require_positive_velocity": cp["require_positive_velocity"],
            "require_projection_alignment": cp["require_projection_alignment"],
            "oversold_lookback_minutes": cp["oversold_lookback_minutes"],
            "nasdaq_must_be_positive": cp["nasdaq_must_be_positive"],
            "rsi_30d_enabled": cp["rsi_30d_enabled"],
            "rsi_30d_min": cp["rsi_30d_min"],
            "entry_window": f"{cp['entry_window_start_et'] or '09:30'}-{cp['entry_window_end_et'] or '16:00'}",
            "signals_count": cand["signals_count"],
            "win_rate_pct": cand["stats"]["win_rate_pct"],
            "immediate_red_pct": cand["stats"]["immediate_red_pct"],
            "avg_ret_15m_pct": cand["stats"]["avg_ret_15m_pct"],
            "avg_mfe_30m_pct": cand["stats"]["avg_mfe_30m_pct"],
            "prevented_losses": cand["prevented_losses"],
            "prevented_loss_dollars": cand["prevented_loss_dollars"],
            "score": cand["score"],
        })

    exec_actual_pnl = round(sum(x["actual_pnl_dollars"] for x in exec_audit_rows), 2)
    exec_wins = sum(1 for x in exec_audit_rows if x["actual_pnl_pct"] > 0)
    exec_unarmed = sum(1 for x in exec_audit_rows if x["actual_pnl_pct"] <= 0 and x["peak_mfe_pct"] < 3.5)

    return {
        "from_date": start_d.isoformat(),
        "to_date": end_d.isoformat(),
        "is_range": bool(start_d != end_d),
        "available_dates": available_dates,
        "overall_date_bounds": {
            "min_date": min_d.isoformat() if min_d is not None else None,
            "max_date": max_d.isoformat() if max_d is not None else None,
            "total_closed_trades": len(closed_with_days),
        },
        "summary": {
            "minute_summary_files": raw_files,
            "bars_scanned": len(all_bars),
            "candidate_bars_count": len(cand_cohorts),
            "days_covered": len(days_in_range),
            "symbols_covered": sorted(syms_in_range),
            "empirical_option_beta": eff_beta,
            "baseline_signals_count": base_res["signals_count"],
            "baseline_win_rate_pct": base_res["stats"]["win_rate_pct"],
            "baseline_immediate_red_pct": base_res["stats"]["immediate_red_pct"],
            "baseline_avg_ret_15m_pct": base_res["stats"]["avg_ret_15m_pct"],
            "baseline_avg_mfe_30m_pct": base_res["stats"]["avg_mfe_30m_pct"],
            "baseline_avg_mae_30m_pct": base_res["stats"]["avg_mae_30m_pct"],
            "optimal_signals_count": best_res["signals_count"],
            "optimal_win_rate_pct": best_res["stats"]["win_rate_pct"],
            "optimal_immediate_red_pct": best_res["stats"]["immediate_red_pct"],
            "optimal_avg_ret_15m_pct": best_res["stats"]["avg_ret_15m_pct"],
            "optimal_avg_mfe_30m_pct": best_res["stats"]["avg_mfe_30m_pct"],
            "optimal_avg_mae_30m_pct": best_res["stats"]["avg_mae_30m_pct"],
            "exec_trades_count": len(exec_audit_rows),
            "exec_wins_count": exec_wins,
            "exec_unarmed_loss_count": exec_unarmed,
            "exec_actual_pnl_dollars": exec_actual_pnl,
            "opt_kept_exec_trades": best_res["kept_exec_trades"],
            "opt_kept_exec_pnl_dollars": best_res["kept_exec_pnl_dollars"],
            "opt_prevented_losses": best_res["prevented_losses"],
            "opt_prevented_loss_dollars": best_res["prevented_loss_dollars"],
        },
        "baseline_config": baseline_params,
        "optimal_config": opt_params,
        "changed_parms": changed_parms,
        "changed_ini_snippet": changed_ini_snippet,
        "top_candidates": top_candidates_out,
        "attribution": {
            "by_regime": by_regime,
            "by_forecast": by_forecast,
            "by_time_of_day": by_time_of_day,
            "by_nasdaq": by_nasdaq,
            "by_rsi_30d": by_rsi_30d,
            "by_symbol": by_symbol,
        },
        "scatter_points": scatter_points,
        "exec_audit_rows": exec_audit_rows,
        "signal_rows": signal_rows,
    }
