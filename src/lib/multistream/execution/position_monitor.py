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
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

_OCC_SIMPLE_RE = re.compile(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$")
_OCC_DETAIL_RE = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")

from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    build_trading_client,
    diagnose_trading_client_config,
)
from lib.multistream.config import (
    _normalize_dynamic_rules_mode,
    _provider_priority_score,
)
from lib.multistream.http_pool import http_request_bytes
from lib.multistream.occ_utils import (
    _is_option_contract_symbol,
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
    regular_session,
)
from lib.multistream.execution.contract_selector import (
    _assign_chain_otm_ranks,
    _calculate_budget_scaled_qty,
    _compute_max_single_contract_budget,
    _select_ex_ante_option_contract,
)
from lib.multistream.execution.dynamic_rules import (
    _evaluate_dynamic_contract_rules,
    _replay_dynamic_exit_rules_timeline,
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


# Dynamic exit rule evaluator & causal timeline replay live in
# lib/multistream/execution/dynamic_rules.py (re-exported above).
# Chart capture, broker routing, dashboard & feature toggle defaults live in lib/multistream/config.py
# TradingView payload validators live in lib/multistream/engine/tradingview_webhook.py.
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
    headers = {
        "APCA-API-KEY-ID": api_key,
        "APCA-API-SECRET-KEY": api_secret,
        "Accept": "application/json",
        "User-Agent": "JBOA-RSI/1.0",
    }
    _, raw_bytes, _ = http_request_bytes(
        "GET", url, headers=headers, timeout=float(timeout)
    )
    raw_body = raw_bytes.decode("utf-8", errors="replace")
    data = json.loads(raw_body)
    if not isinstance(data, dict):
        return None
    base_val = _opt_safe_float(data.get("base_value"), None)
    eq_list = data.get("equity") or []
    ts_list = data.get("timestamp") or []
    if base_val is None or base_val <= 0:
        for eq_item in eq_list:
            ev = _opt_safe_float(eq_item, None)
            if ev is not None and ev > 0:
                base_val = ev
                break
    daily_equity_by_date = {}
    for ts_item, eq_item in zip(ts_list, eq_list):
        ev = _opt_safe_float(eq_item, None)
        ts_num = _opt_safe_float(ts_item, None)
        if ev is not None and ev > 0 and ts_num is not None and ts_num > 0:
            try:
                d_et = datetime.fromtimestamp(ts_num, tz=timezone.utc).astimezone(MARKET_TZ).date().isoformat()
                daily_equity_by_date[d_et] = round(ev, 2)
            except Exception:
                pass
    return {
        "base_value": round(base_val, 2) if (base_val is not None and base_val > 0) else None,
        "daily_equity_by_date": daily_equity_by_date,
        "timeframe": data.get("timeframe"),
        "fetched_utc": datetime.now(timezone.utc).isoformat(),
    }


_POS_SNAPSHOT_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})(?:,\d+)?\s+\w+\s+POSITIONS_SNAPSHOT\s+(.*)$"
)
_OPT_POS_LINE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})(?:,\d+)?\s+\w+\s+OPTION_POSITION\s+(.*)$"
)


def _baseline_key(kind, prov, acct_num, date_str):
    return f"{kind}|{prov}|{acct_num or 'default'}|{date_str}"


def _baseline_get(baseline_map, kind, prov, acct_num, date_str, default=None):
    if baseline_map is None:
        return default
    acct = acct_num or "default"
    s_key = _baseline_key(kind, prov, acct, date_str)
    if s_key in baseline_map:
        return baseline_map[s_key]
    if acct != "default":
        d_key = _baseline_key(kind, prov, "default", date_str)
        if d_key in baseline_map:
            return baseline_map[d_key]
    t_key = (prov, acct, date_str) if kind == "base" else (kind, prov, acct, date_str)
    if t_key in baseline_map:
        return baseline_map[t_key]
    return default


def _baseline_set(baseline_map, kind, prov, acct_num, date_str, val):
    if baseline_map is None:
        return
    baseline_map[_baseline_key(kind, prov, acct_num or "default", date_str)] = val


def _parse_kv_fields(tail):
    out = {}
    for tok in str(tail or "").split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def _resolve_prior_option_mark(sym, et_today, coordinator=None, open_opt_marks=None):
    """Return (prior_day_or_premarket_close_price, source) for a carried option."""
    if isinstance(open_opt_marks, dict):
        m_val = _opt_safe_float(open_opt_marks.get(sym), None)
        if m_val is not None and m_val > 0:
            return round(m_val, 4), "premarket_log_mark"

    if coordinator is None or not hasattr(coordinator, "option_history"):
        return None, None
    oh = coordinator.option_history
    best_prev_dt = None
    best_prev_px = None
    earliest_pre_dt = None
    earliest_pre_px = None
    try:
        with oh._lock:
            entry = oh.open_contracts.get(sym)
            if not isinstance(entry, dict):
                return None, None
            p_dt = _opt_parse_utc(entry.get("purchased_at_utc") or entry.get("purchased_minute_utc"))
            purchased_before_today = (
                p_dt is not None and p_dt.astimezone(MARKET_TZ).date() < et_today
            )
            pts = list(entry.get("history") or []) + list(entry.get("fast_history") or [])
            for pt in pts:
                if not isinstance(pt, dict) or pt.get("pre_entry"):
                    continue
                px = _opt_safe_float(pt.get("price"), None)
                if px is None or px <= 0:
                    continue
                t_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc"))
                if t_dt is None:
                    continue
                et_dt = t_dt.astimezone(MARKET_TZ)
                et_d = et_dt.date()
                if et_d < et_today:
                    if best_prev_dt is None or et_dt >= best_prev_dt:
                        best_prev_dt = et_dt
                        best_prev_px = px
                elif (
                    et_d == et_today
                    and purchased_before_today
                    and (et_dt.hour < 9 or (et_dt.hour == 9 and et_dt.minute < 30))
                    and str(pt.get("source") or "") in {"live_poll", "position_log", "order_fill"}
                ):
                    if earliest_pre_dt is None or et_dt < earliest_pre_dt:
                        earliest_pre_dt = et_dt
                        earliest_pre_px = px
    except Exception:
        return None, None

    if best_prev_px is not None:
        return round(best_prev_px, 4), "option_history_prev_day"
    if earliest_pre_px is not None:
        return round(earliest_pre_px, 4), "option_history_pre_market"
    return None, None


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

    # Closed / open / filled option activity for Today (US/Eastern)
    closed_realized_pl = 0.0
    closed_cost_basis = 0.0
    closed_today_pl = 0.0
    today_closed_count = 0
    overnight_closed_today = 0
    today_fill_count = 0
    bought_today_syms = set()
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
                    if rec.get("dry_run"):
                        continue
                    p_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
                    s_dt = _opt_parse_utc(rec.get("sold_at_utc"))
                    if p_dt is not None and p_dt.astimezone(MARKET_TZ).date() == et_today:
                        today_fill_count += 1
                    if s_dt is not None and s_dt.astimezone(MARKET_TZ).date() == et_today:
                        today_closed_count += 1
                        today_fill_count += 1
                        closed_today_pl += (
                            _opt_safe_float(rec.get("total_pnl_dollars"), 0.0) or 0.0
                        )
                        if p_dt is None or p_dt.astimezone(MARKET_TZ).date() < et_today:
                            overnight_closed_today += 1
                for sym_o, rec_o in list(coordinator.option_history.open_contracts.items()):
                    if not isinstance(rec_o, dict) or rec_o.get("dry_run"):
                        continue
                    p_dt = _opt_parse_utc(
                        rec_o.get("purchased_at_utc") or rec_o.get("purchased_minute_utc")
                    )
                    if p_dt is not None and p_dt.astimezone(MARKET_TZ).date() == et_today:
                        today_fill_count += 1
                        bought_today_syms.add(str(sym_o or "").strip().upper())
                for fo in list(coordinator.option_history.filled_orders_history):
                    if not isinstance(fo, dict) or fo.get("dry_run"):
                        continue
                    f_dt = _opt_parse_utc(
                        fo.get("executed_at_utc") or fo.get("filled_at_utc") or fo.get("minute_utc")
                    )
                    if f_dt is not None and f_dt.astimezone(MARKET_TZ).date() == et_today:
                        today_fill_count += 1
                        if str(fo.get("side") or "").strip().lower() == "buy" and fo.get("contract"):
                            bought_today_syms.add(str(fo.get("contract") or "").strip().upper())
            closed_today_pl = round(closed_today_pl, 2)
        except Exception:
            pass

    open_opt_marks = _baseline_get(day_baseline_map, "open_opt_marks", prov, acct_num, et_today.isoformat(), None)
    intraday_pl_vals = []
    intraday_pl_corrupt = False
    equity_pos_count = 0
    option_pos_count = 0
    for p in pos_list:
        p_sym = str(
            (p.get("symbol") if isinstance(p, dict) else getattr(p, "symbol", "")) or ""
        ).strip().upper()
        p_ac = p.get("asset_class") if isinstance(p, dict) else getattr(p, "asset_class", None)
        is_opt_pos = _is_option_contract_symbol(p_sym, p_ac)
        if is_opt_pos:
            option_pos_count += 1
        else:
            equity_pos_count += 1
        mv = abs(_extract_account_field_num(p, "market_value", default=0.0) or 0.0)
        cb = abs(_extract_account_field_num(p, "cost_basis", default=0.0) or 0.0)
        pos_qty = _extract_account_field_num(p, "qty", default=0.0) or 0.0
        pos_invested += mv if mv > 0 else cb
        open_unrealized_pl += (
            _extract_account_field_num(p, "unrealized_pl", default=0.0) or 0.0
        )
        open_cost_basis += cb
        ipl = _extract_account_field_num(p, "unrealized_intraday_pl", default=None)
        lastday_p = _extract_account_field_num(p, "lastday_price", default=None)
        if (
            is_opt_pos
            and p_sym not in bought_today_syms
            and pos_qty > 0
            and mv > 0
        ):
            prior_mark, _ = _resolve_prior_option_mark(
                p_sym, et_today, coordinator=coordinator, open_opt_marks=open_opt_marks
            )
            if (
                prior_mark is not None
                and prior_mark > 0
                and (lastday_p is None or lastday_p <= 0 or abs(prior_mark - lastday_p) > 0.005)
            ):
                ipl = round(mv - (prior_mark * pos_qty * 100.0), 2)
        if ipl is not None:
            # Guard against carried-over options whose broker lastday_price reset to 0 (causing ipl == full mv)
            if (
                is_opt_pos
                and p_sym not in bought_today_syms
                and mv > 1.0
                and abs(ipl - mv) <= 0.05
                and (lastday_p is None or lastday_p <= 0.0)
            ):
                intraday_pl_corrupt = True
            else:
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

    # Determine if US equity/options market is closed for today's active session:
    # (weekend, NYSE holiday via broker clock, pre-04:00 ET reset, or pre-09:30 ET when holding no equities & 0 trades today).
    now_et = poll_dt.astimezone(MARKET_TZ)
    clk_open_flag = None
    clk_next_open = None
    if market_clock is not None:
        try:
            clk_open_flag = bool(
                market_clock.get("is_open")
                if isinstance(market_clock, dict)
                else getattr(market_clock, "is_open", False)
            )
            clk_next_open = (
                market_clock.get("next_open")
                if isinstance(market_clock, dict)
                else getattr(market_clock, "next_open", None)
            )
        except Exception:
            clk_open_flag = None
            clk_next_open = None

    closed_day_reason = None
    if now_et.weekday() >= 5:
        closed_day_reason = "weekend"
    elif now_et.hour < 4:
        closed_day_reason = "pre_session_reset"
    elif clk_open_flag is False and clk_next_open is not None and now_et.hour < 16:
        try:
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
    if (
        closed_day_reason is None
        and clk_open_flag is not True
        and (now_et.hour < 9 or (now_et.hour == 9 and now_et.minute < 30))
        and equity_pos_count == 0
        and today_fill_count == 0
        and closed_today_pl == 0.0
    ):
        closed_day_reason = "pre_market_options"

    # Today's P/L (broker equity delta with stale overnight last_equity guard -> day gain + intraday -> intraday/baseline)
    today_pl = None
    today_pl_pct = None
    today_pl_source = "unavailable"
    last_session_pl = None
    last_session_pl_pct = None
    last_equity = _extract_account_field_num(account, "last_equity", default=None)
    et_today_str = et_today.isoformat()
    base_key = (prov, acct_num or "default", et_today_str)
    stale_key = ("stale_last_equity", prov, acct_num or "default", et_today_str)

    # Record clean start-of-day baseline & option marks whenever pre-market options session is observed
    # (options do not trade before 09:30 ET; equity == prior closing value when no equities or fills exist).
    if closed_day_reason == "pre_market_options" and equity > 0 and day_baseline_map is not None:
        _baseline_set(day_baseline_map, "open_baseline", prov, acct_num, et_today_str, round(equity, 2))
        cur_opt_marks = {}
        for p in pos_list:
            p_sym = str(
                (p.get("symbol") if isinstance(p, dict) else getattr(p, "symbol", "")) or ""
            ).strip().upper()
            p_ac = p.get("asset_class") if isinstance(p, dict) else getattr(p, "asset_class", None)
            if p_sym and _is_option_contract_symbol(p_sym, p_ac):
                cp = _extract_account_field_num(p, "current_price", default=None)
                if cp is not None and cp > 0:
                    cur_opt_marks[p_sym] = round(cp, 4)
        if cur_opt_marks:
            _baseline_set(day_baseline_map, "open_opt_marks", prov, acct_num, et_today_str, cur_opt_marks)

    open_baseline_eq = _opt_safe_float(
        _baseline_get(day_baseline_map, "open_baseline", prov, acct_num, et_today_str, None),
        None,
    )
    if (
        (open_baseline_eq is None or open_baseline_eq <= 0)
        and isinstance(portfolio_history, dict)
        and isinstance(portfolio_history.get("daily_equity_by_date"), dict)
    ):
        prior_dates = sorted(
            d for d in portfolio_history["daily_equity_by_date"].keys() if d < et_today_str
        )
        if prior_dates:
            pf_prev_eq = _opt_safe_float(portfolio_history["daily_equity_by_date"].get(prior_dates[-1]), None)
            # Only adopt portfolio_history previous-day close if it reconciles reasonably (not missing carried MV)
            if (
                pf_prev_eq is not None
                and pf_prev_eq > 0
                and (
                    today_fill_count > 0
                    or equity_pos_count > 0
                    or abs((equity - pf_prev_eq) - sum(intraday_pl_vals)) <= max(50.0, 0.25 * max(balance_invested, 100.0))
                )
            ):
                open_baseline_eq = round(pf_prev_eq, 2)

    if last_equity is not None and last_equity > 0:
        raw_sess_pl = round(equity - last_equity, 2)
        raw_sess_pct = round((raw_sess_pl / last_equity) * 100.0, 2)
        has_complete_intraday = (
            not intraday_pl_corrupt
            and len(intraday_pl_vals) == len(pos_list)
        )
        expected_today_pl = (
            round(closed_today_pl + sum(intraday_pl_vals), 2)
            if has_complete_intraday
            else None
        )
        # Detect Alpaca Paper overnight rollover bug where last_equity omits carried option market_value
        # or disagrees with pre-market/prior-day open_baseline_eq.
        can_audit_last_eq = (
            overnight_closed_today == 0
            and (equity_pos_count == 0 or (today_fill_count == 0 and today_closed_count == 0))
        )
        is_stale_last_equity = False
        if (
            can_audit_last_eq
            and expected_today_pl is not None
            and abs(raw_sess_pl - expected_today_pl) > max(25.0, 0.25 * max(balance_invested, 100.0))
        ):
            is_stale_last_equity = True
        elif (
            can_audit_last_eq
            and open_baseline_eq is not None
            and open_baseline_eq > 0
            and abs(raw_sess_pl - (equity - open_baseline_eq)) > max(25.0, 0.25 * max(balance_invested, 100.0))
        ):
            is_stale_last_equity = True
        elif (
            can_audit_last_eq
            and balance_invested > 25.0
            and today_fill_count == 0
            and today_closed_count == 0
            and equity_pos_count == 0
            and abs(raw_sess_pl - balance_invested) <= max(25.0, 0.25 * balance_invested)
        ):
            is_stale_last_equity = True
        elif (
            day_baseline_map is not None
            and stale_key in day_baseline_map
            and abs(last_equity - day_baseline_map[stale_key]) > 5.0
        ):
            is_stale_last_equity = True

        if not is_stale_last_equity:
            last_session_pl = raw_sess_pl
            last_session_pl_pct = raw_sess_pct

        if closed_day_reason and closed_today_pl == 0.0:
            if is_stale_last_equity and day_baseline_map is not None and equity > 0:
                day_baseline_map.setdefault(stale_key, equity)
            today_pl = 0.0
            today_pl_pct = 0.0
            today_pl_source = closed_day_reason
        elif is_stale_last_equity:
            if open_baseline_eq is not None and open_baseline_eq > 0 and equity > 0:
                today_pl = round(equity - open_baseline_eq, 2)
                if day_baseline_map is not None:
                    day_baseline_map[stale_key] = round(open_baseline_eq, 2)
                today_pl_pct = round((today_pl / open_baseline_eq) * 100.0, 2)
                today_pl_source = "open_baseline"
            elif expected_today_pl is not None and (today_fill_count == 0 and today_closed_count == 0):
                today_pl = expected_today_pl
                prior_eq = equity - today_pl
                if day_baseline_map is not None and prior_eq > 0:
                    day_baseline_map[stale_key] = round(prior_eq, 2)
                today_pl_pct = (
                    round((today_pl / prior_eq) * 100.0, 2) if prior_eq > 0 else 0.0
                )
                today_pl_source = "positions_intraday"
            elif day_baseline_map is not None and stale_key in day_baseline_map and equity > 0:
                base_eq = day_baseline_map[stale_key]
                today_pl = round(equity - base_eq, 2)
                today_pl_pct = (
                    round((today_pl / base_eq) * 100.0, 2) if base_eq > 0 else 0.0
                )
                today_pl_source = "session_baseline"
            elif expected_today_pl is not None:
                today_pl = expected_today_pl
                prior_eq = equity - today_pl
                today_pl_pct = (
                    round((today_pl / prior_eq) * 100.0, 2) if prior_eq > 0 else 0.0
                )
                today_pl_source = "positions_intraday"
            elif day_baseline_map is not None and equity > 0:
                day_baseline_map.setdefault(stale_key, equity)
                base_eq = day_baseline_map[stale_key]
                today_pl = round(equity - base_eq, 2)
                today_pl_pct = (
                    round((today_pl / base_eq) * 100.0, 2) if base_eq > 0 else 0.0
                )
                today_pl_source = "session_baseline"
            else:
                today_pl = 0.0
                today_pl_pct = 0.0
                today_pl_source = "session_baseline"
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
        elif open_baseline_eq is not None and open_baseline_eq > 0 and equity > 0:
            today_pl = round(equity - open_baseline_eq, 2)
            today_pl_pct = round((today_pl / open_baseline_eq) * 100.0, 2)
            today_pl_source = "open_baseline"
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


# Budget-scaled qty, OTM rank assignment, and ex-ante contract selector live in
# lib/multistream/execution/contract_selector.py (re-exported above).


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
        self.last_status = "disabled" if self.client is None else "uninitialized"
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
        self.active_poll_interval_seconds = self.poll_interval_seconds
        self.fast_poll_active = False
        self.next_poll_utc = (
            self._next_poll_target_utc(
                datetime.now(UTC), self.poll_interval_seconds
            ).isoformat()
            if self.client is not None
            else None
        )
        self.account_snapshot = None
        self._last_account_obj = None
        self._last_account_fetched_mono = 0.0
        self._metadata_refresh_requested = False
        self._portfolio_history_inflight = False
        self._day_equity_baselines = {}
        self._baseline_persisted_sig = None
        self._load_day_baselines()
        self._portfolio_history_cache = None
        self._portfolio_history_fetched_mono = 0.0
        self._market_clock_cache = None
        self._market_clock_fetched_mono = 0.0
        self._last_logged_minute = None
        self._last_logged_sig = None
        self.on_positions_callback = None
        self._wake_event = None
        self._event_loop = None

    def _baseline_path(self):
        if self.transaction_provider == "tastytrade":
            env = str(_cfg.TASTYTRADE_TRANSACTION_ENV or "sandbox").strip().lower()
            slug = f"tastytrade_{'prod' if env == 'live' else env}"
        else:
            slug = "alpaca_paper" if _cfg.ALPACA_PAPER else "alpaca"
        return Path(_cfg.LOG_ROOT) / f"account_day_baseline_{slug}.json"

    def _load_day_baselines(self):
        """Restore saved daily equity & pre-market option baselines, plus bootstrap from recent POSITIONS logs."""
        try:
            p = self._baseline_path()
            if p.exists():
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k, v in raw.items():
                        if isinstance(k, str):
                            self._day_equity_baselines[k] = v
        except Exception:
            pass
        self._bootstrap_baselines_from_position_logs()

    def _bootstrap_baselines_from_position_logs(self):
        """Recover today's pre-09:30 ET equity/marks or prior-day EOD snapshot from local POSITIONS logs."""
        prov = self.transaction_provider
        et_today = datetime.now(UTC).astimezone(MARKET_TZ).date()
        et_today_str = et_today.isoformat()
        if any(
            isinstance(k, str) and k.startswith(f"open_baseline|{prov}|") and k.endswith(f"|{et_today_str}")
            for k in self._day_equity_baselines.keys()
        ):
            return
        pos_dir = Path(_cfg.LOG_ROOT) / "positions"
        if not pos_dir.exists():
            return
        try:
            log_tz = ZoneInfo(str(_cfg.DISPLAY_TZ_IANA or "America/New_York"))
        except Exception:
            log_tz = timezone.utc

        prefix = f"{prov.upper()}-POSITIONS-"
        files = sorted(
            (f for f in pos_dir.iterdir() if f.is_file() and f.name.startswith(prefix) and f.name.endswith(".log")),
            key=lambda f: f.stat().st_mtime,
            reverse=True,
        )[:25]
        if not files:
            return

        pre_best_dt = None
        pre_best_snap = None
        pre_best_opts = {}
        prev_best_dt = None
        prev_best_snap = None
        prev_best_opts = {}

        for fp in files:
            try:
                text = fp.read_text(encoding="utf-8", errors="replace")
            except Exception:
                continue
            cur_snap_dt = None
            cur_snap_kind = None
            for line in text.splitlines():
                m_s = _POS_SNAPSHOT_RE.match(line)
                if m_s:
                    cur_snap_kind = None
                    try:
                        naive_dt = datetime.strptime(m_s.group(1), "%Y-%m-%d %H:%M:%S")
                        et_dt = naive_dt.replace(tzinfo=log_tz).astimezone(MARKET_TZ)
                    except Exception:
                        continue
                    kv = _parse_kv_fields(m_s.group(2))
                    if str(kv.get("provider") or "").strip().lower() != prov:
                        continue
                    eq = _opt_safe_float(kv.get("equity"), None)
                    if eq is None or eq <= 0:
                        continue
                    tot_pos = int(_opt_safe_float(kv.get("positions"), 0) or 0)
                    opt_pos = int(_opt_safe_float(kv.get("options"), 0) or 0)
                    acct = str(kv.get("account") or "").strip() or "default"
                    et_d = et_dt.date()
                    if (
                        et_d == et_today
                        and tot_pos == opt_pos
                        and (et_dt.hour < 9 or (et_dt.hour == 9 and et_dt.minute < 30))
                    ):
                        if pre_best_dt is None or et_dt >= pre_best_dt:
                            pre_best_dt = et_dt
                            pre_best_snap = (acct, round(eq, 2))
                            pre_best_opts = {}
                            cur_snap_kind = "pre"
                            cur_snap_dt = et_dt
                    elif et_d < et_today:
                        if prev_best_dt is None or et_dt >= prev_best_dt:
                            prev_best_dt = et_dt
                            prev_best_snap = (acct, round(eq, 2))
                            prev_best_opts = {}
                            cur_snap_kind = "prev"
                            cur_snap_dt = et_dt
                    continue
                m_o = _OPT_POS_LINE_RE.match(line)
                if m_o and cur_snap_kind in {"pre", "prev"} and cur_snap_dt is not None:
                    kv_o = _parse_kv_fields(m_o.group(2))
                    sym = str(kv_o.get("symbol") or "").strip().upper()
                    cpx = _opt_safe_float(kv_o.get("current_price"), None)
                    if sym and cpx is not None and cpx > 0:
                        if cur_snap_kind == "pre":
                            pre_best_opts[sym] = round(cpx, 4)
                        else:
                            prev_best_opts[sym] = round(cpx, 4)

        chosen_snap = pre_best_snap or prev_best_snap
        chosen_opts = pre_best_opts if pre_best_snap else prev_best_opts
        if chosen_snap:
            acct, eq_val = chosen_snap
            _baseline_set(self._day_equity_baselines, "open_baseline", prov, acct, et_today_str, eq_val)
            if chosen_opts:
                _baseline_set(self._day_equity_baselines, "open_opt_marks", prov, acct, et_today_str, chosen_opts)
            self._persist_day_baselines()

    def _persist_day_baselines(self):
        try:
            serializable = {
                str(k): v
                for k, v in (self._day_equity_baselines or {}).items()
                if isinstance(k, str)
            }
            payload = json.dumps(serializable, sort_keys=True)
            if payload == self._baseline_persisted_sig:
                return
            p = self._baseline_path()
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(payload, encoding="utf-8")
            self._baseline_persisted_sig = payload
        except Exception:
            pass

    def notify_trade_activity(self):
        """Wake the monitor loop early after a buy/sell order is submitted."""
        self._metadata_refresh_requested = True
        evt = self._wake_event
        if evt is None:
            return
        try:
            running = asyncio.get_running_loop()
            if running is self._event_loop:
                evt.set()
                return
        except RuntimeError:
            pass
        if self._event_loop is not None and not self._event_loop.is_closed():
            self._event_loop.call_soon_threadsafe(evt.set)

    def _refresh_portfolio_history_bg(self):
        """Refresh Alpaca portfolio/history asynchronously so its 8s timeout never stalls fast polls."""
        if self._portfolio_history_inflight:
            return
        self._portfolio_history_inflight = True

        def _worker():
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
            finally:
                self._portfolio_history_inflight = False

        threading.Thread(
            target=_worker,
            name="alpaca-portfolio-history",
            daemon=True,
        ).start()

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
        return bool(_OCC_SIMPLE_RE.match(str(sym).strip().upper()))

    def _format_option(self, position):
        """Format an Alpaca option position into key=value log fields."""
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

        occ = _OCC_DETAIL_RE.match(sym.upper())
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
        """Fetch positions + account and log the snapshot (blocking).

        Positions are fetched FIRST so the shared coordinator cache and the
        OptionSeller fast P/L exit callback receive fresh quotes immediately
        without waiting for get_account(), portfolio history, or disk snapshots.
        """
        self.last_status = "polling"
        t0 = time.monotonic()
        positions = list(self.client.get_all_positions() or [])
        poll_now_dt = datetime.now(timezone.utc)
        options = [p for p in positions if self._is_option(p)]
        equities = [p for p in positions if not self._is_option(p)]

        if self.coordinator is not None and hasattr(
            self.coordinator, "update_shared_positions"
        ):
            self.coordinator.update_shared_positions(positions)

        if (
            callable(self.on_positions_callback)
            and positions
            and (options or not _cfg.OPTIONS_ONLY)
        ):
            try:
                self.on_positions_callback(positions, poll_now_dt)
            except Exception as cb_exc:
                self.logger.warning(
                    "POSITION_MONITOR_FAST_CALLBACK_WARN error_type=%s detail=%s",
                    type(cb_exc).__name__,
                    cb_exc,
                )

        now_mono = time.monotonic()
        self.poll_interval_seconds = max(
            5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or 15))
        )
        open_cadence = int(_cfg.OPTION_OPEN_POSITION_POLL_SECONDS or 0)
        has_monitored_pos = bool(options) if _cfg.OPTIONS_ONLY else bool(positions)
        is_fast_open_mode = (
            open_cadence > 0
            and open_cadence < self.poll_interval_seconds
            and has_monitored_pos
            and regular_session(minute_utc(poll_now_dt))
        )
        self.fast_poll_active = bool(is_fast_open_mode)
        self.active_poll_interval_seconds = (
            max(2, min(60, int(open_cadence)))
            if is_fast_open_mode
            else self.poll_interval_seconds
        )
        fast_open_tick = (
            is_fast_open_mode
            and self._last_account_obj is not None
            and not self._metadata_refresh_requested
            and (now_mono - self._last_account_fetched_mono) < float(self.poll_interval_seconds)
        )
        if fast_open_tick:
            account = self._last_account_obj
        else:
            account = self.client.get_account()
            self._last_account_obj = account
            self._last_account_fetched_mono = now_mono
            self._metadata_refresh_requested = False

        self.position_count = len(positions)
        self.equity_count = len(equities)
        self.option_count = len(options)
        self.last_poll_utc = poll_now_dt.isoformat()
        self.poll_count += 1

        if self.coordinator is not None and hasattr(self.coordinator, "option_history"):
            self.coordinator.option_history.record_positions_snapshot(
                positions, timestamp=self.last_poll_utc
            )

        # Refresh Alpaca portfolio history (5m cache, non-blocking background thread)
        # and broker market clock (60s cache, skipped on fast open-position ticks)
        if self.transaction_provider == "alpaca" and not fast_open_tick:
            if (
                self._portfolio_history_cache is None
                or (now_mono - self._portfolio_history_fetched_mono) >= 300.0
            ):
                self._portfolio_history_fetched_mono = now_mono
                self._refresh_portfolio_history_bg()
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
            self._persist_day_baselines()
            if self.coordinator is not None and hasattr(self.coordinator, "option_history"):
                acct_val = (self.account_snapshot or {}).get("account_number")
                if acct_val and acct_val != "--":
                    self.coordinator.option_history.sync_account_number(acct_val)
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
        self._event_loop = asyncio.get_running_loop()
        self._wake_event = asyncio.Event()
        poll_sec = max(5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or 15)))
        open_poll_sec = int(_cfg.OPTION_OPEN_POSITION_POLL_SECONDS or 0)
        self.logger.info(
            "POSITION_MONITOR_START cadence=%ds open_position_cadence=%ds",
            poll_sec,
            open_poll_sec,
        )
        logging.info(
            "POSITION_MONITOR_START provider=POSITIONS cadence=%ds open_position_cadence=%ds log=%s",
            poll_sec,
            open_poll_sec,
            self.logger.handlers[0].baseFilename if self.logger.handlers else "n/a",
        )
        while True:
            self._wake_event.clear()
            pre_now = datetime.now(UTC)
            pre_cadence = max(
                5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or poll_sec or 15))
            )
            cur_next_dt = _opt_parse_utc(self.next_poll_utc) if self.next_poll_utc else None
            if cur_next_dt is None or cur_next_dt <= pre_now:
                self.next_poll_utc = self._next_poll_target_utc(
                    pre_now, pre_cadence
                ).isoformat()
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
            now = datetime.now(UTC)
            base_cadence = max(
                5, min(60, int(_cfg.OPTION_POSITION_POLL_SECONDS or 15))
            )
            self.poll_interval_seconds = base_cadence
            open_cadence = int(_cfg.OPTION_OPEN_POSITION_POLL_SECONDS or 0)
            has_monitored_pos = (
                self.option_count > 0
                if _cfg.OPTIONS_ONLY
                else self.position_count > 0
            )
            if (
                open_cadence > 0
                and has_monitored_pos
                and regular_session(minute_utc(now))
            ):
                wait_s = max(2.0, min(60.0, float(open_cadence)))
                self.active_poll_interval_seconds = max(
                    2, min(60, int(round(wait_s)))
                )
                self.fast_poll_active = True
            else:
                target = self._next_poll_target_utc(
                    now, _cfg.OPTION_POSITION_POLL_SECONDS
                )
                wait_s = max(1.0, (target - now).total_seconds())
                self.active_poll_interval_seconds = base_cadence
                self.fast_poll_active = False
            self.next_poll_utc = (now + timedelta(seconds=wait_s)).isoformat()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=wait_s)
            except asyncio.TimeoutError:
                pass


# Backwards-compatible alias for external scripts importing legacy class name
AlpacaPositionMonitor = PositionMonitor
