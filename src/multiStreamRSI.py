"""Multi-provider RSI with a dedicated-thread TRADINGVIEW webhook receiver.

Python 3.12 recommended.
Dependencies: aiohttp, alpaca-py, Flask, yfinance, pandas, pandas-market-calendars,
tzdata, and the existing project-local lib.utils.JsonIniParser.
Uses NYSE calendar holidays and early closes. Summary minute keys use UTC.
One JSON summary per regular-session minute per provider in a dedicated JSONL log.
Each symbol record includes 1-minute velocity and acceleration metrics for both RSI
and Price (rsi_velocity, rsi_acceleration, price_velocity, price_velocity_pct,
price_acceleration, plus multi-period 3m momentum and a kinematics regime classifier:
accelerating_bullish, decelerating_bullish, accelerating_bearish, decelerating_bearish).
Late data cannot change emitted summaries or RSI state. Historical warmup is best effort.
RSI state rolls over across sessions and is seeded at startup with the last
RSI_WARMUP_SESSIONS prior sessions (default 5) so Wilder averages converge like
TradingView's continuous-history RSI. Set RSI_WARMUP_SESSIONS=0 to skip the
startup backfill; per-session cold resets return only if state is not carried.
TradingView sends a consolidated 1m closed-bar multi-symbol batch payload
(`rsi_batch`) once per minute with explicit bar_start and per-symbol RSI/price.
TradingView webhook RSI values are classified as signals: rsi <=
OPTION_CHAIN_RSI_LOW (default 35) is the BUY signal and rsi >=
OPTION_CHAIN_RSI_HIGH (default 65) is the SELL signal. Each signal triggers
option-chain collection via lib.getOptionsContracts; the full clean payload is
written to logs/optionchains/ with provider, symbol, BUY/SELL signal, RSI and
timestamp in the filename. Every option-chain log line and each TRADINGVIEW
minute-summary record carries the signal label and kinematics metrics.
A PositionMonitor thread polls the configured broker account's positions every minute,
writes them to its own log file under logs/positions/ and prints each current
option position.
Deduplication is in-memory only and does not survive process restarts.
Provider startup is controlled exclusively by [market_signal_providers] NAME.enabled in lib/parms.ini.
load_settings populates module globals selected and required; disabled providers
are not instantiated or included in minute summaries.
"""

import argparse
import asyncio
import base64
import configparser
import hashlib
import inspect
import ipaddress
import json
import logging
import math
import errno
import os
import queue
import re
import secrets
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib

from dataclasses import dataclass
from datetime import datetime, timedelta, time as clock_time, timezone
from functools import lru_cache
import hmac
import pandas_market_calendars as mcal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple
from uuid import uuid4
from zoneinfo import ZoneInfo

import aiohttp
import pandas as pd
import yfinance as yf
from alpaca.common.enums import Sort
from alpaca.data.enums import Adjustment, DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.live import StockDataStream
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame
from lib.utils import JsonIniParser
from lib.getOptionsContracts import get_pruned_option_chain

from lib.multistream.time_utils import (
    DISPLAY_TIMEZONE_SETTING,
    DISPLAY_TZ,
    DISPLAY_TZ_IANA,
    EXTENDED_CLOSE_TIME,
    EXTENDED_OPEN_TIME,
    MARKET_CALENDAR,
    MARKET_TZ,
    MINUTE,
    OPEN_TIME,
    CLOSE_TIME,
    RSI_SESSION_MODE,
    TzFormatter,
    UTC,
    _TIMEZONE_ALIASES,
    _is_within_entry_window_et,
    _opt_parse_utc,
    _parse_et_clock_minutes,
    _reconfigure_logging_timezone,
    _resolve_display_timezone,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    extended_bounds,
    extended_session,
    format_display_iso,
    format_display_ts,
    minute_utc,
    next_session_minute,
    normalized_time,
    parse_local,
    regular_session,
    session_allowed,
    session_bounds,
    set_display_timezone,
    set_rsi_session_mode,
)
from lib.multistream.occ_utils import (
    OPTION_CONTRACT_SYMBOL_RE,
    _OCC_CONTRACT_RE,
    _from_tastytrade_occ,
    _is_option_contract_symbol,
    _is_valid_occ_symbol,
    _opt_safe_float,
    _parse_occ_contract,
    _three_fridays_away,
    _to_dxlink_option_symbol,
    _to_tastytrade_occ,
    positive_price,
)
from lib.multistream.indicators import (
    Bar,
    KINEMATICS_RSI_OVERBOUGHT,
    KINEMATICS_RSI_OVERSOLD,
    KINEMATICS_SMOOTH_METHOD,
    KINEMATICS_SMOOTH_PERIOD,
    MODE,
    MinuteCandidate,
    OPTION_CHAIN_RSI_HIGH,
    OPTION_CHAIN_RSI_LOW,
    RSI_PERIOD,
    SessionRSI,
    classify_kinematic_regime,
    classify_rsi_zone,
    compute_ema,
    compute_hma,
    compute_kinematic_forecast,
    compute_smoothed_series,
    compute_wma,
    configure_indicator_defaults,
    rsi_signal,
    set_default_logger_factory,
)
from lib.multistream.chart_renderer import (
    _FONT_5X7,
    _PngCanvas,
    _fmt_price_val,
    _fmt_signed,
    _parse_bar_label_utc,
    _safe_num,
    _sanitize_ascii_text,
    _wrap_text_lines,
    render_kinematics_chart_png,
)

from lib.multistream.config import (
    ALPACA_PAPER,
    ANALYZE_DAY_ENABLED,
    CHART_CAPTURE_DIR,
    CHART_CAPTURE_ENABLED,
    CHART_CAPTURE_HEIGHT,
    CHART_CAPTURE_HISTORY_BARS,
    CHART_CAPTURE_ONLY_UPDATED,
    CHART_CAPTURE_STALE_AFTER_SECONDS,
    CHART_CAPTURE_WIDTH,
    CHART_CAPTURE_WRITE_LATEST,
    DASHBOARD_AUTH_ENABLED,
    DASHBOARD_HOST,
    DASHBOARD_INACTIVITY_TIMEOUT_MINUTES,
    DASHBOARD_PASSWORD,
    DASHBOARD_PORT,
    DASHBOARD_SESSION_TTL_HOURS,
    DASHBOARD_SSL_AUTO_SELF_SIGNED,
    DASHBOARD_SSL_CERT,
    DASHBOARD_SSL_ENABLED,
    DASHBOARD_SSL_KEY,
    DASHBOARD_SSL_MODE,
    DEFAULT_PROVIDER_PRIORITY,
    EARLY_FINALIZE_MIN_DELAY_SECONDS,
    EARLY_FINALIZE_ON_COMPLETE,
    FEED,
    FINALIZE_GRACE_SECONDS,
    FINDBEST_ENABLED,
    HISTORY_MAX_BARS,
    INSTANCE_OWNER,
    KINEMATICS_HISTORY_MAX_BARS,
    LOG_RAW_EVENTS,
    LOG_ROOT,
    NASDAQ_MUST_BE_POSITIVE,
    NASDAQ_SYMBOL,
    OPTIONS_ONLY,
    OPTION_BUY_ALLOWED_FORECASTS,
    OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING,
    OPTION_BUY_BOUNCE_RSI_MAX,
    OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
    OPTION_BUY_CONTRACT_DELTA_MAX,
    OPTION_BUY_CONTRACT_DELTA_MIN,
    OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
    OPTION_BUY_CONTRACT_MIN_VOLUME,
    OPTION_BUY_CONTRACT_SELECTION_MODE,
    OPTION_BUY_CONTRACT_TARGET_DELTA,
    OPTION_BUY_COOLDOWN_MINUTES,
    OPTION_BUY_DRY_RUN,
    OPTION_BUY_ENABLED,
    OPTION_BUY_ENTRY_MODE,
    OPTION_BUY_ENTRY_WINDOW_END_ET,
    OPTION_BUY_ENTRY_WINDOW_START_ET,
    OPTION_BUY_FETCH_IF_MISSING,
    OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
    OPTION_BUY_LIMIT_AGGRESSION,
    OPTION_BUY_MAX_AGE_SECONDS,
    OPTION_BUY_MAX_BUYS_PER_MINUTE,
    OPTION_BUY_MAX_OPEN_CONTRACTS,
    OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
    OPTION_BUY_MAX_SPREAD_PCT,
    OPTION_BUY_ORDER_TYPE,
    OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
    OPTION_BUY_QTY,
    OPTION_BUY_REQUIRE_POSITIVE_VELOCITY,
    OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT,
    OPTION_BUY_REQUIRE_RIGHT_MATCH,
    OPTION_CHAIN_429_BACKOFF_SECONDS,
    OPTION_CHAIN_INCLUDE_GREEKS,
    OPTION_CHAIN_PACING_SECONDS,
    OPTION_CHAIN_PROVIDER,
    OPTION_CHAIN_RSI_COOLDOWN_SECONDS,
    OPTION_CHAIN_RSI_HIGH,
    OPTION_CHAIN_RSI_LOW,
    OPTION_HISTORY_MAX_BARS,
    OPTION_HISTORY_PRE_ENTRY_MINUTES,
    OPTION_POSITION_POLL_SECONDS,
    OPTION_SELL_ALLOWED_FORECASTS,
    OPTION_SELL_CLOSE_FULL_POSITION,
    OPTION_SELL_COOLDOWN_MINUTES,
    OPTION_SELL_DRY_RUN,
    OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT,
    OPTION_SELL_DYNAMIC_MIN_SAMPLES,
    OPTION_SELL_DYNAMIC_RATCHET_TIERS,
    OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW,
    OPTION_SELL_DYNAMIC_RULES_MODE,
    OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED,
    OPTION_SELL_ENABLED,
    OPTION_SELL_LIMIT_DISCOUNT_PCT,
    OPTION_SELL_MIN_HOLD_MINUTES,
    OPTION_SELL_OPEN_POSITION_CAPTURE_MODE,
    OPTION_SELL_OPTIONS_ONLY,
    OPTION_SELL_ORDER_TYPE,
    OPTION_SELL_PAPER,
    OPTION_SELL_PROFIT_TARGET_ENABLED,
    OPTION_SELL_PROFIT_TARGET_PCT,
    OPTION_SELL_QTY,
    OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT,
    OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
    OPTION_SELL_STOP_LOSS_ENABLED,
    OPTION_SELL_STOP_LOSS_FORCE_MARKET,
    OPTION_SELL_STOP_LOSS_HARD_PCT,
    OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT,
    OPTION_SELL_STOP_LOSS_PCT,
    OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS,
    OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT,
    OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT,
    OPTION_SELL_TRAILING_ACTIVATION_PCT,
    OPTION_SELL_TRAILING_DRAWDOWN_PCT,
    OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY,
    OPTION_SELL_TRAILING_STOP_ENABLED,
    OPTION_TRANSACTION_PROVIDER,
    PROVIDER_PRIORITY,
    QUEUE_LIMIT,
    RSI_30D_ENABLED,
    RSI_30D_MIN,
    RSI_WARMUP_SESSIONS,
    STRIKE_ANALYZER_ENABLED,
    SUMMARY_DELAY_SECONDS,
    SUMMARY_TO_CONSOLE,
    TASTYTRADE_ACCOUNT_NUMBER,
    TASTYTRADE_PROD_ACCOUNT_NUMBER,
    TASTYTRADE_PROD_BASE_URL,
    TASTYTRADE_SANDBOX_ACCOUNT_NUMBER,
    TASTYTRADE_SANDBOX_BASE_URL,
    TASTYTRADE_TRANSACTION_ENV,
    TASTYTRADE_USER_AGENT,
    VALID_OPTION_BUY_CONTRACT_SELECTION_MODES,
    VALID_OPTION_BUY_ENTRY_MODES,
    VALID_OPTION_SELL_DYNAMIC_RULES_MODES,
    VALID_OPTION_SELL_OPEN_POSITION_CAPTURE_MODES,
    WEBHOOK_HOST,
    WEBHOOK_MAX_BYTES,
    WEBHOOK_PORT,
    WEBHOOK_QUEUE_LIMIT,
    WEBHOOK_TOKEN,
    YAHOO_POLL_SECONDS,
    _ACTIVE_PARMS_SNAPSHOT_ID,
    _ACTIVE_PARMS_SNAPSHOT_MEMO,
    _CLI_INI_PATH,
    _CREDENTIAL_INI_SECTIONS,
    _CREDENTIAL_SECTION_SECRET_KEYS,
    _INI_FEATURE_SECTIONS,
    _INI_SECTION_RE,
    _KNOWN_PROVIDERS,
    _PARMS_SNAPSHOT_ID_RE,
    _PARMS_SNAPSHOT_LOCK,
    _SECRET_INI_KEY_SUBSTRINGS,
    _apply_ini_feature_settings,
    _build_redacted_ini_snapshot_payload,
    _capture_active_trade_parms_snapshot,
    _clean_credential_value,
    _extract_cli_ini_arg,
    _get_app_base_dir,
    _get_parms_snapshots_dir,
    _ini_bool,
    _ini_float,
    _ini_int,
    _ini_str,
    _is_compiled_binary,
    _is_secret_ini_key,
    _list_parms_snapshots,
    _load_parms_snapshot_by_id,
    _normalize_dynamic_rules_mode,
    _normalize_open_position_capture_mode,
    _parse_dynamic_ratchet_tiers,
    _parse_ini_text_tolerant,
    _parse_provider_priority,
    _persist_full_parms_snapshot,
    _provider_priority_order,
    _provider_priority_score,
    _read_chart_capture_ini_enabled,
    _read_dashboard_password_from_ini,
    _read_dashboard_port_from_ini,
    _resolve_log_root,
    _sanitize_parms_for_json_ini,
    _strip_ini_value,
    _strip_inline_ini_comment,
    _strip_trailing_json_comment,
    get_default_parms_ini_path,
    load_settings,
    load_tradier_token,
    parse_provider_enabled,
    register_config_mirror,
    required,
    resolve_parms_ini_path,
    selected,
    set_app_root,
    set_app_version,
    set_cli_ini_path,
    sync_config_mirrors,
    update_chart_capture_ini,
)
from lib.multistream.brokers import (
    TastytradeClient,
    _build_tastytrade_quote_client,
    _extract_option_chain_error_message,
    _looks_like_single_option_contract,
    _maybe_parse_json_str,
    _unpack_pruned_option_chain_result,
    build_option_chain_client,
    build_trading_client,
    diagnose_trading_client_config,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.trackers import (
    DailyRsi30Tracker,
    NasdaqMarketTracker,
    OptionContractHistoryTracker,
    _hist_minute_utc,
    set_market_tracker_logger_factory,
)
from lib.multistream.engine import (
    FatalProviderError,
    MinuteCoordinator,
    ProviderRouter,
    TradingviewProvider,
    _normalize_tv_timeframe,
    _parse_tv_bar_start,
    _validate_tradingview_item,
    request_json,
    sanitize_provider_event,
    set_engine_runtime,
    validate_tradingview_payload,
)
from lib.multistream.execution import (
    AlpacaOptionBuyer,
    AlpacaOptionSeller,
    AlpacaPositionMonitor,
    OptionBuyer,
    OptionSeller,
    PositionMonitor,
    RsiOptionChainCollector,
    _assign_chain_otm_ranks,
    _calculate_budget_scaled_qty,
    _compute_max_single_contract_budget,
    _compute_order_total,
    _evaluate_dynamic_contract_rules,
    _extract_account_field_num,
    _extract_analysis_metrics,
    _extract_rsi_30d_metric,
    _fetch_alpaca_portfolio_history,
    _fmt_log_price,
    _fmt_log_total,
    _format_rsi_unavailable_reason,
    _has_complete_kinematics,
    _has_finite_field,
    _is_no_quote_market_rejection,
    _kinematics_entry_rank,
    _replay_dynamic_exit_rules_timeline,
    _select_best_kinematics_entry,
    _select_ex_ante_option_contract,
    extract_account_snapshot,
    set_execution_runtime,
)

# Semantic version: major.minor.build — increment build on every multiStreamRSI.py edit;
# change major/minor only when explicitly requested.
APP_VERSION = "0.1.47"
RUN_ID = datetime.now().strftime("%Y%m%d-%H%M%S-%f") + "-" + uuid4().hex[:8]
set_app_version(APP_VERSION)
if not _is_compiled_binary():
    set_app_root(Path(__file__).resolve().parent)
register_config_mirror(globals())

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
_reconfigure_logging_timezone()


def make_logger(provider, symbol):
    logger = logging.getLogger(f"rsi.{RUN_ID}.{provider}.{symbol}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if logger.handlers:
        return logger
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in symbol)
    directory = LOG_ROOT / provider.lower()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{safe}-{provider}-{RUN_ID}.log"
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(TzFormatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    logging.info("%s %s log: %s", provider, symbol, path)
    return logger


set_default_logger_factory(make_logger)
set_market_tracker_logger_factory(make_logger)

# History and position-poll defaults live in lib/multistream/config.py

# FatalProviderError, request_json, and sanitize_provider_event live in
# lib/multistream/engine/providers.py.

def make_summary_logger():
    logger = logging.getLogger(f"rsi.{RUN_ID}.minute_summary")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        LOG_ROOT.mkdir(parents=True, exist_ok=True)
        path = LOG_ROOT / f"minute-summary-{RUN_ID}.jsonl"
        handler = logging.FileHandler(path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        if SUMMARY_TO_CONSOLE:
            console = logging.StreamHandler()
            console.setFormatter(logging.Formatter("%(message)s"))
            logger.addHandler(console)
        logging.info("MINUTE_SUMMARY_FILE %s", path)
    return logger


# Active provider instances and tasks across the engine (shared with execution layer)
PROVIDER_REGISTRY = {}

set_engine_runtime(
    run_id=RUN_ID,
    logger_factory=make_logger,
    summary_logger_factory=make_summary_logger,
    contract_details_extractor=OptionBuyer._extract_contract_details,
)
set_execution_runtime(
    logger_factory=make_logger,
    provider_registry=PROVIDER_REGISTRY,
)

# TastytradeClient & get_pruned_option_chain_tastytrade live in
# lib/multistream/brokers/tastytrade.py.
# Redacted parameter snapshot helpers live in lib/multistream/config.py.
# OptionContractHistoryTracker, DailyRsi30Tracker, and NasdaqMarketTracker
# live in lib/multistream/trackers/ (history_tracker.py & market_trackers.py).
# MinuteCoordinator, ProviderRouter, and TradingviewProvider live in
# lib/multistream/engine/ (coordinator.py & providers.py).
# PositionMonitor, OptionBuyer, RsiOptionChainCollector, OptionSeller,
# dynamic exit rules, and ex-ante contract selection live in
# lib/multistream/execution/ (position_monitor.py, buyer.py & seller.py).


def _median_or_none(vals):
    if not vals:
        return None
    s = sorted(vals)
    mid = len(s) // 2
    return s[mid] if len(s) % 2 != 0 else (s[mid - 1] + s[mid]) / 2.0


def _build_provider_entry_from_state(provider, symbol, cur, feed_status="LIVE"):
    regime = cur.get("regime")
    if not regime or regime == "neutral":
        regime = classify_kinematic_regime(
            cur.get("rsi_velocity"),
            cur.get("rsi_acceleration"),
            cur.get("price_velocity"),
            cur.get("price_acceleration"),
        )
    return {
        "provider": provider,
        "symbol": symbol,
        "close": cur.get("close"),
        "smoothed_close": cur.get("smoothed_close"),
        "rsi": cur.get("rsi"),
        "rsi_30d": cur.get("rsi_30d"),
        "price_velocity": cur.get("price_velocity"),
        "price_velocity_pct": cur.get("price_velocity_pct"),
        "price_acceleration": cur.get("price_acceleration"),
        "smoothed_velocity": cur.get("smoothed_velocity"),
        "smoothed_acceleration": cur.get("smoothed_acceleration"),
        "rsi_velocity": cur.get("rsi_velocity"),
        "rsi_acceleration": cur.get("rsi_acceleration"),
        "momentum_3m_pct": cur.get("momentum_3m_pct"),
        "projected_price_next": cur.get("projected_price_next"),
        "projected_delta": cur.get("projected_delta"),
        "projected_delta_pct": cur.get("projected_delta_pct"),
        "rsi_zone": cur.get("rsi_zone"),
        "forecast_direction": cur.get("forecast_direction"),
        "trading_action": cur.get("trading_action"),
        "crossover_signal": cur.get("crossover_signal"),
        "ema_slope": cur.get("ema_slope"),
        "regime": regime,
        "timestamp": cur.get("timestamp"),
        "feed_status": feed_status,
    }


def _preview_pending_candidate_point(
    provider, hist, p_minute, cand, coordinator=None, symbol=None
):
    """Build a non-mutating live preview bar state from a pending MinuteCandidate."""
    curr_close = cand.close
    if provider == "TRADINGVIEW":
        curr_rsi = cand.reported_rsi
    else:
        curr_rsi = hist[-1].get("rsi") if hist else None
    curr_rsi_30d = None
    if (
        coordinator is not None
        and symbol
        and curr_close is not None
        and hasattr(coordinator, "_compute_rsi_30d")
    ):
        curr_rsi_30d = coordinator._compute_rsi_30d(
            symbol, curr_close, ref_dt=p_minute
        )
    if curr_rsi_30d is None and hist:
        curr_rsi_30d = hist[-1].get("rsi_30d")

    price_velocity = None
    price_velocity_pct = None
    price_acceleration = None
    rsi_velocity = None
    rsi_acceleration = None
    momentum_3m_pct = None

    if curr_close is not None:
        prev_entry = next(
            (e for e in reversed(hist) if e.get("close") is not None), None
        )
        if prev_entry is not None:
            prev_close = prev_entry["close"]
            price_velocity = round(curr_close - prev_close, 4)
            if prev_close > 0:
                price_velocity_pct = round(
                    ((curr_close - prev_close) / prev_close) * 100.0, 4
                )
            if prev_entry.get("price_velocity") is not None:
                price_acceleration = round(
                    price_velocity - prev_entry["price_velocity"], 4
                )
        valid_closes = [e for e in hist if e.get("close") is not None]
        if len(valid_closes) >= 3:
            c3m = valid_closes[-3]["close"]
            if c3m > 0:
                momentum_3m_pct = round(((curr_close - c3m) / c3m) * 100.0, 4)

    if curr_rsi is not None:
        prev_rsi_entry = next(
            (e for e in reversed(hist) if e.get("rsi") is not None), None
        )
        if prev_rsi_entry is not None:
            rsi_velocity = round(curr_rsi - prev_rsi_entry["rsi"], 4)
            if prev_rsi_entry.get("rsi_velocity") is not None:
                rsi_acceleration = round(
                    rsi_velocity - prev_rsi_entry["rsi_velocity"], 4
                )

    smoothed_close = None
    smoothed_velocity = None
    smoothed_acceleration = None
    if curr_close is not None:
        close_series = [
            e["close"] for e in hist[-120:] if e.get("close") is not None
        ] + [curr_close]
        smoothed_vals = compute_smoothed_series(close_series)
        if smoothed_vals:
            smoothed_close = round(smoothed_vals[-1], 4)
            if len(smoothed_vals) >= 2:
                smoothed_velocity = round(smoothed_vals[-1] - smoothed_vals[-2], 4)
            if len(smoothed_vals) >= 3:
                prev_smoothed_vel = smoothed_vals[-2] - smoothed_vals[-3]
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
    return {
        "minute": p_minute,
        "timestamp": (
            p_minute.isoformat() if hasattr(p_minute, "isoformat") else str(p_minute)
        ),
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
    }


# _hist_minute_utc lives in lib/multistream/trackers/history_tracker.py.

_TRADE_LOG_EVENTS_LOCK = threading.Lock()
_TRADE_LOG_EVENTS_CACHE = {"sig": None, "buy": {}, "sell": {}}


def _read_logged_submitted_trade_events():
    """Scan all option_buyer and option_seller logs for submitted non-dry-run trades (stat-cached)."""
    all_files = []
    for subdir in ("option_buyer", "option_seller"):
        stream = "BUY" if subdir == "option_buyer" else "SELL"
        d = LOG_ROOT / subdir
        if not d.exists() or not d.is_dir():
            continue
        for p in sorted(d.glob("*.log")):
            try:
                if not p.is_file():
                    continue
                st = p.stat()
                all_files.append((stream, p, (str(p), int(st.st_mtime_ns), int(st.st_size))))
            except OSError:
                continue

    sig = tuple(item[2] for item in all_files)
    with _TRADE_LOG_EVENTS_LOCK:
        if _TRADE_LOG_EVENTS_CACHE["sig"] == sig:
            return (
                {k: list(v) for k, v in _TRADE_LOG_EVENTS_CACHE["buy"].items()},
                {k: list(v) for k, v in _TRADE_LOG_EVENTS_CACHE["sell"].items()},
            )

    buy_by_sym = {}
    sell_by_sym = {}
    seq = 0
    for stream, path, _ in all_files:
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                raw_lines = f.readlines()
        except OSError:
            continue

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
                "OPTION_BUY_SUBMITTED" not in line
                and "OPTION_SELL_SUBMITTED" not in line
                and "QUALIFIED_SUBMITTED" not in line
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

            # OPTION_BUY_SUBMITTED / OPTION_SELL_SUBMITTED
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

    for sym_map in (buy_by_sym, sell_by_sym):
        for s_k, evs in sym_map.items():
            evs.sort(key=lambda e: str(e.get("executed_at_utc") or e.get("minute_utc") or ""))

    with _TRADE_LOG_EVENTS_LOCK:
        _TRADE_LOG_EVENTS_CACHE["sig"] = sig
        _TRADE_LOG_EVENTS_CACHE["buy"] = {k: list(v) for k, v in buy_by_sym.items()}
        _TRADE_LOG_EVENTS_CACHE["sell"] = {k: list(v) for k, v in sell_by_sym.items()}

    return buy_by_sym, sell_by_sym


def _gather_symbol_trade_events(coordinator, symbol):
    """Merge live coordinator events, broker-backfilled option_history, and log events chronologically."""
    target_sym = str(symbol or "").strip().upper()
    if not target_sym:
        return [], []

    log_buys, log_sells = _read_logged_submitted_trade_events()
    opt_hist = getattr(coordinator, "option_history", None)

    hist_buys = []
    hist_sells = []
    if opt_hist is not None:
        with opt_hist._lock:
            for fo in getattr(opt_hist, "filled_orders_history", []) or []:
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
        for e in (getattr(coordinator, "option_buy_events", {}) or {}).get(target_sym, [])
        if isinstance(e, dict) and not e.get("dry_run")
    ]
    live_sells = [
        dict(e)
        for e in (getattr(coordinator, "option_sell_events", {}) or {}).get(target_sym, [])
        if isinstance(e, dict) and not e.get("dry_run")
    ]

    def _merge_stream(sources_low_to_high):
        merged = []
        by_oid = {}
        for src_list in sources_low_to_high:
            for ev in src_list:
                if not isinstance(ev, dict) or ev.get("dry_run"):
                    continue
                oid = str(ev.get("order_id") or "").strip() or None
                con = str(ev.get("contract") or "").strip().upper() or None
                ev_dt = _opt_parse_utc(ev.get("executed_at_utc") or ev.get("minute_utc"))
                if ev_dt is None:
                    continue
                norm_ev = {
                    "symbol": target_sym,
                    "minute_utc": ev.get("minute_utc") or minute_utc(ev_dt).isoformat(),
                    "executed_at_utc": ev_dt.isoformat(),
                    "trigger_minute_utc": ev.get("trigger_minute_utc"),
                    "contract": con,
                    "qty": ev.get("qty") or 1,
                    "order_id": oid,
                    "reason": ev.get("reason"),
                    "rsi": ev.get("rsi"),
                    "dry_run": False,
                }
                match_idx = None
                if oid and oid in by_oid:
                    match_idx = by_oid[oid]
                else:
                    for idx, cur in enumerate(merged):
                        cur_con = cur.get("contract")
                        cur_dt = _opt_parse_utc(cur.get("executed_at_utc") or cur.get("minute_utc"))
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
                        if v is not None and (k in {"executed_at_utc", "minute_utc", "reason", "order_id"} or cur.get(k) is None):
                            cur[k] = v
                    if oid:
                        by_oid[oid] = match_idx
        merged.sort(
            key=lambda e: str(e.get("executed_at_utc") or e.get("minute_utc") or "")
        )
        return merged

    buys = _merge_stream([log_buys.get(target_sym, []), hist_buys, live_buys])
    sells = _merge_stream([log_sells.get(target_sym, []), hist_sells, live_sells])
    return buys, sells


def build_kinematics_snapshot_data(coordinator, history_limit=20):
    """Build unified per-symbol and per-provider kinematics snapshot for both UI and PNG capture."""
    latest = {}
    records_flat = []
    symbols_map = {}
    hist_cap = max(2, int(history_limit or 20))
    configured_providers = list(getattr(coordinator, "providers", ()) or ())
    connected_map = getattr(coordinator, "connected", {}) or {}

    # Index latest closed/pending candidate per (provider, symbol) so newly received
    # TradingView webhooks appear immediately instead of waiting up to +45s finalization.
    latest_pending = {}
    for (p_prov, p_sym, p_min), p_cand in list(
        getattr(coordinator, "pending", {}).items()
    ):
        existing = latest_pending.get((p_prov, p_sym))
        if existing is None or p_min > existing[0]:
            latest_pending[(p_prov, p_sym)] = (p_min, p_cand)

    tv_entry = (
        PROVIDER_REGISTRY.get("TRADINGVIEW", {})
        if "PROVIDER_REGISTRY" in globals()
        else {}
    )
    tv_router = tv_entry.get("router") if isinstance(tv_entry, dict) else None
    tv_latest_map = getattr(tv_router, "latest", {}) if tv_router is not None else {}

    all_stream_keys = list(
        dict.fromkeys(
            list(coordinator.kinematics_history.keys()) + list(latest_pending.keys())
        )
    )

    for provider, symbol in all_stream_keys:
        hist = list(coordinator.kinematics_history.get((provider, symbol), []) or [])
        pending_pair = latest_pending.get((provider, symbol))
        feed_status = "LIVE"
        eff_hist = hist

        if pending_pair is not None:
            p_min, p_cand = pending_pair
            last_hist_min = _hist_minute_utc(hist[-1]) if hist else None
            is_newer = last_hist_min is None or p_min > last_hist_min
            should_preview = p_cand.kind != "tick" or not hist
            if is_newer and should_preview:
                preview_cur = _preview_pending_candidate_point(
                    provider,
                    hist,
                    p_min,
                    p_cand,
                    coordinator=coordinator,
                    symbol=symbol,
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
                "best_history_score": (-1, -1, ""),
                "latest_timestamps": [],
            },
        )
        sym_group["providers"].append(provider)
        sym_group["entries"].append(entry)
        if entry["timestamp"]:
            sym_group["latest_timestamps"].append(str(entry["timestamp"]))
        window_slice = eff_hist[-hist_cap:]
        window_rsi_count = sum(1 for h in window_slice if h.get("rsi") is not None)
        window_last_ts = (
            str(window_slice[-1].get("timestamp") or "") if window_slice else ""
        )
        window_score = (window_rsi_count, len(window_slice), window_last_ts)
        if window_score > sym_group["best_history_score"]:
            sym_group["best_history_score"] = window_score
            sym_group["best_history_total_bars"] = len(eff_hist)
            sym_group["best_history"] = [
                {
                    "timestamp": h.get("timestamp"),
                    "close": h.get("close"),
                    "smoothed_close": h.get("smoothed_close"),
                    "price_velocity": h.get("price_velocity"),
                    "price_acceleration": h.get("price_acceleration"),
                    "smoothed_velocity": h.get("smoothed_velocity"),
                    "smoothed_acceleration": h.get("smoothed_acceleration"),
                    "rsi": h.get("rsi"),
                    "rsi_30d": h.get("rsi_30d"),
                    "crossover_signal": h.get("crossover_signal"),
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
    tv_configured_count = len(coordinator.symbols)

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

        merged_buys, merged_sells = _gather_symbol_trade_events(coordinator, sym)
        latest_ts = max(g["latest_timestamps"]) if g["latest_timestamps"] else None
        consolidated_symbols.append(
            {
                "symbol": sym,
                "providers_count": len(g["providers"]),
                "configured_providers_count": len(configured_providers),
                "providers": sorted(g["providers"]),
                "configured_providers": configured_providers,
                "latest_bar_timestamp": latest_ts,
                "close": round(c_close, 2) if c_close is not None else None,
                "smoothed_close": round(c_smooth, 2) if c_smooth is not None else None,
                "rsi": round(c_rsi, 2) if c_rsi is not None else None,
                "rsi_30d": round(c_rsi_30d, 2) if c_rsi_30d is not None else None,
                "price_velocity": round(c_pv, 2) if c_pv is not None else None,
                "price_velocity_pct": (
                    round(c_pv_pct, 4) if c_pv_pct is not None else None
                ),
                "price_acceleration": round(c_pa, 2) if c_pa is not None else None,
                "smoothed_velocity": round(c_sv, 2) if c_sv is not None else None,
                "smoothed_acceleration": round(c_sa, 2) if c_sa is not None else None,
                "rsi_velocity": round(c_rv, 2) if c_rv is not None else None,
                "rsi_acceleration": round(c_ra, 2) if c_ra is not None else None,
                "momentum_3m_pct": round(c_mom, 2) if c_mom is not None else None,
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
                "provider_entries": sorted(
                    all_provider_entries,
                    key=lambda item: str(item.get("provider") or ""),
                ),
            }
        )

    provider_coverage = {}
    for prov in configured_providers:
        cov = {
            "reporting_symbols": sorted(list(latest.get(prov, {}).keys())),
            "reporting_count": len(latest.get(prov, {})),
            "configured_count": len(coordinator.symbols),
            "connected": bool(connected_map.get(prov, False)),
            "late_count": int(
                (getattr(coordinator, "late_counts", {}) or {}).get(prov, 0)
            ),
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
    total_late = sum(
        int(v or 0) for v in (getattr(coordinator, "late_counts", {}) or {}).values()
    )

    return {
        "total_unique_symbols": len(consolidated_symbols),
        "total_provider_streams": len(records_flat),
        "configured_symbols": list(coordinator.symbols),
        "configured_providers": configured_providers,
        "provider_coverage": provider_coverage,
        "total_late_records": total_late,
        "smooth_config": {
            "method": KINEMATICS_SMOOTH_METHOD,
            "period": KINEMATICS_SMOOTH_PERIOD,
            "overbought": KINEMATICS_RSI_OVERBOUGHT,
            "oversold": KINEMATICS_RSI_OVERSOLD,
            "history_max_bars": KINEMATICS_HISTORY_MAX_BARS,
        },
        "rsi_30d_config": {
            "enabled": bool(RSI_30D_ENABLED),
            "min_threshold": float(RSI_30D_MIN),
        },
        "nasdaq_market": (
            coordinator.nasdaq_tracker.get_status()
            if getattr(coordinator, "nasdaq_tracker", None) is not None
            else None
        ),
        "history_max_bars": KINEMATICS_HISTORY_MAX_BARS,
        "regime_counts": regime_counts,
        "display_timezone": {
            "setting": DISPLAY_TIMEZONE_SETTING,
            "iana": DISPLAY_TZ_IANA,
            "abbr": display_tz_abbr(),
        },
        "latest_by_provider": latest,
        "consolidated_symbols": consolidated_symbols,
        "instruments": records_flat,
    }


def build_symbol_kinematics_history(coordinator, symbol, history_limit=None):
    """Return extended chronological bar history (up to KINEMATICS_HISTORY_MAX_BARS) for one symbol."""
    target_sym = str(symbol or "").strip().upper()
    cap = max(
        2,
        min(
            KINEMATICS_HISTORY_MAX_BARS,
            int(history_limit or KINEMATICS_HISTORY_MAX_BARS),
        ),
    )
    if not target_sym:
        return {
            "symbol": "",
            "provider": None,
            "total_bars": 0,
            "returned_bars": 0,
            "max_history_bars": KINEMATICS_HISTORY_MAX_BARS,
            "history": [],
            "buy_events": [],
            "sell_events": [],
        }

    latest_pending = {}
    for (p_prov, p_sym, p_min), p_cand in list(
        getattr(coordinator, "pending", {}).items()
    ):
        if str(p_sym or "").strip().upper() != target_sym:
            continue
        existing = latest_pending.get(p_prov)
        if existing is None or p_min > existing[0]:
            latest_pending[p_prov] = (p_min, p_cand)

    stream_providers = list(
        dict.fromkeys(
            [
                prov
                for (prov, sym) in coordinator.kinematics_history.keys()
                if str(sym or "").strip().upper() == target_sym
            ]
            + list(latest_pending.keys())
        )
    )

    best_score = (-1, -1, -1, "")
    best_provider = None
    best_eff_hist = []

    for prov in stream_providers:
        hist = list(coordinator.kinematics_history.get((prov, target_sym), []) or [])
        eff_hist = hist
        pending_pair = latest_pending.get(prov)
        if pending_pair is not None:
            p_min, p_cand = pending_pair
            last_hist_min = _hist_minute_utc(hist[-1]) if hist else None
            is_newer = last_hist_min is None or p_min > last_hist_min
            should_preview = p_cand.kind != "tick" or not hist
            if is_newer and should_preview:
                preview_cur = _preview_pending_candidate_point(
                    prov,
                    hist,
                    p_min,
                    p_cand,
                    coordinator=coordinator,
                    symbol=target_sym,
                )
                eff_hist = hist + [preview_cur]

        if not eff_hist:
            continue

        tail_20 = eff_hist[-20:]
        rsi_count_tail = sum(1 for h in tail_20 if h.get("rsi") is not None)
        last_ts = str(eff_hist[-1].get("timestamp") or "")
        score = (rsi_count_tail, len(eff_hist), len(tail_20), last_ts)
        if score > best_score:
            best_score = score
            best_provider = prov
            best_eff_hist = eff_hist

    sliced = best_eff_hist[-cap:] if best_eff_hist else []
    history_payload = [
        {
            "timestamp": h.get("timestamp"),
            "close": h.get("close"),
            "smoothed_close": h.get("smoothed_close"),
            "price_velocity": h.get("price_velocity"),
            "price_acceleration": h.get("price_acceleration"),
            "smoothed_velocity": h.get("smoothed_velocity"),
            "smoothed_acceleration": h.get("smoothed_acceleration"),
            "rsi": h.get("rsi"),
            "rsi_30d": h.get("rsi_30d"),
            "crossover_signal": h.get("crossover_signal"),
        }
        for h in sliced
    ]
    merged_buys, merged_sells = _gather_symbol_trade_events(coordinator, target_sym)
    return {
        "symbol": target_sym,
        "provider": best_provider,
        "total_bars": len(best_eff_hist),
        "returned_bars": len(history_payload),
        "max_history_bars": KINEMATICS_HISTORY_MAX_BARS,
        "history": history_payload,
        "buy_events": merged_buys,
        "sell_events": merged_sells,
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
        raw_dir = output_dir or CHART_CAPTURE_DIR or str(LOG_ROOT / "charts")
        cfg_path = Path(raw_dir)
        self.output_dir = cfg_path if cfg_path.is_absolute() else (base_dir / cfg_path)
        self.enabled = bool(CHART_CAPTURE_ENABLED if enabled is None else enabled)
        self.only_updated = bool(CHART_CAPTURE_ONLY_UPDATED)
        self.write_latest = bool(CHART_CAPTURE_WRITE_LATEST)
        self.width = int(CHART_CAPTURE_WIDTH)
        self.height = int(CHART_CAPTURE_HEIGHT)
        self.history_bars = int(CHART_CAPTURE_HISTORY_BARS)
        self.stale_after_seconds = int(CHART_CAPTURE_STALE_AFTER_SECONDS)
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


_INSTANCE_OWNER_THEMES = (
    {
        "stripe": "from-cyan-500 via-sky-400 to-indigo-500",
        "header_badge": "bg-cyan-500/15 text-cyan-200 border-cyan-400/40 shadow-sm shadow-cyan-500/10",
        "panel_chip": "bg-cyan-500/10 text-cyan-300 border-cyan-500/30",
        "dot": "bg-cyan-400",
    },
    {
        "stripe": "from-amber-500 via-yellow-400 to-orange-500",
        "header_badge": "bg-amber-500/15 text-amber-200 border-amber-400/40 shadow-sm shadow-amber-500/10",
        "panel_chip": "bg-amber-500/10 text-amber-300 border-amber-500/30",
        "dot": "bg-amber-400",
    },
    {
        "stripe": "from-emerald-500 via-teal-400 to-cyan-500",
        "header_badge": "bg-emerald-500/15 text-emerald-200 border-emerald-400/40 shadow-sm shadow-emerald-500/10",
        "panel_chip": "bg-emerald-500/10 text-emerald-300 border-emerald-500/30",
        "dot": "bg-emerald-400",
    },
    {
        "stripe": "from-fuchsia-500 via-purple-400 to-indigo-500",
        "header_badge": "bg-fuchsia-500/15 text-fuchsia-200 border-fuchsia-400/40 shadow-sm shadow-fuchsia-500/10",
        "panel_chip": "bg-fuchsia-500/10 text-fuchsia-300 border-fuchsia-500/30",
        "dot": "bg-fuchsia-400",
    },
    {
        "stripe": "from-violet-500 via-indigo-400 to-blue-500",
        "header_badge": "bg-violet-500/15 text-violet-200 border-violet-400/40 shadow-sm shadow-violet-500/10",
        "panel_chip": "bg-violet-500/10 text-violet-300 border-violet-500/30",
        "dot": "bg-violet-400",
    },
    {
        "stripe": "from-sky-500 via-blue-400 to-cyan-500",
        "header_badge": "bg-sky-500/15 text-sky-200 border-sky-400/40 shadow-sm shadow-sky-500/10",
        "panel_chip": "bg-sky-500/10 text-sky-300 border-sky-500/30",
        "dot": "bg-sky-400",
    },
)


def _build_instance_owner_template_vars(owner, transaction_provider=""):
    """Build HTML-escaped, color-accented '<owner> - <transactionprovider>' UI fragments."""
    import html as _html

    clean_owner = str(owner or "").strip()
    clean_provider = str(transaction_provider or "").strip()
    parts = [p for p in (clean_owner, clean_provider) if p]
    if not parts:
        return {
            "__INSTANCE_OWNER_TITLE_PREFIX__": "",
            "__INSTANCE_OWNER_STRIPE_HTML__": "",
            "__INSTANCE_OWNER_HEADER_BADGE_HTML__": "",
            "__INSTANCE_OWNER_LOGIN_BADGE_HTML__": "",
            "__INSTANCE_OWNER_PANEL_TAG_HTML__": "",
        }
    label = " - ".join(parts)
    escaped = _html.escape(label, quote=True)
    digest = hashlib.sha256(label.lower().encode("utf-8")).digest()
    theme = _INSTANCE_OWNER_THEMES[digest[0] % len(_INSTANCE_OWNER_THEMES)]
    stripe_html = f'<div class="h-1 w-full bg-gradient-to-r {theme["stripe"]}"></div>'
    header_badge_html = (
        f'<span id="instanceOwnerHeaderBadge" '
        f'class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-md text-[11px] font-semibold border {theme["header_badge"]}" '
        f'title="Instance owner ([general] owner) &amp; transaction provider ([option_trading] transactionprovider)">'
        f'<span class="w-1.5 h-1.5 rounded-full {theme["dot"]} shrink-0"></span>'
        f'<span class="mono font-bold">{escaped}</span>'
        f"</span>"
    )
    login_badge_html = (
        f'<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[10px] font-semibold border {theme["header_badge"]} shrink-0" '
        f'title="Instance owner &amp; transaction provider">'
        f'<span class="w-1.5 h-1.5 rounded-full {theme["dot"]}"></span>'
        f'<span class="mono font-bold">{escaped}</span>'
        f"</span>"
    )
    panel_tag_html = (
        f'<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[10px] font-medium normal-case tracking-normal border {theme["panel_chip"]} shrink-0" '
        f'title="Instance owner &amp; transaction provider">'
        f'<span class="w-1.5 h-1.5 rounded-full {theme["dot"]} shrink-0"></span>'
        f'<span class="mono font-semibold">{escaped}</span>'
        f"</span>"
    )
    return {
        "__INSTANCE_OWNER_TITLE_PREFIX__": f"[{escaped}] ",
        "__INSTANCE_OWNER_STRIPE_HTML__": stripe_html,
        "__INSTANCE_OWNER_HEADER_BADGE_HTML__": header_badge_html,
        "__INSTANCE_OWNER_LOGIN_BADGE_HTML__": login_badge_html,
        "__INSTANCE_OWNER_PANEL_TAG_HTML__": panel_tag_html,
    }


from lib.multistream.templates import load_template as _load_html_template

LOGIN_HTML_TEMPLATE = _load_html_template("login.html", base_dir=_get_app_base_dir())
DASHBOARD_HTML_TEMPLATE = _load_html_template("dashboard.html", base_dir=_get_app_base_dir())


# DASHBOARD_HOST / DASHBOARD_PORT live in lib/multistream/config.py

def get_lan_ip():
    """Detect LAN IP of current machine for subnet/remote browser access."""
    import socket

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(0.2)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def _resolve_latest_option_log_file(subdir: str, preferred_name: str):
    """Return current session's option log file if non-empty, else newest *.log in subdir."""
    directory = LOG_ROOT / subdir
    if not directory.exists() or not directory.is_dir():
        return None
    preferred = directory / preferred_name
    try:
        if preferred.exists() and preferred.is_file() and preferred.stat().st_size > 0:
            return preferred
    except OSError:
        pass
    candidates = []
    for p in directory.glob("*.log"):
        try:
            st = p.stat()
            if p.is_file():
                candidates.append((st.st_size > 0, st.st_mtime, p.name, p))
        except OSError:
            continue
    if not candidates:
        return preferred if preferred.exists() and preferred.is_file() else None
    candidates.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
    return candidates[0][3]


def _list_provider_option_log_files(subdir: str, prefix: str):
    """Return all *.log files in LOG_ROOT/subdir matching prefix (newest first).

    Does not filter on st_size > 0 because open, actively-appended log files on
    Windows NTFS can report stale st_size == 0 in directory metadata until flushed.
    """
    directory = LOG_ROOT / subdir
    if not directory.exists() or not directory.is_dir():
        return []
    prefix_upper = str(prefix or "").upper()
    candidates = []
    for p in directory.glob("*.log"):
        try:
            if not p.is_file():
                continue
            if prefix_upper and not p.name.upper().startswith(prefix_upper):
                continue
            st = p.stat()
            candidates.append((st.st_mtime, p.name, p))
        except OSError:
            continue
    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return [item[2] for item in candidates]


_OPTION_LOG_HEADER_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}(?:,\d+)?)\s+"
    r"(INFO|WARNING|ERROR|DEBUG|CRITICAL)\s+(\S+)(?:\s+(.*))?$"
)
_OPTION_BUY_ANALYSIS_RE = re.compile(
    r"^minute=(?P<minute>\S+)\s+symbol=(?P<symbol>\S+)\s+provider=(?P<provider>\S+)\s+"
    r"rsi=(?P<rsi>\S+)(?:\s+rsi_30d=(?P<rsi_30d>\S+))?\s+"
    r"v=(?P<v>\S+)\s+a=(?P<a>\S+)\s+projected_delta=(?P<projected_delta>\S+)\s+pnl%=(?P<pnl>\S+)\s+"
    r"decision=(?P<decision>\S+)\s+reason=(?P<reason>.*?)\s+contract=(?P<contract>\S+)\s*$"
)
_OPTION_SELL_ANALYSIS_RE = re.compile(
    r"^minute=(?P<minute>\S+)\s+contract=(?P<contract>\S+)\s+underlying=(?P<underlying>\S+)\s+"
    r"provider=(?P<provider>\S+)\s+rsi=(?P<rsi>\S+)(?:\s+rsi_30d=(?P<rsi_30d>\S+))?\s+"
    r"v=(?P<v>\S+)\s+a=(?P<a>\S+)\s+projected_delta=(?P<projected_delta>\S+)\s+pnl%=(?P<pnl>\S+)\s+"
    r"decision=(?P<decision>\S+)\s+reason=(?P<reason>.*)$"
)
_OPTION_KV_KEY_RE = re.compile(r"(?:^|\s)([A-Za-z_][A-Za-z0-9_%]*)=")


def _parse_option_log_timestamp(ts_full: str):
    """Parse log header timestamp 'YYYY-MM-DD HH:MM:SS[,mmm]' -> (naive_dt, ms) or (None, 0)."""
    if not ts_full:
        return None, 0
    s = ts_full.strip()
    ms = 0
    base = s
    if "," in s:
        base, ms_part = s.split(",", 1)
        try:
            ms = int(ms_part[:3].ljust(3, "0"))
        except ValueError:
            ms = 0
    try:
        naive = datetime.strptime(base, "%Y-%m-%d %H:%M:%S").replace(
            microsecond=ms * 1000
        )
        return naive, ms
    except ValueError:
        return None, ms


def _normalize_option_log_record_tz(rec: dict, force_utc_source=None):
    """Normalize log record timestamp to DISPLAY_TZ and compute UTC epoch sort key.

    Older runs before TzFormatter logged %(asctime)s in UTC while newer runs emit
    DISPLAY_TZ; comparing against minute=... (which carries an explicit offset)
    detects legacy UTC lines and normalizes them so BUY/SELL rows sort and
    interleave accurately across files.
    Returns 'utc', 'display', or None indicating detected source timezone.
    """
    ts_full = rec.get("timestamp") or ""
    naive, ms = _parse_option_log_timestamp(ts_full)
    seq = rec.get("_seq", 0)
    if naive is None:
        rec["timestamp_epoch_ms"] = None
        rec["_sort_key"] = (0.0, seq)
        return None

    dt_utc = naive.replace(tzinfo=timezone.utc)
    dt_disp = naive.replace(tzinfo=DISPLAY_TZ)
    detected = None
    minute_raw = rec.get("minute")
    if minute_raw and minute_raw not in {"n/a", "none", "None"}:
        try:
            parsed_min = datetime.fromisoformat(
                str(minute_raw).strip().replace("Z", "+00:00")
            )
            if parsed_min.tzinfo is None:
                parsed_min = parsed_min.replace(tzinfo=timezone.utc)
            diff_utc = abs((dt_utc - parsed_min).total_seconds())
            diff_disp = abs((dt_disp - parsed_min).total_seconds())
            if diff_utc + 1800.0 < diff_disp and diff_utc < 7200.0:
                detected = "utc"
            elif diff_disp + 1800.0 < diff_utc and diff_disp < 7200.0:
                detected = "display"
            elif diff_utc <= diff_disp and diff_disp - diff_utc > 900.0:
                detected = "utc"
            else:
                detected = "display"
        except ValueError:
            detected = None

    use_utc = (detected == "utc") or (detected is None and force_utc_source is True)
    if use_utc:
        dt_local = dt_utc.astimezone(DISPLAY_TZ)
        rec["timestamp"] = (
            f"{dt_local.strftime('%Y-%m-%d %H:%M:%S')},{ms:03d}"
            if "," in ts_full
            else dt_local.strftime("%Y-%m-%d %H:%M:%S")
        )
        rec["timestamp_short"] = dt_local.strftime("%m-%d %H:%M:%S")
        epoch = dt_utc.timestamp()
    else:
        epoch = dt_disp.astimezone(timezone.utc).timestamp()

    rec["timestamp_epoch_ms"] = int(round(epoch * 1000.0))
    rec["_sort_key"] = (epoch, seq)
    return detected


def _parse_option_log_line(raw_line: str, stream: str, seq: int = 0):
    """Parse one line from option_buyer or option_seller log into a structured record."""
    line = (raw_line or "").strip()
    if not line:
        return None
    m = _OPTION_LOG_HEADER_RE.match(line)
    if not m:
        return None

    ts_full = m.group(1)
    ts_short = ts_full[5:19] if len(ts_full) >= 19 else ts_full
    level = m.group(2)
    event = m.group(3)
    rest = (m.group(4) or "").strip()

    # Ignore startup/config lifecycle banners so an empty log doesn't report phantom Buy/Sell counts
    if event in {
        "OPTION_BUYER_START",
        "OPTION_SELLER_START",
        "OPTION_BUYER_DISABLED",
        "OPTION_SELLER_DISABLED",
        "OPTION_BUY_CYCLE_CAP_REACHED",
    }:
        return None

    rec = {
        "timestamp": ts_full,
        "timestamp_short": ts_short,
        "level": level,
        "event": event,
        "stream": stream,
        "minute": None,
        "symbol": "none",
        "contract": "n/a",
        "provider": "none",
        "rsi": "n/a",
        "rsi_30d": "n/a",
        "v": "n/a",
        "a": "n/a",
        "projected_delta": "n/a",
        "pnl_pct": "n/a",
        "decision": event,
        "reason": rest,
        "raw_message": rest,
        "_seq": seq,
        "_sort_key": (0.0, seq),
    }

    if event == "OPTION_BUY_ANALYSIS":
        bm = _OPTION_BUY_ANALYSIS_RE.match(rest)
        if bm:
            rec["minute"] = bm.group("minute")
            rec["symbol"] = bm.group("symbol")
            rec["provider"] = bm.group("provider")
            rec["rsi"] = bm.group("rsi")
            rec["rsi_30d"] = bm.group("rsi_30d") or "n/a"
            rec["v"] = bm.group("v")
            rec["a"] = bm.group("a")
            rec["projected_delta"] = bm.group("projected_delta")
            rec["pnl_pct"] = bm.group("pnl")
            rec["decision"] = bm.group("decision")
            rec["reason"] = bm.group("reason").strip()
            rec["contract"] = bm.group("contract")
            return rec

    if event == "OPTION_SELL_ANALYSIS":
        sm = _OPTION_SELL_ANALYSIS_RE.match(rest)
        if sm:
            contract_val = sm.group("contract")
            underlying_val = sm.group("underlying")
            rec["minute"] = sm.group("minute")
            rec["contract"] = contract_val
            rec["symbol"] = (
                underlying_val
                if underlying_val not in {"n/a", "none", ""}
                else contract_val
            )
            rec["provider"] = sm.group("provider")
            rec["rsi"] = sm.group("rsi")
            rec["rsi_30d"] = sm.group("rsi_30d") or "n/a"
            rec["v"] = sm.group("v")
            rec["a"] = sm.group("a")
            rec["projected_delta"] = sm.group("projected_delta")
            rec["pnl_pct"] = sm.group("pnl")
            rec["decision"] = sm.group("decision")
            rec["reason"] = sm.group("reason").strip()
            return rec

    # Fallback / generic parser for execution, hold, watch, skip, start, and error lines
    kv_matches = list(_OPTION_KV_KEY_RE.finditer(rest))
    kv = {}
    for idx, km in enumerate(kv_matches):
        key = km.group(1)
        val_start = km.end()
        val_end = (
            kv_matches[idx + 1].start() if idx + 1 < len(kv_matches) else len(rest)
        )
        kv[key] = rest[val_start:val_end].strip()

    if kv.get("minute"):
        rec["minute"] = kv["minute"]
    if kv.get("provider") and kv["provider"] not in {"None", ""}:
        rec["provider"] = kv["provider"]
    if kv.get("rsi") and kv["rsi"] not in {"None", ""}:
        rec["rsi"] = kv["rsi"]
    if kv.get("rsi_30d") and kv["rsi_30d"] not in {"None", ""}:
        rec["rsi_30d"] = kv["rsi_30d"]
    if kv.get("v") and kv["v"] not in {"None", ""}:
        rec["v"] = kv["v"]
    if kv.get("a") and kv["a"] not in {"None", ""}:
        rec["a"] = kv["a"]
    if kv.get("projected_delta") and kv["projected_delta"] not in {"None", ""}:
        rec["projected_delta"] = kv["projected_delta"]

    pnl_raw = kv.get("pnl%") or kv.get("pnl_pct") or kv.get("pnl")
    if pnl_raw and pnl_raw not in {"None", ""}:
        rec["pnl_pct"] = pnl_raw

    if stream == "SELL":
        und = kv.get("underlying")
        raw_sym = kv.get("symbol")
        contract_val = kv.get("contract")
        rec["symbol"] = (
            und if (und and und not in {"n/a", "none", "None"}) else (raw_sym or "none")
        )
        if contract_val and contract_val not in {"n/a", "none", "None"}:
            rec["contract"] = contract_val
        elif raw_sym and raw_sym != rec["symbol"]:
            rec["contract"] = raw_sym
    else:
        if kv.get("symbol"):
            rec["symbol"] = kv["symbol"]
        if kv.get("contract") and kv["contract"] not in {"None", ""}:
            rec["contract"] = kv["contract"]

    decision_map = {
        "OPTION_BUY_DRY_RUN": "DRY_RUN_ORDER",
        "OPTION_BUY_SUBMITTED": "ORDER_SUBMITTED",
        "OPTION_BUY_SKIPPED": "SKIPPED",
        "OPTION_BUY_FAILED": "ORDER_FAILED",
        "OPTION_BUY_MARKET_FALLBACK_TO_LIMIT": "MARKET_FALLBACK_LIMIT",
        "OPTION_BUYER_START": "ENGINE_START",
        "OPTION_BUYER_DISABLED": "ENGINE_DISABLED",
        "OPTION_SELL_TRAILING_HOLD": "TRAILING_HOLD",
        "OPTION_SELL_STOP_LOSS_HOLD": "STOP_LOSS_HOLD",
        "OPTION_SELL_STOP_LOSS_WATCH": "STOP_LOSS_WATCH",
        "OPTION_SELL_HOLD_GRACE_ACTIVE": "HOLD_GRACE",
        "OPTION_SELL_SKIPPED": "SKIPPED",
        "OPTION_SELL_FAILED": "ORDER_FAILED",
        "OPTION_SELL_MARKET_FALLBACK_TO_LIMIT": "MARKET_FALLBACK_LIMIT",
        "OPTION_SELLER_START": "ENGINE_START",
        "OPTION_SELLER_DISABLED": "ENGINE_DISABLED",
    }
    if event in {"OPTION_SELL_DRY_RUN", "OPTION_SELL_SUBMITTED"}:
        base_dec = (
            "DRY_RUN_ORDER" if event == "OPTION_SELL_DRY_RUN" else "ORDER_SUBMITTED"
        )
        kind_val = kv.get("kind")
        rec["decision"] = f"{base_dec}({kind_val})" if kind_val else base_dec
    elif event in decision_map:
        rec["decision"] = decision_map[event]
    elif kv.get("decision"):
        rec["decision"] = kv["decision"]

    # Build clean human-readable reason for non-analysis lines
    if kv.get("trigger"):
        parts = [kv["trigger"]]
        if kv.get("order_type"):
            parts.append(f"type={kv['order_type']}")
        if kv.get("qty"):
            parts.append(f"qty={kv['qty']}")
        if kv.get("bid") or kv.get("ask"):
            parts.append(f"bid={kv.get('bid', 'n/a')} ask={kv.get('ask', 'n/a')}")
        if kv.get("total_purchase"):
            parts.append(f"cost={kv['total_purchase']}")
        elif kv.get("total_sale"):
            parts.append(f"proceeds={kv['total_sale']}")
        rec["reason"] = " · ".join(parts)
    elif kv.get("detail"):
        err_t = kv.get("error_type", "")
        rec["reason"] = f"{err_t}: {kv['detail']}".strip(": ")
    elif kv.get("reason"):
        rec["reason"] = kv["reason"]
    else:
        rec["reason"] = rest or event

    return rec


def _option_log_is_qualified(rec: dict) -> bool:
    dec_u = str(rec.get("decision") or "").upper()
    ev_u = str(rec.get("event") or "").upper()
    if "FAILED" in dec_u or "FAILED" in ev_u:
        return False
    return "QUALIFIED" in dec_u or "SUBMITTED" in ev_u or "DRY_RUN" in ev_u


def _option_log_is_rejected(rec: dict) -> bool:
    dec_u = str(rec.get("decision") or "").upper()
    ev_u = str(rec.get("event") or "").upper()
    return (
        "FAILED" in dec_u
        or "FAILED" in ev_u
        or "REJECTED" in dec_u
        or "SKIPPED" in dec_u
        or "HOLD" in dec_u
        or "WATCH" in dec_u
        or "SKIPPED" in ev_u
        or "HOLD" in ev_u
    )


def _parse_option_log_bound_epoch(raw_ms=None, raw_iso=None, is_stop: bool = False):
    """Parse an optional Start/Stop query bound (UTC epoch ms or ISO timestamp) -> UTC float seconds."""
    if raw_ms is not None and str(raw_ms).strip() != "":
        try:
            ms_val = float(str(raw_ms).strip())
            if math.isfinite(ms_val) and ms_val > 0.0:
                return ms_val / 1000.0
        except (TypeError, ValueError):
            pass
    if raw_iso is not None and str(raw_iso).strip() != "":
        txt = str(raw_iso).strip()
        try:
            dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=DISPLAY_TZ)
            epoch_sec = dt.astimezone(timezone.utc).timestamp()
            if is_stop and len(txt) <= 16:
                epoch_sec += 59.999
            return epoch_sec
        except ValueError:
            return None
    return None


def read_option_analysis_logs(
    limit_per_file: int = 50000,
    max_total_entries: int = 40000,
    stream_filter: str = "all",
    decision_filter: str = "all",
    search_query: str = "",
    start_epoch: float = None,
    stop_epoch: float = None,
):
    """Read, filter, merge, and interleave all Option Buyer & Option Seller log files (newest first)."""
    from collections import deque

    tx_tag = str(OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA"
    buyer_candidates = _list_provider_option_log_files(
        "option_buyer", f"{tx_tag}-OPTION_BUYER-"
    )
    seller_candidates = _list_provider_option_log_files(
        "option_seller", f"{tx_tag}-OPTION_SELLER-"
    )

    try:
        requested_limit = int(max_total_entries or 40000)
    except (TypeError, ValueError):
        requested_limit = 40000
    per_file_cap = max(int(limit_per_file or 50000), 50000)
    # Allow 0 for unlimited, otherwise up to 100,000 rows per stream
    stream_cap = 0 if requested_limit <= 0 else max(20, min(100000, requested_limit))

    norm_stream = str(stream_filter or "all").strip().upper()
    if norm_stream not in {"BUY", "SELL"}:
        norm_stream = "ALL"

    norm_decision = str(decision_filter or "all").strip().upper()
    if norm_decision not in {"QUALIFIED", "REJECTED"}:
        norm_decision = "ALL"

    q_upper = str(search_query or "").strip().upper()

    by_stream = {"BUY": [], "SELL": []}
    active_files = {"BUY": [], "SELL": []}
    seq = 0

    for stream, paths in (("BUY", buyer_candidates), ("SELL", seller_candidates)):
        file_has_records = set()
        for path in reversed(paths):
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    tail_lines = deque(f, maxlen=per_file_cap)
            except OSError:
                continue

            if not tail_lines:
                continue
            file_has_records.add(path)

            file_records = []
            utc_votes = 0
            disp_votes = 0
            for raw in tail_lines:
                seq += 1
                parsed = _parse_option_log_line(raw, stream=stream, seq=seq)
                if parsed is not None:
                    hint = _normalize_option_log_record_tz(parsed)
                    if hint == "utc":
                        utc_votes += 1
                    elif hint == "display":
                        disp_votes += 1
                    file_records.append((parsed, hint))

            file_is_utc = utc_votes > 0 and utc_votes > disp_votes
            for parsed, hint in file_records:
                if hint is None and file_is_utc:
                    _normalize_option_log_record_tz(parsed, force_utc_source=True)
                row_epoch = parsed["_sort_key"][0]
                if start_epoch is not None and (row_epoch <= 0.0 or row_epoch < start_epoch):
                    continue
                if stop_epoch is not None and (row_epoch <= 0.0 or row_epoch > stop_epoch):
                    continue
                if q_upper:
                    haystack = (
                        f"{parsed.get('symbol', '')} {parsed.get('contract', '')} "
                        f"{parsed.get('provider', '')} {parsed.get('reason', '')} "
                        f"{parsed.get('event', '')}"
                    ).upper()
                    if q_upper not in haystack:
                        continue
                by_stream[stream].append(parsed)

        active_files[stream] = [p for p in paths if p in file_has_records]

    all_entries = by_stream["BUY"] + by_stream["SELL"]

    # Tallies across ALL matching files before slicing
    side_pool = [
        r
        for r in all_entries
        if norm_decision == "ALL"
        or (norm_decision == "QUALIFIED" and _option_log_is_qualified(r))
        or (norm_decision == "REJECTED" and _option_log_is_rejected(r))
    ]
    count_all_side = len(side_pool)
    count_buy_side = sum(1 for r in side_pool if r["stream"] == "BUY")
    count_sell_side = sum(1 for r in side_pool if r["stream"] == "SELL")

    dec_pool = [
        r for r in all_entries if norm_stream == "ALL" or r["stream"] == norm_stream
    ]
    count_qualified = sum(1 for r in dec_pool if _option_log_is_qualified(r))
    count_rejected = sum(1 for r in dec_pool if _option_log_is_rejected(r))

    # Apply stream_cap INDEPENDENTLY to BUY and SELL so BUY never starves SELL
    selected = []
    for st_name in ("BUY", "SELL"):
        if norm_stream not in {"ALL", st_name}:
            continue
        st_rows = [
            r
            for r in by_stream[st_name]
            if norm_decision == "ALL"
            or (norm_decision == "QUALIFIED" and _option_log_is_qualified(r))
            or (norm_decision == "REJECTED" and _option_log_is_rejected(r))
        ]
        st_rows.sort(key=lambda r: r["_sort_key"], reverse=True)
        if stream_cap > 0 and len(st_rows) > stream_cap:
            st_rows = st_rows[:stream_cap]
        selected.extend(st_rows)

    selected.sort(key=lambda r: r["_sort_key"], reverse=True)

    for r in selected:
        r.pop("_sort_key", None)
        r.pop("_seq", None)

    buyer_files = active_files["BUY"]
    seller_files = active_files["SELL"]
    return {
        "provider": tx_tag,
        "buyer_log_file": buyer_files[0].name if buyer_files else None,
        "seller_log_file": seller_files[0].name if seller_files else None,
        "buyer_log_files": [p.name for p in buyer_files],
        "seller_log_files": [p.name for p in seller_files],
        "counts": {
            "total": count_all_side,
            "buy": count_buy_side,
            "sell": count_sell_side,
            "qualified": count_qualified,
            "rejected": count_rejected,
            "matched": (
                count_all_side
                if norm_stream == "ALL"
                else (count_buy_side if norm_stream == "BUY" else count_sell_side)
            ),
            "returned": len(selected),
        },
        "entries": selected,
    }


def read_option_trade_log_details(
    symbol: str = "",
    contract: str = "",
    buy_epoch: float = None,
    sell_epoch: float = None,
    context: int = 3,
    limit_per_file: int = 100000,
):
    """Find the triggering BUY and (if applicable) SELL log entries for a trade,
    plus `context` entries immediately prior and `context` entries immediately after each."""
    from collections import deque

    tx_tag = str(OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA"
    sym_u = str(symbol or "").strip().upper()
    contract_u = str(contract or "").strip().upper()
    if not sym_u and contract_u:
        occ_m = re.match(r"^([A-Z]{1,6})\d{6}[CP]\d{8}$", contract_u)
        if occ_m:
            sym_u = occ_m.group(1)

    ctx = max(1, min(20, int(context if context is not None else 3)))
    per_file_cap = max(int(limit_per_file or 100000), 50000)

    buyer_candidates = _list_provider_option_log_files(
        "option_buyer", f"{tx_tag}-OPTION_BUYER-"
    )
    seller_candidates = _list_provider_option_log_files(
        "option_seller", f"{tx_tag}-OPTION_SELLER-"
    )

    def _load_stream_rows(stream_name, paths, match_fn):
        rows = []
        used_files = []
        seq = 0
        # Read oldest file -> newest file so chronological sequence is natural
        for path in reversed(paths):
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    tail_lines = deque(f, maxlen=per_file_cap)
            except OSError:
                continue
            if not tail_lines:
                continue
            file_records = []
            utc_votes = 0
            disp_votes = 0
            for raw in tail_lines:
                seq += 1
                parsed = _parse_option_log_line(raw, stream=stream_name, seq=seq)
                if parsed is not None:
                    hint = _normalize_option_log_record_tz(parsed)
                    if hint == "utc":
                        utc_votes += 1
                    elif hint == "display":
                        disp_votes += 1
                    file_records.append((parsed, hint))
            if file_records:
                used_files.append(path.name)
            file_is_utc = utc_votes > 0 and utc_votes > disp_votes
            for parsed, hint in file_records:
                if hint is None and file_is_utc:
                    _normalize_option_log_record_tz(parsed, force_utc_source=True)
                if match_fn(parsed):
                    rows.append(parsed)
        rows.sort(key=lambda r: r["_sort_key"])
        return rows, list(reversed(used_files))

    def _row_matches_symbol(r):
        r_sym = str(r.get("symbol") or "").strip().upper()
        r_con = str(r.get("contract") or "").strip().upper()
        if sym_u and r_sym == sym_u:
            return True
        if contract_u and r_con == contract_u:
            return True
        return False

    def _row_matches_contract(r):
        r_con = str(r.get("contract") or "").strip().upper()
        return bool(contract_u and r_con == contract_u)

    def _is_trigger_entry(r, stream_name):
        dec = str(r.get("decision") or "").upper()
        ev = str(r.get("event") or "").upper()
        if "FAILED" in dec or "FAILED" in ev:
            return False
        if _option_log_is_qualified(r):
            return True
        if stream_name == "BUY" and (dec == "BUY" or "BUY_SUBMITTED" in ev or "BUY_DRY_RUN" in ev):
            return True
        if stream_name == "SELL" and (dec == "SELL" or "SELL_SUBMITTED" in ev or "SELL_DRY_RUN" in ev):
            return True
        return False

    def _pick_trigger_index(rows, target_epoch, stream_name):
        if not rows:
            return None

        def _time_diff(r):
            ep = r["_sort_key"][0]
            if target_epoch is None or target_epoch <= 0.0 or ep <= 0.0:
                return None
            return abs(ep - target_epoch)

        # Tier 1: Exact contract + qualified/executed within 10 min (or closest overall if no epoch)
        # Tier 2: Exact symbol + qualified/executed within 10 min
        # Tier 3: Exact contract closest within 15 min
        # Tier 4: Exact symbol closest within 15 min
        best_idx = None
        best_rank = None
        for idx, r in enumerate(rows):
            is_con = _row_matches_contract(r)
            is_trig = _is_trigger_entry(r, stream_name)
            diff = _time_diff(r)

            if target_epoch is not None and target_epoch > 0.0:
                if diff is None:
                    continue
                # Prefer entries near the trade timestamp
                if is_con and is_trig and diff <= 600.0:
                    rank = (0, diff)
                elif is_trig and diff <= 600.0:
                    rank = (1, diff)
                elif is_con and diff <= 900.0:
                    rank = (2, diff)
                elif diff <= 900.0:
                    rank = (3, diff)
                elif is_con and is_trig:
                    rank = (4, diff)
                else:
                    continue
            else:
                if is_con and is_trig:
                    rank = (0, -idx)
                elif is_trig:
                    rank = (1, -idx)
                elif is_con:
                    rank = (2, -idx)
                else:
                    rank = (3, -idx)

            if best_rank is None or rank < best_rank:
                best_rank = rank
                best_idx = idx
        return best_idx

    def _slice_context(rows, trig_idx, side_label):
        if trig_idx is None or not rows:
            return []
        lo = max(0, trig_idx - ctx)
        hi = min(len(rows), trig_idx + ctx + 1)
        out = []
        for i in range(lo, hi):
            item = dict(rows[i])
            item.pop("_sort_key", None)
            item.pop("_seq", None)
            item["window_side"] = side_label
            item["offset"] = i - trig_idx
            item["is_trigger"] = (i == trig_idx)
            out.append(item)
        return out

    buy_rows, buyer_files = _load_stream_rows("BUY", buyer_candidates, _row_matches_symbol)
    buy_trig_idx = _pick_trigger_index(buy_rows, buy_epoch, "BUY")
    buy_entries = _slice_context(buy_rows, buy_trig_idx, "BUY")

    sell_applicable = sell_epoch is not None and sell_epoch > 0.0
    sell_rows_all, seller_files = _load_stream_rows("SELL", seller_candidates, _row_matches_symbol)
    # For seller logs, prefer filtering strictly to the contract if contract rows exist
    sell_rows_contract = [r for r in sell_rows_all if _row_matches_contract(r)] if contract_u else []
    sell_pool = sell_rows_contract if sell_rows_contract else sell_rows_all
    sell_trig_idx = _pick_trigger_index(sell_pool, sell_epoch, "SELL") if (sell_applicable or sell_rows_contract) else None
    # If contract is open (no sell_epoch), only show sell window if a trigger SELL actually exists
    if not sell_applicable and sell_trig_idx is not None:
        if not _is_trigger_entry(sell_pool[sell_trig_idx], "SELL"):
            sell_trig_idx = None
    sell_entries = _slice_context(sell_pool, sell_trig_idx, "SELL")

    return {
        "provider": tx_tag,
        "symbol": sym_u,
        "contract": contract_u,
        "context": ctx,
        "buyer_log_files": buyer_files,
        "seller_log_files": seller_files,
        "buy_window": {
            "matched": buy_trig_idx is not None,
            "total_symbol_rows": len(buy_rows),
            "entries": buy_entries,
        },
        "sell_window": {
            "applicable": bool(sell_applicable or sell_trig_idx is not None),
            "matched": sell_trig_idx is not None,
            "total_rows": len(sell_pool),
            "entries": sell_entries,
        },
    }


_STRIKE_BAR_CACHE_LOCK = threading.Lock()
_STRIKE_BAR_CACHE = {}
_MINUTE_KINEMATICS_CACHE_LOCK = threading.Lock()
_MINUTE_KINEMATICS_CACHE = {"sig": None, "index": {}}

_CHAIN_TZ_ABBR_MAP = {
    "PST": "America/Los_Angeles",
    "PDT": "America/Los_Angeles",
    "EST": "America/New_York",
    "EDT": "America/New_York",
    "CST": "America/Chicago",
    "CDT": "America/Chicago",
    "MST": "America/Denver",
    "MDT": "America/Denver",
    "UTC": "UTC",
    "GMT": "UTC",
}

_OPTIONCHAIN_BUY_RE = re.compile(
    r"^optionchain-(.+?)-([A-Za-z0-9._-]+)-BUY-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)
_OPTIONCHAIN_SELL_RE = re.compile(
    r"^optionchain-(.+?)-([A-Za-z0-9._-]+)-SELL-(.+?)-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)
_OPTIONCHAIN_HOLD_RE = re.compile(
    r"^optionchain-(.+)-([A-Za-z0-9._]+)-HOLD_1M-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)

_STRIKE_RANK_LABELS = {
    -2: "-2 ITM",
    -1: "-1 ITM",
    0: "0 ATM",
    1: "+1 OTM",
    2: "+2 OTM",
    3: "+3 OTM",
    4: "+4 OTM",
}


def _parse_chain_tz_stamp(stamp_str: str, tz_abbr: str):
    try:
        naive = datetime.strptime(stamp_str, "%Y%m%dT%H%M%S")
    except ValueError:
        return None
    tz_name = _CHAIN_TZ_ABBR_MAP.get(str(tz_abbr or "").strip().upper())
    try:
        tz = ZoneInfo(tz_name) if tz_name else DISPLAY_TZ
    except Exception:
        tz = DISPLAY_TZ
    return naive.replace(tzinfo=tz).astimezone(UTC)


def _parse_optionchain_file_meta(path: Path, payload: dict):
    """Extract (signal_side, symbol, rsi, event_dt_utc, source, expiry, trigger) from filename + JSON."""
    name = path.name
    side = None
    sym = None
    rsi = None
    dt_utc = None
    source = None
    trigger = None

    m_buy = _OPTIONCHAIN_BUY_RE.match(name)
    if m_buy:
        source, sym, rsi_raw, stamp_s, tz_s, _ = m_buy.groups()
        side = "BUY"
        rsi = _opt_safe_float(rsi_raw, None)
        dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s)
    else:
        m_sell = _OPTIONCHAIN_SELL_RE.match(name)
        if m_sell:
            source, sym, trigger, rsi_raw, stamp_s, tz_s, _ = m_sell.groups()
            side = "SELL"
            rsi = _opt_safe_float(rsi_raw, None)
            dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s)
        else:
            m_hold = _OPTIONCHAIN_HOLD_RE.match(name)
            if m_hold:
                source, sym, rsi_raw, stamp_s, tz_s, _ = m_hold.groups()
                side = "HOLD"
                trigger = "hold_1m"
                rsi = _opt_safe_float(rsi_raw, None)
                dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s)

    if isinstance(payload, dict):
        if payload.get("underlying"):
            sym = str(payload.get("underlying")).strip().upper()
        ts_resolved = None
        for ts_k in ("sell_utc_timestamp", "utc_timestamp"):
            parsed_ts = _opt_parse_utc(payload.get(ts_k))
            if parsed_ts is not None:
                ts_resolved = parsed_ts
                break
        if ts_resolved is None:
            raw_ts = payload.get("timestamp")
            if isinstance(raw_ts, str) and raw_ts.strip():
                try:
                    parsed_raw = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
                    if parsed_raw.tzinfo is not None:
                        ts_resolved = as_utc(parsed_raw)
                    elif dt_utc is None:
                        ts_resolved = parsed_raw.replace(tzinfo=DISPLAY_TZ).astimezone(UTC)
                except ValueError:
                    pass
        if ts_resolved is not None:
            dt_utc = ts_resolved
        if trigger is None and payload.get("exit_trigger"):
            trigger = str(payload.get("exit_trigger"))

    if dt_utc is None:
        try:
            dt_utc = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        except OSError:
            dt_utc = datetime.now(UTC)

    expiry = None
    if isinstance(payload, dict):
        exp_raw = str(payload.get("expiration_date") or "").strip()
        if exp_raw:
            expiry = exp_raw[:10]
        if not expiry:
            for item in payload.get("chain_snapshot") or []:
                if isinstance(item, dict) and item.get("contract"):
                    is_o, _, _, _, exp_p = _parse_occ_contract(item["contract"])
                    if is_o and exp_p:
                        expiry = exp_p
                        break

    return {
        "signal": side,
        "symbol": str(sym or "").strip().upper(),
        "rsi": rsi,
        "dt_utc": as_utc(dt_utc),
        "source": source or (payload.get("provider") if isinstance(payload, dict) else None),
        "expiry": expiry,
        "trigger": trigger,
    }


def _load_minute_summary_kinematics_index():
    """Load {(minute_utc_iso, symbol): kinematics_dict} from logs/minute-summary-*.jsonl (stat-cached)."""
    if not LOG_ROOT.exists() or not LOG_ROOT.is_dir():
        return {}
    files = []
    for p in sorted(LOG_ROOT.glob("minute-summary-*.jsonl")):
        try:
            if not p.is_file():
                continue
            st = p.stat()
            files.append((p, (str(p), int(st.st_mtime_ns), int(st.st_size))))
        except OSError:
            continue

    sig = tuple(item[1] for item in files)
    with _MINUTE_KINEMATICS_CACHE_LOCK:
        if _MINUTE_KINEMATICS_CACHE["sig"] == sig:
            return _MINUTE_KINEMATICS_CACHE["index"]

    idx = {}
    for p, _ in files:
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                for raw in f:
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
                    min_iso = minute_utc(dt).isoformat()
                    rec_provider = str(rec.get("provider") or "").strip().upper() or None
                    nq_block = rec.get("nasdaq_market") if isinstance(rec.get("nasdaq_market"), dict) else None
                    nq_is_pos = (
                        nq_block.get("is_positive")
                        if (isinstance(nq_block, dict) and isinstance(nq_block.get("is_positive"), bool))
                        else None
                    )
                    nq_diff_pct = (
                        _opt_safe_float(nq_block.get("diff_pct"), None)
                        if isinstance(nq_block, dict)
                        else None
                    )
                    if nq_is_pos is not None:
                        idx[(min_iso, "__NASDAQ__")] = {
                            "is_positive": nq_is_pos,
                            "diff_pct": nq_diff_pct,
                        }
                    syms_block = rec.get("symbols") if isinstance(rec.get("symbols"), dict) else {}
                    prio_order = list(_provider_priority_order())

                    def _prov_rank(p_name):
                        pu = str(p_name or "").strip().upper()
                        try:
                            return prio_order.index(pu)
                        except ValueError:
                            return len(prio_order) + 1

                    for sym_k, raw_sym_val in syms_block.items():
                        if not isinstance(raw_sym_val, dict):
                            continue
                        sym_u = str(sym_k).strip().upper()
                        best_p = None
                        best_e = None
                        # Support both flat per-provider MINUTE_SUMMARY lines and nested {sym: {prov: {...}}} lines
                        if rec_provider and any(
                            k in raw_sym_val for k in ("close", "rsi", "rsi_30d", "kinematics", "status")
                        ):
                            kin_sub = raw_sym_val.get("kinematics") if isinstance(raw_sym_val.get("kinematics"), dict) else {}
                            merged_e = dict(kin_sub)
                            merged_e.update(raw_sym_val)
                            best_p = rec_provider
                            best_e = merged_e
                        else:
                            for prov_name in prio_order:
                                cand = raw_sym_val.get(prov_name)
                                if isinstance(cand, dict) and (
                                    _opt_safe_float(cand.get("close"), None) is not None
                                    or _opt_safe_float(cand.get("rsi"), None) is not None
                                ):
                                    best_p, best_e = prov_name, cand
                                    if _opt_safe_float(cand.get("rsi"), None) is not None:
                                        break
                            if best_e is None:
                                for prov_name, cand in raw_sym_val.items():
                                    if isinstance(cand, dict):
                                        best_p, best_e = prov_name, cand
                                        break
                        if isinstance(best_e, dict):
                            close_val = _opt_safe_float(best_e.get("close"), None)
                            rsi_val = _opt_safe_float(best_e.get("rsi"), None)
                            rsi_30d_val = _opt_safe_float(best_e.get("rsi_30d"), None)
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
                            cand_entry = {
                                "provider": best_p,
                                "close": close_val,
                                "rsi": rsi_val,
                                "rsi_30d": rsi_30d_val,
                                "v": v_val,
                                "a": a_val,
                                "regime": best_e.get("regime"),
                                "nasdaq_is_positive": nq_is_pos,
                                "nasdaq_diff_pct": nq_diff_pct,
                            }
                            existing = idx.get((min_iso, sym_u))
                            if existing is None:
                                idx[(min_iso, sym_u)] = cand_entry
                            else:
                                # Prefer higher-priority provider or one with finite RSI/rsi_30d
                                new_score = (
                                    1 if rsi_val is not None else 0,
                                    1 if close_val is not None else 0,
                                    -_prov_rank(best_p),
                                )
                                old_score = (
                                    1 if existing.get("rsi") is not None else 0,
                                    1 if existing.get("close") is not None else 0,
                                    -_prov_rank(existing.get("provider")),
                                )
                                if new_score > old_score:
                                    if cand_entry["rsi_30d"] is None and existing.get("rsi_30d") is not None:
                                        cand_entry["rsi_30d"] = existing["rsi_30d"]
                                    if cand_entry["nasdaq_is_positive"] is None and existing.get("nasdaq_is_positive") is not None:
                                        cand_entry["nasdaq_is_positive"] = existing["nasdaq_is_positive"]
                                        cand_entry["nasdaq_diff_pct"] = existing.get("nasdaq_diff_pct")
                                    idx[(min_iso, sym_u)] = cand_entry
                                else:
                                    if existing.get("rsi_30d") is None and rsi_30d_val is not None:
                                        existing["rsi_30d"] = rsi_30d_val
                                    if existing.get("nasdaq_is_positive") is None and nq_is_pos is not None:
                                        existing["nasdaq_is_positive"] = nq_is_pos
                                        existing["nasdaq_diff_pct"] = nq_diff_pct
        except OSError:
            continue

    with _MINUTE_KINEMATICS_CACHE_LOCK:
        _MINUTE_KINEMATICS_CACHE["sig"] = sig
        _MINUTE_KINEMATICS_CACHE["index"] = idx
    return idx


def _infer_spot_from_chain_snapshot(payload: dict, dt_utc: datetime, symbol: str, kin_index: dict):
    """Recover spot price at chain capture time: explicit -> minute summary close -> strike/distance consensus."""
    if isinstance(payload, dict):
        sp = _opt_safe_float(payload.get("spot_ask_price"), None)
        if sp is not None and sp > 0:
            return round(sp, 4), "snapshot"

    base_min = minute_utc(as_utc(dt_utc))
    for offset in (0, -1, 1, -2):
        m_iso = (base_min + timedelta(minutes=offset)).isoformat()
        kin = kin_index.get((m_iso, symbol))
        if kin and kin.get("close") is not None and kin["close"] > 0:
            return round(float(kin["close"]), 4), "minute_summary"

    chain = payload.get("chain_snapshot") if isinstance(payload, dict) else None
    pairs = []
    for c in chain or []:
        if not isinstance(c, dict):
            continue
        k = _opt_safe_float(c.get("strike"), None)
        d = _opt_safe_float(c.get("distance_from_spot"), None)
        if k is not None and d is not None and k > 0 and d >= 0:
            pairs.append((k, d))
    if not pairs:
        return None, "missing"

    # Candidate spots: k + d (strike below spot) or k - d (strike above spot)
    candidates = []
    for k, d in pairs[:30]:
        if k + d > 0:
            candidates.append(round(k + d, 4))
        if k - d > 0:
            candidates.append(round(k - d, 4))
    if not candidates:
        return None, "missing"

    best_s = None
    best_err = None
    for cand in set(candidates):
        err = sum(abs(abs(k - cand) - d) for k, d in pairs)
        if best_err is None or err < best_err:
            best_err = err
            best_s = cand
    if best_s is not None and best_s > 0:
        return round(best_s, 4), "inferred_from_chain"
    return None, "missing"


def _resolve_alpaca_option_data_client_for_analysis(coordinator=None):
    """Return an Alpaca OptionHistoricalDataClient if credentials are configured, else None."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        if getattr(oh, "_option_data_client", None) is not None:
            return oh._option_data_client
        creds = getattr(oh, "_credentials", None) or {}
        if creds.get("alpaca_key") and creds.get("alpaca_secret"):
            try:
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                client = OptionHistoricalDataClient(creds["alpaca_key"], creds["alpaca_secret"])
                oh._option_data_client = client
                return client
            except Exception:
                pass

    for reg_key in ("OPTION_BUYER", "OPTION_SELLER", "POSITIONS_MONITOR"):
        router = (PROVIDER_REGISTRY.get(reg_key) or {}).get("router")
        if router is None:
            continue
        oc = getattr(router, "option_data_client", None)
        if oc is not None and not isinstance(oc, TastytradeClient):
            return oc
        rc = getattr(router, "credentials", None) or {}
        if rc.get("alpaca_key") and rc.get("alpaca_secret"):
            try:
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                return OptionHistoricalDataClient(rc["alpaca_key"], rc["alpaca_secret"])
            except Exception:
                pass

    env_key = os.getenv("ALPACA_API_KEY", "").strip()
    env_sec = os.getenv("ALPACA_SECRET_KEY", "").strip()
    if not env_key or not env_sec:
        try:
            _, loaded_keys = load_settings(resolve_parms_ini_path())
            env_key = env_key or str((loaded_keys or {}).get("alpaca_key") or "").strip()
            env_sec = env_sec or str((loaded_keys or {}).get("alpaca_secret") or "").strip()
        except Exception:
            pass
    if env_key and env_sec:
        try:
            try:
                from alpaca.data.historical.option import OptionHistoricalDataClient
            except ImportError:
                from alpaca.data.historical import OptionHistoricalDataClient
            return OptionHistoricalDataClient(env_key, env_sec)
        except Exception:
            return None
    return None


def _resolve_tastytrade_option_data_client_for_analysis(coordinator=None):
    """Return a Tastytrade Prod TastytradeClient if credentials are configured, else None."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        tc = getattr(oh, "_trading_client", None)
        if isinstance(tc, TastytradeClient) and tc.has_env_credentials("prod"):
            return tc
        creds = getattr(oh, "_credentials", None) or {}
        if creds.get("tastytrade_prod_client_secret") and creds.get(
            "tastytrade_prod_refresh_token"
        ):
            try:
                client = _build_tastytrade_quote_client(creds)
                if client is not None:
                    return client
            except Exception:
                pass

    for reg_key in (
        "OPTION_CHAIN_COLLECTOR",
        "OPTION_BUYER",
        "OPTION_SELLER",
        "POSITIONS_MONITOR",
        "TRADINGVIEW",
    ):
        router = (PROVIDER_REGISTRY.get(reg_key) or {}).get("router")
        if router is None:
            continue
        for attr in ("option_client", "option_chain_client", "_exit_chain_client", "client"):
            cand = getattr(router, attr, None)
            if isinstance(cand, TastytradeClient) and cand.has_env_credentials("prod"):
                return cand
        rc = getattr(router, "credentials", None) or {}
        if rc.get("tastytrade_prod_client_secret") and rc.get(
            "tastytrade_prod_refresh_token"
        ):
            try:
                client = _build_tastytrade_quote_client(rc)
                if client is not None:
                    return client
            except Exception:
                pass

    env_creds = {
        "tastytrade_prod_client_id": os.getenv("TASTYTRADE_PROD_CLIENT_ID", "").strip(),
        "tastytrade_prod_client_secret": os.getenv(
            "TASTYTRADE_PROD_CLIENT_SECRET", ""
        ).strip(),
        "tastytrade_prod_refresh_token": os.getenv(
            "TASTYTRADE_PROD_REFRESH_TOKEN", ""
        ).strip(),
    }
    if env_creds["tastytrade_prod_client_secret"] and env_creds[
        "tastytrade_prod_refresh_token"
    ]:
        try:
            return _build_tastytrade_quote_client(env_creds)
        except Exception:
            pass
    try:
        loaded_keys, _ = load_settings()
        if isinstance(loaded_keys, dict):
            return _build_tastytrade_quote_client(loaded_keys)
    except Exception:
        pass
    return None


def _fetch_strike_option_bars_cached(symbol_ranges, coordinator=None, force_refresh=False):
    """Fetch {contract: {minute_dt: {"c": float, "h": float}}} from Alpaca or Tastytrade Prod DXLink with TTL cache."""
    bars_out = {sym: {} for sym in symbol_ranges.keys()}
    if not symbol_ranges:
        return bars_out, True, None

    now_utc = datetime.now(UTC)
    now_mono = time.monotonic()
    to_fetch = {}

    if not force_refresh:
        with _STRIKE_BAR_CACHE_LOCK:
            for sym, (s_dt, e_dt) in symbol_ranges.items():
                s_min = minute_utc(as_utc(s_dt))
                e_min = minute_utc(as_utc(e_dt))
                cached = _STRIKE_BAR_CACHE.get(sym)
                if cached is not None:
                    ttl = 90.0 if (now_utc - e_min).total_seconds() < 7200.0 else 3600.0
                    c_start = cached.get("start_min")
                    c_end = cached.get("end_min")
                    if (
                        (now_mono - cached.get("fetched_mono", 0.0)) < ttl
                        and c_start is not None
                        and c_end is not None
                        and c_start <= s_min
                        and c_end >= e_min
                    ):
                        bars_out[sym] = {
                            m: dict(v)
                            for m, v in (cached.get("bars") or {}).items()
                            if s_min <= m <= e_min
                        }
                        continue
                to_fetch[sym] = (s_min, e_min)
    else:
        to_fetch = {
            sym: (minute_utc(as_utc(r[0])), minute_utc(as_utc(r[1])))
            for sym, r in symbol_ranges.items()
        }

    # Overlay any live/in-memory tracker history points first
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        with oh._lock:
            tracked_pools = list(oh.open_contracts.values()) + list(oh.closed_contracts)
        for item in tracked_pools:
            con = str(item.get("contract") or "").strip().upper()
            if con not in bars_out:
                continue
            for pt in item.get("history") or []:
                pt_dt = _opt_parse_utc(pt.get("minute_utc") or pt.get("timestamp"))
                pt_p = _opt_safe_float(pt.get("price"), None)
                if pt_dt is not None and pt_p is not None and pt_p > 0:
                    m_k = minute_utc(pt_dt)
                    bars_out[con].setdefault(m_k, {"c": pt_p, "h": pt_p})

    if not to_fetch:
        return bars_out, True, None

    preferred_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
    fetched_map = {}
    used_provider_label = None

    if preferred_prov == "tastytrade":
        tt_client = _resolve_tastytrade_option_data_client_for_analysis(coordinator)
        if tt_client is not None:
            fetched_map = tt_client.get_historical_bars_batch(to_fetch, is_option=True) or {}
            used_provider_label = "Tastytrade DXLink"
        else:
            return (
                bars_out,
                False,
                "Tastytrade Prod option bar credentials unavailable (showing snapshot quotes & trades only)",
            )
    else:
        client = _resolve_alpaca_option_data_client_for_analysis(coordinator)
        if client is None:
            tt_client = _resolve_tastytrade_option_data_client_for_analysis(coordinator)
            if tt_client is not None:
                fetched_map = tt_client.get_historical_bars_batch(to_fetch, is_option=True) or {}
                used_provider_label = "Tastytrade DXLink"
            else:
                return (
                    bars_out,
                    False,
                    "Alpaca/Tastytrade option bar credentials unavailable (showing snapshot quotes & trades only)",
                )
        else:
            try:
                from alpaca.data.requests import OptionBarsRequest
            except Exception:
                return bars_out, False, "alpaca.data.requests.OptionBarsRequest unavailable"

            def _parse_bar_list(sym_u, raw_bars):
                per_min = {}
                for b in raw_bars or []:
                    ts = _opt_parse_utc(
                        b.get("timestamp") if isinstance(b, dict) else getattr(b, "timestamp", None)
                    )
                    close_p = _opt_safe_float(
                        b.get("close") if isinstance(b, dict) else getattr(b, "close", None), None
                    )
                    high_p = _opt_safe_float(
                        b.get("high") if isinstance(b, dict) else getattr(b, "high", None), None
                    )
                    if ts is not None and close_p is not None and close_p > 0:
                        mk = minute_utc(ts)
                        h_eff = high_p if (high_p is not None and high_p >= close_p) else close_p
                        per_min[mk] = {"c": round(float(close_p), 4), "h": round(float(h_eff), 4)}
                return per_min

            items = list(to_fetch.items())
            chunk_size = 10
            for i in range(0, len(items), chunk_size):
                chunk = items[i : i + chunk_size]
                chunk_syms = [s for s, _ in chunk]
                min_start = min(r[0] for _, r in chunk)
                max_end = max(r[1] for _, r in chunk) + MINUTE
                try:
                    req = OptionBarsRequest(
                        symbol_or_symbols=chunk_syms,
                        timeframe=TimeFrame.Minute,
                        start=min_start,
                        end=max_end,
                    )
                    resp = client.get_option_bars(req)
                    raw_dict = getattr(resp, "data", resp)
                    if isinstance(raw_dict, dict):
                        for raw_sym, b_list in raw_dict.items():
                            s_u = str(raw_sym).strip().upper()
                            fetched_map[s_u] = _parse_bar_list(s_u, b_list)
                    for s_u in chunk_syms:
                        fetched_map.setdefault(s_u, {})
                except Exception:
                    for s_u, (s_min, e_min) in chunk:
                        try:
                            req = OptionBarsRequest(
                                symbol_or_symbols=s_u,
                                timeframe=TimeFrame.Minute,
                                start=s_min,
                                end=e_min + MINUTE,
                            )
                            resp = client.get_option_bars(req)
                            raw_dict = getattr(resp, "data", resp)
                            if isinstance(raw_dict, dict):
                                b_list = raw_dict.get(s_u) or (
                                    next(iter(raw_dict.values()), []) if raw_dict else []
                                )
                                fetched_map[s_u] = _parse_bar_list(s_u, b_list)
                            else:
                                fetched_map[s_u] = {}
                        except Exception:
                            fetched_map[s_u] = {}
            used_provider_label = "Alpaca"

    with _STRIKE_BAR_CACHE_LOCK:
        for s_u, (s_min, e_min) in to_fetch.items():
            fresh_bars = fetched_map.get(s_u, {})
            existing = _STRIKE_BAR_CACHE.get(s_u)
            if existing is not None:
                merged = dict(existing.get("bars") or {})
                merged.update(fresh_bars)
                new_start = min(existing.get("start_min") or s_min, s_min)
                new_end = max(existing.get("end_min") or e_min, e_min)
            else:
                merged = dict(fresh_bars)
                new_start = s_min
                new_end = e_min
            _STRIKE_BAR_CACHE[s_u] = {
                "fetched_mono": now_mono,
                "start_min": new_start,
                "end_min": new_end,
                "bars": merged,
            }
            for mk, bval in merged.items():
                if s_min <= mk <= e_min:
                    bars_out[s_u][mk] = dict(bval)

    return bars_out, True, f"{used_provider_label or 'Option'} 1m bars fetched for {len(bars_out)} strike contracts"


def analyze_option_chain_strikes(
    coordinator=None, symbol_filter: str = "", limit: int = 25, force_refresh: bool = False
):
    """Compare candidate option strikes (-2 ITM to +4 OTM) captured at BUY signals across sell horizons."""
    chain_dir = LOG_ROOT / "optionchains"
    sym_q = str(symbol_filter or "").strip().upper()
    try:
        eff_limit = max(1, min(100, int(limit or 25)))
    except (TypeError, ValueError):
        eff_limit = 25

    if not chain_dir.exists() or not chain_dir.is_dir():
        return {
            "symbol_filter": sym_q,
            "limit": eff_limit,
            "bars_available": True,
            "bars_note": "No optionchains directory yet",
            "summary": {
                "total_signals": 0,
                "executed_signals": 0,
                "exit_chains_matched": 0,
                "by_rank": [],
                "best_rank_15m": None,
                "best_rank_actual": None,
            },
            "events": [],
        }

    kin_index = _load_minute_summary_kinematics_index()
    buy_records = []
    sell_records = []

    for path in chain_dir.glob("*.json"):
        try:
            if not path.is_file():
                continue
            raw_txt = path.read_text(encoding="utf-8", errors="replace")
            payload = json.loads(raw_txt)
        except Exception:
            continue
        if not isinstance(payload, dict) or payload.get("error"):
            continue
        meta = _parse_optionchain_file_meta(path, payload)
        if not meta["symbol"]:
            continue
        if sym_q and meta["symbol"] != sym_q:
            continue
        if meta["signal"] == "BUY":
            buy_records.append((meta["dt_utc"], path, payload, meta))
        elif meta["signal"] == "SELL":
            sell_records.append((meta["dt_utc"], path, payload, meta))

    buy_records.sort(key=lambda item: item[0], reverse=True)
    buy_records = buy_records[:eff_limit]

    # Collect known trades (closed + open + submitted logs) to match BUY signals with actual trades
    all_trades = []
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        with oh._lock:
            for c in oh.closed_contracts:
                if isinstance(c, dict) and not c.get("dry_run"):
                    all_trades.append({
                        "status": "closed",
                        "contract": str(c.get("contract") or "").strip().upper(),
                        "underlying": str(c.get("underlying") or "").strip().upper(),
                        "expiry": c.get("expiry"),
                        "entry_price": _opt_safe_float(c.get("entry_price"), None),
                        "exit_price": _opt_safe_float(c.get("exit_price"), None),
                        "purchased_dt": _opt_parse_utc(c.get("purchased_at_utc")),
                        "sold_dt": _opt_parse_utc(c.get("sold_at_utc")),
                        "hold_minutes": _opt_safe_float(c.get("hold_minutes"), None),
                        "total_pnl_pct": _opt_safe_float(c.get("total_pnl_pct"), None),
                        "total_pnl_dollars": _opt_safe_float(c.get("total_pnl_dollars"), None),
                        "reason": c.get("reason") or c.get("buy_reason"),
                    })
            for c in oh.open_contracts.values():
                if isinstance(c, dict) and not c.get("dry_run"):
                    all_trades.append({
                        "status": "open",
                        "contract": str(c.get("contract") or "").strip().upper(),
                        "underlying": str(c.get("underlying") or "").strip().upper(),
                        "expiry": c.get("expiry"),
                        "entry_price": _opt_safe_float(c.get("entry_price"), None),
                        "exit_price": _opt_safe_float(c.get("current_price"), None),
                        "purchased_dt": _opt_parse_utc(c.get("purchased_at_utc")),
                        "sold_dt": None,
                        "hold_minutes": None,
                        "total_pnl_pct": _opt_safe_float(c.get("pnl_pct"), None),
                        "total_pnl_dollars": _opt_safe_float(c.get("pnl_dollars"), None),
                        "reason": c.get("buy_reason"),
                    })

    # Pre-index SELL optionchain snapshots by (symbol, expiry)
    sell_by_sym_exp = {}
    for s_dt, _, s_payload, s_meta in sell_records:
        key = (s_meta["symbol"], s_meta["expiry"] or "")
        by_con = {}
        for c in s_payload.get("chain_snapshot") or []:
            if isinstance(c, dict) and c.get("contract"):
                by_con[str(c["contract"]).strip().upper()] = c
        sell_by_sym_exp.setdefault(key, []).append((s_dt, s_meta, by_con))

    now_utc = datetime.now(UTC)
    prepared_events = []
    bar_ranges = {}

    for buy_dt, path, payload, meta in buy_records:
        sym = meta["symbol"]
        spot, spot_source = _infer_spot_from_chain_snapshot(payload, buy_dt, sym, kin_index)
        if spot is None or spot <= 0:
            continue

        # Determine dominant option type
        raw_opt_type = str(payload.get("option_type") or "").strip().upper()
        right = "PUT" if raw_opt_type == "PUT" else "CALL"
        chain = [
            dict(c) for c in (payload.get("chain_snapshot") or [])
            if isinstance(c, dict) and _opt_safe_float(c.get("strike"), None) is not None and c.get("contract")
        ]
        if not raw_opt_type and chain:
            _, _, first_r, _, _ = _parse_occ_contract(chain[0]["contract"])
            if first_r in {"CALL", "PUT"}:
                right = first_r

        # Match executed trade by underlying + purchase time [-120s, +600s]
        matched_trade = None
        best_tdiff = None
        for tr in all_trades:
            if tr["underlying"] != sym:
                continue
            p_dt = tr.get("purchased_dt")
            if p_dt is None:
                continue
            diff = (p_dt - buy_dt).total_seconds()
            if -120.0 <= diff <= 600.0:
                if best_tdiff is None or abs(diff) < best_tdiff:
                    best_tdiff = abs(diff)
                    matched_trade = tr

        # Match SELL exit-time option chain snapshot
        matched_sell_chain = None
        exp_key = (sym, meta["expiry"] or "")
        sell_cands = sell_by_sym_exp.get(exp_key, [])
        if matched_trade and matched_trade.get("sold_dt") is not None:
            sdt = matched_trade["sold_dt"]
            best_sdiff = None
            for cand_dt, cand_meta, by_con in sell_cands:
                sd = abs((cand_dt - sdt).total_seconds())
                if sd <= 240.0 and (best_sdiff is None or sd < best_sdiff):
                    best_sdiff = sd
                    matched_sell_chain = by_con
        elif sell_cands:
            for cand_dt, _, by_con in sell_cands:
                sd = (cand_dt - buy_dt).total_seconds()
                if 30.0 <= sd <= 21600.0:
                    matched_sell_chain = by_con
                    break

        # Assign OTM ranks matching get_one_contract (+2 == 2nd OTM)
        if right == "CALL":
            itm_atm = sorted([c for c in chain if float(c["strike"]) <= spot], key=lambda c: float(c["strike"]), reverse=True)
            otm = sorted([c for c in chain if float(c["strike"]) > spot], key=lambda c: float(c["strike"]))
        else:
            itm_atm = sorted([c for c in chain if float(c["strike"]) >= spot], key=lambda c: float(c["strike"]))
            otm = sorted([c for c in chain if float(c["strike"]) < spot], key=lambda c: float(c["strike"]), reverse=True)

        ranked_cands = []
        for idx, c in enumerate(itm_atm[:3]):
            ranked_cands.append((-idx, c))
        for idx, c in enumerate(otm[:4], start=1):
            ranked_cands.append((idx, c))
        ranked_cands.sort(key=lambda pair: pair[0])

        buy_min = minute_utc(buy_dt)
        sold_dt = matched_trade.get("sold_dt") if matched_trade else None
        horizon_end = buy_min + timedelta(minutes=65)
        if sold_dt is not None:
            horizon_end = max(horizon_end, minute_utc(sold_dt) + timedelta(minutes=3))
        horizon_end = min(horizon_end, buy_min + timedelta(minutes=390), minute_utc(now_utc) + MINUTE)
        start_req = buy_min - MINUTE

        cand_list = []
        for rank, c in ranked_cands:
            con = str(c.get("contract") or "").strip().upper()
            if con and horizon_end > start_req:
                prev_r = bar_ranges.get(con)
                if prev_r is None:
                    bar_ranges[con] = (start_req, horizon_end)
                else:
                    bar_ranges[con] = (min(prev_r[0], start_req), max(prev_r[1], horizon_end))
            cand_list.append((rank, c, con))

        base_kin = kin_index.get((buy_min.isoformat(), sym)) or kin_index.get(((buy_min - MINUTE).isoformat(), sym)) or {}
        prepared_events.append({
            "event_id": path.name,
            "filename": path.name,
            "symbol": sym,
            "right": right,
            "expiry": meta["expiry"],
            "rsi": meta["rsi"] if meta["rsi"] is not None else base_kin.get("rsi"),
            "rsi_30d": base_kin.get("rsi_30d"),
            "buy_dt": buy_dt,
            "buy_min": buy_min,
            "horizon_end": horizon_end,
            "spot_price": spot,
            "spot_source": spot_source,
            "kinematics": base_kin,
            "matched_trade": matched_trade,
            "matched_sell_chain": matched_sell_chain,
            "cand_list": cand_list,
        })

    bars_map, bars_available, bars_note = _fetch_strike_option_bars_cached(
        bar_ranges, coordinator=coordinator, force_refresh=force_refresh
    )

    def _lookup_bar_near(con_bars, target_min):
        if not con_bars:
            return None
        if target_min in con_bars:
            return con_bars[target_min].get("c")
        for delta_m in (-1, 1, -2, 2, -3):
            cand = con_bars.get(target_min + timedelta(minutes=delta_m))
            if cand and cand.get("c"):
                return cand["c"]
        return None

    events_out = []
    rank_stats = {
        rk: {
            "otm_rank": rk,
            "label": _STRIKE_RANK_LABELS[rk],
            "asks": [],
            "spreads": [],
            "deltas": [],
            "ret_5m": [],
            "ret_10m": [],
            "ret_15m": [],
            "ret_30m": [],
            "ret_60m": [],
            "ret_actual": [],
            "ret_peak": [],
            "best_15m": 0,
            "best_actual": 0,
        }
        for rk in range(-2, 5)
    }

    executed_count = 0
    exit_chain_count = 0

    for ev in prepared_events:
        tr = ev["matched_trade"]
        if tr is not None:
            executed_count += 1
        sell_chain = ev["matched_sell_chain"]
        if sell_chain is not None:
            exit_chain_count += 1

        sold_min = minute_utc(tr["sold_dt"]) if (tr and tr.get("sold_dt")) else None
        matched_con = tr.get("contract") if tr else None

        candidates_out = []
        best_15_rk, best_15_ret = None, None
        best_act_rk, best_act_ret = None, None

        for rk, c, con in ev["cand_list"]:
            bid = _opt_safe_float(c.get("bid"), 0.0) or 0.0
            ask = _opt_safe_float(c.get("ask"), 0.0) or 0.0
            mid = _opt_safe_float(c.get("mid"), None)
            if mid is None and bid > 0 and ask > 0:
                mid = round((bid + ask) / 2.0, 4)
            spread_pct = _opt_safe_float(c.get("spread_pct"), None)
            if spread_pct is None and mid and mid > 0 and ask >= bid:
                spread_pct = round(((ask - bid) / mid) * 100.0, 2)
            delta_v = _opt_safe_float(c.get("delta"), None)
            iv_v = _opt_safe_float(c.get("iv"), None)
            oi_raw = _opt_safe_float(c.get("open_interest"), None)
            oi_v = int(oi_raw) if oi_raw is not None else None

            con_bars = bars_map.get(con, {})
            entry_bar_px = _lookup_bar_near(con_bars, ev["buy_min"])
            entry_ref = (
                ask if ask > 0 else (mid if (mid and mid > 0) else (_opt_safe_float(c.get("last_price"), None) or entry_bar_px))
            )

            horizons = {}
            for h_key, h_mins in (("5m", 5), ("10m", 10), ("15m", 15), ("30m", 30), ("60m", 60)):
                t_min = ev["buy_min"] + timedelta(minutes=h_mins)
                px = _lookup_bar_near(con_bars, t_min) if t_min <= now_utc else None
                if px is not None and entry_ref and entry_ref > 0:
                    ret_p = round(((px - entry_ref) / entry_ref) * 100.0, 2)
                    pnl_d = round((px - entry_ref) * 100.0, 2)
                    horizons[h_key] = {"price": round(px, 4), "ret_pct": ret_p, "pnl_dollars": pnl_d}
                    rank_stats[rk][f"ret_{h_key}"].append(ret_p)
                    if h_key == "15m" and (best_15_ret is None or ret_p > best_15_ret):
                        best_15_ret = ret_p
                        best_15_rk = rk
                else:
                    horizons[h_key] = None

            # Actual exit horizon
            act_px = None
            if sold_min is not None:
                if matched_con == con and tr.get("exit_price") and tr["exit_price"] > 0:
                    act_px = float(tr["exit_price"])
                else:
                    act_px = _lookup_bar_near(con_bars, sold_min)
            if act_px is not None and entry_ref and entry_ref > 0:
                act_ret = round(((act_px - entry_ref) / entry_ref) * 100.0, 2)
                horizons["actual"] = {
                    "price": round(act_px, 4),
                    "ret_pct": act_ret,
                    "pnl_dollars": round((act_px - entry_ref) * 100.0, 2),
                }
                rank_stats[rk]["ret_actual"].append(act_ret)
                if best_act_ret is None or act_ret > best_act_ret:
                    best_act_ret = act_ret
                    best_act_rk = rk
            else:
                horizons["actual"] = None

            # Peak within hold/60m window
            peak_px = None
            for bm, bval in con_bars.items():
                if ev["buy_min"] < bm <= ev["horizon_end"]:
                    cand_h = bval.get("h") or bval.get("c")
                    if cand_h and (peak_px is None or cand_h > peak_px):
                        peak_px = cand_h
            if peak_px is not None and entry_ref and entry_ref > 0:
                pk_ret = round(((peak_px - entry_ref) / entry_ref) * 100.0, 2)
                horizons["peak"] = {
                    "price": round(peak_px, 4),
                    "ret_pct": pk_ret,
                    "pnl_dollars": round((peak_px - entry_ref) * 100.0, 2),
                }
                rank_stats[rk]["ret_peak"].append(pk_ret)
            else:
                horizons["peak"] = None

            if ask > 0:
                rank_stats[rk]["asks"].append(ask)
            if spread_pct is not None:
                rank_stats[rk]["spreads"].append(spread_pct)
            if delta_v is not None:
                rank_stats[rk]["deltas"].append(delta_v)

            exit_snap = sell_chain.get(con) if sell_chain else None
            exit_bid = _opt_safe_float(exit_snap.get("bid"), None) if exit_snap else None
            exit_ask = _opt_safe_float(exit_snap.get("ask"), None) if exit_snap else None
            exit_spread_pct = _opt_safe_float(exit_snap.get("spread_pct"), None) if exit_snap else None
            if exit_spread_pct is None and exit_bid and exit_ask and exit_ask >= exit_bid and (exit_bid + exit_ask) > 0:
                exit_mid = (exit_bid + exit_ask) / 2.0
                exit_spread_pct = round(((exit_ask - exit_bid) / exit_mid) * 100.0, 2)

            candidates_out.append({
                "otm_rank": rk,
                "label": _STRIKE_RANK_LABELS.get(rk, f"{rk:+d}"),
                "contract": con,
                "strike": round(float(c["strike"]), 4),
                "bid": round(bid, 4),
                "ask": round(ask, 4),
                "mid": mid,
                "spread_pct": spread_pct,
                "delta": delta_v,
                "iv": iv_v,
                "open_interest": oi_v,
                "is_current_pick": rk == 2,
                "is_matched_contract": bool(matched_con and matched_con == con),
                "exit_bid": exit_bid,
                "exit_ask": exit_ask,
                "exit_spread_pct": exit_spread_pct,
                "horizons": horizons,
            })

        if best_15_rk is not None and best_15_rk in rank_stats:
            rank_stats[best_15_rk]["best_15m"] += 1
        if best_act_rk is not None and best_act_rk in rank_stats:
            rank_stats[best_act_rk]["best_actual"] += 1

        disp_dt = as_display_tz(ev["buy_dt"])
        tr_out = None
        if tr is not None:
            tr_out = {
                "status": tr.get("status"),
                "contract": tr.get("contract"),
                "entry_price": tr.get("entry_price"),
                "exit_price": tr.get("exit_price"),
                "hold_minutes": tr.get("hold_minutes"),
                "total_pnl_pct": tr.get("total_pnl_pct"),
                "total_pnl_dollars": tr.get("total_pnl_dollars"),
                "reason": tr.get("reason"),
            }

        events_out.append({
            "event_id": ev["event_id"],
            "filename": ev["filename"],
            "symbol": ev["symbol"],
            "right": ev["right"],
            "expiry": ev["expiry"],
            "rsi": round(float(ev["rsi"]), 2) if ev["rsi"] is not None else None,
            "rsi_30d": round(float(ev["rsi_30d"]), 2) if ev.get("rsi_30d") is not None else None,
            "timestamp_utc": ev["buy_dt"].isoformat(),
            "timestamp_display": format_display_ts(ev["buy_dt"], "%Y-%m-%d %H:%M %Z"),
            "timestamp_short": disp_dt.strftime("%m-%d %H:%M"),
            "spot_price": ev["spot_price"],
            "spot_source": ev["spot_source"],
            "kinematics": ev["kinematics"],
            "matched_trade": tr_out,
            "best_rank_15m": best_15_rk,
            "best_rank_15m_label": _STRIKE_RANK_LABELS.get(best_15_rk) if best_15_rk is not None else None,
            "best_rank_actual": best_act_rk,
            "best_rank_actual_label": _STRIKE_RANK_LABELS.get(best_act_rk) if best_act_rk is not None else None,
            "candidates": candidates_out,
        })

    def _avg_or_none(vals, dec=2):
        return round(sum(vals) / len(vals), dec) if vals else None

    by_rank_out = []
    best_summary_15m = None
    best_summary_actual = None

    for rk in range(-2, 5):
        st = rank_stats[rk]
        cnt = max(len(st["asks"]), len(st["ret_15m"]), len(st["ret_5m"]), len(st["ret_actual"]))
        if cnt == 0:
            continue
        avg_15 = _avg_or_none(st["ret_15m"])
        avg_act = _avg_or_none(st["ret_actual"])
        wins_15 = sum(1 for v in st["ret_15m"] if v > 0)
        win_rate_15 = round((wins_15 / len(st["ret_15m"])) * 100.0, 1) if st["ret_15m"] else None
        row = {
            "otm_rank": rk,
            "label": st["label"],
            "count": cnt,
            "avg_entry_ask": _avg_or_none(st["asks"]),
            "avg_spread_pct": _avg_or_none(st["spreads"], 1),
            "avg_delta": _avg_or_none(st["deltas"], 2),
            "avg_ret_5m": _avg_or_none(st["ret_5m"]),
            "avg_ret_10m": _avg_or_none(st["ret_10m"]),
            "avg_ret_15m": avg_15,
            "avg_ret_30m": _avg_or_none(st["ret_30m"]),
            "avg_ret_60m": _avg_or_none(st["ret_60m"]),
            "avg_ret_actual": avg_act,
            "avg_ret_peak": _avg_or_none(st["ret_peak"]),
            "win_rate_15m": win_rate_15,
            "best_count_15m": st["best_15m"],
            "best_count_actual": st["best_actual"],
        }
        by_rank_out.append(row)
        if avg_15 is not None and (best_summary_15m is None or avg_15 > best_summary_15m["avg_ret"]):
            best_summary_15m = {"otm_rank": rk, "label": st["label"], "avg_ret": avg_15}
        if avg_act is not None and (best_summary_actual is None or avg_act > best_summary_actual["avg_ret"]):
            best_summary_actual = {"otm_rank": rk, "label": st["label"], "avg_ret": avg_act}

    return {
        "symbol_filter": sym_q,
        "limit": eff_limit,
        "bars_available": bars_available,
        "bars_note": bars_note,
        "summary": {
            "total_signals": len(events_out),
            "executed_signals": executed_count,
            "exit_chains_matched": exit_chain_count,
            "by_rank": by_rank_out,
            "best_rank_15m": best_summary_15m,
            "best_rank_actual": best_summary_actual,
        },
        "events": events_out,
    }


def _compute_findbest_view_metrics(
    points: list,
    entry_price: float,
    exit_price: float,
    qty: int,
    buy_dt: datetime,
    sell_dt: datetime,
    live_params: dict,
):
    """Compute core Find Best statistics + lib/parms.ini tuning analytics for a point timeline."""
    ordered = sorted(points, key=lambda p: (p["timestamp_epoch_ms"], 0 if p["source"] == "optionchain" else 1))
    total = len(ordered)
    chain_count = sum(1 for p in ordered if p["source"] == "optionchain")
    hist_count = sum(1 for p in ordered if p["source"] != "optionchain")

    actual_pnl_pct = (
        round(((exit_price - entry_price) / entry_price) * 100.0, 2)
        if (entry_price is not None and entry_price > 0 and exit_price is not None)
        else None
    )
    actual_pnl_dollars = (
        round((exit_price - entry_price) * qty * 100.0, 2)
        if (entry_price is not None and exit_price is not None)
        else None
    )

    if total == 0:
        return {
            "total_points": 0,
            "chain_points_count": 0,
            "history_points_count": 0,
            "profitable_count": 0,
            "profitable_pct_of_total": 0.0,
            "profitable_avg_pnl_pct": None,
            "profitable_avg_pnl_dollars": None,
            "profitable_median_pnl_pct": None,
            "losing_count": 0,
            "losing_pct_of_total": 0.0,
            "losing_avg_pnl_pct": None,
            "losing_avg_pnl_dollars": None,
            "losing_median_pnl_pct": None,
            "breakeven_count": 0,
            "best_point": None,
            "worst_point": None,
            "profit_left_pct": None,
            "profit_left_dollars": None,
            "exit_capture_efficiency_pct": None,
            "post_peak_drawdown_pct": None,
            "profit_target_ladder": [],
            "trailing_stop_grid": [],
            "diagnostics": {},
            "liquidity": {"chain_samples": 0},
            "tuning_insights": [],
            "points": [],
        }

    # Annotate running high-water mark & relative drawdown from peak (exact OptionSeller formula)
    running_peak_pnl = None
    for p in ordered:
        pnl_p = p["pnl_pct"]
        if running_peak_pnl is None or pnl_p > running_peak_pnl:
            running_peak_pnl = pnl_p
        peak_factor = 1.0 + (running_peak_pnl / 100.0)
        cur_factor = 1.0 + (pnl_p / 100.0)
        if peak_factor > 0 and cur_factor < peak_factor:
            dd = ((peak_factor - cur_factor) / peak_factor) * 100.0
        else:
            dd = 0.0
        p["running_peak_pnl_pct"] = round(running_peak_pnl, 2)
        p["drawdown_from_peak_pct"] = round(dd, 2)

    profitable = [p for p in ordered if p["pnl_pct"] > 0]
    losing = [p for p in ordered if p["pnl_pct"] < 0]
    breakeven = [p for p in ordered if p["pnl_pct"] == 0]

    def _median(vals):
        if not vals:
            return None
        s = sorted(vals)
        n = len(s)
        mid = n // 2
        return round((s[mid] if n % 2 == 1 else (s[mid - 1] + s[mid]) / 2.0), 2)

    prof_avg_pct = (
        round(sum(p["pnl_pct"] for p in profitable) / len(profitable), 2)
        if profitable
        else None
    )
    prof_avg_dol = (
        round(sum(p["pnl_dollars"] for p in profitable) / len(profitable), 2)
        if profitable
        else None
    )
    loss_avg_pct = (
        round(sum(p["pnl_pct"] for p in losing) / len(losing), 2)
        if losing
        else None
    )
    loss_avg_dol = (
        round(sum(p["pnl_dollars"] for p in losing) / len(losing), 2)
        if losing
        else None
    )

    best_pt = max(ordered, key=lambda p: (p["pnl_pct"], -p["timestamp_epoch_ms"]))
    worst_pt = min(ordered, key=lambda p: (p["pnl_pct"], p["timestamp_epoch_ms"]))

    profit_left_pct = (
        round(best_pt["pnl_pct"] - actual_pnl_pct, 2)
        if actual_pnl_pct is not None
        else None
    )
    profit_left_dollars = (
        round(best_pt["pnl_dollars"] - actual_pnl_dollars, 2)
        if actual_pnl_dollars is not None
        else None
    )
    exit_capture_eff = (
        round((actual_pnl_pct / best_pt["pnl_pct"]) * 100.0, 1)
        if (actual_pnl_pct is not None and best_pt["pnl_pct"] > 0)
        else None
    )
    post_peak_dd = None
    if actual_pnl_pct is not None:
        pf = 1.0 + (best_pt["pnl_pct"] / 100.0)
        cf = 1.0 + (actual_pnl_pct / 100.0)
        if pf > 0 and cf < pf:
            post_peak_dd = round(((pf - cf) / pf) * 100.0, 2)
        else:
            post_peak_dd = 0.0

    # Profit Target Ladder ([option_seller] profit_target_pct)
    cfg_pt = float(live_params.get("profit_target_pct") or 25.0)
    target_levels = sorted(set([5.0, 10.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0, round(cfg_pt, 2)]))
    pt_ladder = []
    for lvl in target_levels:
        hit_pt = next((p for p in ordered if p["pnl_pct"] >= lvl), None)
        pt_ladder.append({
            "target_pct": lvl,
            "is_current_param": abs(lvl - cfg_pt) < 1e-6,
            "hit": hit_pt is not None,
            "first_hit_epoch_ms": hit_pt["timestamp_epoch_ms"] if hit_pt else None,
            "first_hit_minutes": hit_pt["minutes_after_buy"] if hit_pt else None,
            "first_hit_price": hit_pt["price"] if hit_pt else None,
            "first_hit_pnl_pct": hit_pt["pnl_pct"] if hit_pt else None,
            "first_hit_pnl_dollars": hit_pt["pnl_dollars"] if hit_pt else None,
            "vs_actual_dollars": (
                round(hit_pt["pnl_dollars"] - actual_pnl_dollars, 2)
                if (hit_pt is not None and actual_pnl_dollars is not None)
                else None
            ),
        })

    # Trailing Stop Replay Grid ([option_seller] trailing_activation_pct / trailing_drawdown_pct / v < 0)
    cfg_ts_act = float(live_params.get("trailing_activation_pct") or 10.0)
    cfg_ts_dd = float(live_params.get("trailing_drawdown_pct") or 5.0)
    cfg_ts_vel = bool(live_params.get("trailing_require_negative_velocity", True))

    candidate_pairs = [
        (round(cfg_ts_act, 2), round(cfg_ts_dd, 2), cfg_ts_vel, True),
        (round(cfg_ts_act, 2), round(cfg_ts_dd, 2), not cfg_ts_vel, False),
        (5.0, 3.0, cfg_ts_vel, False),
        (5.0, 5.0, cfg_ts_vel, False),
        (8.0, 4.0, cfg_ts_vel, False),
        (10.0, 3.0, cfg_ts_vel, False),
        (10.0, 5.0, cfg_ts_vel, False),
        (10.0, 8.0, cfg_ts_vel, False),
        (15.0, 5.0, cfg_ts_vel, False),
        (15.0, 8.0, cfg_ts_vel, False),
        (20.0, 5.0, cfg_ts_vel, False),
        (20.0, 10.0, cfg_ts_vel, False),
    ]
    seen_ts = set()
    ts_grid = []
    for act_p, dd_p, req_v, is_cur in candidate_pairs:
        key = (act_p, dd_p, req_v)
        if key in seen_ts:
            continue
        seen_ts.add(key)
        armed = False
        trig_pt = None
        pk = None
        for p in ordered:
            cur_pnl = p["pnl_pct"]
            if pk is None or cur_pnl > pk:
                pk = cur_pnl
            if pk >= act_p:
                armed = True
                pf = 1.0 + (pk / 100.0)
                cf = 1.0 + (cur_pnl / 100.0)
                dd = ((pf - cf) / pf) * 100.0 if (pf > 0 and cf < pf) else 0.0
                if dd > dd_p:
                    vel_ok = True
                    if req_v:
                        v_val = p.get("v")
                        vel_ok = v_val is not None and v_val < 0
                    if vel_ok:
                        trig_pt = p
                        break
        ts_grid.append({
            "activation_pct": act_p,
            "drawdown_pct": dd_p,
            "require_neg_vel": req_v,
            "is_current": is_cur,
            "is_best": False,
            "armed": armed,
            "triggered": trig_pt is not None,
            "exit_epoch_ms": trig_pt["timestamp_epoch_ms"] if trig_pt else None,
            "exit_minutes": trig_pt["minutes_after_buy"] if trig_pt else None,
            "exit_pnl_pct": trig_pt["pnl_pct"] if trig_pt else None,
            "exit_pnl_dollars": trig_pt["pnl_dollars"] if trig_pt else None,
            "vs_actual_dollars": (
                round(trig_pt["pnl_dollars"] - actual_pnl_dollars, 2)
                if (trig_pt is not None and actual_pnl_dollars is not None)
                else None
            ),
        })

    triggered_ts = [r for r in ts_grid if r["triggered"] and r["exit_pnl_pct"] is not None]
    best_ts_row = None
    if triggered_ts:
        best_ts_row = max(triggered_ts, key=lambda r: r["exit_pnl_pct"])
        best_ts_row["is_best"] = True

    # Diagnostics: Tier 2 RSI/Kinematics & Tier 4 Stop-Loss/Hold Grace
    cfg_rsi_high = float(live_params.get("rsi_high") or 65.0)
    cfg_sl_pct = float(live_params.get("stop_loss_pct") or 10.0)
    cfg_sl_hard = float(live_params.get("stop_loss_hard_pct") or 15.0)
    cfg_min_hold = int(live_params.get("min_hold_minutes") or 5)

    rsi_pts = [p for p in ordered if p.get("rsi") is not None]
    max_rsi_pt = max(rsi_pts, key=lambda p: p["rsi"]) if rsi_pts else None
    first_rsi_high_pt = next((p for p in rsi_pts if p["rsi"] >= cfg_rsi_high), None)

    cur_sl_streak = 0
    max_sl_streak = 0
    breached_hard_sl = False
    grace_pnls = []
    for p in ordered:
        if p["pnl_pct"] <= -cfg_sl_pct:
            cur_sl_streak += 1
            if cur_sl_streak > max_sl_streak:
                max_sl_streak = cur_sl_streak
        else:
            cur_sl_streak = 0
        if cfg_sl_hard > 0 and p["pnl_pct"] < -cfg_sl_hard:
            breached_hard_sl = True
        if cfg_min_hold > 0 and p["minutes_after_buy"] is not None and p["minutes_after_buy"] <= cfg_min_hold:
            grace_pnls.append(p["pnl_pct"])

    diagnostics = {
        "peak_rsi": best_pt.get("rsi"),
        "peak_v": best_pt.get("v"),
        "peak_a": best_pt.get("a"),
        "peak_regime": best_pt.get("regime"),
        "max_rsi": max_rsi_pt["rsi"] if max_rsi_pt else None,
        "max_rsi_pnl_pct": max_rsi_pt["pnl_pct"] if max_rsi_pt else None,
        "first_rsi_high_epoch_ms": first_rsi_high_pt["timestamp_epoch_ms"] if first_rsi_high_pt else None,
        "first_rsi_high_pnl_pct": first_rsi_high_pt["pnl_pct"] if first_rsi_high_pt else None,
        "max_consecutive_below_sl": max_sl_streak,
        "breached_hard_sl": breached_hard_sl,
        "min_pnl_during_grace": round(min(grace_pnls), 2) if grace_pnls else None,
    }

    # Option Chain Liquidity & Greeks Averages
    chain_pts = [p for p in ordered if p["source"] == "optionchain"]
    def _avg_field(items, key):
        vals = [p[key] for p in items if p.get(key) is not None and math.isfinite(p[key])]
        return round(sum(vals) / len(vals), 4) if vals else None

    spreads = [p["spread_pct"] for p in chain_pts if p.get("spread_pct") is not None]
    liquidity = {
        "chain_samples": len(chain_pts),
        "avg_spread_pct": round(sum(spreads) / len(spreads), 2) if spreads else None,
        "max_spread_pct": round(max(spreads), 2) if spreads else None,
        "min_spread_pct": round(min(spreads), 2) if spreads else None,
        "avg_delta": _avg_field(chain_pts, "delta"),
        "avg_iv": _avg_field(chain_pts, "iv"),
        "avg_theta": _avg_field(chain_pts, "theta"),
        "avg_volume": _avg_field(chain_pts, "volume"),
        "avg_open_interest": _avg_field(chain_pts, "open_interest"),
    }

    # Deterministic lib/parms.ini Tuning Insights
    insights = []
    if best_pt["pnl_pct"] > 0:
        if best_pt["pnl_pct"] < cfg_pt:
            insights.append(
                f"Peak return reached +{best_pt['pnl_pct']:.2f}% (+${best_pt['pnl_dollars']:.2f}) at +{best_pt['minutes_after_buy']:.1f}m, "
                f"below current [option_seller] profit_target_pct={cfg_pt:.1f}%. Lowering profit_target_pct toward +{max(5.0, math.floor(best_pt['pnl_pct'] / 5.0) * 5.0):.0f}% would have locked profit on this trade."
            )
        else:
            insights.append(
                f"Peak return (+{best_pt['pnl_pct']:.2f}%) exceeded current [option_seller] profit_target_pct={cfg_pt:.1f}%."
            )
    else:
        insights.append(
            f"Contract never traded above entry (best was {best_pt['pnl_pct']:+.2f}% at +{best_pt['minutes_after_buy']:.1f}m) — tune [option_buyer] entry filters (rsi_low / kinematics / bounce) rather than exit targets."
        )

    if profit_left_dollars is not None and profit_left_dollars > 0 and best_pt["pnl_pct"] > 0:
        insights.append(
            f"Profit left on table: +${profit_left_dollars:.2f} (+{profit_left_pct:.2f}% from peak to exit, post-peak drawdown {post_peak_dd:.2f}%)."
        )

    if best_ts_row is not None and actual_pnl_dollars is not None:
        if best_ts_row["vs_actual_dollars"] is not None and best_ts_row["vs_actual_dollars"] > 0:
            insights.append(
                f"Best simulated trailing stop: trailing_activation_pct={best_ts_row['activation_pct']:.1f}, "
                f"trailing_drawdown_pct={best_ts_row['drawdown_pct']:.1f} ({'v<0' if best_ts_row['require_neg_vel'] else 'any v'}) "
                f"→ {best_ts_row['exit_pnl_pct']:+.2f}% (${best_ts_row['exit_pnl_dollars']:+.2f}, +${best_ts_row['vs_actual_dollars']:.2f} vs actual)."
            )
    elif best_pt["pnl_pct"] >= 5.0 and best_pt["pnl_pct"] < cfg_ts_act:
        insights.append(
            f"Trailing stop never armed because peak (+{best_pt['pnl_pct']:.2f}%) stayed below trailing_activation_pct={cfg_ts_act:.1f}%."
        )

    if best_pt.get("rsi") is not None and best_pt["pnl_pct"] > 0:
        if best_pt["rsi"] < cfg_rsi_high:
            insights.append(
                f"Most profitable point occurred at underlying RSI={best_pt['rsi']:.2f} (< current [option_buyer] rsi_high={cfg_rsi_high:.1f}), so Tier 2 overbought RSI did not fire at the peak."
            )
        else:
            insights.append(
                f"Most profitable point aligned with overbought RSI={best_pt['rsi']:.2f} (>= rsi_high={cfg_rsi_high:.1f})."
            )

    if diagnostics["min_pnl_during_grace"] is not None and diagnostics["min_pnl_during_grace"] <= -cfg_sl_pct:
        if best_pt["pnl_pct"] > 0:
            insights.append(
                f"Hold grace [option_seller] min_hold_minutes={cfg_min_hold}m absorbed an early dip to {diagnostics['min_pnl_during_grace']:+.2f}% before the contract recovered to +{best_pt['pnl_pct']:.2f}%."
            )
        else:
            insights.append(
                f"Contract dipped to {diagnostics['min_pnl_during_grace']:+.2f}% inside the {cfg_min_hold}m grace window and never recovered."
            )

    if liquidity["avg_spread_pct"] is not None and liquidity["avg_spread_pct"] > float(live_params.get("buy_max_spread_pct") or 12.0):
        insights.append(
            f"Wide option-chain bid-ask spreads observed (avg {liquidity['avg_spread_pct']:.2f}%, max {liquidity['max_spread_pct']:.2f}% vs [option_buyer] max_spread_pct={float(live_params.get('buy_max_spread_pct') or 12.0):.1f}%) — consider tightening max_spread_pct or reviewing limit_discount_pct."
        )

    return {
        "total_points": total,
        "chain_points_count": chain_count,
        "history_points_count": hist_count,
        "profitable_count": len(profitable),
        "profitable_pct_of_total": round((len(profitable) / total) * 100.0, 1),
        "profitable_avg_pnl_pct": prof_avg_pct,
        "profitable_avg_pnl_dollars": prof_avg_dol,
        "profitable_median_pnl_pct": _median([p["pnl_pct"] for p in profitable]),
        "losing_count": len(losing),
        "losing_pct_of_total": round((len(losing) / total) * 100.0, 1),
        "losing_avg_pnl_pct": loss_avg_pct,
        "losing_avg_pnl_dollars": loss_avg_dol,
        "losing_median_pnl_pct": _median([p["pnl_pct"] for p in losing]),
        "breakeven_count": len(breakeven),
        "best_point": best_pt,
        "worst_point": worst_pt,
        "profit_left_pct": profit_left_pct,
        "profit_left_dollars": profit_left_dollars,
        "exit_capture_efficiency_pct": exit_capture_eff,
        "post_peak_drawdown_pct": post_peak_dd,
        "profit_target_ladder": pt_ladder,
        "trailing_stop_grid": ts_grid,
        "diagnostics": diagnostics,
        "liquidity": liquidity,
        "tuning_insights": insights,
        "points": ordered,
    }


def analyze_findbest_contract(
    coordinator=None,
    trade_id: str = "",
    contract: str = "",
    underlying: str = "",
    buy_utc: str = "",
    sell_utc: str = "",
    entry_price=None,
    exit_price=None,
    qty=None,
    is_open: bool = False,
    kin_index=None,
):
    """Analyze all option chain captures & 1m contract history for a closed OR currently open contract."""
    matched_closed = None
    matched_open = None
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    req_tid = str(trade_id or "").strip()
    req_con = str(contract or "").strip().upper()
    req_und = str(underlying or "").strip().upper()
    resolved_open = bool(is_open)

    if oh is not None:
        with oh._lock:
            closed_pool = [dict(c) for c in (oh.closed_contracts or []) if isinstance(c, dict)]
            open_rec = dict(oh.open_contracts[req_con]) if (req_con and req_con in oh.open_contracts) else None
        if resolved_open and open_rec is not None:
            matched_open = open_rec
        else:
            if req_tid:
                matched_closed = next(
                    (c for c in closed_pool if str(c.get("trade_id") or "").strip() == req_tid),
                    None,
                )
            if matched_closed is None and req_con:
                req_buy_dt = _opt_parse_utc(buy_utc)
                cands = [
                    c for c in closed_pool
                    if str(c.get("contract") or "").strip().upper() == req_con
                ]
                if cands:
                    if req_buy_dt is not None:
                        matched_closed = min(
                            cands,
                            key=lambda c: abs(
                                ((_opt_parse_utc(c.get("purchased_at_utc")) or req_buy_dt) - req_buy_dt).total_seconds()
                            ),
                        )
                    else:
                        matched_closed = cands[0]
            if matched_closed is None and open_rec is not None:
                matched_open = open_rec
                resolved_open = True

    matched_rec = matched_open if resolved_open else matched_closed

    eff_con = (
        str(matched_rec.get("contract") or "").strip().upper()
        if matched_rec
        else req_con
    )
    eff_und = (
        str(matched_rec.get("underlying") or "").strip().upper()
        if matched_rec
        else req_und
    )
    if not eff_und and eff_con:
        _, parsed_u, _, _, _ = _parse_occ_contract(eff_con)
        if parsed_u:
            eff_und = parsed_u

    buy_dt = _opt_parse_utc(
        (matched_rec.get("purchased_at_utc") if matched_rec else None) or buy_utc
    )
    if buy_dt is None and matched_rec is not None:
        for hpt in matched_rec.get("history") or []:
            if isinstance(hpt, dict) and not hpt.get("pre_entry"):
                cand_dt = _opt_parse_utc(hpt.get("timestamp") or hpt.get("minute_utc"))
                if cand_dt is not None:
                    buy_dt = cand_dt
                    break

    now_utc = datetime.now(UTC)
    if resolved_open:
        sell_dt = _opt_parse_utc(sell_utc) or now_utc
    else:
        sell_dt = _opt_parse_utc(
            (matched_closed.get("sold_at_utc") if matched_closed else None) or sell_utc
        )

    eff_entry = _opt_safe_float(
        (matched_rec.get("entry_price") if matched_rec else None)
        if (matched_rec and matched_rec.get("entry_price") is not None)
        else entry_price,
        None,
    )
    if resolved_open:
        eff_exit = _opt_safe_float(
            (matched_open.get("current_price") if matched_open else None)
            if (matched_open and matched_open.get("current_price") is not None)
            else exit_price,
            None,
        )
    else:
        eff_exit = _opt_safe_float(
            (matched_closed.get("exit_price") if matched_closed else None)
            if (matched_closed and matched_closed.get("exit_price") is not None)
            else exit_price,
            None,
        )
    try:
        eff_qty = max(
            1,
            int(
                (matched_rec.get("qty") if matched_rec else None)
                or qty
                or 1
            ),
        )
    except (TypeError, ValueError):
        eff_qty = 1

    if not eff_con or buy_dt is None or sell_dt is None:
        raise ValueError(
            "Unable to resolve contract timeframe (missing contract, buy_utc, or end timestamp)."
        )
    if eff_entry is None or eff_entry <= 0:
        raise ValueError(
            f"Entry price unavailable or non-positive for contract {eff_con}."
        )
    if sell_dt < buy_dt:
        buy_dt, sell_dt = sell_dt, buy_dt

    hold_minutes = max(0.0, (sell_dt - buy_dt).total_seconds() / 60.0)
    win_start = buy_dt - timedelta(seconds=60)
    win_end = sell_dt + timedelta(seconds=60)

    if kin_index is None:
        kin_index = _load_minute_summary_kinematics_index()

    def _lookup_kin(dt_u):
        base_m = minute_utc(as_utc(dt_u))
        for off in (0, -1, 1):
            k = kin_index.get(((base_m + timedelta(minutes=off)).isoformat(), eff_und))
            if k is not None:
                return k
        return None

    def _make_point(
        dt_u,
        source,
        price,
        price_field=None,
        bid=None,
        ask=None,
        mid=None,
        spread_pct=None,
        delta=None,
        gamma=None,
        theta=None,
        iv=None,
        volume=None,
        open_interest=None,
        stock_price=None,
        signal=None,
        trigger=None,
        meta_rsi=None,
        filename=None,
    ):
        dt_u = as_utc(dt_u)
        ep_ms = int(round(dt_u.timestamp() * 1000.0))
        mins_after = round((dt_u - buy_dt).total_seconds() / 60.0, 2)
        prog_pct = (
            round(max(0.0, min(100.0, ((dt_u - buy_dt).total_seconds() / max(1.0, (sell_dt - buy_dt).total_seconds())) * 100.0)), 1)
            if sell_dt > buy_dt
            else 100.0
        )
        pnl_p = round(((price - eff_entry) / eff_entry) * 100.0, 2)
        pnl_d = round((price - eff_entry) * eff_qty * 100.0, 2)
        kin = _lookup_kin(dt_u)
        eff_stk = stock_price if (stock_price is not None and stock_price > 0) else (kin.get("close") if kin else None)
        eff_rsi = kin.get("rsi") if (kin and kin.get("rsi") is not None) else meta_rsi
        return {
            "timestamp_utc": dt_u.isoformat(),
            "timestamp_epoch_ms": ep_ms,
            "minute_key": minute_utc(dt_u).isoformat(),
            "minutes_after_buy": mins_after,
            "hold_progress_pct": prog_pct,
            "source": source,
            "price": round(float(price), 4),
            "price_field": price_field,
            "pnl_pct": pnl_p,
            "pnl_dollars": pnl_d,
            "bid": round(float(bid), 4) if bid is not None else None,
            "ask": round(float(ask), 4) if ask is not None else None,
            "mid": round(float(mid), 4) if mid is not None else None,
            "spread_pct": round(float(spread_pct), 2) if spread_pct is not None else None,
            "delta": round(float(delta), 4) if delta is not None else None,
            "gamma": round(float(gamma), 4) if gamma is not None else None,
            "theta": round(float(theta), 4) if theta is not None else None,
            "iv": round(float(iv), 4) if iv is not None else None,
            "volume": round(float(volume), 2) if volume is not None else None,
            "open_interest": round(float(open_interest), 2) if open_interest is not None else None,
            "stock_price": round(float(eff_stk), 4) if eff_stk is not None else None,
            "rsi": round(float(eff_rsi), 2) if eff_rsi is not None else None,
            "rsi_30d": round(float(kin["rsi_30d"]), 2) if (kin and kin.get("rsi_30d") is not None) else None,
            "v": round(float(kin["v"]), 4) if (kin and kin.get("v") is not None) else None,
            "a": round(float(kin["a"]), 4) if (kin and kin.get("a") is not None) else None,
            "regime": kin.get("regime") if kin else None,
            "signal": signal,
            "trigger": trigger,
            "filename": filename,
        }

    # 1. Scan logs/optionchains/*.json between buy_dt and sell_dt
    chain_points = []
    chain_files_scanned = 0
    chain_files_in_window = 0
    chain_dir = LOG_ROOT / "optionchains"
    if chain_dir.exists() and chain_dir.is_dir():
        for path in sorted(chain_dir.glob("*.json")):
            if not path.is_file():
                continue
            chain_files_scanned += 1
            try:
                raw_txt = path.read_text(encoding="utf-8", errors="replace")
                payload = json.loads(raw_txt)
            except Exception:
                continue
            if not isinstance(payload, dict) or payload.get("error"):
                continue
            meta = _parse_optionchain_file_meta(path, payload)
            if eff_und and meta["symbol"] and meta["symbol"] != eff_und:
                continue
            dt_u = meta["dt_utc"]
            if dt_u < win_start or dt_u > win_end:
                continue
            chain_files_in_window += 1

            # Locate exact matching contract inside chain_snapshot
            matched_row = None
            for item in payload.get("chain_snapshot") or []:
                if not isinstance(item, dict):
                    continue
                item_con = str(item.get("contract") or item.get("symbol") or "").strip().upper()
                if item_con == eff_con:
                    matched_row = item
                    break
            if matched_row is None:
                continue

            bid_v = _opt_safe_float(matched_row.get("bid"), None)
            ask_v = _opt_safe_float(matched_row.get("ask"), None)
            mid_v = _opt_safe_float(matched_row.get("mid"), None)
            if mid_v is None and bid_v is not None and ask_v is not None and bid_v > 0 and ask_v > 0:
                mid_v = (bid_v + ask_v) / 2.0
            last_v = _opt_safe_float(
                matched_row.get("last_price") if matched_row.get("last_price") is not None else matched_row.get("last"),
                None,
            )
            spread_v = _opt_safe_float(matched_row.get("spread_pct"), None)
            if spread_v is None and bid_v is not None and ask_v is not None and mid_v is not None and mid_v > 0:
                spread_v = ((ask_v - bid_v) / mid_v) * 100.0

            # Use executable sell price (bid > mid > last > ask)
            px, px_field = None, None
            for val, lbl in ((bid_v, "bid"), (mid_v, "mid"), (last_v, "last"), (ask_v, "ask")):
                if val is not None and val > 0:
                    px, px_field = val, lbl
                    break
            if px is None:
                continue

            spot_v = _opt_safe_float(payload.get("spot_ask_price"), None)
            chain_points.append(
                _make_point(
                    dt_u=dt_u,
                    source="optionchain",
                    price=px,
                    price_field=px_field,
                    bid=bid_v,
                    ask=ask_v,
                    mid=mid_v,
                    spread_pct=spread_v,
                    delta=_opt_safe_float(matched_row.get("delta"), None),
                    gamma=_opt_safe_float(matched_row.get("gamma"), None),
                    theta=_opt_safe_float(matched_row.get("theta"), None),
                    iv=_opt_safe_float(matched_row.get("iv"), None),
                    volume=_opt_safe_float(matched_row.get("volume"), None),
                    open_interest=_opt_safe_float(matched_row.get("open_interest"), None),
                    stock_price=spot_v,
                    signal=meta.get("signal"),
                    trigger=meta.get("trigger"),
                    meta_rsi=meta.get("rsi"),
                    filename=path.name,
                )
            )

    # 2. Collect 1-minute tracked contract history points between buy_dt and sell_dt
    #    (automatically uses enriched bid/mid & Greeks when open_position_capture_mode = contract_quote)
    history_points = []
    if matched_rec is not None:
        for pt in matched_rec.get("history") or []:
            if not isinstance(pt, dict) or pt.get("pre_entry"):
                continue
            pt_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc"))
            bid_v = _opt_safe_float(pt.get("bid"), None)
            ask_v = _opt_safe_float(pt.get("ask"), None)
            mid_v = _opt_safe_float(pt.get("mid"), None)
            if mid_v is None and bid_v and ask_v and bid_v > 0 and ask_v >= bid_v:
                mid_v = (bid_v + ask_v) / 2.0
            spr_v = _opt_safe_float(pt.get("spread_pct"), None)
            if spr_v is None and bid_v and ask_v and mid_v and mid_v > 0 and ask_v >= bid_v:
                spr_v = ((ask_v - bid_v) / mid_v) * 100.0
            raw_px = _opt_safe_float(pt.get("price"), None)
            if bid_v is not None and bid_v > 0:
                pt_px, pt_px_field = bid_v, "quote_bid"
            elif mid_v is not None and mid_v > 0:
                pt_px, pt_px_field = mid_v, "quote_mid"
            else:
                pt_px, pt_px_field = raw_px, str(pt.get("source") or "1m")
            if pt_dt is None or pt_px is None or pt_px <= 0:
                continue
            if pt_dt < win_start or pt_dt > win_end:
                continue
            history_points.append(
                _make_point(
                    dt_u=pt_dt,
                    source="history",
                    price=pt_px,
                    price_field=pt_px_field,
                    bid=bid_v,
                    ask=ask_v,
                    mid=mid_v,
                    spread_pct=spr_v,
                    delta=_opt_safe_float(pt.get("delta"), None),
                    gamma=_opt_safe_float(pt.get("gamma"), None),
                    theta=_opt_safe_float(pt.get("theta"), None),
                    iv=_opt_safe_float(pt.get("iv"), None),
                    volume=_opt_safe_float(pt.get("volume"), None),
                    open_interest=_opt_safe_float(pt.get("open_interest"), None),
                    stock_price=_opt_safe_float(pt.get("stock_price"), None),
                )
            )

    # 3. Build Combined timeline (all optionchain captures + 1m history bars for minutes without a chain capture)
    chain_minute_keys = {p["minute_key"] for p in chain_points}
    combined_points = list(chain_points) + [
        dict(p) for p in history_points if p["minute_key"] not in chain_minute_keys
    ]

    live_params = _capture_active_trade_parms_snapshot()
    recorded_snap = None
    recorded_snap_id = None
    if matched_rec is not None:
        recorded_snap_id = (
            matched_rec.get("parms_snapshot_id")
            or matched_rec.get("parms_snapshot_buy_id")
        )
        for snap_key in ("parms_snapshot", "parms_snapshot_buy"):
            cand_snap = matched_rec.get(snap_key)
            if isinstance(cand_snap, dict) and cand_snap:
                recorded_snap = dict(cand_snap)
                if not recorded_snap_id:
                    recorded_snap_id = cand_snap.get("parms_snapshot_id")
                break
        if recorded_snap is None and recorded_snap_id:
            full_loaded = _load_parms_snapshot_by_id(recorded_snap_id)
            if isinstance(full_loaded, dict) and isinstance(full_loaded.get("active_trading_parms"), dict):
                recorded_snap = dict(full_loaded["active_trading_parms"])
                recorded_snap["parms_snapshot_id"] = recorded_snap_id
                # Backfill [general] & [kinematics] keys from full sections for pre-v0.1.37 snapshots
                secs = full_loaded.get("sections") if isinstance(full_loaded.get("sections"), dict) else {}
                gen_s = secs.get("general") if isinstance(secs.get("general"), dict) else {}
                kin_s = secs.get("kinematics") if isinstance(secs.get("kinematics"), dict) else {}
                if "nasdaq_must_be_positive" not in recorded_snap and "nasdaq_must_be_positive" in gen_s:
                    recorded_snap["nasdaq_must_be_positive"] = str(gen_s["nasdaq_must_be_positive"]).strip().lower() in {"1", "true", "yes", "on"}
                if "rsi_30d_enabled" not in recorded_snap and "rsi_30d_enabled" in gen_s:
                    recorded_snap["rsi_30d_enabled"] = str(gen_s["rsi_30d_enabled"]).strip().lower() in {"1", "true", "yes", "on"}
                if "rsi_30d_min" not in recorded_snap and "rsi_30d_min" in gen_s:
                    v_r30 = _opt_safe_float(gen_s["rsi_30d_min"], None)
                    if v_r30 is not None:
                        recorded_snap["rsi_30d_min"] = round(v_r30, 2)
                if "smooth_method" not in recorded_snap and "smooth_method" in kin_s:
                    sm_m = str(kin_s["smooth_method"]).strip().lower()
                    if sm_m in {"hma", "ema", "none"}:
                        recorded_snap["smooth_method"] = sm_m
                if "smooth_period" not in recorded_snap and "smooth_period" in kin_s:
                    v_sp = _opt_safe_float(kin_s["smooth_period"], None)
                    if v_sp is not None and v_sp >= 2:
                        recorded_snap["smooth_period"] = int(round(v_sp))
    if recorded_snap is not None:
        effective_params = dict(live_params)
        effective_params.update(recorded_snap)
        parms_source = "recorded_at_trade"
    else:
        effective_params = dict(live_params)
        parms_source = "current_parms_fallback"

    actual_pnl_pct = (
        round(((eff_exit - eff_entry) / eff_entry) * 100.0, 2)
        if (eff_exit is not None and eff_entry > 0)
        else None
    )
    actual_pnl_dollars = (
        round((eff_exit - eff_entry) * eff_qty * 100.0, 2)
        if eff_exit is not None
        else None
    )

    comb_metrics = _compute_findbest_view_metrics(
        [dict(p) for p in combined_points], eff_entry, eff_exit, eff_qty, buy_dt, sell_dt, effective_params
    )
    # Build per-contract Dynamic Exit Rules readout (Peak-Ratcheting + Vol/Spread-Adaptive)
    osel_ref = (
        (PROVIDER_REGISTRY.get("OPTION_SELLER") or {}).get("router")
        if "PROVIDER_REGISTRY" in globals()
        else None
    )
    live_dyn_state = (
        dict(osel_ref.dynamic_rules_state_by_symbol.get(eff_con))
        if (resolved_open and osel_ref is not None and eff_con in getattr(osel_ref, "dynamic_rules_state_by_symbol", {}))
        else None
    )
    ordered_comb = comb_metrics.get("points") or []
    eff_dyn_mode = str(effective_params.get("dynamic_rules_mode") or OPTION_SELL_DYNAMIC_RULES_MODE)
    if live_dyn_state is None:
        pnl_seq = [p["pnl_pct"] for p in ordered_comb if p.get("pnl_pct") is not None]
        latest_pt = ordered_comb[-1] if ordered_comb else None
        cur_p_dyn = (
            actual_pnl_pct
            if actual_pnl_pct is not None
            else (latest_pt["pnl_pct"] if latest_pt else None)
        )
        pk_p_dyn = (
            max([x for x in pnl_seq if x is not None] + ([cur_p_dyn] if cur_p_dyn is not None else []))
            if (pnl_seq or cur_p_dyn is not None)
            else None
        )
        dd_p_dyn = 0.0
        if pk_p_dyn is not None and cur_p_dyn is not None:
            pf_d = 1.0 + (pk_p_dyn / 100.0)
            cf_d = 1.0 + (cur_p_dyn / 100.0)
            if pf_d > 0 and cf_d < pf_d:
                dd_p_dyn = ((pf_d - cf_d) / pf_d) * 100.0
        spr_vals = [p["spread_pct"] for p in ordered_comb if p.get("spread_pct") is not None]
        latest_spr = spr_vals[-1] if spr_vals else None
        latest_v = latest_pt.get("v") if latest_pt else None
        live_dyn_state = _evaluate_dynamic_contract_rules(
            pnl_pct=cur_p_dyn,
            peak_pnl_pct=pk_p_dyn,
            drawdown_pct=dd_p_dyn,
            pnl_series=pnl_seq,
            spread_pct=latest_spr,
            hold_minutes=hold_minutes,
            underlying_v=latest_v,
            loss_streak=int((comb_metrics.get("diagnostics") or {}).get("max_consecutive_below_sl") or 0),
            static_params=effective_params,
            mode=eff_dyn_mode,
        )
        live_dyn_state["underlying"] = eff_und

    live_dyn_state["replay"] = _replay_dynamic_exit_rules_timeline(
        ordered_points=ordered_comb,
        entry_price=eff_entry,
        exit_price=eff_exit,
        qty=eff_qty,
        actual_pnl_pct=actual_pnl_pct,
        actual_pnl_dollars=actual_pnl_dollars,
        is_open=bool(resolved_open),
        static_params=effective_params,
        mode=eff_dyn_mode,
    )

    return {
        "trade": {
            "trade_id": (matched_closed.get("trade_id") if matched_closed else req_tid) or None,
            "is_open": bool(resolved_open),
            "contract": eff_con,
            "underlying": eff_und,
            "qty": eff_qty,
            "entry_price": round(eff_entry, 4),
            "exit_price": round(eff_exit, 4) if eff_exit is not None else None,
            "buy_utc": buy_dt.isoformat(),
            "buy_epoch_ms": int(round(buy_dt.timestamp() * 1000.0)),
            "sell_utc": sell_dt.isoformat(),
            "sell_epoch_ms": int(round(sell_dt.timestamp() * 1000.0)),
            "hold_minutes": round(hold_minutes, 2),
            "actual_pnl_pct": actual_pnl_pct,
            "actual_pnl_dollars": actual_pnl_dollars,
        },
        "chain_files_scanned": chain_files_scanned,
        "chain_files_in_window": chain_files_in_window,
        "parms_source": parms_source,
        "parms_snapshot_id": recorded_snap_id if parms_source == "recorded_at_trade" else live_params.get("parms_snapshot_id"),
        "current_parms": effective_params,
        "live_current_parms": live_params,
        "dynamic_rules": live_dyn_state,
        "views": {
            "combined": comb_metrics,
            "optionchains": _compute_findbest_view_metrics(
                [dict(p) for p in chain_points], eff_entry, eff_exit, eff_qty, buy_dt, sell_dt, effective_params
            ),
            "history": _compute_findbest_view_metrics(
                [dict(p) for p in history_points], eff_entry, eff_exit, eff_qty, buy_dt, sell_dt, effective_params
            ),
        },
    }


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
    sm_method = str(params.get("smooth_method") or KINEMATICS_SMOOTH_METHOD).strip().lower()
    if sm_method not in {"hma", "ema", "none"}:
        sm_method = "hma"
    sm_period = max(2, int(params.get("smooth_period") or KINEMATICS_SMOOTH_PERIOD))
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
        [0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0, 5.0, 6.0, 7.0, 8.0, 10.0],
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
        [10.0, 15.0, 20.0, 25.0, 30.0, 40.0],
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
    coarse_dd = _uniq_nums([1.0, 2.0, 3.0, 5.0, 8.0], original_params["trailing_drawdown_pct"])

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
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    _push_seed(sc, cand)

    # 1c) Seed entry-gate & smoothing variations off the baseline so pure entry/kinematics wins are never missed
    if has_any_nasdaq:
        for nq_v in (True, False):
            if nq_v == original_params["nasdaq_must_be_positive"]:
                continue
            cand = dict(original_params)
            cand["nasdaq_must_be_positive"] = nq_v
            sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
            _push_seed(sc, cand)
    if has_any_rsi30d:
        for r30_v in rsi_30d_min_grid:
            cand = dict(original_params)
            cand["rsi_30d_enabled"] = True
            cand["rsi_30d_min"] = r30_v
            sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
            _push_seed(sc, cand)
    if has_any_smooth:
        for m_name in _ANALYZE_DAY_SMOOTH_METHODS:
            periods_to_try = [original_params["smooth_period"]] if m_name == "none" else smooth_period_grid
            for p_len in periods_to_try:
                cand = dict(original_params)
                cand["smooth_method"] = m_name
                cand["smooth_period"] = p_len
                sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                _push_seed(sc, cand)

    # Stage 2: Multi-start coordinate ascent over all tunable parameters (2 passes per seed)
    single_grids = [
        ("profit_target_pct", pt_grid),
        ("profit_target_enabled", [True, False]),
        ("trailing_stop_enabled", [True, False]),
        ("trailing_require_negative_velocity", [True, False]),
        ("stop_loss_enabled", [True, False]),
        ("stop_loss_hard_pct", sl_hard_grid),
        ("stop_loss_require_kinematics", [True, False]),
        ("min_hold_minutes", min_hold_grid),
        ("rsi_high", rsi_high_grid),
        ("take_profit_require_profit", [True, False]),
        ("take_profit_min_pnl_pct", tp_min_grid),
    ]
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
                    sc, _ = _eval_day_parms_portfolio(trade_contexts, cand, original_params)
                    if sc > best_ts_sc:
                        best_ts_sc = sc
                        best_ts_pair = (act_v, dd_v)
            if best_ts_sc > cur_sc:
                cur["trailing_activation_pct"], cur["trailing_drawdown_pct"] = best_ts_pair
                cur_sc = best_ts_sc
                improved = True

            # Coupled block B: soft stop-loss (pct, consecutive_minutes)
            best_sl_sc, best_sl_pair = cur_sc, (cur["stop_loss_pct"], cur["stop_loss_consecutive_minutes"])
            for sl_v in sl_pct_grid:
                for sl_m in sl_mins_grid:
                    cand = dict(cur)
                    cand["stop_loss_pct"] = sl_v
                    cand["stop_loss_consecutive_minutes"] = sl_m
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

        if cur_sc > best_score:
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
    orig_sm_method = str(original_params.get("smooth_method") or KINEMATICS_SMOOTH_METHOD).strip().lower()
    if orig_sm_method not in {"hma", "ema", "none"}:
        orig_sm_method = "hma"
    orig_sm_period = max(2, int(original_params.get("smooth_period") or KINEMATICS_SMOOTH_PERIOD))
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


_DOCS_PREFERRED_ORDER = (
    "README.md",
    "docs/CHANGELOG.md",
    "docs/TRADING_ALGORITHMS_AND_RISK.md",
    "docs/OPTION_BUYER_GUIDE.md",
    "docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md",
    "docs/FRONTEND_DASHBOARD.md",
    "docs/DEPLOYMENT_AND_OPERATIONS.md",
    "docs/CONFIGURATION_AND_API_REFERENCE.md",
)
_DOCS_MAX_FILE_BYTES = 2 * 1024 * 1024


def _resolve_docs_catalog():
    """Discover allowlisted Markdown documentation files (README.md and docs/*.md,
    including docs/CHANGELOG.md) using strict root-directory path confinement."""
    candidates = []
    env_dir = os.getenv("DOCS_DIR", "").strip()
    if env_dir:
        candidates.append(Path(env_dir).expanduser())
    base_dir = _get_app_base_dir()
    candidates.append(base_dir)
    if base_dir.parent != base_dir:
        candidates.append(base_dir.parent)

    checked_paths = []
    chosen_root = None
    discovered = {}

    def _scan_root(root_dir, include_direct_md=False):
        found = {}
        try:
            root_resolved = root_dir.resolve()
        except Exception:
            return None, found
        if not root_resolved.is_dir():
            return root_resolved, found
        root_prefix = str(root_resolved) + os.sep

        # 1) Top-level README.md
        readme_p = root_resolved / "README.md"
        try:
            if readme_p.is_file():
                r_res = readme_p.resolve()
                if str(r_res).startswith(root_prefix) and r_res.suffix.lower() == ".md":
                    found["README.md"] = r_res
        except Exception:
            pass

        # 2) docs/*.md
        docs_sub = root_resolved / "docs"
        try:
            if docs_sub.is_dir():
                sub_res = docs_sub.resolve()
                sub_prefix = str(sub_res) + os.sep
                if str(sub_res).startswith(root_prefix):
                    for child in sorted(sub_res.iterdir(), key=lambda p: p.name.lower()):
                        if (
                            child.name.startswith(".")
                            or not child.is_file()
                            or child.suffix.lower() != ".md"
                        ):
                            continue
                        c_res = child.resolve()
                        if str(c_res).startswith(sub_prefix):
                            found[f"docs/{child.name}"] = c_res
        except Exception:
            pass

        # 3) If DOCS_DIR points directly to a folder of .md files, include them safely
        if include_direct_md and not found:
            try:
                for child in sorted(root_resolved.iterdir(), key=lambda p: p.name.lower()):
                    if (
                        child.name.startswith(".")
                        or not child.is_file()
                        or child.suffix.lower() != ".md"
                    ):
                        continue
                    c_res = child.resolve()
                    if str(c_res).startswith(root_prefix):
                        found[child.name] = c_res
            except Exception:
                pass
        return root_resolved, found

    for idx_c, cand in enumerate(candidates):
        r_res, found = _scan_root(cand, include_direct_md=bool(env_dir and idx_c == 0))
        if r_res is not None:
            checked_paths.append(str(r_res))
        if found:
            chosen_root = r_res
            discovered = found
            break

    if chosen_root is None:
        chosen_root = base_dir.resolve() if base_dir.exists() else base_dir

    order_index = {doc_id: idx for idx, doc_id in enumerate(_DOCS_PREFERRED_ORDER)}
    sorted_ids = sorted(
        discovered.keys(),
        key=lambda k: (order_index.get(k, 999), k.lower()),
    )

    items = []
    by_id = {}
    for doc_id in sorted_ids:
        fpath = discovered[doc_id]
        try:
            st = fpath.stat()
            if st.st_size > _DOCS_MAX_FILE_BYTES:
                continue
            title = fpath.stem.replace("_", " ").title()
            with fpath.open("r", encoding="utf-8", errors="replace") as fh:
                for _ in range(25):
                    ln = fh.readline()
                    if not ln:
                        break
                    s_ln = ln.strip()
                    if s_ln.startswith("# "):
                        title = s_ln[2:].strip()
                        break
            meta = {
                "id": doc_id,
                "filename": fpath.name,
                "title": title,
                "size_bytes": int(st.st_size),
                "modified_utc": datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat(),
            }
            items.append(meta)
            by_id[doc_id] = (fpath, meta)
        except Exception as exc:
            logging.warning("DOCS_CATALOG_SKIP file=%s detail=%s", doc_id, exc)

    return {
        "docs_root": str(chosen_root),
        "search_paths": checked_paths,
        "items": items,
        "by_id": by_id,
    }


class AdminCliProvider:
    _AUTH_COOKIE_NAME = "msi_dashboard_auth"
    _AUTH_MAX_FAILURES = 10
    _AUTH_LOCKOUT_SECONDS = 60

    def __init__(self, coordinator, host=None, port=None):
        import threading
        from collections import defaultdict

        self.coordinator = coordinator
        self.host = host or DASHBOARD_HOST
        self.port = int(port or DASHBOARD_PORT)
        self._auth_cookie_name = f"{self._AUTH_COOKIE_NAME}_{self.port}"
        self.loop = asyncio.get_running_loop()
        self.stop = threading.Event()
        self.server = None
        self.thread = None
        self._auth_signing_key = secrets.token_bytes(32)
        self._auth_lock = threading.Lock()
        self._auth_failures = defaultdict(list)
        self._active_sessions = {}
        self.app = self.create_app()

    @staticmethod
    def _is_auth_active():
        return bool(DASHBOARD_AUTH_ENABLED and DASHBOARD_PASSWORD)

    @staticmethod
    def _inactivity_timeout_seconds():
        try:
            mins = int(DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)
        except (TypeError, ValueError):
            mins = 0
        return max(0, mins) * 60

    @staticmethod
    def _password_fingerprint():
        return hashlib.sha256(str(DASHBOARD_PASSWORD).encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _safe_next_url(raw_next):
        candidate = str(raw_next or "/").strip()
        if (
            not candidate
            or not candidate.startswith("/")
            or candidate.startswith("//")
            or candidate.startswith("/\\")
            or candidate.startswith("/login")
            or candidate.startswith("/auth/")
        ):
            return "/"
        return candidate

    def _verify_password(self, candidate):
        if not self._is_auth_active():
            return True
        if not isinstance(candidate, str) or not candidate:
            return False
        return hmac.compare_digest(candidate, str(DASHBOARD_PASSWORD))

    def _prune_sessions_locked(self, now: float):
        max_ttl = max(3600, int(DASHBOARD_SESSION_TTL_HOURS or 24) * 3600)
        idle_sec = self._inactivity_timeout_seconds()
        expired = []
        for sid, meta in self._active_sessions.items():
            if (now - meta.get("created_at", now)) >= max_ttl:
                expired.append(sid)
            elif idle_sec > 0 and (now - meta.get("last_active", now)) >= idle_sec:
                expired.append(sid)
        for sid in expired:
            self._active_sessions.pop(sid, None)

    def _issue_auth_token(self):
        now = time.time()
        ttl = max(3600, int(DASHBOARD_SESSION_TTL_HOURS or 24) * 3600)
        sid = secrets.token_hex(12)
        payload = {
            "iat": int(now),
            "exp": int(now) + ttl,
            "pwd": self._password_fingerprint(),
            "nonce": sid,
        }
        with self._auth_lock:
            self._prune_sessions_locked(now)
            self._active_sessions[sid] = {"created_at": now, "last_active": now}
        payload_b64 = base64.urlsafe_b64encode(
            json.dumps(payload, separators=(",", ":")).encode("utf-8")
        ).decode("ascii")
        sig = hmac.new(
            self._auth_signing_key, payload_b64.encode("ascii"), hashlib.sha256
        ).hexdigest()
        return f"{payload_b64}.{sig}"

    def _revoke_auth_token(self, token):
        if not token or not isinstance(token, str) or "." not in token:
            return
        try:
            payload_b64, _ = token.split(".", 1)
            padded = payload_b64 + "=" * (-len(payload_b64) % 4)
            payload = json.loads(
                base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
            )
            sid = str(payload.get("nonce") or "")
            if sid:
                with self._auth_lock:
                    self._active_sessions.pop(sid, None)
        except Exception:
            pass

    def _validate_auth_token(self, token, touch_activity=False):
        """Return (ok: bool, reason: str|None)."""
        if not token or not isinstance(token, str) or "." not in token:
            return False, "missing_token"
        try:
            payload_b64, sig = token.split(".", 1)
            expected_sig = hmac.new(
                self._auth_signing_key, payload_b64.encode("ascii"), hashlib.sha256
            ).hexdigest()
            if not hmac.compare_digest(sig, expected_sig):
                return False, "invalid_token"
            padded = payload_b64 + "=" * (-len(payload_b64) % 4)
            payload = json.loads(
                base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
            )
            now = time.time()
            if float(payload.get("exp", 0)) <= now:
                return False, "session_expired"
            if not hmac.compare_digest(
                str(payload.get("pwd", "")), self._password_fingerprint()
            ):
                return False, "password_changed"

            sid = str(payload.get("nonce") or "")
            idle_sec = self._inactivity_timeout_seconds()
            with self._auth_lock:
                self._prune_sessions_locked(now)
                sess = self._active_sessions.get(sid)
                if sess is None:
                    # Also handle case where session timed out or user signed out
                    if idle_sec > 0:
                        return False, "inactivity_timeout"
                    return False, "session_revoked"
                if idle_sec > 0 and (now - sess.get("last_active", now)) >= idle_sec:
                    self._active_sessions.pop(sid, None)
                    return False, "inactivity_timeout"
                if touch_activity:
                    sess["last_active"] = now
            return True, None
        except Exception:
            return False, "invalid_token"

    def _verify_auth_token(self, token, touch_activity=False):
        ok, _ = self._validate_auth_token(token, touch_activity=touch_activity)
        return ok

    def _client_rate_key(self, req):
        xff = req.headers.get("X-Forwarded-For", "")
        if xff:
            first = xff.split(",")[0].strip()
            if first:
                return first
        return req.remote_addr or "unknown"

    def _check_auth_rate_limit(self, key):
        now = time.time()
        cutoff = now - self._AUTH_LOCKOUT_SECONDS
        with self._auth_lock:
            recent = [t for t in self._auth_failures.get(key, []) if t > cutoff]
            self._auth_failures[key] = recent
            if len(recent) >= self._AUTH_MAX_FAILURES:
                retry_after = max(
                    1, int(math.ceil(recent[0] + self._AUTH_LOCKOUT_SECONDS - now))
                )
                return False, retry_after
        return True, 0

    def _record_auth_failure(self, key):
        now = time.time()
        cutoff = now - self._AUTH_LOCKOUT_SECONDS
        with self._auth_lock:
            recent = [t for t in self._auth_failures.get(key, []) if t > cutoff]
            recent.append(now)
            self._auth_failures[key] = recent

    def _clear_auth_failures(self, key):
        with self._auth_lock:
            self._auth_failures.pop(key, None)

    @staticmethod
    def _request_counts_as_user_activity(req):
        path = getattr(req, "path", "") or ""
        method = (getattr(req, "method", "GET") or "GET").upper()
        if path == "/auth/heartbeat":
            return True
        if path in {"/", "/dashboard", "/kinematics"} and method == "GET":
            return True
        if method == "POST" and path in {
            "/cli/inject",
            "/cli/finalize",
            "/cli/reconnect",
            "/cli/chart-capture",
            "/api/option-history/refresh",
        }:
            return True
        return False

    def _authenticate_request_detail(self, req, touch_activity=False):
        """Return (ok: bool, reason: str|None)."""
        if not self._is_auth_active():
            return True, None
        hdr_pwd = req.headers.get("X-Dashboard-Password")
        if hdr_pwd and self._verify_password(hdr_pwd):
            return True, None
        token = req.cookies.get(self._auth_cookie_name)
        return self._validate_auth_token(token, touch_activity=touch_activity)

    def _is_request_authenticated(self, req, touch_activity=False):
        ok, _ = self._authenticate_request_detail(req, touch_activity=touch_activity)
        return ok

    def create_app(self):
        from flask import Flask, request, jsonify, redirect, make_response

        app = Flask("admin_cli_interface")
        app.config["MAX_CONTENT_LENGTH"] = 16384

        def _render_login_html(
            next_url="/", error_msg="", notice_msg="", status_code=200
        ):
            import html as _html

            safe_next = self._safe_next_url(next_url)
            err_cls = "" if error_msg else "hidden"
            notice_cls = "" if notice_msg else "hidden"
            owner_vars = _build_instance_owner_template_vars(
                INSTANCE_OWNER, OPTION_TRANSACTION_PROVIDER
            )
            page = (
                LOGIN_HTML_TEMPLATE.replace("__RUN_ID__", _html.escape(str(RUN_ID)))
                .replace("__APP_VERSION__", _html.escape(str(APP_VERSION)))
                .replace("__DISPLAY_TZ_LABEL__", _html.escape(str(display_tz_abbr())))
                .replace("__NEXT_URL__", _html.escape(safe_next, quote=True))
                .replace("__NOTICE_CLASS__", notice_cls)
                .replace("__INITIAL_NOTICE__", _html.escape(str(notice_msg or "")))
                .replace("__ERROR_CLASS__", err_cls)
                .replace("__INITIAL_ERROR__", _html.escape(str(error_msg or "")))
            )
            for _k, _v in owner_vars.items():
                page = page.replace(_k, _v)
            resp = make_response(page, status_code)
            resp.headers["Content-Type"] = "text/html; charset=utf-8"
            resp.headers["Cache-Control"] = (
                "no-store, no-cache, must-revalidate, max-age=0"
            )
            return resp

        @app.before_request
        def _enforce_dashboard_auth():
            if not self._is_auth_active():
                return None
            if request.path in {"/login", "/auth/login", "/auth/logout"}:
                return None
            if request.path == "/favicon.ico":
                return "", 204
            touch = self._request_counts_as_user_activity(request)
            ok, reason = self._authenticate_request_detail(
                request, touch_activity=touch
            )
            if ok:
                return None
            if (
                request.path.startswith("/api/")
                or request.path.startswith("/cli/")
                or request.path == "/auth/heartbeat"
            ):
                resp = make_response(
                    jsonify(
                        status="error",
                        auth_required=True,
                        reason=reason or "auth_required",
                        message=(
                            "Session closed due to inactivity."
                            if reason == "inactivity_timeout"
                            else "Authentication required"
                        ),
                    ),
                    401,
                )
                # Do NOT call resp.delete_cookie() on 401 API/CLI responses: concurrent or
                # stale background-tab polls would otherwise emit Set-Cookie Max-Age=0 and
                # wipe a freshly issued valid session cookie after login/restart.
                resp.headers["Cache-Control"] = "no-store"
                return resp
            raw_next = request.full_path.rstrip("?")
            safe_next = self._safe_next_url(raw_next)
            params = []
            if reason == "inactivity_timeout":
                params.append("reason=idle")
            if safe_next != "/":
                params.append(f"next={urllib.parse.quote(safe_next, safe='/')}")
            target = f"/login?{'&'.join(params)}" if params else "/login"
            resp = make_response(redirect(target, code=302))
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.get("/login")
        def login_page():
            safe_next = self._safe_next_url(request.args.get("next", "/"))
            if not self._is_auth_active() or self._is_request_authenticated(
                request, touch_activity=False
            ):
                return redirect(safe_next, code=302)
            notice_msg = ""
            if str(request.args.get("reason") or "").strip().lower() == "idle":
                mins = int(DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)
                if mins > 0:
                    notice_msg = f"Session closed after {mins} minute{'s' if mins != 1 else ''} of inactivity. Enter your password to continue."
                else:
                    notice_msg = "Session closed due to inactivity. Enter your password to continue."
            return _render_login_html(next_url=safe_next, notice_msg=notice_msg)

        @app.post("/auth/login")
        def auth_login():
            wants_json = (
                request.is_json
                or "application/json" in (request.headers.get("Accept") or "").lower()
            )
            payload = request.get_json(silent=True) if request.is_json else None
            if isinstance(payload, dict):
                candidate = str(payload.get("password") or "")
                raw_next = payload.get("next") or request.args.get("next") or "/"
            else:
                candidate = str(request.form.get("password") or "")
                raw_next = request.form.get("next") or request.args.get("next") or "/"
            safe_next = self._safe_next_url(raw_next)

            if not self._is_auth_active():
                if wants_json:
                    return jsonify(status="ok", redirect=safe_next), 200
                return redirect(safe_next, code=302)

            rate_key = self._client_rate_key(request)
            allowed, retry_after = self._check_auth_rate_limit(rate_key)
            if not allowed:
                msg = f"Too many failed attempts. Try again in {retry_after}s."
                if wants_json:
                    return jsonify(status="error", message=msg), 429
                return _render_login_html(
                    next_url=safe_next, error_msg=msg, status_code=429
                )

            if not self._verify_password(candidate):
                self._record_auth_failure(rate_key)
                logging.warning("DASHBOARD_AUTH_FAILED client=%s", rate_key)
                msg = "Invalid password. Check [dashboard] password in parms.ini."
                if wants_json:
                    return jsonify(status="error", message=msg), 401
                return _render_login_html(
                    next_url=safe_next, error_msg=msg, status_code=401
                )

            self._clear_auth_failures(rate_key)
            logging.info("DASHBOARD_AUTH_SUCCESS client=%s", rate_key)
            token = self._issue_auth_token()
            ttl_seconds = max(3600, int(DASHBOARD_SESSION_TTL_HOURS or 24) * 3600)
            is_https = bool(
                request.is_secure
                or request.headers.get("X-Forwarded-Proto", "").strip().lower()
                == "https"
            )
            if wants_json:
                resp = make_response(jsonify(status="ok", redirect=safe_next), 200)
            else:
                resp = make_response(redirect(safe_next, code=302))
            resp.set_cookie(
                self._auth_cookie_name,
                token,
                max_age=ttl_seconds,
                httponly=True,
                samesite="Lax",
                secure=is_https,
                path="/",
            )
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.post("/auth/heartbeat")
        def auth_heartbeat():
            resp = make_response(
                jsonify(
                    status="ok",
                    inactivity_timeout_minutes=int(
                        DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0
                    ),
                ),
                200,
            )
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.route("/auth/logout", methods=["GET", "POST"])
        def auth_logout():
            self._revoke_auth_token(request.cookies.get(self._auth_cookie_name))
            wants_json = (
                request.method == "POST"
                or "application/json" in (request.headers.get("Accept") or "").lower()
            )
            if wants_json:
                resp = make_response(jsonify(status="ok", redirect="/login"), 200)
            else:
                resp = make_response(redirect("/login", code=302))
            resp.delete_cookie(self._auth_cookie_name, path="/")
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.route("/", methods=["GET"])
        @app.route("/dashboard", methods=["GET"])
        @app.route("/kinematics", methods=["GET"])
        def index():
            owner_vars = _build_instance_owner_template_vars(
                INSTANCE_OWNER, OPTION_TRANSACTION_PROVIDER
            )
            html = (
                DASHBOARD_HTML_TEMPLATE.replace("__RUN_ID__", RUN_ID)
                .replace("__APP_VERSION__", APP_VERSION)
                .replace("__DISPLAY_TZ_LABEL__", display_tz_abbr())
                .replace("__DISPLAY_TZ_IANA__", DISPLAY_TZ_IANA)
                .replace(
                    "__DASHBOARD_AUTH_ENABLED__",
                    "true" if self._is_auth_active() else "false",
                )
                .replace(
                    "__DASHBOARD_INACTIVITY_MINUTES__",
                    str(int(DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)),
                )
                .replace(
                    "__STRIKE_ANALYZER_ENABLED__",
                    "true" if STRIKE_ANALYZER_ENABLED else "false",
                )
                .replace(
                    "__FINDBEST_ENABLED__",
                    "true" if FINDBEST_ENABLED else "false",
                )
                .replace(
                    "__ANALYZE_DAY_ENABLED__",
                    "true" if ANALYZE_DAY_ENABLED else "false",
                )
                .replace(
                    "__RSI_30D_ENABLED__",
                    "true" if RSI_30D_ENABLED else "false",
                )
                .replace(
                    "__RSI_30D_MIN__",
                    f"{float(RSI_30D_MIN):.1f}",
                )
                .replace(
                    "__NASDAQ_MUST_BE_POSITIVE__",
                    "true" if NASDAQ_MUST_BE_POSITIVE else "false",
                )
                .replace(
                    "__NASDAQ_SYMBOL__",
                    str(NASDAQ_SYMBOL or "QQQ"),
                )
            )
            for _k, _v in owner_vars.items():
                html = html.replace(_k, _v)
            headers = {"Content-Type": "text/html; charset=utf-8"}
            if self._is_auth_active():
                headers["Cache-Control"] = "no-store"
            return html, 200, headers

        @app.get("/api/kinematics")
        def get_kinematics():
            try:
                raw_limit = request.args.get("history_limit", "20")
                hist_limit = max(2, min(KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
            except (TypeError, ValueError):
                hist_limit = 20
            snap = build_kinematics_snapshot_data(
                self.coordinator, history_limit=hist_limit
            )
            return jsonify(status="ok", run_id=RUN_ID, **snap), 200

        @app.get("/api/kinematics/history")
        def get_kinematics_symbol_history():
            symbol = str(request.args.get("symbol") or "").strip().upper()
            if not symbol:
                return jsonify(status="error", message="Missing symbol parameter"), 400
            try:
                raw_limit = request.args.get("limit", str(KINEMATICS_HISTORY_MAX_BARS))
                hist_limit = max(2, min(KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
            except (TypeError, ValueError):
                hist_limit = KINEMATICS_HISTORY_MAX_BARS
            payload = build_symbol_kinematics_history(
                self.coordinator, symbol, history_limit=hist_limit
            )
            return jsonify(status="ok", run_id=RUN_ID, **payload), 200

        @app.get("/api/minute-summaries")
        def get_minute_summaries():
            path = LOG_ROOT / f"minute-summary-{RUN_ID}.jsonl"
            if not path.exists():
                return jsonify(status="ok", summaries=[]), 200
            try:
                with open(path, "r", encoding="utf-8") as f:
                    lines = [line.strip() for line in f if line.strip()]
                records = []
                for line in lines[-30:]:
                    try:
                        records.append(json.loads(line))
                    except Exception:
                        continue
                return jsonify(status="ok", summaries=records), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/option-history")
        def get_option_history():
            if not hasattr(self.coordinator, "option_history"):
                return (
                    jsonify(
                        status="error", message="Option history tracker unavailable"
                    ),
                    503,
                )
            return (
                jsonify(status="ok", **self.coordinator.option_history.get_snapshot()),
                200,
            )

        @app.get("/api/option-logs")
        def get_option_logs():
            try:
                raw_limit = request.args.get("limit", "40000")
                parsed_limit = int(raw_limit)
                limit = (
                    0 if parsed_limit <= 0 else max(20, min(100000, parsed_limit))
                )
            except (TypeError, ValueError):
                limit = 40000
            try:
                raw_per_file = request.args.get("limit_per_file", "50000")
                limit_per_file = max(1000, min(200000, int(raw_per_file)))
            except (TypeError, ValueError):
                limit_per_file = 50000

            stream_filter = (
                request.args.get("stream")
                or request.args.get("side")
                or "all"
            )
            decision_filter = request.args.get("decision") or "all"
            search_query = (
                request.args.get("q")
                or request.args.get("search")
                or request.args.get("symbol")
                or ""
            )
            start_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("start_ms"),
                raw_iso=request.args.get("start"),
                is_stop=False,
            )
            stop_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("stop_ms"),
                raw_iso=request.args.get("stop"),
                is_stop=True,
            )

            payload = read_option_analysis_logs(
                limit_per_file=limit_per_file,
                max_total_entries=limit,
                stream_filter=stream_filter,
                decision_filter=decision_filter,
                search_query=search_query,
                start_epoch=start_epoch,
                stop_epoch=stop_epoch,
            )
            return (
                jsonify(
                    status="ok",
                    run_id=RUN_ID,
                    filters={
                        "stream": str(stream_filter).strip() or "all",
                        "decision": str(decision_filter).strip() or "all",
                        "q": str(search_query).strip(),
                        "start_ms": (
                            int(round(start_epoch * 1000.0))
                            if start_epoch is not None
                            else None
                        ),
                        "stop_ms": (
                            int(round(stop_epoch * 1000.0))
                            if stop_epoch is not None
                            else None
                        ),
                        "limit": limit,
                        "limit_per_file": limit_per_file,
                    },
                    **payload,
                ),
                200,
            )

        @app.get("/api/option-log-details")
        def get_option_log_details():
            sym = (request.args.get("symbol") or "").strip().upper()
            contract = (request.args.get("contract") or "").strip().upper()
            buy_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("buy_ms"),
                raw_iso=request.args.get("buy_utc"),
                is_stop=False,
            )
            sell_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("sell_ms"),
                raw_iso=request.args.get("sell_utc"),
                is_stop=False,
            )
            try:
                ctx = max(1, min(20, int(request.args.get("context", "3"))))
            except (TypeError, ValueError):
                ctx = 3

            payload = read_option_trade_log_details(
                symbol=sym,
                contract=contract,
                buy_epoch=buy_epoch,
                sell_epoch=sell_epoch,
                context=ctx,
            )
            return jsonify(status="ok", run_id=RUN_ID, **payload), 200

        @app.get("/api/strike-analysis")
        def get_strike_analysis():
            if not STRIKE_ANALYZER_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Strike Analyzer is disabled ([dashboard] strike_analyzer_enabled=false)",
                    ),
                    403,
                )
            symbol_q = str(request.args.get("symbol") or "").strip().upper()
            try:
                limit_q = max(1, min(100, int(request.args.get("limit", "25"))))
            except (TypeError, ValueError):
                limit_q = 25
            force_q = str(request.args.get("force") or "").strip().lower() in {"1", "true", "yes"}
            try:
                result = analyze_option_chain_strikes(
                    coordinator=self.coordinator,
                    symbol_filter=symbol_q,
                    limit=limit_q,
                    force_refresh=force_q,
                )
                return jsonify(status="ok", run_id=RUN_ID, **result), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/findbest")
        def get_findbest_analysis():
            if not FINDBEST_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Find Best is disabled ([dashboard] findbest=false)",
                    ),
                    403,
                )
            try:
                raw_open = str(request.args.get("is_open") or "").strip().lower()
                result = analyze_findbest_contract(
                    coordinator=self.coordinator,
                    trade_id=str(request.args.get("trade_id") or "").strip(),
                    contract=str(request.args.get("contract") or "").strip().upper(),
                    underlying=str(request.args.get("underlying") or "").strip().upper(),
                    buy_utc=str(request.args.get("buy_utc") or "").strip(),
                    sell_utc=str(request.args.get("sell_utc") or "").strip(),
                    entry_price=request.args.get("entry_price"),
                    exit_price=request.args.get("exit_price"),
                    qty=request.args.get("qty"),
                    is_open=(raw_open in {"1", "true", "yes"}),
                )
                return jsonify(status="ok", run_id=RUN_ID, **result), 200
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/analyze-day")
        def get_analyze_day():
            if not ANALYZE_DAY_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Analyze Day is disabled ([dashboard] analyze_day=false)",
                    ),
                    403,
                )
            try:
                raw_date = str(request.args.get("date") or "").strip()
                raw_from = str(
                    request.args.get("from") or request.args.get("from_date") or ""
                ).strip()
                raw_to = str(
                    request.args.get("to") or request.args.get("to_date") or ""
                ).strip()
                list_only = str(request.args.get("list_dates") or "").strip().lower() in {
                    "1",
                    "true",
                    "yes",
                }
                result = analyze_day_trades(
                    coordinator=self.coordinator,
                    date_str=raw_date,
                    from_date_str=raw_from,
                    to_date_str=raw_to,
                    list_dates_only=list_only,
                )
                return jsonify(status="ok", run_id=RUN_ID, **result), 200
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/parms-snapshot")
        def get_parms_snapshot():
            try:
                req_id = str(request.args.get("id") or "").strip().lower()
                if not req_id:
                    return (
                        jsonify(
                            status="ok",
                            run_id=RUN_ID,
                            active_snapshot_id=_ACTIVE_PARMS_SNAPSHOT_ID,
                            snapshots=_list_parms_snapshots(limit=50),
                        ),
                        200,
                    )
                if not _PARMS_SNAPSHOT_ID_RE.fullmatch(req_id):
                    return jsonify(status="error", message="Invalid snapshot id format."), 400
                snap = _load_parms_snapshot_by_id(req_id)
                if snap is None:
                    return jsonify(status="error", message=f"Snapshot {req_id} not found."), 404
                return jsonify(status="ok", run_id=RUN_ID, snapshot=snap), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/docs")
        def get_project_docs():
            try:
                catalog = _resolve_docs_catalog()
                req_file = str(request.args.get("file") or "").strip()
                if not req_file:
                    return (
                        jsonify(
                            status="ok",
                            docs_root=catalog["docs_root"],
                            search_paths=catalog["search_paths"],
                            files=catalog["items"],
                        ),
                        200,
                    )
                # Strict allowlist lookup only (blocks path traversal and non-.md reads)
                clean_key = req_file.replace("\\", "/").lstrip("./")
                match_entry = catalog["by_id"].get(clean_key)
                if match_entry is None:
                    # Case-insensitive exact match against allowlisted IDs only
                    low = clean_key.lower()
                    for k, v in catalog["by_id"].items():
                        if k.lower() == low:
                            match_entry = v
                            break
                if match_entry is None:
                    return (
                        jsonify(
                            status="error",
                            message="Documentation file not found",
                            docs_root=catalog["docs_root"],
                            files=catalog["items"],
                        ),
                        404,
                    )
                fpath, meta = match_entry
                root_prefix = str(Path(catalog["docs_root"]).resolve()) + os.sep
                resolved = fpath.resolve()
                if (
                    not resolved.is_file()
                    or resolved.suffix.lower() != ".md"
                    or not str(resolved).startswith(root_prefix)
                ):
                    return jsonify(status="error", message="Invalid documentation path"), 403
                content = resolved.read_text(encoding="utf-8", errors="replace")
                return (
                    jsonify(
                        status="ok",
                        docs_root=catalog["docs_root"],
                        file=meta,
                        content=content,
                        files=catalog["items"],
                    ),
                    200,
                )
            except Exception as exc:
                logging.warning("DOCS_API_ERROR error_type=%s detail=%s", type(exc).__name__, exc)
                return jsonify(status="error", message="Failed to load documentation"), 500

        @app.post("/api/option-history/refresh")
        def refresh_option_history():
            if not hasattr(self.coordinator, "option_history"):
                return (
                    jsonify(
                        status="error", message="Option history tracker unavailable"
                    ),
                    503,
                )
            pm_entry = PROVIDER_REGISTRY.get("POSITIONS_MONITOR", {})
            pm = pm_entry.get("router")
            ob_entry = PROVIDER_REGISTRY.get("OPTION_BUYER", {})
            ob = ob_entry.get("router")
            os_entry = PROVIDER_REGISTRY.get("OPTION_SELLER", {})
            osel = os_entry.get("router")
            t_client = (
                (pm.client if pm and pm.client else None)
                or (ob.client if ob and ob.client else None)
                or (osel.client if osel and osel.client else None)
            )
            o_client = (ob.option_data_client if ob else None) or (
                osel.option_data_client if osel else None
            )
            s_client = osel.stock_data_client if osel else None
            future = asyncio.run_coroutine_threadsafe(
                asyncio.to_thread(
                    self.coordinator.option_history.startup_backfill,
                    t_client,
                    o_client,
                    s_client,
                ),
                self.loop,
            )
            try:
                future.result(timeout=20.0)
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500
            return (
                jsonify(status="ok", **self.coordinator.option_history.get_snapshot()),
                200,
            )

        @app.route("/cli/status", methods=["GET", "POST"])
        def get_status():
            pm_entry = PROVIDER_REGISTRY.get("POSITIONS_MONITOR", {})
            pm = pm_entry.get("router")
            ob_entry = PROVIDER_REGISTRY.get("OPTION_BUYER", {})
            ob = ob_entry.get("router")
            os_entry = PROVIDER_REGISTRY.get("OPTION_SELLER", {})
            osel = os_entry.get("router")

            position_monitor_report = {
                "provider": (
                    pm.transaction_provider if pm else OPTION_TRANSACTION_PROVIDER
                ),
                "status": pm.last_status if pm else "not_loaded",
                "last_error_detail": (
                    getattr(pm, "last_error_detail", None) if pm else None
                ),
                "last_poll_utc": pm.last_poll_utc if pm else None,
                "poll_count": getattr(pm, "poll_count", 0) if pm else 0,
                "last_poll_duration_ms": (
                    getattr(pm, "last_poll_duration_ms", None) if pm else None
                ),
                "poll_interval_seconds": (
                    getattr(pm, "poll_interval_seconds", OPTION_POSITION_POLL_SECONDS)
                    if pm
                    else OPTION_POSITION_POLL_SECONDS
                ),
                "active_equity_positions": pm.equity_count if pm else 0,
                "active_option_positions": pm.option_count if pm else 0,
                "active_total_positions": pm.position_count if pm else 0,
                "account": (
                    dict(pm.account_snapshot)
                    if (pm and isinstance(getattr(pm, "account_snapshot", None), dict))
                    else None
                ),
            }
            option_buyer_report = {
                "status": ob.last_status if ob else "not_loaded",
                "mode": ob.mode if ob else "disabled",
                "orders_submitted": ob.orders_submitted if ob else 0,
                "dry_run_orders": ob.dry_run_orders if ob else 0,
                "last_order_utc": ob.last_order_utc if ob else None,
                "last_order_contract": ob.last_order_contract if ob else None,
                "last_order_reason": ob.last_order_reason if ob else None,
                "last_error_detail": (
                    getattr(ob, "last_error_detail", None) if ob else None
                ),
                "cached_contracts": len(self.coordinator.option_chain_cache),
                "oversold_lookback_minutes": OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
                "bounce_rsi_max": OPTION_BUY_BOUNCE_RSI_MAX,
                "max_single_trade_dollars": OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                "invest_buffer_withhold_pct": OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                "entry_mode": OPTION_BUY_ENTRY_MODE,
                "contract_selection_mode": OPTION_BUY_CONTRACT_SELECTION_MODE,
                "contract_target_delta": OPTION_BUY_CONTRACT_TARGET_DELTA,
                "contract_delta_min": OPTION_BUY_CONTRACT_DELTA_MIN,
                "contract_delta_max": OPTION_BUY_CONTRACT_DELTA_MAX,
                "contract_min_open_interest": OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
                "contract_min_volume": OPTION_BUY_CONTRACT_MIN_VOLUME,
                "contract_budget_stepdown": OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
                "entry_window_start_et": OPTION_BUY_ENTRY_WINDOW_START_ET,
                "entry_window_end_et": OPTION_BUY_ENTRY_WINDOW_END_ET,
                "nasdaq_must_be_positive": bool(NASDAQ_MUST_BE_POSITIVE),
                "nasdaq_symbol": str(NASDAQ_SYMBOL or "QQQ"),
                "rsi_30d_enabled": bool(RSI_30D_ENABLED),
                "rsi_30d_min": float(RSI_30D_MIN),
                "history_summary": (
                    self.coordinator.option_history.get_buyer_summary()
                    if hasattr(self.coordinator, "option_history")
                    else {}
                ),
            }
            option_seller_report = {
                "status": osel.last_status if osel else "not_loaded",
                "mode": osel.mode if osel else "disabled",
                "orders_submitted": osel.orders_submitted if osel else 0,
                "dry_run_orders": osel.dry_run_orders if osel else 0,
                "profit_target_orders": osel.profit_target_orders if osel else 0,
                "trailing_stop_orders": osel.trailing_stop_orders if osel else 0,
                "stop_loss_orders": osel.stop_loss_orders if osel else 0,
                "take_profit_require_profit": OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT,
                "take_profit_min_pnl_pct": OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT,
                "open_position_capture_mode": OPTION_SELL_OPEN_POSITION_CAPTURE_MODE,
                "open_capture_count": osel.open_capture_count if osel else 0,
                "open_capture_errors": osel.open_capture_errors if osel else 0,
                "last_open_capture_utc": osel.last_open_capture_utc if osel else None,
                "dynamic_rules_mode": OPTION_SELL_DYNAMIC_RULES_MODE,
                "dynamic_ratchet_tiers": OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW,
                "dynamic_breakeven_activation_pct": OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT,
                "dynamic_vol_adapt_enabled": OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED,
                "dynamic_min_samples": OPTION_SELL_DYNAMIC_MIN_SAMPLES,
                "dynamic_shadow_alerts": getattr(osel, "dynamic_shadow_alerts", 0) if osel else 0,
                "dynamic_action_orders": getattr(osel, "dynamic_action_orders", 0) if osel else 0,
                "dynamic_rules_by_symbol": {
                    sym: dict(st)
                    for sym, st in (
                        getattr(osel, "dynamic_rules_state_by_symbol", {}) if osel else {}
                    ).items()
                },
                "stop_loss_watches": {
                    sym: {
                        "streak": st.get("streak", 0),
                        "pnl_pct": (
                            round(st["last_pnl_pct"], 2)
                            if st.get("last_pnl_pct") is not None
                            else None
                        ),
                        "minute_utc": st.get("last_minute_key"),
                    }
                    for sym, st in (
                        osel.stop_loss_state_by_symbol if osel else {}
                    ).items()
                    if st.get("streak", 0) > 0
                },
                "peak_profit_watches": {
                    sym: {
                        "peak_pnl_pct": round(st["peak_pnl_pct"], 2),
                        "last_pnl_pct": round(st["last_pnl_pct"], 2),
                        "drawdown_pct": round(st.get("drawdown_pct", 0.0), 2),
                    }
                    for sym, st in (
                        osel.peak_profit_state_by_symbol if osel else {}
                    ).items()
                    if st.get("peak_pnl_pct", 0.0) > 0
                },
                "last_order_utc": osel.last_order_utc if osel else None,
                "last_order_contract": osel.last_order_contract if osel else None,
                "last_order_reason": osel.last_order_reason if osel else None,
                "last_error_detail": (
                    getattr(osel, "last_error_detail", None) if osel else None
                ),
                "positions_checked": osel.last_positions_checked if osel else 0,
                "history_summary": (
                    self.coordinator.option_history.get_seller_summary()
                    if hasattr(self.coordinator, "option_history")
                    else {}
                ),
            }
            latest_kinematics = {}
            for (provider, symbol), hist in self.coordinator.kinematics_history.items():
                if hist:
                    latest = hist[-1]
                    reg = latest.get("regime")
                    if not reg or reg == "neutral":
                        reg = classify_kinematic_regime(
                            latest.get("rsi_velocity"),
                            latest.get("rsi_acceleration"),
                            latest.get("price_velocity"),
                            latest.get("price_acceleration"),
                        )
                    latest_kinematics.setdefault(provider, {})[symbol] = {
                        "close": latest.get("close"),
                        "rsi": latest.get("rsi"),
                        "rsi_30d": latest.get("rsi_30d"),
                        "price_velocity": latest.get("price_velocity"),
                        "price_velocity_pct": latest.get("price_velocity_pct"),
                        "price_acceleration": latest.get("price_acceleration"),
                        "rsi_velocity": latest.get("rsi_velocity"),
                        "rsi_acceleration": latest.get("rsi_acceleration"),
                        "momentum_3m_pct": latest.get("momentum_3m_pct"),
                        "ema_slope": latest.get("ema_slope"),
                        "regime": reg,
                        "timestamp": latest.get("timestamp"),
                    }

            cc_entry = PROVIDER_REGISTRY.get("CHART_CAPTURE", {})
            cc = cc_entry.get("router")
            chart_capture_report = (
                cc.get_status()
                if cc is not None and hasattr(cc, "get_status")
                else {
                    "status": cc.last_status if cc else "not_loaded",
                    "enabled": cc.enabled if cc else False,
                    "thread_alive": False,
                    "thread_name": None,
                    "ini_enabled": _read_chart_capture_ini_enabled(),
                    "output_dir": str(cc.output_dir) if cc else CHART_CAPTURE_DIR,
                    "captures_total": cc.captures_total if cc else 0,
                    "last_capture_utc": cc.last_capture_utc if cc else None,
                    "last_capture_symbol_count": (
                        cc.last_capture_symbol_count if cc else 0
                    ),
                }
            )

            tv_entry = PROVIDER_REGISTRY.get("TRADINGVIEW", {})
            tv = tv_entry.get("router")
            tv_report = (
                tv.get_stats() if tv is not None and hasattr(tv, "get_stats") else None
            )

            status_report = {
                "app_version": APP_VERSION,
                "run_id": RUN_ID,
                "instance_owner": INSTANCE_OWNER,
                "history_max_bars": HISTORY_MAX_BARS,
                "display_timezone": {
                    "setting": DISPLAY_TIMEZONE_SETTING,
                    "iana": DISPLAY_TZ_IANA,
                    "abbr": display_tz_abbr(),
                },
                "option_trading": {
                    "optionchainprovider": OPTION_CHAIN_PROVIDER,
                    "transactionprovider": OPTION_TRANSACTION_PROVIDER,
                    "tastytrade_transaction_env": TASTYTRADE_TRANSACTION_ENV,
                    "chain_cooldown_seconds": OPTION_CHAIN_RSI_COOLDOWN_SECONDS,
                    "chain_pacing_seconds": OPTION_CHAIN_PACING_SECONDS,
                    "chain_include_greeks": OPTION_CHAIN_INCLUDE_GREEKS,
                    "history_max_bars": OPTION_HISTORY_MAX_BARS,
                    "pre_entry_lookback_minutes": OPTION_HISTORY_PRE_ENTRY_MINUTES,
                    "position_poll_seconds": OPTION_POSITION_POLL_SECONDS,
                },
                "dashboard_server": {
                    "host": self.host,
                    "port": int(self.port),
                    "analyze_day_enabled": bool(ANALYZE_DAY_ENABLED),
                },
                "webhook_server": {
                    "host": WEBHOOK_HOST,
                    "port": int(WEBHOOK_PORT),
                },
                "provider_priority": list(_provider_priority_order()),
                "dashboard_ssl": {
                    "enabled": bool(DASHBOARD_SSL_ENABLED),
                    "mode": DASHBOARD_SSL_MODE,
                    "active": bool(getattr(self, "ssl_active", False)),
                    "cert_path": getattr(self, "ssl_cert_path", None),
                },
                "dashboard_auth": {
                    "enabled": self._is_auth_active(),
                    "cookie_name": self._auth_cookie_name,
                    "session_ttl_hours": DASHBOARD_SESSION_TTL_HOURS,
                    "inactivity_timeout_minutes": DASHBOARD_INACTIVITY_TIMEOUT_MINUTES,
                },
                "connected_providers": self.coordinator.connected,
                "tracked_instruments": self.coordinator.symbols,
                "unique_symbols_count": len(self.coordinator.symbols),
                "total_stream_feeds": len(self.coordinator.kinematics_history),
                "next_due_minute_utc": self.coordinator.next_minute.isoformat(),
                "next_finalize_utc": (
                    self.coordinator.next_minute + MINUTE + self.coordinator.delay
                ).isoformat(),
                "summary_delay_seconds": float(self.coordinator.delay.total_seconds()),
                "early_finalize_on_complete": bool(
                    self.coordinator.early_finalize_on_complete
                ),
                "early_finalize_min_delay_seconds": float(
                    self.coordinator.early_finalize_min_delay.total_seconds()
                ),
                "early_finalized_count": int(self.coordinator.early_finalized_count),
                "last_finalize_latency_seconds": self.coordinator.last_finalize_latency_seconds,
                "server_time_utc": datetime.now(UTC).isoformat(),
                "pending_queue_size": len(self.coordinator.pending),
                "loaded_providers": [
                    k
                    for k in PROVIDER_REGISTRY.keys()
                    if k
                    not in {
                        "POSITIONS_MONITOR",
                        "OPTION_BUYER",
                        "OPTION_SELLER",
                        "CHART_CAPTURE",
                        "OPTION_CHAIN_COLLECTOR",
                        "NASDAQ_TRACKER",
                    }
                ],
                "options_only": OPTIONS_ONLY,
                "position_monitor": position_monitor_report,
                "option_buyer": option_buyer_report,
                "option_seller": option_seller_report,
                "chart_capture": chart_capture_report,
                "tradingview_webhook": tv_report,
                "nasdaq_market": (
                    self.coordinator.nasdaq_tracker.get_status()
                    if getattr(self.coordinator, "nasdaq_tracker", None) is not None
                    else None
                ),
                "rsi_30d": (
                    self.coordinator.daily_rsi30_tracker.get_status()
                    if getattr(self.coordinator, "daily_rsi30_tracker", None) is not None
                    else None
                ),
                "latest_kinematics": latest_kinematics,
            }
            return jsonify(status="ok", metrics=status_report), 200

        @app.route("/cli/chart-capture", methods=["GET", "POST"])
        def control_chart_capture():
            cc_entry = PROVIDER_REGISTRY.get("CHART_CAPTURE", {})
            cc = cc_entry.get("router")
            if cc is None:
                return (
                    jsonify(
                        status="error", message="CHART_CAPTURE manager is not loaded"
                    ),
                    503,
                )

            if request.method == "GET":
                return jsonify(status="ok", chart_capture=cc.get_status()), 200

            payload = request.get_json(force=True, silent=True) or {}
            action = str(payload.get("action") or "status").strip().lower()
            if action == "toggle":
                action = "stop" if cc.enabled else "start"

            if action == "status":
                return jsonify(status="ok", chart_capture=cc.get_status()), 200
            if action not in {"start", "stop"}:
                return (
                    jsonify(
                        status="error",
                        message="action must be 'start', 'stop', 'toggle', or 'status'",
                    ),
                    400,
                )

            def apply_action():
                if action == "start":
                    return cc.start_capture(persist_ini=True)
                return cc.stop_capture(persist_ini=True)

            future = asyncio.run_coroutine_threadsafe(
                asyncio.to_thread(apply_action), self.loop
            )
            result = future.result(timeout=10.0)
            return (
                jsonify(
                    status="ok",
                    action=action,
                    message=f"Chart capture thread {'started' if action == 'start' else 'stopped'} and lib/parms.ini updated.",
                    chart_capture=result,
                ),
                200,
            )

        @app.post("/cli/finalize")
        def force_finalize():
            def run_finalize():
                return self.coordinator.finalize_due()

            future = asyncio.run_coroutine_threadsafe(
                asyncio.to_thread(run_finalize), self.loop
            )
            emitted = future.result(timeout=5.0)
            return (
                jsonify(
                    status="ok", message=f"Flush complete. Emitted {emitted} summaries."
                ),
                200,
            )

        @app.post("/cli/inject")
        def inject_bar():
            payload = request.get_json(force=True, silent=True) or {}
            provider = payload.get("provider")
            symbol = payload.get("symbol")
            price = payload.get("price")
            raw_time = payload.get("timestamp") or datetime.now(UTC).isoformat()

            if not provider or not symbol or price is None:
                return jsonify(status="error", message="Missing parameters"), 400

            try:
                target_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))

                def process_submission():
                    return self.coordinator.submit(
                        provider=provider,
                        symbol=symbol,
                        timestamp=target_time,
                        close=price,
                        source="CLI_MANUAL_INJECT",
                        kind="bar",
                    )

                future = asyncio.run_coroutine_threadsafe(
                    asyncio.to_thread(process_submission), self.loop
                )
                accepted = future.result(timeout=5.0)
                return (
                    jsonify(status="ok", processed=True, summary_accepted=accepted),
                    200,
                )
            except Exception as e:
                return jsonify(status="error", message=str(e)), 400

        # --- NEW: Reconnect endpoint ---
        @app.post("/cli/reconnect")
        def reconnect_provider():
            payload = request.get_json(force=True, silent=True) or {}
            provider = (payload.get("provider") or "").upper()

            if provider not in PROVIDER_REGISTRY:
                return (
                    jsonify(
                        status="error",
                        message=f"Provider '{provider}' is not configured or enabled.",
                    ),
                    400,
                )

            async def trigger_reconnect():
                entry = PROVIDER_REGISTRY[provider]
                old_task = entry["task"]
                router = entry["router"]

                # Cancel running task loop gracefully
                if old_task and not old_task.done():
                    old_task.cancel()
                    try:
                        await old_task
                    except asyncio.CancelledError:
                        pass

                # Reset connection state in case it was stuck on True
                self.coordinator.set_connected(provider, False)

                # Spawn clean instance run loop inside our main event loop
                new_task = asyncio.create_task(
                    run_provider_isolated(router, self.coordinator), name=provider
                )
                entry["task"] = new_task
                return True

            future = asyncio.run_coroutine_threadsafe(trigger_reconnect(), self.loop)
            future.result(
                timeout=10.0
            )  # Blocks thread cleanly until replacement task is mounted

            return (
                jsonify(
                    status="ok",
                    message=f"Reconnection cycle triggered for provider: {provider}",
                ),
                200,
            )

        return app

    def _generate_self_signed_cert(
        self, cert_path: Path, key_path: Path, lan_ip: str = None
    ):
        cert_path.parent.mkdir(parents=True, exist_ok=True)
        key_path.parent.mkdir(parents=True, exist_ok=True)

        san_hosts = ["localhost", socket.gethostname()]
        san_ips = ["127.0.0.1", "::1"]
        for cand in (self.host, lan_ip):
            if not cand or cand in {"0.0.0.0", "::"}:
                continue
            try:
                ipaddress.ip_address(cand)
                if cand not in san_ips:
                    san_ips.append(cand)
            except ValueError:
                if cand not in san_hosts:
                    san_hosts.append(cand)

        try:
            from cryptography import x509
            from cryptography.hazmat.primitives import hashes, serialization
            from cryptography.hazmat.primitives.asymmetric import rsa
            from cryptography.x509.oid import NameOID

            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            now = datetime.now(UTC)
            subject = issuer = x509.Name(
                [
                    x509.NameAttribute(
                        NameOID.COMMON_NAME,
                        str(san_ips[-1] if san_ips else "localhost"),
                    )
                ]
            )
            alt_names = [x509.DNSName(h) for h in san_hosts if h]
            for ip_s in san_ips:
                alt_names.append(x509.IPAddress(ipaddress.ip_address(ip_s)))
            cert = (
                x509.CertificateBuilder()
                .subject_name(subject)
                .issuer_name(issuer)
                .public_key(key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now - timedelta(days=1))
                .not_valid_after(now + timedelta(days=825))
                .add_extension(x509.SubjectAlternativeName(alt_names), critical=False)
                .add_extension(
                    x509.BasicConstraints(ca=False, path_length=None), critical=True
                )
                .sign(key, hashes.SHA256())
            )
            key_path.write_bytes(
                key.private_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PrivateFormat.TraditionalOpenSSL,
                    encryption_algorithm=serialization.NoEncryption(),
                )
            )
            cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
            return True
        except ImportError:
            pass

        san_entries = [f"DNS:{h}" for h in san_hosts if h] + [
            f"IP:{i}" for i in san_ips if i
        ]
        cn = san_ips[-1] if san_ips else "localhost"
        cmd = [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "825",
            "-subj",
            f"/CN={cn}",
            "-addext",
            f"subjectAltName={','.join(san_entries)}",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if res.returncode != 0:
            raise RuntimeError(
                f"openssl req failed: {(res.stderr or res.stdout or '').strip()}"
            )
        return True

    def _ensure_dashboard_ssl_context(self, lan_ip: str = None):
        mode = str(DASHBOARD_SSL_MODE or "auto").strip().lower()
        if not DASHBOARD_SSL_ENABLED or mode == "http":
            self.ssl_active = False
            self.ssl_cert_path = None
            return None

        base_dir = _get_app_base_dir()
        raw_cert = Path(DASHBOARD_SSL_CERT or "certs/dashboard.crt")
        raw_key = Path(DASHBOARD_SSL_KEY or "certs/dashboard.key")
        cert_path = raw_cert if raw_cert.is_absolute() else (base_dir / raw_cert)
        key_path = raw_key if raw_key.is_absolute() else (base_dir / raw_key)

        try:
            if not (cert_path.exists() and key_path.exists()):
                if not DASHBOARD_SSL_AUTO_SELF_SIGNED:
                    raise FileNotFoundError(
                        f"Dashboard SSL enabled (mode={mode}) but cert/key not found: {cert_path}, {key_path}"
                    )
                self._generate_self_signed_cert(cert_path, key_path, lan_ip=lan_ip)
                logging.info(
                    "DASHBOARD_SSL_SELF_SIGNED_GENERATED cert=%s key=%s",
                    cert_path,
                    key_path,
                )

            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
            self.ssl_active = True
            self.ssl_cert_path = str(cert_path)
            return ctx
        except Exception as exc:
            self.ssl_active = False
            self.ssl_cert_path = None
            if mode == "https":
                raise
            logging.warning(
                "DASHBOARD_SSL_INIT_FALLBACK_HTTP mode=%s detail=%s",
                mode,
                exc,
            )
            return None

    @staticmethod
    def _is_benign_disconnect_error(exc):
        if isinstance(
            exc,
            (
                BrokenPipeError,
                ConnectionResetError,
                ConnectionAbortedError,
                TimeoutError,
                socket.timeout,
            ),
        ):
            return True
        if isinstance(exc, ssl.SSLError):
            msg = str(exc).upper()
            if (
                "UNEXPECTED_EOF_WHILE_READING" in msg
                or "EOF OCCURRED" in msg
                or "BAD_RECORD_MAC" in msg
                or "TLSV1_ALERT_UNKNOWN_CA" in msg
                or "SSLV3_ALERT_CERTIFICATE_UNKNOWN" in msg
                or "HANDSHAKE_FAILURE" in msg
            ):
                return True
        if isinstance(exc, OSError) and getattr(exc, "errno", None) in {
            errno.EPIPE,
            errno.ECONNRESET,
            errno.ECONNABORTED,
            errno.ETIMEDOUT,
        }:
            return True
        return False

    @staticmethod
    def build_adaptive_server_class(base_server_cls):
        _is_benign = AdminCliProvider._is_benign_disconnect_error

        class AdaptiveSSLThreadedWSGIServer(base_server_cls):
            multithread = True
            daemon_threads = True

            def __init__(
                self,
                *args,
                ssl_context=None,
                ssl_mode="auto",
                **kwargs,
            ):
                self._adaptive_ssl_context = ssl_context
                self._adaptive_ssl_mode = str(ssl_mode or "auto").strip().lower()
                super().__init__(*args, **kwargs)

            def handle_error(self, request, client_address):
                _, exc, _ = sys.exc_info()
                if exc is not None and _is_benign(exc):
                    return
                super().handle_error(request, client_address)

            def process_request_thread(self, request, client_address):
                active_sock = request
                if self._adaptive_ssl_context is not None:
                    try:
                        request.settimeout(5.0)
                        first_byte = request.recv(1, socket.MSG_PEEK)
                        if not first_byte:
                            self.shutdown_request(request)
                            return
                        if first_byte == b"\x16":
                            active_sock = self._adaptive_ssl_context.wrap_socket(
                                request, server_side=True
                            )
                        elif self._adaptive_ssl_mode == "https":
                            try:
                                request.sendall(
                                    b"HTTP/1.1 426 Upgrade Required\r\n"
                                    b"Connection: close\r\n"
                                    b"Content-Type: text/plain\r\n\r\n"
                                    b"HTTPS/TLS required on this port.\n"
                                )
                            except OSError:
                                pass
                            self.shutdown_request(request)
                            return
                    except (ssl.SSLError, OSError):
                        self.shutdown_request(request)
                        return
                try:
                    self.finish_request(active_sock, client_address)
                except Exception as exc:
                    if not _is_benign(exc):
                        self.handle_error(active_sock, client_address)
                finally:
                    self.shutdown_request(active_sock)

        return AdaptiveSSLThreadedWSGIServer

    def serve(self):
        while not self.stop.is_set():
            self.server.handle_request()
        self.server.server_close()

    async def run(self):
        import threading
        from werkzeug.serving import ThreadedWSGIServer, WSGIRequestHandler

        _is_benign = self._is_benign_disconnect_error

        class BoundedRequestHandler(WSGIRequestHandler):
            def setup(self):
                super().setup()
                self.connection.settimeout(5.0)

            def run_wsgi(self):
                try:
                    return super().run_wsgi()
                except Exception as exc:
                    if _is_benign(exc):
                        self.close_connection = True
                        return
                    raise

            def make_environ(self):
                env = super().make_environ()
                if isinstance(self.connection, ssl.SSLSocket):
                    env["wsgi.url_scheme"] = "https"
                return env

        lan_ip = get_lan_ip()
        ssl_ctx = self._ensure_dashboard_ssl_context(lan_ip=lan_ip)
        ssl_mode = str(DASHBOARD_SSL_MODE or "auto").strip().lower()
        AdaptiveServer = self.build_adaptive_server_class(ThreadedWSGIServer)

        try:
            self.server = AdaptiveServer(
                self.host,
                self.port,
                self.app,
                handler=BoundedRequestHandler,
                ssl_context=ssl_ctx,
                ssl_mode=ssl_mode,
            )
        except TypeError:
            self.server = AdaptiveServer(
                self.host,
                self.port,
                self.app,
                BoundedRequestHandler,
                ssl_context=ssl_ctx,
                ssl_mode=ssl_mode,
            )
        self.server.request_queue_size = 64
        self.server.timeout = 0.5
        self.thread = threading.Thread(
            target=self.serve, name="CLI-Admin-Server", daemon=True
        )
        self.thread.start()

        logging.info(
            "=================================================================="
        )
        logging.info(
            "RSI & Kinematics Web Dashboard Ready (ssl=%s mode=%s):",
            self.ssl_active,
            ssl_mode,
        )
        if self.ssl_active:
            logging.info("  -> Local Machine (HTTPS): https://127.0.0.1:%d/", self.port)
        if (not self.ssl_active) or ssl_mode != "https":
            logging.info("  -> Local Machine (HTTP):  http://127.0.0.1:%d/", self.port)
        if self.host == "0.0.0.0":
            if lan_ip and lan_ip != "127.0.0.1":
                if self.ssl_active:
                    logging.info(
                        "  -> Subnet / LAN (HTTPS):  https://%s:%d/ (self-signed SAN cert)",
                        lan_ip,
                        self.port,
                    )
                if (not self.ssl_active) or ssl_mode != "https":
                    logging.info(
                        "  -> Subnet / LAN (HTTP):   http://%s:%d/ (accessible from other machines)",
                        lan_ip,
                        self.port,
                    )
            else:
                proto = "https" if self.ssl_active else "http"
                logging.info(
                    "  -> Subnet / LAN:    %s://<HOST_IP>:%d/ (bound to 0.0.0.0)",
                    proto,
                    self.port,
                )
        else:
            proto = "https" if self.ssl_active else "http"
            logging.info(
                "  -> Bound Host:      %s://%s:%d/", proto, self.host, self.port
            )
        logging.info(
            "=================================================================="
        )
        try:
            while not self.stop.is_set():
                await asyncio.sleep(1.0)
        finally:
            self.stop.set()
            await asyncio.to_thread(self.thread.join, 2.0)


async def run_provider_isolated(router, coordinator):
    """Keep other providers running after a fatal provider rejection."""
    try:
        await router.run()
    except asyncio.CancelledError:
        logging.info(
            "Provider task run loop canceled for allocation update: %s", router.provider
        )
        raise
    except FatalProviderError as exc:
        coordinator.set_connected(router.provider, False)
        logging.error(
            "PROVIDER_DISABLED provider=%s reason=%s "
            "other_providers_continue=true "
            "restart or CLI reconnect required to retry",
            router.provider,
            exc,
        )
        # Keep task alive but sleeping so execution structure is healthy until a restart/reconnect request
        await asyncio.Event().wait()
    except Exception as exc:
        coordinator.set_connected(router.provider, False)
        logging.error(
            "PROVIDER_CRASHED provider=%s error=%s", router.provider, type(exc).__name__
        )
        await asyncio.Event().wait()


async def main():
    # 1. Load system settings
    symbols, keys = load_settings()
    if not selected:
        return 0

    coordinator = MinuteCoordinator(selected, symbols)
    if getattr(coordinator, "daily_rsi30_tracker", None) is not None:
        coordinator.daily_rsi30_tracker.set_credentials(keys)
    if getattr(coordinator, "nasdaq_tracker", None) is not None:
        coordinator.nasdaq_tracker.symbol = str(NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ"
        coordinator.nasdaq_tracker.set_credentials(keys)

    # 2. START THE ADMIN CLI SERVER FIRST
    # Binds to 0.0.0.0:5001 by default (override with DASHBOARD_HOST / DASHBOARD_PORT)
    # allowing access from both localhost and other machines on the same subnet
    cli_admin = AdminCliProvider(coordinator, host=DASHBOARD_HOST, port=DASHBOARD_PORT)

    logging.info(
        "STARTUP providers=%s symbols=%s first_minute=%s delay_seconds=%s early_finalize=%s early_min_delay_s=%s",
        selected,
        symbols,
        coordinator.report_start.isoformat(),
        SUMMARY_DELAY_SECONDS,
        EARLY_FINALIZE_ON_COMPLETE,
        EARLY_FINALIZE_MIN_DELAY_SECONDS,
    )

    # 3. Initialize background providers (share one option-chain client so nested-chain & OAuth caches are reused)
    shared_option_chain_client = build_option_chain_client(keys)
    for provider in selected:
        if provider == "TRADINGVIEW":
            router_instance = TradingviewProvider(
                symbols,
                coordinator,
                host=WEBHOOK_HOST,
                port=WEBHOOK_PORT,
                credentials=keys,
                option_client=shared_option_chain_client,
            )
        else:
            router_instance = ProviderRouter(provider, symbols, keys, coordinator)

        PROVIDER_REGISTRY[provider] = {"router": router_instance, "task": None}

    # 4a. Pre-seed all local RSI providers BEFORE coordinator finalizes any minute
    # so local_session_rsi is converged prior to 09:30 ET open (no startup race).
    warmup_routers = [
        entry["router"]
        for entry in PROVIDER_REGISTRY.values()
        if hasattr(entry.get("router"), "warmup")
    ]
    startup_coros = []
    startup_labels = []
    if warmup_routers and RSI_WARMUP_SESSIONS > 0:
        logging.info(
            "RSI_PRE_WARMUP_START providers=%s mode=%s sessions=%d",
            [r.provider for r in warmup_routers],
            RSI_SESSION_MODE,
            RSI_WARMUP_SESSIONS,
        )
        for r in warmup_routers:
            startup_coros.append(r.warmup())
            startup_labels.append(f"RSI_PRE_WARMUP({r.provider})")

    if getattr(coordinator, "daily_rsi30_tracker", None) is not None:
        startup_coros.append(coordinator.daily_rsi30_tracker.seed_all(symbols))
        startup_labels.append("RSI_30D_STARTUP_SEED")

    if startup_coros:
        startup_results = await asyncio.gather(*startup_coros, return_exceptions=True)
        for lbl, res in zip(startup_labels, startup_results):
            if isinstance(res, Exception):
                logging.warning(
                    "STARTUP_PRELOAD_ERROR stage=%s error_type=%s detail=%s",
                    lbl,
                    type(res).__name__,
                    res,
                )

    # 4b. Gather up all execution tasks securely
    tasks = [
        asyncio.create_task(coordinator.run(), name="MINUTE_COORDINATOR"),
        asyncio.create_task(
            cli_admin.run(), name="CLI_ADMIN_PANEL"
        ),  # Mount server task
    ]

    # Broker position monitor: independent of the RSI providers, polls the
    # configured transactionprovider account (Alpaca or Tastytrade) and prints
    # current option positions to its own log. Starts whenever broker
    # credentials are available; otherwise logs a disabled warning and exits.
    position_monitor = PositionMonitor(keys, coordinator=coordinator)
    pm_task = asyncio.create_task(
        run_provider_isolated(position_monitor, coordinator),
        name="POSITION_MONITOR",
    )
    tasks.append(pm_task)

    option_buyer = OptionBuyer(
        keys,
        coordinator,
        option_chain_client=shared_option_chain_client,
    )
    ob_task = asyncio.create_task(
        run_provider_isolated(option_buyer, coordinator),
        name="OPTION_BUYER",
    )
    tasks.append(ob_task)

    option_seller = OptionSeller(keys, coordinator)
    if shared_option_chain_client is not None:
        option_seller._exit_chain_client = shared_option_chain_client
    os_task = asyncio.create_task(
        run_provider_isolated(option_seller, coordinator),
        name="OPTION_SELLER",
    )
    tasks.append(os_task)

    option_chain_collector = RsiOptionChainCollector(
        keys,
        coordinator,
        option_client=shared_option_chain_client,
    )
    occ_task = asyncio.create_task(
        run_provider_isolated(option_chain_collector, coordinator),
        name="OPTION_CHAIN_COLLECTOR",
    )
    tasks.append(occ_task)

    startup_t_client = (
        position_monitor.client or option_buyer.client or option_seller.client
    )
    coordinator.option_history.attach_clients(
        credentials=keys,
        trading_client=startup_t_client,
        option_data_client=option_buyer.option_data_client
        or option_seller.option_data_client,
        stock_data_client=option_seller.stock_data_client,
    )
    if startup_t_client is not None:
        tasks.append(
            asyncio.create_task(
                asyncio.to_thread(
                    coordinator.option_history.startup_backfill,
                    startup_t_client,
                    option_buyer.option_data_client or option_seller.option_data_client,
                    option_seller.stock_data_client,
                ),
                name="OPTION_HISTORY_BACKFILL",
            )
        )
    else:
        coordinator.option_history.mark_client_disabled(
            diagnose_trading_client_config(keys) or "missing_trading_client"
        )

    chart_capture = ChartCaptureManager(coordinator)
    cc_task = asyncio.create_task(
        run_provider_isolated(chart_capture, coordinator),
        name="CHART_CAPTURE",
    )
    tasks.append(cc_task)

    nq_task = None
    if getattr(coordinator, "nasdaq_tracker", None) is not None:
        nq_task = asyncio.create_task(
            run_provider_isolated(coordinator.nasdaq_tracker, coordinator),
            name="NASDAQ_TRACKER",
        )
        tasks.append(nq_task)

    for provider, entry in PROVIDER_REGISTRY.items():
        task = asyncio.create_task(
            run_provider_isolated(entry["router"], coordinator), name=provider
        )
        entry["task"] = task
        tasks.append(task)

    PROVIDER_REGISTRY["POSITIONS_MONITOR"] = {
        "router": position_monitor,
        "task": pm_task,
    }
    PROVIDER_REGISTRY["OPTION_BUYER"] = {
        "router": option_buyer,
        "task": ob_task,
    }
    PROVIDER_REGISTRY["OPTION_SELLER"] = {
        "router": option_seller,
        "task": os_task,
    }
    PROVIDER_REGISTRY["CHART_CAPTURE"] = {
        "router": chart_capture,
        "task": cc_task,
    }
    PROVIDER_REGISTRY["OPTION_CHAIN_COLLECTOR"] = {
        "router": option_chain_collector,
        "task": occ_task,
    }
    if nq_task is not None:
        PROVIDER_REGISTRY["NASDAQ_TRACKER"] = {
            "router": coordinator.nasdaq_tracker,
            "task": nq_task,
        }

    # 4b. Interactive TTY stdin CLI (strictly guarded by isatty so systemd/daemons never read EOF)
    try:
        is_tty = bool(sys.stdin and sys.stdin.isatty())
    except Exception:
        is_tty = False
    if is_tty:

        def _tty_cli_reader():
            logging.info(
                "TTY_CLI_READY commands: 'chart-capture start|stop|status', 'status', 'help'"
            )
            while True:
                try:
                    line = sys.stdin.readline()
                except Exception:
                    break
                if not line:
                    break
                cmd = line.strip().lower()
                if not cmd:
                    continue
                if cmd in {"chart-capture start", "chart_capture start", "cc start"}:
                    res = chart_capture.start_capture(persist_ini=True)
                    print(f"[CLI] Chart capture STARTED: {json.dumps(res)}", flush=True)
                elif cmd in {"chart-capture stop", "chart_capture stop", "cc stop"}:
                    res = chart_capture.stop_capture(persist_ini=True)
                    print(f"[CLI] Chart capture STOPPED: {json.dumps(res)}", flush=True)
                elif cmd in {
                    "chart-capture status",
                    "chart_capture status",
                    "cc status",
                }:
                    print(
                        f"[CLI] Chart capture STATUS: {json.dumps(chart_capture.get_status())}",
                        flush=True,
                    )
                elif cmd == "status":
                    tv_entry = PROVIDER_REGISTRY.get("TRADINGVIEW", {})
                    tv_r = tv_entry.get("router")
                    print(
                        json.dumps(
                            {
                                "connected": coordinator.connected,
                                "chart_capture": chart_capture.get_status(),
                                "tradingview": (
                                    tv_r.get_stats()
                                    if tv_r and hasattr(tv_r, "get_stats")
                                    else None
                                ),
                            },
                            indent=2,
                        ),
                        flush=True,
                    )
                elif cmd in {"help", "?"}:
                    print(
                        "[CLI] Commands: chart-capture start | chart-capture stop | chart-capture status | status",
                        flush=True,
                    )
                else:
                    print(f"[CLI] Unknown command: {cmd!r} (type 'help')", flush=True)

        threading.Thread(target=_tty_cli_reader, name="TTY-CLI", daemon=True).start()

    # 5. Execute engine orchestration
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        pass
    finally:
        if hasattr(coordinator, "option_history") and coordinator.option_history is not None:
            try:
                coordinator.option_history._persist_option_prices_cache(force=True)
            except Exception:
                pass
        for task in tasks:
            if not task.done():
                task.cancel()
        for entry in PROVIDER_REGISTRY.values():
            if entry["task"] and not entry["task"].done():
                entry["task"].cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return 0


# _read_dashboard_password_from_ini / _read_dashboard_port_from_ini live in lib/multistream/config.py

def _call_running_chart_capture_cli(
    action, port=None, timeout=2.0, ini_path=None
):
    import urllib.error
    import urllib.request

    eff_port = int(port) if port is not None else _read_dashboard_port_from_ini(ini_path=ini_path)
    dash_pwd = _read_dashboard_password_from_ini(ini_path=ini_path)
    last_exc = None
    for scheme in ("http", "https"):
        url = f"{scheme}://127.0.0.1:{eff_port}/cli/chart-capture"
        ctx = ssl._create_unverified_context() if scheme == "https" else None
        try:
            headers = {}
            if dash_pwd:
                headers["X-Dashboard-Password"] = dash_pwd
            if action == "status":
                req = urllib.request.Request(url, headers=headers, method="GET")
            else:
                body = json.dumps({"action": action}).encode("utf-8")
                headers["Content-Type"] = "application/json"
                req = urllib.request.Request(
                    url,
                    data=body,
                    headers=headers,
                    method="POST",
                )
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as exc:
            last_exc = exc
            continue
        except Exception as exc:
            last_exc = exc
            continue
    if last_exc is not None and not isinstance(last_exc, urllib.error.URLError):
        return {"status": "error", "message": str(last_exc)}
    return None


def handle_cli_command(argv=None):
    """Handle CLI commands like `chart-capture start|stop|status` or `--chart-capture ...`.

    Returns an integer exit code if a one-shot CLI command was handled, or None to
    proceed with starting the full async engine.
    """
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if not raw_args:
        return None

    parser = argparse.ArgumentParser(
        prog=Path(__file__).name,
        description="Multi-Stream RSI & Price Kinematics Engine",
    )
    parser.add_argument(
        "--chart-capture",
        choices=["start", "stop", "status"],
        help="Start, stop, or inspect the 1-minute PNG chart capture thread (updates lib/parms.ini).",
    )
    parser.add_argument(
        "--ini",
        default=None,
        help="Optional path to parms.ini (defaults to lib/parms.ini next to the script).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Running Admin/CLI HTTP port for live thread signaling (defaults to [dashboard] port in lib/parms.ini or 5001).",
    )
    subparsers = parser.add_subparsers(dest="subcommand")
    cc_parser = subparsers.add_parser(
        "chart-capture",
        help="Manage the 1-minute PNG chart capture thread & lib/parms.ini setting.",
    )
    cc_parser.add_argument("action", choices=["start", "stop", "status"])
    cc_parser.add_argument(
        "--ini", dest="sub_ini", default=None, help="Optional path to parms.ini."
    )
    cc_parser.add_argument("--port", dest="sub_port", type=int, default=None)

    args = parser.parse_args(raw_args)
    ini_path = getattr(args, "sub_ini", None) or args.ini
    if ini_path:
        set_cli_ini_path(ini_path)

    action = (
        args.action
        if getattr(args, "subcommand", None) == "chart-capture"
        else args.chart_capture
    )
    if not action:
        return None

    port = (
        getattr(args, "sub_port", None)
        or args.port
        or _read_dashboard_port_from_ini(ini_path=ini_path)
    )

    if action in {"start", "stop"}:
        target_enabled = action == "start"
        ini_updated = update_chart_capture_ini(target_enabled, ini_path=ini_path)
        live_res = _call_running_chart_capture_cli(action, port=port, ini_path=ini_path)
        out = {
            "status": "ok",
            "action": action,
            "ini_path": str(
                Path(ini_path) if ini_path else get_default_parms_ini_path()
            ),
            "ini_updated": ini_updated,
            "chart_capture_enabled": target_enabled,
            "live_engine_updated": bool(live_res and live_res.get("status") == "ok"),
            "live_response": live_res,
        }
        print(json.dumps(out, indent=2))
        return 0

    ini_enabled = _read_chart_capture_ini_enabled(ini_path=ini_path)
    live_res = _call_running_chart_capture_cli("status", port=port, ini_path=ini_path)
    out = {
        "status": "ok",
        "action": "status",
        "ini_path": str(Path(ini_path) if ini_path else get_default_parms_ini_path()),
        "ini_enabled": ini_enabled,
        "live_engine_running": bool(live_res and live_res.get("status") == "ok"),
        "live_chart_capture": (live_res or {}).get("chart_capture"),
    }
    print(json.dumps(out, indent=2))
    return 0


logging.info(
    f"Reached entry point: "
    f"file={globals().get('__file__', '<interactive>')} "
    f"name={__name__!r}"
)

if __name__ == "__main__":
    cli_exit = handle_cli_command()
    if cli_exit is not None:
        logging.shutdown()
        sys.exit(cli_exit)

    exit_code = 1

    try:
        logging.info("Starting asyncio.run(main())")
        exit_code = asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Interrupted")
        exit_code = 0
    except Exception:
        logging.exception("Application startup or runtime failure")
        exit_code = 1
    finally:
        logging.shutdown()

    sys.exit(exit_code)
