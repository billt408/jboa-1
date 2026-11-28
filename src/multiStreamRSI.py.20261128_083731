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

# Semantic version: major.minor.build — increment build on every multiStreamRSI.py edit;
# change major/minor only when explicitly requested.
APP_VERSION = "0.1.44"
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

# History and position-poll defaults live in lib/multistream/config.py

class FatalProviderError(RuntimeError):
    pass


async def request_json(session, method, url, **kwargs):
    for attempt in range(4):
        try:
            async with session.request(method, url, **kwargs) as response:
                if response.status in {401, 403}:
                    raise FatalProviderError(
                        f"HTTP {response.status}: authentication/access rejected"
                    )
                text = await response.text()
                retry = (
                    response.status == 429
                    or response.status >= 500
                    or (response.status == 400 and "quota violation" in text.lower())
                )
                if retry:
                    if attempt == 3:
                        raise RuntimeError("Provider HTTP retries exhausted")
                    await asyncio.sleep(2**attempt)
                    continue
                if response.status >= 400:
                    raise RuntimeError(f"Provider HTTP {response.status}")
                data = json.loads(text)
                if not isinstance(data, dict):
                    raise ValueError("Provider returned a non-object response")
                return data
        except (aiohttp.ClientConnectionError, asyncio.TimeoutError):
            if attempt == 3:
                raise RuntimeError("Provider network retries exhausted") from None
            await asyncio.sleep(2**attempt)
    raise RuntimeError("Provider request failed")


def sanitize_provider_event(value, secrets=()):
    """Redact credentials from provider messages before logging."""
    sensitive_keys = {
        "apikey",
        "api_key",
        "secret",
        "secret_key",
        "client_secret",
        "refresh_token",
        "token",
        "access_token",
        "authorization",
        "sessionid",
        "session_id",
        "url",
    }

    if isinstance(value, dict):
        return {
            key: (
                "[REDACTED]"
                if str(key).lower() in sensitive_keys
                else sanitize_provider_event(item, secrets)
            )
            for key, item in value.items()
        }

    if isinstance(value, list):
        return [sanitize_provider_event(item, secrets) for item in value]

    if isinstance(value, str):
        for secret in secrets:
            if isinstance(secret, str) and secret:
                value = value.replace(secret, "[REDACTED]")
        return value

    return value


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


# TastytradeClient & get_pruned_option_chain_tastytrade live in
# lib/multistream/brokers/tastytrade.py.


# Redacted parameter snapshot helpers live in lib/multistream/config.py

class OptionContractHistoryTracker:
    """Thread-safe tracker & Alpaca backfill engine for open & closed option contracts.

    Tracks minute-by-minute contract price, position value, and P/L ($ and %)
    for open contracts (Option Buyer 1m Sync) and completed trades (Option Seller
    1m Sync), including startup historical reconstruction from Alpaca orders + 1m bars.
    """

    MAX_HISTORY_POINTS = 2400
    MAX_CLOSED_TRADES = 60

    def __init__(self):
        self._lock = threading.RLock()
        self._disk_lock = threading.Lock()
        self.open_contracts = {}
        self.closed_contracts = []
        self._closed_ids = set()
        self.filled_orders_history = []
        self.backfill_status = "idle"
        self.backfill_last_utc = None
        self.backfill_error = None
        self._started_at = datetime.now(UTC)
        self._credentials = {}
        self._coordinator = None
        self._trading_client = None
        self._option_data_client = None
        self._stock_data_client = None
        self._last_cache_write_mono = -9999.0
        self._last_mark_stats = {}
        self._scope = self._active_scope()
        self._load_persisted_state()

    def _active_scope(self):
        """Return (provider, env) tuple identifying the active broker + account environment."""
        client = getattr(self, "_trading_client", None)
        if client is not None:
            if isinstance(client, TastytradeClient):
                env = str(getattr(client, "transaction_env", "sandbox") or "sandbox").strip().lower()
                if env == "live":
                    env = "prod"
                return ("tastytrade", env if env in {"sandbox", "prod"} else "sandbox")
            is_paper = getattr(client, "_sandbox", None)
            if is_paper is None:
                is_paper = bool(globals().get("ALPACA_PAPER", True))
            return ("alpaca", "paper" if bool(is_paper) else "live")

        provider = (
            str(globals().get("OPTION_TRANSACTION_PROVIDER", "alpaca") or "alpaca")
            .strip()
            .lower()
            or "alpaca"
        )
        if provider == "tastytrade":
            raw_env = (
                str(
                    (getattr(self, "_credentials", None) or {}).get("tastytrade_transaction_env")
                    or globals().get("TASTYTRADE_TRANSACTION_ENV", "sandbox")
                    or "sandbox"
                )
                .strip()
                .lower()
            )
            env = "prod" if raw_env in {"prod", "live"} else "sandbox"
            return ("tastytrade", env)
        env = "paper" if bool(globals().get("ALPACA_PAPER", True)) else "live"
        return ("alpaca", env)

    def _scope_slug(self):
        provider, env = self._active_scope()
        safe_p = re.sub(r"[^a-z0-9]+", "_", provider.lower()).strip("_") or "alpaca"
        safe_e = re.sub(r"[^a-z0-9]+", "_", env.lower()).strip("_") or "default"
        return f"{safe_p}_{safe_e}"

    def _log_matches_provider(self, filename):
        """Return True if a position/seller log filename belongs to the active transaction provider."""
        provider, _ = self._active_scope()
        fname = str(filename or "").upper()
        if provider == "tastytrade":
            return fname.startswith("TASTYTRADE-")
        # Alpaca matches explicit ALPACA- logs plus legacy unprefixed logs, never TASTYTRADE-
        return not fname.startswith("TASTYTRADE-")

    def mark_client_disabled(self, reason=None):
        with self._lock:
            self.backfill_status = "disabled"
            self.backfill_error = str(reason or "missing_trading_client")

    @classmethod
    def _history_cap(cls):
        try:
            cfg_max = int(globals().get("OPTION_HISTORY_MAX_BARS", cls.MAX_HISTORY_POINTS) or cls.MAX_HISTORY_POINTS)
        except (TypeError, ValueError):
            cfg_max = cls.MAX_HISTORY_POINTS
        return max(60, cfg_max)

    @classmethod
    def _pre_entry_cap(cls):
        try:
            pre_m = int(globals().get("OPTION_HISTORY_PRE_ENTRY_MINUTES", 390) or 0)
        except (TypeError, ValueError):
            pre_m = 390
        return max(0, min(cls._history_cap(), pre_m))

    @staticmethod
    def _is_option_market_minute(dt):
        """Return True if dt falls within US Regular Trading Hours (09:30–16:00 ET on NYSE trading days)."""
        parsed = _opt_parse_utc(dt) if isinstance(dt, str) else dt
        if parsed is None:
            return False
        try:
            return bool(regular_session(minute_utc(as_utc(parsed))))
        except Exception:
            return False

    def attach_coordinator(self, coordinator):
        with self._lock:
            self._coordinator = coordinator

    def attach_clients(
        self,
        credentials=None,
        trading_client=None,
        option_data_client=None,
        stock_data_client=None,
    ):
        scope_changed = False
        with self._lock:
            prev_scope = getattr(self, "_scope", None)
            if credentials:
                self._credentials = dict(credentials)
            if trading_client is not None:
                self._trading_client = trading_client
            if option_data_client is not None:
                self._option_data_client = option_data_client
            if stock_data_client is not None:
                self._stock_data_client = stock_data_client
            new_scope = self._active_scope()
            if prev_scope != new_scope:
                self._scope = new_scope
                self.open_contracts = {}
                self.closed_contracts = []
                self._closed_ids = set()
                self.filled_orders_history = []
                scope_changed = True
        if scope_changed:
            self._load_persisted_state()

    def _lookup_live_stock_price(self, underlying, at_dt=None):
        """Look up underlying stock close price from MinuteCoordinator kinematics/pending state."""
        und = str(underlying or "").strip().upper()
        if not und or self._coordinator is None:
            return None
        coord = self._coordinator
        target_min = minute_utc(as_utc(at_dt)) if at_dt is not None else None
        best_exact = None
        best_latest = None
        best_latest_ts = None

        kin_map = getattr(coord, "kinematics_history", None) or {}
        for prov in _provider_priority_order():
            hist = kin_map.get((prov, und))
            if not hist:
                continue
            if target_min is not None:
                for h in reversed(hist[-60:]):
                    hm = _hist_minute_utc(h)
                    hc = _opt_safe_float(h.get("close"), None)
                    if hc is not None and hc > 0 and hm == target_min:
                        best_exact = hc
                        break
                if best_exact is not None:
                    return round(best_exact, 4)
            for h in reversed(hist[-10:]):
                hc = _opt_safe_float(h.get("close"), None)
                hts = _hist_minute_utc(h)
                if hc is not None and hc > 0:
                    if best_latest is None or (hts and (best_latest_ts is None or hts > best_latest_ts)):
                        best_latest = hc
                        best_latest_ts = hts
                    break

        pending = getattr(coord, "pending", None) or {}
        for (p_prov, p_sym, p_min), p_cand in list(pending.items()):
            if str(p_sym or "").strip().upper() != und:
                continue
            pc = _opt_safe_float(getattr(p_cand, "close", None), None)
            if pc is None or pc <= 0:
                continue
            if target_min is not None and minute_utc(as_utc(p_min)) == target_min:
                return round(pc, 4)
            if best_latest is None or (best_latest_ts is None or p_min > best_latest_ts):
                best_latest = pc
                best_latest_ts = p_min

        return round(best_latest, 4) if best_latest is not None and best_latest > 0 else None

    @staticmethod
    def _build_point(
        ts_dt,
        price,
        entry_price,
        qty,
        multiplier,
        source="live_poll",
        minute_key_override=None,
        stock_price=None,
        pre_entry=False,
    ):
        ts_utc = as_utc(ts_dt)
        min_dt = minute_utc(ts_utc)
        p_raw = _opt_safe_float(price, None)
        ep = max(0.0, float(_opt_safe_float(entry_price, 0.0) or 0.0))
        q = max(0.0, float(_opt_safe_float(qty, 1.0) or 1.0))
        mult = float(multiplier)
        stk_p = _opt_safe_float(stock_price, None)
        stk_clean = round(float(stk_p), 4) if (stk_p is not None and stk_p > 0) else None
        if pre_entry:
            p_clean = round(max(0.0, float(p_raw)), 4) if (p_raw is not None and p_raw >= 0) else None
            return {
                "minute_utc": minute_key_override or min_dt.isoformat(),
                "timestamp": ts_utc.isoformat(),
                "price": p_clean,
                "price_change_dollars": None,
                "market_value": None,
                "cost_basis": None,
                "pnl_dollars": None,
                "pnl_pct": None,
                "stock_price": stk_clean,
                "pre_entry": True,
                "source": source,
            }
        p = max(0.0, float(p_raw if p_raw is not None else ep))
        cost_basis = round(ep * q * mult, 2)
        market_value = round(p * q * mult, 2)
        pnl_dollars = round(market_value - cost_basis, 2)
        pnl_pct = round(((p - ep) / ep) * 100.0, 2) if ep > 0 else 0.0
        return {
            "minute_utc": minute_key_override or min_dt.isoformat(),
            "timestamp": ts_utc.isoformat(),
            "price": round(p, 4),
            "price_change_dollars": round(p - ep, 4),
            "market_value": market_value,
            "cost_basis": cost_basis,
            "pnl_dollars": pnl_dollars,
            "pnl_pct": pnl_pct,
            "stock_price": stk_clean,
            "source": source,
        }

    _QUOTE_ENRICH_FIELDS = (
        "bid",
        "ask",
        "mid",
        "spread_pct",
        "delta",
        "gamma",
        "theta",
        "vega",
        "iv",
        "volume",
        "open_interest",
        "quote_captured_utc",
    )

    @classmethod
    def _upsert_point(cls, history, point):
        if not point:
            return
        key = point["minute_utc"]
        priority = {
            "order_fill": 4,
            "live_poll": 3,
            "position_log": 3,
            "option_bar": 2,
            "stock_bar": 2,
            "carry_forward": 1,
        }
        new_prio = priority.get(point.get("source"), 1)
        for idx, existing in enumerate(history):
            if existing.get("minute_utc") == key:
                old_prio = priority.get(existing.get("source"), 1)
                merged = dict(point)
                if merged.get("stock_price") is None and existing.get("stock_price") is not None:
                    merged["stock_price"] = existing.get("stock_price")
                for qk in cls._QUOTE_ENRICH_FIELDS:
                    if merged.get(qk) is None and existing.get(qk) is not None:
                        merged[qk] = existing.get(qk)
                if new_prio >= old_prio:
                    history[idx] = merged
                else:
                    if existing.get("stock_price") is None and point.get("stock_price") is not None:
                        existing["stock_price"] = point.get("stock_price")
                    for qk in cls._QUOTE_ENRICH_FIELDS:
                        if existing.get(qk) is None and point.get(qk) is not None:
                            existing[qk] = point.get(qk)
                return
        history.append(point)
        history.sort(
            key=lambda pt: str(pt.get("timestamp") or pt.get("minute_utc") or "")
        )
        cap = cls._history_cap()
        if len(history) > cap:
            del history[:-cap]

    def enrich_minute_quotes(self, quotes_by_contract, timestamp=None):
        """Attach live bid/ask/spread/Greeks snapshots onto open contracts' current 1m history bars."""
        if not isinstance(quotes_by_contract, dict) or not quotes_by_contract:
            return 0
        cap_dt = _opt_parse_utc(timestamp) or datetime.now(UTC)
        cap_iso = cap_dt.isoformat()
        target_min_key = minute_utc(cap_dt).isoformat()
        updated = 0
        with self._lock:
            for raw_sym, qdata in quotes_by_contract.items():
                if not isinstance(qdata, dict):
                    continue
                sym = str(raw_sym or "").strip().upper()
                rec = self.open_contracts.get(sym)
                if not isinstance(rec, dict):
                    continue
                hist = rec.get("history")
                if not isinstance(hist, list) or not hist:
                    continue
                target_pt = None
                for pt in reversed(hist):
                    if not isinstance(pt, dict) or pt.get("pre_entry"):
                        continue
                    if pt.get("minute_utc") == target_min_key:
                        target_pt = pt
                        break
                if target_pt is None:
                    # Fallback to latest non-pre-entry bar within 2 minutes of capture timestamp
                    for pt in reversed(hist):
                        if not isinstance(pt, dict) or pt.get("pre_entry"):
                            continue
                        pt_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc"))
                        if pt_dt is not None and abs((cap_dt - pt_dt).total_seconds()) <= 125.0:
                            target_pt = pt
                            break
                if target_pt is None:
                    continue
                changed = False
                for qk in self._QUOTE_ENRICH_FIELDS:
                    if qk == "quote_captured_utc":
                        continue
                    val = qdata.get(qk)
                    if val is not None:
                        target_pt[qk] = val
                        changed = True
                if changed:
                    target_pt["quote_captured_utc"] = cap_iso
                    rec["last_quote_snapshot"] = {
                        **{qk: target_pt.get(qk) for qk in self._QUOTE_ENRICH_FIELDS if target_pt.get(qk) is not None},
                    }
                    updated += 1
        if updated > 0:
            try:
                self._persist_state_throttled()
            except Exception:
                pass
        return updated

    @classmethod
    def _fill_minute_gaps(
        cls,
        existing_history,
        start_dt,
        end_dt,
        entry_price,
        end_price,
        qty,
        multiplier,
        bar_prices_by_min=None,
        stock_prices_by_min=None,
        is_closed=False,
        live_marks_by_min=None,
    ):
        start_utc = as_utc(start_dt)
        end_utc = max(start_utc, as_utc(end_dt))
        start_min = minute_utc(start_utc)
        end_min = minute_utc(end_utc)
        bar_map = dict(bar_prices_by_min or {})
        live_mark_map = dict(live_marks_by_min or {})
        stk_map = dict(stock_prices_by_min or {})

        preserved_by_min = {}
        for pt in existing_history or []:
            mk = pt.get("minute_utc")
            src = pt.get("source")
            if mk and src in {"live_poll", "order_fill", "position_log"}:
                if src == "order_fill" or cls._is_option_market_minute(mk):
                    preserved_by_min[mk] = pt

        total_span_mins = int((end_min - start_min).total_seconds() // 60)
        candidate_mins = []
        if total_span_mins <= 420:
            cur = start_min
            while cur <= end_min:
                if (
                    cur == start_min
                    or (is_closed and cur == end_min)
                    or regular_session(cur)
                ):
                    candidate_mins.append(cur)
                cur += MINUTE
        else:
            day = start_min.astimezone(MARKET_TZ).date()
            end_day = end_min.astimezone(MARKET_TZ).date()
            while day <= end_day:
                bounds = session_bounds(day)
                if bounds is not None:
                    open_dt, close_dt = bounds
                    cur = max(start_min, minute_utc(open_dt))
                    stop = min(end_min, minute_utc(close_dt - MINUTE))
                    while cur <= stop:
                        candidate_mins.append(cur)
                        cur += MINUTE
                day += timedelta(days=1)
            for bm in bar_map.keys():
                if start_min <= bm <= end_min and regular_session(bm):
                    candidate_mins.append(bm)
            for lm in live_mark_map.keys():
                if start_min <= lm <= end_min and regular_session(lm):
                    candidate_mins.append(lm)
            for sm in stk_map.keys():
                if start_min <= sm <= end_min and regular_session(sm):
                    candidate_mins.append(sm)
            candidate_mins.append(start_min)
            if is_closed or regular_session(end_min):
                candidate_mins.append(end_min)
            candidate_mins = sorted(set(candidate_mins))

        cap = cls._history_cap()
        if len(candidate_mins) > cap:
            candidate_mins = [candidate_mins[0]] + candidate_mins[-(cap - 1) :]

        last_known_stock = None
        for sm in sorted(stk_map.keys()):
            val = _opt_safe_float(stk_map.get(sm), None)
            if val is not None and val > 0 and sm <= start_min:
                last_known_stock = val
        if last_known_stock is None:
            for pt in existing_history or []:
                ps = _opt_safe_float(pt.get("stock_price"), None)
                if ps is not None and ps > 0:
                    last_known_stock = ps
                    break

        out = []
        last_known_price = float(entry_price)
        for m_dt in candidate_mins:
            m_iso = m_dt.isoformat()
            raw_stk = _opt_safe_float(stk_map.get(m_dt), None)
            if raw_stk is not None and raw_stk > 0:
                last_known_stock = raw_stk

            if m_iso in preserved_by_min:
                pt = dict(preserved_by_min[m_iso])
                pt_price = _opt_safe_float(pt.get("price"), last_known_price)
                pt_stk = (
                    raw_stk
                    if (raw_stk is not None and raw_stk > 0)
                    else (_opt_safe_float(pt.get("stock_price"), None) or last_known_stock)
                )
                if pt_stk is not None and pt_stk > 0:
                    last_known_stock = pt_stk
                pt = cls._build_point(
                    _opt_parse_utc(pt.get("timestamp")) or m_dt,
                    pt_price,
                    entry_price,
                    qty,
                    multiplier,
                    source=pt.get("source") or "live_poll",
                    minute_key_override=m_iso,
                    stock_price=pt_stk,
                )
                last_known_price = pt["price"]
                out.append(pt)
                continue

            if m_dt == start_min and m_dt not in bar_map:
                pt = cls._build_point(
                    start_utc,
                    entry_price,
                    entry_price,
                    qty,
                    multiplier,
                    source="order_fill",
                    minute_key_override=m_iso,
                    stock_price=last_known_stock,
                )
                last_known_price = entry_price
                out.append(pt)
                continue

            if m_dt in live_mark_map and live_mark_map[m_dt] is not None and live_mark_map[m_dt] > 0:
                p = float(live_mark_map[m_dt])
                last_known_price = p
                src = "position_log"
            elif m_dt in bar_map and bar_map[m_dt] is not None and bar_map[m_dt] > 0:
                p = float(bar_map[m_dt])
                last_known_price = p
                src = "option_bar"
            elif m_dt == end_min and end_price is not None and end_price > 0:
                p = float(end_price)
                last_known_price = p
                src = "order_fill" if is_closed else "live_poll"
            else:
                p = last_known_price
                src = "carry_forward"

            out.append(
                cls._build_point(
                    m_dt,
                    p,
                    entry_price,
                    qty,
                    multiplier,
                    source=src,
                    minute_key_override=m_iso,
                    stock_price=last_known_stock,
                )
            )

        if end_price is not None and end_price > 0:
            final_src = "order_fill" if is_closed else "live_poll"
            end_stk = _opt_safe_float(stk_map.get(end_min), None) or last_known_stock
            if start_min == end_min and is_closed:
                start_stk = _opt_safe_float(stk_map.get(start_min), None) or end_stk
                buy_pt = cls._build_point(
                    start_utc,
                    entry_price,
                    entry_price,
                    qty,
                    multiplier,
                    source="order_fill",
                    minute_key_override=start_utc.isoformat(),
                    stock_price=start_stk,
                )
                sell_pt = cls._build_point(
                    end_utc,
                    end_price,
                    entry_price,
                    qty,
                    multiplier,
                    source="order_fill",
                    minute_key_override=end_utc.isoformat(),
                    stock_price=end_stk,
                )
                return [buy_pt, sell_pt]
            if is_closed or regular_session(end_min) or not out:
                final_pt = cls._build_point(
                    end_utc,
                    end_price,
                    entry_price,
                    qty,
                    multiplier,
                    source=final_src,
                    minute_key_override=end_min.isoformat(),
                    stock_price=end_stk,
                )
                cls._upsert_point(out, final_pt)
        return out

    def record_buy(
        self,
        contract,
        underlying=None,
        qty=1,
        entry_price=None,
        executed_at=None,
        order_id=None,
        reason=None,
        dry_run=False,
        is_option=None,
    ):
        if dry_run:
            return None
        sym = str(contract or "").strip().upper()
        if not sym:
            return None
        parsed_opt, parsed_und, right, strike, expiry = _parse_occ_contract(sym)
        eff_opt = parsed_opt if is_option is None else bool(is_option)
        if not eff_opt:
            return None
        eff_und = str(underlying or parsed_und or sym).strip().upper()
        eff_qty = max(1.0, float(_opt_safe_float(qty, 1.0) or 1.0))
        eff_price = _opt_safe_float(entry_price, 0.0) or 0.0
        exec_dt = _opt_parse_utc(executed_at) or datetime.now(UTC)
        mult = 100.0 if eff_opt else 1.0
        cost_basis = round(eff_price * eff_qty * mult, 2)

        with self._lock:
            stk_p = self._lookup_live_stock_price(eff_und, exec_dt)
            existing = self.open_contracts.get(sym)
            if existing:
                old_qty = _opt_safe_float(existing.get("qty"), 0.0) or 0.0
                old_cost = _opt_safe_float(existing.get("cost_basis"), 0.0) or 0.0
                new_qty = old_qty + eff_qty
                new_cost = round(old_cost + cost_basis, 2)
                new_entry = (
                    round(new_cost / (new_qty * mult), 4) if new_qty > 0 else eff_price
                )
                existing["qty"] = (
                    int(round(new_qty))
                    if abs(new_qty - round(new_qty)) < 1e-6
                    else round(new_qty, 4)
                )
                existing["entry_price"] = new_entry
                existing["cost_basis"] = new_cost
                existing["order_id"] = (
                    str(order_id) if order_id else existing.get("order_id")
                )
                existing["buy_reason"] = reason or existing.get("buy_reason")
                existing["last_updated_utc"] = exec_dt.isoformat()
                if eff_price > 0:
                    existing["current_price"] = round(eff_price, 4)
                    existing["market_value"] = round(eff_price * new_qty * mult, 2)
                    existing["pnl_dollars"] = round(
                        existing["market_value"] - new_cost, 2
                    )
                    existing["pnl_pct"] = round(
                        (
                            ((existing["pnl_dollars"] / new_cost) * 100.0)
                            if new_cost > 0
                            else 0.0
                        ),
                        2,
                    )
                    pt = self._build_point(
                        exec_dt,
                        eff_price,
                        new_entry,
                        new_qty,
                        mult,
                        source="order_fill",
                        stock_price=stk_p,
                    )
                    self._upsert_point(existing["history"], pt)
                res_entry = existing
            else:
                history = []
                if eff_price > 0:
                    history.append(
                        self._build_point(
                            exec_dt,
                            eff_price,
                            eff_price,
                            eff_qty,
                            mult,
                            source="order_fill",
                            stock_price=stk_p,
                        )
                    )
                buy_snap = _capture_active_trade_parms_snapshot()
                res_entry = {
                    "contract": sym,
                    "underlying": eff_und,
                    "is_option": eff_opt,
                    "right": right,
                    "strike": strike,
                    "expiry": expiry,
                    "qty": (
                        int(round(eff_qty))
                        if abs(eff_qty - round(eff_qty)) < 1e-6
                        else round(eff_qty, 4)
                    ),
                    "multiplier": mult,
                    "entry_price": round(eff_price, 4),
                    "cost_basis": cost_basis,
                    "purchased_at_utc": exec_dt.isoformat(),
                    "purchased_minute_utc": minute_utc(exec_dt).isoformat(),
                    "order_id": str(order_id) if order_id else None,
                    "buy_reason": reason,
                    "dry_run": False,
                    "current_price": round(eff_price, 4),
                    "market_value": cost_basis,
                    "pnl_dollars": 0.0,
                    "pnl_pct": 0.0,
                    "last_updated_utc": exec_dt.isoformat(),
                    "history_source": "live",
                    "parms_snapshot_id": buy_snap.get("parms_snapshot_id"),
                    "parms_snapshot": buy_snap,
                    "pre_entry_history": [],
                    "history": history,
                }
                self.open_contracts[sym] = res_entry
        self._persist_option_prices_cache(force=True)
        return res_entry

    def update_buy_fill(
        self, contract, order_id, filled_price, filled_at=None, filled_qty=None
    ):
        sym = str(contract or "").strip().upper()
        fp = _opt_safe_float(filled_price, None)
        if not sym or fp is None or fp <= 0:
            return False
        fdt = _opt_parse_utc(filled_at)
        with self._lock:
            entry = self.open_contracts.get(sym)
            if not entry:
                return False
            mult = float(entry.get("multiplier") or 100.0)
            q = float(
                _opt_safe_float(filled_qty, entry.get("qty")) or entry.get("qty") or 1.0
            )
            entry["entry_price"] = round(fp, 4)
            entry["cost_basis"] = round(fp * q * mult, 2)
            if fdt is not None:
                entry["purchased_at_utc"] = fdt.isoformat()
                entry["purchased_minute_utc"] = minute_utc(fdt).isoformat()
            if order_id:
                entry["order_id"] = str(order_id)
            cur_p = _opt_safe_float(entry.get("current_price"), fp) or fp
            entry["market_value"] = round(cur_p * q * mult, 2)
            entry["pnl_dollars"] = round(entry["market_value"] - entry["cost_basis"], 2)
            entry["pnl_pct"] = round(
                (
                    (entry["pnl_dollars"] / entry["cost_basis"]) * 100.0
                    if entry["cost_basis"] > 0
                    else 0.0
                ),
                2,
            )
            rebuilt = []
            for pt in entry.get("history") or []:
                pt_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc")) or (
                    fdt or datetime.now(UTC)
                )
                pt_p = (
                    fp
                    if pt.get("source") == "order_fill"
                    else (_opt_safe_float(pt.get("price"), cur_p) or cur_p)
                )
                pt_stk = pt.get("stock_price")
                if pt_stk is None:
                    pt_stk = self._lookup_live_stock_price(entry.get("underlying"), pt_dt)
                rebuilt.append(
                    self._build_point(
                        pt_dt,
                        pt_p,
                        fp,
                        q,
                        mult,
                        source=pt.get("source") or "live_poll",
                        minute_key_override=pt.get("minute_utc"),
                        stock_price=pt_stk,
                    )
                )
            entry["history"] = rebuilt
            return True

    def record_positions_snapshot(self, positions, timestamp=None):
        now_dt = _opt_parse_utc(timestamp) or datetime.now(UTC)
        seen_symbols = set()
        missing_symbols = []

        with self._lock:
            for pos in positions or []:
                sym = (
                    str(
                        (
                            pos.get("symbol")
                            if isinstance(pos, dict)
                            else getattr(pos, "symbol", "")
                        )
                        or ""
                    )
                    .strip()
                    .upper()
                )
                if not sym:
                    continue
                raw_ac = (
                    pos.get("asset_class")
                    if isinstance(pos, dict)
                    else getattr(pos, "asset_class", None)
                )
                if not _is_option_contract_symbol(sym, raw_ac):
                    continue
                raw_qty = (
                    _opt_safe_float(
                        (
                            pos.get("qty")
                            if isinstance(pos, dict)
                            else getattr(pos, "qty", None)
                        ),
                        0.0,
                    )
                    or 0.0
                )
                raw_side = (
                    pos.get("side")
                    if isinstance(pos, dict)
                    else getattr(pos, "side", None)
                )
                side = str(getattr(raw_side, "value", raw_side) or "long").lower()
                if raw_qty <= 0 or side == "short":
                    continue

                seen_symbols.add(sym)
                _, parsed_und, right, strike, expiry = _parse_occ_contract(sym)
                raw_und = (
                    pos.get("underlying_symbol")
                    if isinstance(pos, dict)
                    else getattr(pos, "underlying_symbol", None)
                )
                und = str(raw_und or parsed_und or sym).strip().upper()
                mult = 100.0
                avg_entry = _opt_safe_float(
                    (
                        pos.get("avg_entry_price")
                        if isinstance(pos, dict)
                        else getattr(pos, "avg_entry_price", None)
                    ),
                    None,
                )
                cur_price = _opt_safe_float(
                    (
                        pos.get("current_price")
                        if isinstance(pos, dict)
                        else getattr(pos, "current_price", None)
                    ),
                    None,
                )
                mkt_val = _opt_safe_float(
                    (
                        pos.get("market_value")
                        if isinstance(pos, dict)
                        else getattr(pos, "market_value", None)
                    ),
                    None,
                )
                cost_b = _opt_safe_float(
                    (
                        pos.get("cost_basis")
                        if isinstance(pos, dict)
                        else getattr(pos, "cost_basis", None)
                    ),
                    None,
                )
                upl = _opt_safe_float(
                    (
                        pos.get("unrealized_pl")
                        if isinstance(pos, dict)
                        else getattr(pos, "unrealized_pl", None)
                    ),
                    None,
                )
                uplpc = _opt_safe_float(
                    (
                        pos.get("unrealized_plpc")
                        if isinstance(pos, dict)
                        else getattr(pos, "unrealized_plpc", None)
                    ),
                    None,
                )

                if (
                    (avg_entry is None or avg_entry <= 0)
                    and cost_b is not None
                    and cost_b > 0
                ):
                    avg_entry = cost_b / (raw_qty * mult)
                if (
                    (cur_price is None or cur_price <= 0)
                    and mkt_val is not None
                    and mkt_val > 0
                ):
                    cur_price = mkt_val / (raw_qty * mult)
                if avg_entry is None or avg_entry <= 0:
                    avg_entry = cur_price or 0.0
                if cur_price is None or cur_price <= 0:
                    cur_price = avg_entry
                if cost_b is None or cost_b <= 0:
                    cost_b = round(avg_entry * raw_qty * mult, 2)
                if mkt_val is None or mkt_val <= 0:
                    mkt_val = round(cur_price * raw_qty * mult, 2)
                if upl is None:
                    upl = round(mkt_val - cost_b, 2)
                if uplpc is not None:
                    pnl_pct = round(uplpc * 100.0, 2)
                elif cost_b > 0:
                    pnl_pct = round((upl / cost_b) * 100.0, 2)
                else:
                    pnl_pct = 0.0

                clean_qty = (
                    int(round(raw_qty))
                    if abs(raw_qty - round(raw_qty)) < 1e-6
                    else round(raw_qty, 4)
                )
                stk_p = self._lookup_live_stock_price(und, now_dt)
                existing = self.open_contracts.get(sym)
                if existing is None:
                    existing = {
                        "contract": sym,
                        "underlying": und,
                        "is_option": True,
                        "right": right,
                        "strike": strike,
                        "expiry": expiry,
                        "qty": clean_qty,
                        "multiplier": mult,
                        "entry_price": round(avg_entry, 4),
                        "cost_basis": round(cost_b, 2),
                        "purchased_at_utc": now_dt.isoformat(),
                        "purchased_minute_utc": minute_utc(now_dt).isoformat(),
                        "order_id": None,
                        "buy_reason": "detected_open_position",
                        "dry_run": False,
                        "current_price": round(cur_price, 4),
                        "market_value": round(mkt_val, 2),
                        "pnl_dollars": round(upl, 2),
                        "pnl_pct": pnl_pct,
                        "last_updated_utc": now_dt.isoformat(),
                        "history_source": "live",
                        "pre_entry_history": [],
                        "history": [],
                    }
                    self.open_contracts[sym] = existing
                else:
                    existing["qty"] = clean_qty
                    if avg_entry > 0:
                        existing["entry_price"] = round(avg_entry, 4)
                    if cost_b > 0:
                        existing["cost_basis"] = round(cost_b, 2)
                    existing["current_price"] = round(cur_price, 4)
                    existing["market_value"] = round(mkt_val, 2)
                    existing["pnl_dollars"] = round(upl, 2)
                    existing["pnl_pct"] = pnl_pct
                    existing["last_updated_utc"] = now_dt.isoformat()
                    if "live" not in str(existing.get("history_source") or ""):
                        existing["history_source"] = "backfilled+live"

                eff_poll_price = cur_price if cur_price > 0 else avg_entry
                if (
                    eff_poll_price > 0
                    and avg_entry > 0
                    and (
                        self._is_option_market_minute(now_dt)
                        or not existing.get("history")
                    )
                ):
                    pt = self._build_point(
                        now_dt,
                        eff_poll_price,
                        avg_entry,
                        raw_qty,
                        mult,
                        source="live_poll",
                        stock_price=stk_p,
                    )
                    pt["market_value"] = round(mkt_val, 2)
                    pt["cost_basis"] = round(cost_b, 2)
                    pt["pnl_dollars"] = round(upl, 2)
                    pt["pnl_pct"] = pnl_pct
                    self._upsert_point(existing["history"], pt)

            for sym, entry in list(self.open_contracts.items()):
                if sym not in seen_symbols:
                    opened_dt = _opt_parse_utc(entry.get("purchased_at_utc"))
                    if opened_dt is None or (now_dt - opened_dt).total_seconds() > 20.0:
                        missing_symbols.append(sym)

        if seen_symbols:
            self._persist_option_prices_cache(force=False)

        if missing_symbols and self._trading_client is not None:
            for sym in missing_symbols:
                self._reconcile_missing_open_contract(sym)

    def _cache_path(self):
        return LOG_ROOT / f"option_history_prices_{self._scope_slug()}.json"

    def _state_path(self):
        return LOG_ROOT / f"option_history_state_{self._scope_slug()}.json"

    @staticmethod
    def _legacy_cache_path():
        return LOG_ROOT / "option_history_prices.json"

    @staticmethod
    def _legacy_state_path():
        return LOG_ROOT / "option_history_state.json"

    def _load_persisted_state(self):
        """Immediately restore open & closed option histories for the active provider/env on startup."""
        provider, env = self._active_scope()
        state_file = self._state_path()
        using_legacy = False
        if not state_file.exists():
            # Only migrate legacy unscoped state file for Alpaca (never bleed Alpaca history into Tastytrade)
            legacy_file = self._legacy_state_path()
            if provider == "alpaca" and legacy_file.exists():
                state_file = legacy_file
                using_legacy = True
            else:
                return 0
        try:
            raw = json.loads(state_file.read_text(encoding="utf-8"))
        except Exception as exc:
            logging.warning("OPTION_HISTORY_STATE_LOAD_FAILED detail=%s", exc)
            return 0
        if not isinstance(raw, dict):
            return 0

        saved_prov = str(raw.get("provider") or "").strip().lower()
        saved_env = str(raw.get("env") or "").strip().lower()
        if saved_prov and saved_prov != provider:
            logging.info(
                "OPTION_HISTORY_STATE_SKIPPED reason=provider_mismatch saved=%s active=%s path=%s",
                saved_prov,
                provider,
                state_file,
            )
            return 0
        if saved_env and saved_env != env:
            logging.info(
                "OPTION_HISTORY_STATE_SKIPPED reason=env_mismatch saved=%s active=%s path=%s",
                saved_env,
                env,
                state_file,
            )
            return 0
        if using_legacy and saved_prov and saved_prov != "alpaca":
            return 0

        cap = self._history_cap()
        pre_cap = self._pre_entry_cap()
        restored_open = 0
        restored_closed = 0
        with self._lock:
            raw_open = raw.get("open_contracts")
            if isinstance(raw_open, dict):
                for sym, entry in raw_open.items():
                    if not isinstance(entry, dict):
                        continue
                    s_u = str(entry.get("contract") or sym or "").strip().upper()
                    if not s_u:
                        continue
                    raw_hist = [
                        dict(pt)
                        for pt in (entry.get("history") or [])
                        if isinstance(pt, dict) and pt.get("minute_utc")
                    ]
                    rth_hist = [
                        pt
                        for pt in raw_hist
                        if pt.get("source") == "order_fill"
                        or self._is_option_market_minute(pt.get("minute_utc"))
                    ]
                    hist = rth_hist if rth_hist else raw_hist[-1:]
                    if len(hist) > cap:
                        hist = hist[-cap:]
                    pre_hist = [
                        dict(pt)
                        for pt in (entry.get("pre_entry_history") or [])
                        if isinstance(pt, dict)
                        and pt.get("minute_utc")
                        and self._is_option_market_minute(pt.get("minute_utc"))
                    ]
                    if pre_cap > 0 and len(pre_hist) > pre_cap:
                        pre_hist = pre_hist[-pre_cap:]
                    restored = dict(entry)
                    restored["contract"] = s_u
                    restored["history"] = hist
                    restored["pre_entry_history"] = pre_hist
                    self.open_contracts[s_u] = restored
                    restored_open += 1

            raw_closed = raw.get("closed_contracts")
            if isinstance(raw_closed, list):
                for rec in raw_closed[: self.MAX_CLOSED_TRADES]:
                    if not isinstance(rec, dict):
                        continue
                    tid = str(rec.get("trade_id") or "").strip()
                    if not tid or tid in self._closed_ids:
                        continue
                    raw_hist = [
                        dict(pt)
                        for pt in (rec.get("history") or [])
                        if isinstance(pt, dict) and pt.get("minute_utc")
                    ]
                    rth_hist = [
                        pt
                        for pt in raw_hist
                        if pt.get("source") == "order_fill"
                        or self._is_option_market_minute(pt.get("minute_utc"))
                    ]
                    hist = rth_hist if rth_hist else raw_hist[-1:]
                    if len(hist) > cap:
                        hist = hist[-cap:]
                    pre_hist = [
                        dict(pt)
                        for pt in (rec.get("pre_entry_history") or [])
                        if isinstance(pt, dict)
                        and pt.get("minute_utc")
                        and self._is_option_market_minute(pt.get("minute_utc"))
                    ]
                    if pre_cap > 0 and len(pre_hist) > pre_cap:
                        pre_hist = pre_hist[-pre_cap:]
                    restored_rec = dict(rec)
                    restored_rec["history"] = hist
                    restored_rec["pre_entry_history"] = pre_hist
                    self._closed_ids.add(tid)
                    self.closed_contracts.append(restored_rec)
                    restored_closed += 1

            raw_orders = raw.get("filled_orders_history")
            if isinstance(raw_orders, list) and not self.filled_orders_history:
                self.filled_orders_history = [
                    dict(o) for o in raw_orders[:500] if isinstance(o, dict)
                ]

        if restored_open or restored_closed:
            logging.info(
                "OPTION_HISTORY_STATE_RESTORED open=%d closed=%d path=%s",
                restored_open,
                restored_closed,
                state_file,
            )
        return restored_open + restored_closed

    def _persist_option_prices_cache(self, force=False):
        """Atomically persist observed live option marks & full contract state to disk."""
        now_mono = time.monotonic()
        if not force and (now_mono - self._last_cache_write_mono) < 10.0:
            return
        with self._lock:
            snap = {}
            open_state = {}
            closed_state = []
            cap = self._history_cap()
            pre_cap = self._pre_entry_cap()
            for sym, entry in self.open_contracts.items():
                pts = {}
                hist = list(entry.get("history") or [])
                for pt in hist:
                    if pt.get("source") in {"live_poll", "order_fill", "position_log"}:
                        mk = pt.get("minute_utc")
                        pr = _opt_safe_float(pt.get("price"), None)
                        if mk and pr is not None and pr > 0:
                            pts[mk] = round(pr, 4)
                if pts:
                    snap[sym] = pts
                pre_hist = list(entry.get("pre_entry_history") or [])
                open_state[sym] = {
                    **entry,
                    "history": hist[-cap:],
                    "pre_entry_history": pre_hist[-pre_cap:] if pre_cap > 0 else [],
                }
            for entry in self.closed_contracts[: self.MAX_CLOSED_TRADES]:
                sym = entry.get("contract")
                hist = list(entry.get("history") or [])
                pre_hist = list(entry.get("pre_entry_history") or [])
                if sym:
                    pts = snap.setdefault(sym, {})
                    for pt in hist:
                        if pt.get("source") in {"live_poll", "order_fill", "position_log"}:
                            mk = pt.get("minute_utc")
                            pr = _opt_safe_float(pt.get("price"), None)
                            if mk and pr is not None and pr > 0:
                                pts[mk] = round(pr, 4)
                closed_state.append(
                    {
                        **entry,
                        "history": hist[-cap:],
                        "pre_entry_history": pre_hist[-pre_cap:] if pre_cap > 0 else [],
                    }
                )
            orders_state = list(self.filled_orders_history[-500:])
            provider, env = self._active_scope()
        if not force and not snap and not open_state and not closed_state:
            return
        with self._disk_lock:
            try:
                cache_file = self._cache_path()
                cache_file.parent.mkdir(parents=True, exist_ok=True)
                if snap:
                    merged = {}
                    if cache_file.exists():
                        try:
                            raw = json.loads(cache_file.read_text(encoding="utf-8"))
                            if isinstance(raw, dict):
                                for k, v in raw.items():
                                    if isinstance(v, dict):
                                        merged[str(k).upper()] = dict(v)
                        except Exception:
                            merged = {}
                    cutoff_iso = (datetime.now(UTC) - timedelta(days=30)).isoformat()
                    for sym, pts in snap.items():
                        dest = merged.setdefault(sym, {})
                        dest.update(pts)
                    cleaned = {}
                    for sym, pts in merged.items():
                        valid_items = sorted(
                            (k, float(v))
                            for k, v in pts.items()
                            if isinstance(k, str)
                            and k >= cutoff_iso
                            and _opt_safe_float(v, 0.0) > 0
                        )
                        if valid_items:
                            if len(valid_items) > cap:
                                valid_items = valid_items[-cap:]
                            cleaned[sym] = {k: round(v, 4) for k, v in valid_items}
                    tmp_file = cache_file.with_name(
                        f".{cache_file.name}.{os.getpid()}.{threading.get_ident()}.tmp"
                    )
                    tmp_file.write_text(
                        json.dumps(cleaned, separators=(",", ":")), encoding="utf-8"
                    )
                    os.replace(tmp_file, cache_file)

                state_file = self._state_path()
                state_payload = {
                    "version": 2,
                    "provider": provider,
                    "env": env,
                    "saved_at_utc": datetime.now(UTC).isoformat(),
                    "open_contracts": open_state,
                    "closed_contracts": closed_state,
                    "filled_orders_history": orders_state,
                }
                tmp_state = state_file.with_name(
                    f".{state_file.name}.{os.getpid()}.{threading.get_ident()}.tmp"
                )
                tmp_state.write_text(
                    json.dumps(state_payload, separators=(",", ":")), encoding="utf-8"
                )
                os.replace(tmp_state, state_file)
                self._last_cache_write_mono = now_mono
            except Exception as exc:
                logging.warning("OPTION_HISTORY_CACHE_WRITE_FAILED detail=%s", exc)

    def _load_persisted_option_prices_map(self, symbol_ranges):
        """Load UTC minute marks from provider-scoped option_history_prices JSON filtered by symbol_ranges."""
        result = {}
        if not symbol_ranges:
            return result
        provider, _ = self._active_scope()
        cache_file = self._cache_path()
        if not cache_file.exists():
            legacy_cache = self._legacy_cache_path()
            if provider == "alpaca" and legacy_cache.exists():
                cache_file = legacy_cache
            else:
                return result
        try:
            raw = json.loads(cache_file.read_text(encoding="utf-8"))
        except Exception:
            return result
        if not isinstance(raw, dict):
            return result
        for sym, (s_dt, e_dt) in symbol_ranges.items():
            pts = raw.get(sym)
            if not isinstance(pts, dict):
                continue
            s_min = minute_utc(as_utc(s_dt))
            e_min = minute_utc(as_utc(e_dt)) + MINUTE
            per_min = result.setdefault(sym, {})
            for mk, raw_p in pts.items():
                p = _opt_safe_float(raw_p, None)
                if p is None or p <= 0:
                    continue
                mdt = _opt_parse_utc(mk)
                if mdt is None:
                    continue
                m_utc = minute_utc(mdt)
                if s_min <= m_utc <= e_min and self._is_option_market_minute(m_utc):
                    per_min[m_utc] = p
        return result

    def _load_logged_position_prices_map(self, symbol_ranges):
        """Replay historical OPTION_POSITION current_price marks from logs/positions/*.log."""
        result = {}
        stats = {"pos_files": 0, "pos_marks": 0}
        if not symbol_ranges:
            return result, stats
        pos_dir = LOG_ROOT / "positions"
        if not pos_dir.exists():
            return result, stats

        target_bounds = {
            sym: (minute_utc(as_utc(s_dt)), minute_utc(as_utc(e_dt)) + MINUTE)
            for sym, (s_dt, e_dt) in symbol_ranges.items()
        }
        earliest_ts = min(b[0] for b in target_bounds.values()).timestamp() - 86400.0
        try:
            candidates = sorted(
                pos_dir.glob("*.log"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
        except Exception:
            return result, stats

        selected_files = []
        for fp in candidates[:120]:
            try:
                if not self._log_matches_provider(fp.name):
                    continue
                if fp.stat().st_mtime >= earliest_ts:
                    selected_files.append(fp)
            except Exception:
                continue
        # Process oldest-to-newest so newer polls within the same minute win
        selected_files.reverse()
        stats["pos_files"] = len(selected_files)

        line_re = re.compile(
            r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})(?:[,.]\d+)?(?:\s+[A-Z]{2,5})?\s+\w+\s+OPTION_POSITION\s+.*\bsymbol=([A-Za-z0-9._/-]+)\b.*\bcurrent_price=([0-9.]+)\b"
        )
        for fp in selected_files:
            try:
                with fp.open("r", encoding="utf-8", errors="ignore") as fh:
                    for line in fh:
                        if "OPTION_POSITION " not in line:
                            continue
                        m = line_re.match(line)
                        if not m:
                            continue
                        sym = m.group(2).strip().upper()
                        if sym not in target_bounds:
                            continue
                        price = _opt_safe_float(m.group(3), None)
                        if price is None or price <= 0:
                            continue
                        try:
                            local_dt = datetime.strptime(
                                m.group(1), "%Y-%m-%d %H:%M:%S"
                            ).replace(tzinfo=DISPLAY_TZ)
                            m_utc = minute_utc(local_dt.astimezone(UTC))
                        except Exception:
                            continue
                        s_min, e_min = target_bounds[sym]
                        if s_min <= m_utc <= e_min and self._is_option_market_minute(m_utc):
                            result.setdefault(sym, {})[m_utc] = price
            except Exception:
                continue
        stats["pos_marks"] = sum(len(v) for v in result.values())
        return result, stats

    def _load_seller_analysis_prices_map(self, symbol_ranges, entry_prices_by_sym=None):
        """Reconstruct minute option prices from logs/option_seller/*.log OPTION_SELL_ANALYSIS pnl% lines."""
        result = {}
        stats = {"seller_files": 0, "seller_marks": 0}
        if not symbol_ranges or not entry_prices_by_sym:
            return result, stats
        seller_dir = LOG_ROOT / "option_seller"
        if not seller_dir.exists():
            return result, stats

        target_bounds = {}
        for sym, (s_dt, e_dt) in symbol_ranges.items():
            ep = _opt_safe_float(entry_prices_by_sym.get(sym), None)
            if ep is not None and ep > 0:
                target_bounds[sym] = (
                    minute_utc(as_utc(s_dt)),
                    minute_utc(as_utc(e_dt)) + MINUTE,
                    ep,
                )
        if not target_bounds:
            return result, stats

        earliest_ts = min(b[0] for b in target_bounds.values()).timestamp() - 86400.0
        try:
            candidates = sorted(
                seller_dir.glob("*.log"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
        except Exception:
            return result, stats

        selected_files = []
        for fp in candidates[:120]:
            try:
                if not self._log_matches_provider(fp.name):
                    continue
                if fp.stat().st_mtime >= earliest_ts:
                    selected_files.append(fp)
            except Exception:
                continue
        selected_files.reverse()
        stats["seller_files"] = len(selected_files)

        line_re = re.compile(
            r"OPTION_SELL_ANALYSIS\s+minute=(\S+)\s+contract=([A-Za-z0-9._/-]+)\s+.*\bpnl%=([+-]?[0-9.]+)%"
        )
        for fp in selected_files:
            try:
                with fp.open("r", encoding="utf-8", errors="ignore") as fh:
                    for line in fh:
                        if "OPTION_SELL_ANALYSIS " not in line:
                            continue
                        m = line_re.search(line)
                        if not m:
                            continue
                        sym = m.group(2).strip().upper()
                        if sym not in target_bounds:
                            continue
                        pnl_pct = _opt_safe_float(m.group(3), None)
                        if pnl_pct is None:
                            continue
                        mdt = _opt_parse_utc(m.group(1))
                        if mdt is None:
                            continue
                        m_utc = minute_utc(mdt)
                        s_min, e_min, ep = target_bounds[sym]
                        if s_min <= m_utc <= e_min and self._is_option_market_minute(m_utc):
                            est_price = round(ep * (1.0 + pnl_pct / 100.0), 4)
                            if est_price > 0:
                                result.setdefault(sym, {})[m_utc] = est_price
            except Exception:
                continue
        stats["seller_marks"] = sum(len(v) for v in result.values())
        return result, stats

    def _load_live_marks_map(self, symbol_ranges, entry_prices_by_sym=None):
        """Combine seller log fallback + position log replay + persisted JSON cache into {sym: {min_dt: price}}."""
        seller_marks, seller_stats = self._load_seller_analysis_prices_map(
            symbol_ranges, entry_prices_by_sym=entry_prices_by_sym
        )
        pos_marks, pos_stats = self._load_logged_position_prices_map(symbol_ranges)
        persisted = self._load_persisted_option_prices_map(symbol_ranges)

        merged = {}
        # Priority order (lowest to highest): seller pnl% estimate < exact position log < persisted live JSON cache
        for src_map in (seller_marks, pos_marks, persisted):
            for sym, per_min in src_map.items():
                dest = merged.setdefault(sym, {})
                dest.update(per_min)

        self._last_mark_stats = {
            **pos_stats,
            **seller_stats,
            "cache_marks": sum(len(v) for v in persisted.values()),
            "merged_marks": sum(len(v) for v in merged.values()),
        }
        return merged

    def refresh_stock_prices_for_minute(self, minute_dt):
        """Sync finalized underlying stock closes into open option histories (in-memory, 0 API calls)."""
        if minute_dt is None:
            return
        target_min = minute_utc(as_utc(minute_dt))
        target_iso = target_min.isoformat()
        with self._lock:
            for entry in self.open_contracts.values():
                und = entry.get("underlying")
                if not und:
                    continue
                stk_p = self._lookup_live_stock_price(und, target_min)
                if stk_p is None or stk_p <= 0:
                    continue
                hist = entry.get("history") or []
                updated = False
                for pt in reversed(hist[-10:]):
                    if pt.get("minute_utc") == target_iso:
                        pt["stock_price"] = round(float(stk_p), 4)
                        updated = True
                        break
                if not updated and hist:
                    # Also backfill stock_price on latest point if missing
                    last_pt = hist[-1]
                    if last_pt.get("stock_price") is None:
                        last_pt["stock_price"] = round(float(stk_p), 4)

    def _reconcile_missing_open_contract(self, sym):
        if self._trading_client is None:
            return
        try:
            if isinstance(self._trading_client, TastytradeClient):
                orders = list(
                    self._trading_client.get_orders(
                        status="closed", symbols=[sym], limit=20
                    )
                    or []
                )
            else:
                from alpaca.trading.requests import GetOrdersRequest
                from alpaca.trading.enums import QueryOrderStatus

                req = GetOrdersRequest(
                    status=QueryOrderStatus.CLOSED, symbols=[sym], limit=20
                )
                orders = list(self._trading_client.get_orders(filter=req) or [])
        except Exception:
            return

        sell_order = None
        for ord_obj in orders:
            side_val = str(
                getattr(
                    getattr(ord_obj, "side", None),
                    "value",
                    getattr(ord_obj, "side", ""),
                )
                or ""
            ).lower()
            st_val = str(
                getattr(
                    getattr(ord_obj, "status", None),
                    "value",
                    getattr(ord_obj, "status", ""),
                )
                or ""
            ).lower()
            f_qty = _opt_safe_float(getattr(ord_obj, "filled_qty", None), 0.0) or 0.0
            f_price = (
                _opt_safe_float(getattr(ord_obj, "filled_avg_price", None), 0.0) or 0.0
            )
            if side_val == "sell" and ("fill" in st_val or f_qty > 0) and f_price > 0:
                sell_order = ord_obj
                break

        if sell_order is None:
            return

        f_qty = _opt_safe_float(getattr(sell_order, "filled_qty", None), None)
        f_price = _opt_safe_float(getattr(sell_order, "filled_avg_price", None), None)
        f_at = _opt_parse_utc(
            getattr(sell_order, "filled_at", None)
            or getattr(sell_order, "updated_at", None)
            or getattr(sell_order, "submitted_at", None)
        ) or datetime.now(UTC)
        oid = getattr(sell_order, "id", None)
        prov_tag = (
            "tastytrade"
            if isinstance(self._trading_client, TastytradeClient)
            else "alpaca"
        )
        self.record_sell(
            contract=sym,
            underlying=None,
            is_option=_is_option_contract_symbol(sym),
            qty=f_qty,
            exit_price=f_price,
            sold_at=f_at,
            order_id=oid,
            reason=f"{prov_tag}_order_reconciled",
            dry_run=False,
        )

    def record_sell(
        self,
        contract,
        underlying=None,
        is_option=None,
        qty=None,
        exit_price=None,
        sold_at=None,
        order_id=None,
        reason=None,
        entry_price=None,
        cost_basis=None,
        purchased_at=None,
        buy_order_id=None,
        dry_run=False,
    ):
        if dry_run:
            return None
        sym = str(contract or "").strip().upper()
        if not sym:
            return None
        parsed_opt, parsed_und, right, strike, expiry = _parse_occ_contract(sym)
        eff_opt = parsed_opt if is_option is None else bool(is_option)
        eff_und = str(underlying or parsed_und or sym).strip().upper()
        sold_dt = _opt_parse_utc(sold_at) or datetime.now(UTC)
        mult = 100.0 if eff_opt else 1.0

        with self._lock:
            open_entry = self.open_contracts.get(sym)
            eff_qty = (
                _opt_safe_float(
                    qty,
                    open_entry.get("qty") if open_entry else 1.0,
                )
                or 1.0
            )
            eff_entry = _opt_safe_float(
                entry_price,
                open_entry.get("entry_price") if open_entry else None,
            )
            if (
                (eff_entry is None or eff_entry <= 0)
                and cost_basis is not None
                and eff_qty > 0
            ):
                eff_entry = float(cost_basis) / (eff_qty * mult)
            eff_exit = _opt_safe_float(
                exit_price,
                open_entry.get("current_price") if open_entry else eff_entry,
            ) or (eff_entry or 0.0)
            if eff_entry is None or eff_entry <= 0:
                eff_entry = eff_exit

            eff_purchased_dt = (
                _opt_parse_utc(purchased_at)
                or (
                    _opt_parse_utc(open_entry.get("purchased_at_utc"))
                    if open_entry
                    else None
                )
                or sold_dt
            )
            eff_buy_order_id = buy_order_id or (
                open_entry.get("order_id") if open_entry else None
            )
            eff_cost_basis = round(eff_entry * eff_qty * mult, 2)
            proceeds = round(eff_exit * eff_qty * mult, 2)
            total_pnl_dollars = round(proceeds - eff_cost_basis, 2)
            total_pnl_pct = (
                round((total_pnl_dollars / eff_cost_basis) * 100.0, 2)
                if eff_cost_basis > 0
                else 0.0
            )
            hold_minutes = round(
                max(0.0, (sold_dt - eff_purchased_dt).total_seconds() / 60.0), 2
            )

            trade_id = str(order_id) if order_id else f"{sym}@{sold_dt.isoformat()}"
            base_history = list(open_entry.get("history") or []) if open_entry else []
            pre_hist = list(open_entry.get("pre_entry_history") or []) if open_entry else []
            live_stk = self._lookup_live_stock_price(eff_und, sold_dt)
            stk_by_min = {minute_utc(sold_dt): live_stk} if live_stk is not None else {}
            rebuilt_hist = self._fill_minute_gaps(
                base_history,
                eff_purchased_dt,
                sold_dt,
                eff_entry,
                eff_exit,
                eff_qty,
                mult,
                bar_prices_by_min={},
                stock_prices_by_min=stk_by_min,
                is_closed=True,
            )

            closed_record = {
                "trade_id": trade_id,
                "contract": sym,
                "underlying": eff_und,
                "is_option": eff_opt,
                "right": right if eff_opt else "EQUITY",
                "strike": strike,
                "expiry": expiry,
                "qty": (
                    int(round(eff_qty))
                    if abs(eff_qty - round(eff_qty)) < 1e-6
                    else round(eff_qty, 4)
                ),
                "multiplier": mult,
                "entry_price": round(eff_entry, 4),
                "exit_price": round(eff_exit, 4),
                "cost_basis": eff_cost_basis,
                "proceeds": proceeds,
                "total_pnl_dollars": total_pnl_dollars,
                "total_pnl_pct": total_pnl_pct,
                "purchased_at_utc": eff_purchased_dt.isoformat(),
                "sold_at_utc": sold_dt.isoformat(),
                "hold_minutes": hold_minutes,
                "buy_order_id": str(eff_buy_order_id) if eff_buy_order_id else None,
                "sell_order_id": str(order_id) if order_id else None,
                "reason": reason,
                "dry_run": False,
                "history_source": (
                    f"{open_entry.get('history_source')}+sell"
                    if open_entry and open_entry.get("history_source")
                    else "live+sell"
                ),
                "parms_snapshot_buy_id": (
                    open_entry.get("parms_snapshot_id")
                    or (
                        open_entry.get("parms_snapshot", {}).get("parms_snapshot_id")
                        if isinstance(open_entry.get("parms_snapshot"), dict)
                        else None
                    )
                    if open_entry
                    else None
                ),
                "parms_snapshot_buy": (
                    dict(open_entry.get("parms_snapshot"))
                    if (open_entry and isinstance(open_entry.get("parms_snapshot"), dict))
                    else None
                ),
                "parms_snapshot_id": None,
                "parms_snapshot": None,
                "pre_entry_history": pre_hist,
                "history": rebuilt_hist,
            }
            sell_snap = _capture_active_trade_parms_snapshot()
            closed_record["parms_snapshot_id"] = sell_snap.get("parms_snapshot_id")
            closed_record["parms_snapshot"] = sell_snap

            if trade_id in self._closed_ids:
                for idx, item in enumerate(self.closed_contracts):
                    if item.get("trade_id") == trade_id:
                        self.closed_contracts[idx] = closed_record
                        break
            else:
                self._closed_ids.add(trade_id)
                self.closed_contracts.insert(0, closed_record)
                if len(self.closed_contracts) > self.MAX_CLOSED_TRADES:
                    removed = self.closed_contracts.pop()
                    self._closed_ids.discard(removed.get("trade_id"))

            if open_entry is not None:
                open_qty = _opt_safe_float(open_entry.get("qty"), 0.0) or 0.0
                rem_qty = open_qty - eff_qty
                if rem_qty <= 1e-6:
                    self.open_contracts.pop(sym, None)
                else:
                    open_entry["qty"] = (
                        int(round(rem_qty))
                        if abs(rem_qty - round(rem_qty)) < 1e-6
                        else round(rem_qty, 4)
                    )
                    open_entry["cost_basis"] = round(eff_entry * rem_qty * mult, 2)
                    open_entry["market_value"] = round(
                        (open_entry.get("current_price") or eff_exit) * rem_qty * mult,
                        2,
                    )
                    open_entry["pnl_dollars"] = round(
                        open_entry["market_value"] - open_entry["cost_basis"], 2
                    )
        self._persist_option_prices_cache(force=True)
        return closed_record

    def update_sell_fill(self, order_id, filled_price, filled_at=None):
        fp = _opt_safe_float(filled_price, None)
        if not order_id or fp is None or fp <= 0:
            return False
        oid_str = str(order_id)
        fdt = _opt_parse_utc(filled_at)
        with self._lock:
            for item in self.closed_contracts:
                if (
                    item.get("sell_order_id") == oid_str
                    or item.get("trade_id") == oid_str
                ):
                    mult = float(item.get("multiplier") or 100.0)
                    q = float(_opt_safe_float(item.get("qty"), 1.0) or 1.0)
                    ep = float(_opt_safe_float(item.get("entry_price"), fp) or fp)
                    item["exit_price"] = round(fp, 4)
                    item["proceeds"] = round(fp * q * mult, 2)
                    item["cost_basis"] = round(ep * q * mult, 2)
                    item["total_pnl_dollars"] = round(
                        item["proceeds"] - item["cost_basis"], 2
                    )
                    item["total_pnl_pct"] = round(
                        (
                            (item["total_pnl_dollars"] / item["cost_basis"]) * 100.0
                            if item["cost_basis"] > 0
                            else 0.0
                        ),
                        2,
                    )
                    if fdt is not None:
                        item["sold_at_utc"] = fdt.isoformat()
                        p_dt = _opt_parse_utc(item.get("purchased_at_utc"))
                        if p_dt is not None:
                            item["hold_minutes"] = round(
                                max(0.0, (fdt - p_dt).total_seconds() / 60.0), 2
                            )
                    hist = item.get("history") or []
                    if hist:
                        last_dt = (
                            fdt
                            or _opt_parse_utc(item.get("sold_at_utc"))
                            or datetime.now(UTC)
                        )
                        last_mk = (
                            hist[-1].get("minute_utc")
                            or minute_utc(last_dt).isoformat()
                        )
                        last_stk = hist[-1].get("stock_price")
                        if last_stk is None:
                            last_stk = self._lookup_live_stock_price(
                                item.get("underlying"), last_dt
                            )
                        hist[-1] = self._build_point(
                            last_dt,
                            fp,
                            ep,
                            q,
                            mult,
                            source="order_fill",
                            minute_key_override=last_mk,
                            stock_price=last_stk,
                        )
                    return True
        return False

    def schedule_order_fill_refresh(
        self, trading_client, order_id, contract, side="buy"
    ):
        if trading_client is None or not order_id:
            return
        oid_str = str(order_id)
        sym = str(contract or "").strip().upper()

        def _poll_fill():
            import time

            for delay in (1.5, 4.0, 10.0):
                time.sleep(delay)
                try:
                    ord_obj = trading_client.get_order_by_id(oid_str)
                except Exception:
                    return
                fp = _opt_safe_float(getattr(ord_obj, "filled_avg_price", None), None)
                fq = _opt_safe_float(getattr(ord_obj, "filled_qty", None), None)
                fat = getattr(ord_obj, "filled_at", None) or getattr(
                    ord_obj, "updated_at", None
                )
                st = str(
                    getattr(
                        getattr(ord_obj, "status", None),
                        "value",
                        getattr(ord_obj, "status", ""),
                    )
                    or ""
                ).lower()
                if fp is not None and fp > 0:
                    if side == "buy":
                        self.update_buy_fill(
                            sym, oid_str, fp, filled_at=fat, filled_qty=fq
                        )
                    else:
                        self.update_sell_fill(oid_str, fp, filled_at=fat)
                    if "fill" in st and "partially" not in st:
                        return
                if st in {"canceled", "cancelled", "expired", "rejected"}:
                    return

        threading.Thread(
            target=_poll_fill, name=f"OPT-FILL-{oid_str[:8]}", daemon=True
        ).start()

    def _fetch_option_bars_map(self, symbol_ranges):
        """Fetch 1-minute option bars for {sym: (start_dt, end_dt)} -> {sym: {min_dt: close}}."""
        result = {}
        if not symbol_ranges:
            return result
        if isinstance(self._trading_client, TastytradeClient):
            tt_hist_client = (
                self._trading_client
                if self._trading_client.has_env_credentials("prod")
                else _build_tastytrade_quote_client(self._credentials)
            )
            if tt_hist_client is None:
                return result
            try:
                bars_ch = tt_hist_client.get_historical_bars_batch(
                    symbol_ranges, is_option=True
                )
                for sym_u, per_min in (bars_ch or {}).items():
                    if not isinstance(per_min, dict):
                        continue
                    out_min = result.setdefault(sym_u, {})
                    for mk, bval in per_min.items():
                        cp = (
                            _opt_safe_float(bval.get("c"), None)
                            if isinstance(bval, dict)
                            else _opt_safe_float(bval, None)
                        )
                        if cp is not None and cp > 0:
                            out_min[mk] = float(cp)
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_TASTYTRADE_OPTION_BARS_FAILED error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
            return result
        if self._option_data_client is None:
            key = self._credentials.get("alpaca_key")
            secret = self._credentials.get("alpaca_secret")
            if not key or not secret:
                return result
            try:
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                self._option_data_client = OptionHistoricalDataClient(key, secret)
            except Exception as exc:
                logging.warning("OPTION_HISTORY_CLIENT_INIT_FAILED detail=%s", exc)
                return result

        try:
            from alpaca.data.requests import OptionBarsRequest
        except Exception as exc:
            logging.warning("OPTION_BARS_IMPORT_FAILED detail=%s", exc)
            return result

        def _extract_bars_from_resp(resp_obj):
            raw = getattr(resp_obj, "data", resp_obj)
            if isinstance(raw, dict):
                return raw
            return {}

        # Sort newest contracts first and only batch symbols whose start times are within 24h,
        # preventing a multi-week contract from forcing 20+ days of pagination onto today's contracts.
        items = sorted(
            symbol_ranges.items(),
            key=lambda kv: minute_utc(as_utc(kv[1][0])),
            reverse=True,
        )
        chunks = []
        cur_chunk = []
        cur_anchor = None
        for item in items:
            s_start = minute_utc(as_utc(item[1][0]))
            if (
                cur_chunk
                and len(cur_chunk) < 10
                and cur_anchor is not None
                and abs((cur_anchor - s_start).total_seconds()) <= 86400.0
            ):
                cur_chunk.append(item)
            else:
                if cur_chunk:
                    chunks.append(cur_chunk)
                cur_chunk = [item]
                cur_anchor = s_start
        if cur_chunk:
            chunks.append(cur_chunk)

        for chunk in chunks:
            chunk_syms = [s for s, _ in chunk]
            min_start = min(minute_utc(as_utc(r[0])) for _, r in chunk)
            max_end = max(as_utc(r[1]) + MINUTE for _, r in chunk)
            try:
                req = OptionBarsRequest(
                    symbol_or_symbols=chunk_syms if len(chunk_syms) > 1 else chunk_syms[0],
                    timeframe=TimeFrame.Minute,
                    start=min_start,
                    end=max_end,
                )
                resp = self._option_data_client.get_option_bars(req)
                bar_dict = _extract_bars_from_resp(resp)
                for sym, bars in bar_dict.items():
                    s_upper = str(sym).strip().upper()
                    per_min = result.setdefault(s_upper, {})
                    for b in bars or []:
                        ts = _opt_parse_utc(
                            b.get("timestamp")
                            if isinstance(b, dict)
                            else getattr(b, "timestamp", None)
                        )
                        close_p = _opt_safe_float(
                            (
                                b.get("close")
                                if isinstance(b, dict)
                                else getattr(b, "close", None)
                            ),
                            None,
                        )
                        if ts is not None and close_p is not None and close_p > 0:
                            per_min[minute_utc(ts)] = close_p
            except Exception:
                for sym, (s_dt, e_dt) in chunk:
                    try:
                        req = OptionBarsRequest(
                            symbol_or_symbols=sym,
                            timeframe=TimeFrame.Minute,
                            start=minute_utc(as_utc(s_dt)),
                            end=as_utc(e_dt) + MINUTE,
                        )
                        resp = self._option_data_client.get_option_bars(req)
                        bar_dict = _extract_bars_from_resp(resp)
                        bars = bar_dict.get(sym) or (
                            next(iter(bar_dict.values()), []) if bar_dict else []
                        )
                        per_min = result.setdefault(sym, {})
                        for b in bars or []:
                            ts = _opt_parse_utc(
                                b.get("timestamp")
                                if isinstance(b, dict)
                                else getattr(b, "timestamp", None)
                            )
                            close_p = _opt_safe_float(
                                (
                                    b.get("close")
                                    if isinstance(b, dict)
                                    else getattr(b, "close", None)
                                ),
                                None,
                            )
                            if ts is not None and close_p is not None and close_p > 0:
                                per_min[minute_utc(ts)] = close_p
                    except Exception:
                        continue
        return result

    def _fetch_stock_bars_map(self, symbol_ranges):
        """Fetch 1-minute underlying stock closes for {und: (start_dt, end_dt)} -> {und: {min_dt: close}}."""
        result = {}
        if not symbol_ranges:
            return result

        # 1) Seed from in-memory MinuteCoordinator kinematics_history first
        coord = self._coordinator
        if coord is not None:
            kin_map = getattr(coord, "kinematics_history", None) or {}
            for und, (s_dt, e_dt) in symbol_ranges.items():
                s_min = minute_utc(as_utc(s_dt))
                e_min = minute_utc(as_utc(e_dt))
                per_min = result.setdefault(und, {})
                for prov in _provider_priority_order():
                    for h in kin_map.get((prov, und), []) or []:
                        hm = _hist_minute_utc(h)
                        hc = _opt_safe_float(h.get("close"), None)
                        if hm is not None and hc is not None and hc > 0 and s_min <= hm <= e_min:
                            per_min.setdefault(hm, float(hc))

        # 2) Query Alpaca StockHistoricalDataClient for any gaps/earlier backfill ranges
        missing_ranges = {}
        for und, (s_dt, e_dt) in symbol_ranges.items():
            cur_map = result.get(und, {})
            if len(cur_map) < max(5, int((as_utc(e_dt) - as_utc(s_dt)).total_seconds() // 180)):
                missing_ranges[und] = (s_dt, e_dt)

        if missing_ranges and isinstance(self._trading_client, TastytradeClient):
            tt_und_client = (
                self._trading_client
                if self._trading_client.has_env_credentials("prod")
                else _build_tastytrade_quote_client(self._credentials)
            )
            if tt_und_client is not None:
                try:
                    tt_bars = tt_und_client.get_historical_bars_batch(
                        missing_ranges, is_option=False
                    )
                    for und, per_min in (tt_bars or {}).items():
                        if not isinstance(per_min, dict):
                            continue
                        out_min = result.setdefault(und, {})
                        for mk, bval in per_min.items():
                            cp = (
                                _opt_safe_float(bval.get("c"), None)
                                if isinstance(bval, dict)
                                else _opt_safe_float(bval, None)
                            )
                            if cp is not None and cp > 0:
                                out_min[mk] = float(cp)
                except Exception as exc:
                    logging.warning(
                        "OPTION_HISTORY_TASTYTRADE_UNDERLYING_BARS_FAILED error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )

        if missing_ranges and not isinstance(self._trading_client, TastytradeClient):
            client = self._stock_data_client
            if client is None:
                key = self._credentials.get("alpaca_key")
                secret = self._credentials.get("alpaca_secret")
                if key and secret:
                    try:
                        client = StockHistoricalDataClient(key, secret)
                        self._stock_data_client = client
                    except Exception:
                        client = None
            if client is not None:
                try:
                    from alpaca.data.requests import StockBarsRequest
                except Exception:
                    StockBarsRequest = None
                if StockBarsRequest is not None:
                    for und, (s_dt, e_dt) in missing_ranges.items():
                        try:
                            req = StockBarsRequest(
                                symbol_or_symbols=und,
                                timeframe=TimeFrame.Minute,
                                start=minute_utc(as_utc(s_dt)),
                                end=as_utc(e_dt) + MINUTE,
                                feed=FEED,
                            )
                            resp = client.get_stock_bars(req)
                            raw = getattr(resp, "data", resp)
                            bars = (
                                raw.get(und)
                                if isinstance(raw, dict)
                                else (next(iter(raw.values()), []) if hasattr(raw, "values") else [])
                            )
                            per_min = result.setdefault(und, {})
                            for b in bars or []:
                                ts = _opt_parse_utc(
                                    b.get("timestamp") if isinstance(b, dict) else getattr(b, "timestamp", None)
                                )
                                cp = _opt_safe_float(
                                    b.get("close") if isinstance(b, dict) else getattr(b, "close", None),
                                    None,
                                )
                                if ts is not None and cp is not None and cp > 0:
                                    per_min[minute_utc(ts)] = float(cp)
                        except Exception:
                            continue

        # 3) Fallback to yfinance for any still-empty symbols (e.g. Tastytrade / sandbox)
        for und, (s_dt, e_dt) in symbol_ranges.items():
            if result.get(und):
                continue
            try:
                if (as_utc(e_dt) - as_utc(s_dt)).total_seconds() > 7 * 86400:
                    continue
                df = yf.download(
                    tickers=und,
                    start=as_utc(s_dt) - timedelta(minutes=5),
                    end=as_utc(e_dt) + timedelta(minutes=2),
                    interval="1m",
                    progress=False,
                    auto_adjust=False,
                    prepost=(RSI_SESSION_MODE == "extended"),
                )
                if df is None or df.empty:
                    continue
                if isinstance(df.columns, pd.MultiIndex):
                    close_cols = [
                        c for c in df.columns if any(str(p).strip().lower() == "close" for p in c)
                    ]
                else:
                    close_cols = [c for c in df.columns if str(c).strip().lower() == "close"]
                if len(close_cols) != 1:
                    continue
                closes = df[close_cols[0]]
                per_min = result.setdefault(und, {})
                for ts, raw_close in closes.items():
                    if pd.isna(raw_close):
                        continue
                    t_dt = pd.Timestamp(ts).to_pydatetime()
                    if t_dt.tzinfo is None:
                        continue
                    cp = _opt_safe_float(raw_close, None)
                    if cp is not None and cp > 0:
                        per_min[minute_utc(as_utc(t_dt))] = float(cp)
            except Exception:
                continue

        return result

    @classmethod
    def _build_pre_entry_history(
        cls,
        purchased_dt,
        entry_price,
        qty,
        multiplier,
        opt_bars_by_min=None,
        stk_bars_by_min=None,
    ):
        """Build chronological pre-entry context bars immediately before purchased_at_utc."""
        pre_cap = cls._pre_entry_cap()
        if pre_cap <= 0:
            return []
        purchase_min = minute_utc(as_utc(purchased_dt))
        opt_map = {
            m: p
            for m, p in (opt_bars_by_min or {}).items()
            if m < purchase_min
            and p is not None
            and p > 0
            and cls._is_option_market_minute(m)
        }
        stk_map = {
            m: p
            for m, p in (stk_bars_by_min or {}).items()
            if m < purchase_min
            and p is not None
            and p > 0
            and cls._is_option_market_minute(m)
        }
        all_mins = sorted(set(opt_map.keys()) | set(stk_map.keys()))
        if not all_mins:
            return []
        if len(all_mins) > pre_cap:
            all_mins = all_mins[-pre_cap:]

        last_opt = None
        last_stk = None
        out = []
        for m_dt in all_mins:
            if m_dt in opt_map:
                last_opt = float(opt_map[m_dt])
            if m_dt in stk_map:
                last_stk = float(stk_map[m_dt])
            out.append(
                cls._build_point(
                    m_dt,
                    last_opt,
                    entry_price,
                    qty,
                    multiplier,
                    source="pre_entry_bar" if (m_dt in opt_map or m_dt in stk_map) else "carry_forward",
                    minute_key_override=m_dt.isoformat(),
                    stock_price=last_stk,
                    pre_entry=True,
                )
            )
        return out

    def startup_backfill(
        self, trading_client=None, option_data_client=None, stock_data_client=None
    ):
        """Scan open positions & closed/filled orders from the active broker and backfill 1m option history."""
        client = trading_client or self._trading_client
        if client is None:
            disable_reason = (
                diagnose_trading_client_config(self._credentials)
                or self.backfill_error
                or "missing_trading_client"
            )
            with self._lock:
                self.backfill_status = "disabled"
                self.backfill_error = disable_reason
            return {"open": 0, "closed": 0}

        self.attach_clients(
            trading_client=client,
            option_data_client=option_data_client,
            stock_data_client=stock_data_client,
        )
        with self._lock:
            self.backfill_status = "running"
            self.backfill_error = None

        now_dt = datetime.now(UTC)
        try:
            positions = list(client.get_all_positions() or [])
            open_pos_by_sym = {}
            for pos in positions:
                sym = (
                    str(
                        (
                            pos.get("symbol")
                            if isinstance(pos, dict)
                            else getattr(pos, "symbol", "")
                        )
                        or ""
                    )
                    .strip()
                    .upper()
                )
                if not sym:
                    continue
                raw_ac = (
                    pos.get("asset_class")
                    if isinstance(pos, dict)
                    else getattr(pos, "asset_class", None)
                )
                if not _is_option_contract_symbol(sym, raw_ac):
                    continue
                qty = (
                    _opt_safe_float(
                        (
                            pos.get("qty")
                            if isinstance(pos, dict)
                            else getattr(pos, "qty", None)
                        ),
                        0.0,
                    )
                    or 0.0
                )
                raw_side = (
                    pos.get("side")
                    if isinstance(pos, dict)
                    else getattr(pos, "side", None)
                )
                side = str(getattr(raw_side, "value", raw_side) or "long").lower()
                if qty > 0 and side != "short":
                    open_pos_by_sym[sym] = pos

            orders = []
            try:
                if isinstance(client, TastytradeClient):
                    orders = list(client.get_orders(status="all", limit=200) or [])
                else:
                    from alpaca.trading.requests import GetOrdersRequest
                    from alpaca.trading.enums import QueryOrderStatus

                    try:
                        req = GetOrdersRequest(
                            status=QueryOrderStatus.ALL, limit=500, direction=Sort.DESC
                        )
                    except Exception:
                        req = GetOrdersRequest(status=QueryOrderStatus.ALL, limit=500)
                    orders = list(client.get_orders(filter=req) or [])
            except Exception as exc:
                logging.warning("OPTION_HISTORY_GET_ORDERS_FAILED detail=%s", exc)

            def _ord_get(obj, attr, default=None):
                return obj.get(attr, default) if isinstance(obj, dict) else getattr(obj, attr, default)

            seen_order_syms = {
                str(_ord_get(o, "symbol", "") or "").strip().upper() for o in orders
            }
            missing_open_syms = [
                s for s in open_pos_by_sym.keys() if s not in seen_order_syms
            ]
            if missing_open_syms:
                try:
                    if isinstance(client, TastytradeClient):
                        for osym in missing_open_syms:
                            try:
                                orders.extend(
                                    list(
                                        client.get_orders(
                                            status="closed", symbols=[osym], limit=50
                                        )
                                        or []
                                    )
                                )
                            except Exception:
                                continue
                    else:
                        from alpaca.trading.requests import GetOrdersRequest
                        from alpaca.trading.enums import QueryOrderStatus

                        for osym in missing_open_syms:
                            try:
                                treq = GetOrdersRequest(
                                    status=QueryOrderStatus.CLOSED,
                                    symbols=[osym],
                                    limit=50,
                                )
                                orders.extend(
                                    list(client.get_orders(filter=treq) or [])
                                )
                            except Exception:
                                continue
                except Exception:
                    pass

            filled_orders = []
            dedup_oids = set()
            for o in orders:
                oid = str(_ord_get(o, "id", "") or "")
                if oid and oid in dedup_oids:
                    continue
                if oid:
                    dedup_oids.add(oid)
                sym = str(_ord_get(o, "symbol", "") or "").strip().upper()
                raw_ac = _ord_get(o, "asset_class", None)
                if not sym or not _is_option_contract_symbol(sym, raw_ac):
                    continue
                f_qty = _opt_safe_float(_ord_get(o, "filled_qty", None), 0.0) or 0.0
                f_price = (
                    _opt_safe_float(_ord_get(o, "filled_avg_price", None), 0.0) or 0.0
                )
                if f_qty <= 0 or f_price <= 0:
                    continue
                f_at = (
                    _opt_parse_utc(_ord_get(o, "filled_at", None))
                    or _opt_parse_utc(_ord_get(o, "updated_at", None))
                    or _opt_parse_utc(_ord_get(o, "submitted_at", None))
                    or _opt_parse_utc(_ord_get(o, "created_at", None))
                )
                if f_at is None:
                    continue
                raw_side = _ord_get(o, "side", "")
                side_val = str(
                    getattr(raw_side, "value", raw_side) or ""
                ).lower()
                if side_val not in {"buy", "sell"}:
                    continue
                filled_orders.append(
                    {
                        "order_id": oid or None,
                        "symbol": sym,
                        "side": side_val,
                        "qty": f_qty,
                        "price": f_price,
                        "filled_at": f_at,
                    }
                )

            filled_orders.sort(key=lambda item: item["filled_at"])

            with self._lock:
                self.filled_orders_history = [
                    {
                        "order_id": fo.get("order_id"),
                        "symbol": _parse_occ_contract(fo["symbol"])[1] or fo["symbol"],
                        "contract": fo["symbol"],
                        "side": fo["side"],
                        "qty": (
                            int(round(fo["qty"]))
                            if abs(fo["qty"] - round(fo["qty"])) < 1e-6
                            else round(fo["qty"], 4)
                        ),
                        "price": round(fo["price"], 4),
                        "executed_at_utc": fo["filled_at"].isoformat(),
                        "minute_utc": minute_utc(fo["filled_at"]).isoformat(),
                        "dry_run": False,
                    }
                    for fo in filled_orders
                ]

            lots_by_sym = {}
            latest_buy_by_sym = {}
            closed_matches = []
            for fo in filled_orders:
                sym = fo["symbol"]
                if fo["side"] == "buy":
                    lots_by_sym.setdefault(sym, []).append(
                        {
                            "qty": fo["qty"],
                            "price": fo["price"],
                            "filled_at": fo["filled_at"],
                            "order_id": fo["order_id"],
                        }
                    )
                    latest_buy_by_sym[sym] = fo
                elif fo["side"] == "sell":
                    sym_lots = lots_by_sym.get(sym, [])
                    rem = fo["qty"]
                    matched_qty = 0.0
                    matched_cost = 0.0
                    earliest_buy_dt = None
                    first_buy_oid = None
                    while rem > 1e-6 and sym_lots:
                        lot = sym_lots[0]
                        take = min(rem, lot["qty"])
                        matched_qty += take
                        matched_cost += take * lot["price"]
                        if earliest_buy_dt is None:
                            earliest_buy_dt = lot["filled_at"]
                            first_buy_oid = lot["order_id"]
                        lot["qty"] -= take
                        rem -= take
                        if lot["qty"] <= 1e-6:
                            sym_lots.pop(0)
                    if matched_qty > 0 and earliest_buy_dt is not None:
                        avg_entry = matched_cost / matched_qty
                        closed_matches.append(
                            {
                                "contract": sym,
                                "qty": matched_qty,
                                "entry_price": avg_entry,
                                "exit_price": fo["price"],
                                "purchased_at": earliest_buy_dt,
                                "sold_at": fo["filled_at"],
                                "buy_order_id": first_buy_oid,
                                "sell_order_id": fo["order_id"],
                            }
                        )

            closed_matches.sort(key=lambda c: c["sold_at"], reverse=True)
            closed_matches = closed_matches[: self.MAX_CLOSED_TRADES]

            pre_cap = self._pre_entry_cap()
            pre_buf = (
                timedelta(days=max(2, int(pre_cap // 240) + 2))
                if pre_cap > 0
                else timedelta(0)
            )
            open_bar_ranges = {}
            open_stock_ranges = {}
            open_specs = {}
            open_entry_prices = {}
            with self._lock:
                existing_open_snapshot = {
                    k: dict(v) for k, v in self.open_contracts.items()
                }
            for sym, pos in open_pos_by_sym.items():
                rem_lots = [l for l in lots_by_sym.get(sym, []) if l["qty"] > 1e-6]
                prev_saved = existing_open_snapshot.get(sym)
                if rem_lots:
                    purchased_dt = rem_lots[0]["filled_at"]
                    buy_oid = rem_lots[0]["order_id"]
                elif sym in latest_buy_by_sym:
                    purchased_dt = latest_buy_by_sym[sym]["filled_at"]
                    buy_oid = latest_buy_by_sym[sym]["order_id"]
                else:
                    saved_pdt = (
                        _opt_parse_utc(prev_saved.get("purchased_at_utc"))
                        if prev_saved
                        else None
                    )
                    purchased_dt = (
                        saved_pdt
                        if (saved_pdt is not None and saved_pdt < now_dt)
                        else now_dt
                    )
                    buy_oid = prev_saved.get("order_id") if prev_saved else None

                pos_entry = _opt_safe_float(
                    (
                        pos.get("avg_entry_price")
                        if isinstance(pos, dict)
                        else getattr(pos, "avg_entry_price", None)
                    ),
                    None,
                )
                if pos_entry and pos_entry > 0:
                    open_entry_prices[sym] = pos_entry

                open_specs[sym] = [pos, purchased_dt, buy_oid]
                fetch_s = purchased_dt - pre_buf
                s_min = open_bar_ranges[sym][0] if sym in open_bar_ranges else fetch_s
                e_max = open_bar_ranges[sym][1] if sym in open_bar_ranges else now_dt
                open_bar_ranges[sym] = (min(s_min, fetch_s), max(e_max, now_dt))

                _, parsed_und, _, _, _ = _parse_occ_contract(sym)
                raw_und = (
                    pos.get("underlying_symbol")
                    if isinstance(pos, dict)
                    else getattr(pos, "underlying_symbol", None)
                )
                und = str(raw_und or parsed_und or sym).strip().upper()
                if und:
                    us0 = open_stock_ranges[und][0] if und in open_stock_ranges else fetch_s
                    us1 = open_stock_ranges[und][1] if und in open_stock_ranges else now_dt
                    open_stock_ranges[und] = (min(us0, fetch_s), max(us1, now_dt))

            # Phase 0 (instant local replay, 0 market-data HTTP calls):
            # Load position logs + seller logs + persisted JSON cache immediately so open
            # contracts show full pre-restart history even before Alpaca bar requests finish.
            open_marks_by_sym = self._load_live_marks_map(
                open_bar_ranges, entry_prices_by_sym=open_entry_prices
            )
            open_mark_stats = dict(self._last_mark_stats)
            for sym, spec in open_specs.items():
                pos, purchased_dt, buy_oid = spec
                marks_map = open_marks_by_sym.get(sym, {})
                if buy_oid is None and marks_map:
                    earliest_mark = min(marks_map.keys())
                    if earliest_mark < purchased_dt:
                        spec[1] = earliest_mark
                        new_fetch_s = earliest_mark - pre_buf
                        open_bar_ranges[sym] = (
                            min(open_bar_ranges[sym][0], new_fetch_s),
                            open_bar_ranges[sym][1],
                        )

            def _publish_open_contracts(opt_bars_map, marks_map_all, stk_bars_map):
                with self._lock:
                    phase_end_dt = max(now_dt, datetime.now(UTC))
                    for sym, (pos, purchased_dt, buy_oid) in open_specs.items():
                        _, parsed_und, right, strike, expiry = _parse_occ_contract(sym)
                        raw_und = (
                            pos.get("underlying_symbol")
                            if isinstance(pos, dict)
                            else getattr(pos, "underlying_symbol", None)
                        )
                        und = str(raw_und or parsed_und or sym).strip().upper()
                        mult = 100.0
                        raw_qty = (
                            _opt_safe_float(
                                (
                                    pos.get("qty")
                                    if isinstance(pos, dict)
                                    else getattr(pos, "qty", None)
                                ),
                                1.0,
                            )
                            or 1.0
                        )
                        clean_qty = (
                            int(round(raw_qty))
                            if abs(raw_qty - round(raw_qty)) < 1e-6
                            else round(raw_qty, 4)
                        )
                        avg_entry = _opt_safe_float(
                            (
                                pos.get("avg_entry_price")
                                if isinstance(pos, dict)
                                else getattr(pos, "avg_entry_price", None)
                            ),
                            None,
                        )
                        cur_price = _opt_safe_float(
                            (
                                pos.get("current_price")
                                if isinstance(pos, dict)
                                else getattr(pos, "current_price", None)
                            ),
                            None,
                        )
                        mkt_val = _opt_safe_float(
                            (
                                pos.get("market_value")
                                if isinstance(pos, dict)
                                else getattr(pos, "market_value", None)
                            ),
                            None,
                        )
                        cost_b = _opt_safe_float(
                            (
                                pos.get("cost_basis")
                                if isinstance(pos, dict)
                                else getattr(pos, "cost_basis", None)
                            ),
                            None,
                        )
                        upl = _opt_safe_float(
                            (
                                pos.get("unrealized_pl")
                                if isinstance(pos, dict)
                                else getattr(pos, "unrealized_pl", None)
                            ),
                            None,
                        )
                        uplpc = _opt_safe_float(
                            (
                                pos.get("unrealized_plpc")
                                if isinstance(pos, dict)
                                else getattr(pos, "unrealized_plpc", None)
                            ),
                            None,
                        )

                        if (avg_entry is None or avg_entry <= 0) and cost_b and raw_qty > 0:
                            avg_entry = cost_b / (raw_qty * mult)
                        if (
                            (cur_price is None or cur_price <= 0)
                            and mkt_val
                            and raw_qty > 0
                        ):
                            cur_price = mkt_val / (raw_qty * mult)
                        avg_entry = avg_entry or cur_price or 0.0
                        cur_price = cur_price or avg_entry
                        cost_b = (
                            cost_b
                            if (cost_b is not None and cost_b > 0)
                            else round(avg_entry * raw_qty * mult, 2)
                        )
                        mkt_val = (
                            mkt_val
                            if (mkt_val is not None and mkt_val > 0)
                            else round(cur_price * raw_qty * mult, 2)
                        )
                        upl = upl if upl is not None else round(mkt_val - cost_b, 2)
                        pnl_pct = (
                            round(uplpc * 100.0, 2)
                            if uplpc is not None
                            else (round((upl / cost_b) * 100.0, 2) if cost_b > 0 else 0.0)
                        )

                        prev_entry = self.open_contracts.get(sym)
                        existing_hist = (
                            list(prev_entry.get("history") or []) if prev_entry else []
                        )
                        end_dt_sym = phase_end_dt
                        if prev_entry and prev_entry.get("last_updated_utc"):
                            prev_ts = _opt_parse_utc(prev_entry.get("last_updated_utc"))
                            if prev_ts and prev_ts > now_dt:
                                p_cur = _opt_safe_float(prev_entry.get("current_price"), None)
                                if p_cur and p_cur > 0:
                                    cur_price = p_cur
                                    mkt_val = _opt_safe_float(prev_entry.get("market_value"), mkt_val) or mkt_val
                                    upl = _opt_safe_float(prev_entry.get("pnl_dollars"), upl)
                                    pnl_pct = _opt_safe_float(prev_entry.get("pnl_pct"), pnl_pct)
                                    end_dt_sym = max(end_dt_sym, prev_ts)

                        opt_map = opt_bars_map.get(sym, {})
                        marks_map = marks_map_all.get(sym, {})
                        stk_map = dict(stk_bars_map.get(und, {}))
                        # Also seed stk_map from any previously persisted stock_price points
                        for prev_pt in existing_hist:
                            pm = _opt_parse_utc(prev_pt.get("minute_utc"))
                            ps = _opt_safe_float(prev_pt.get("stock_price"), None)
                            if pm is not None and ps is not None and ps > 0:
                                stk_map.setdefault(minute_utc(pm), ps)

                        hist = self._fill_minute_gaps(
                            existing_hist,
                            purchased_dt,
                            end_dt_sym,
                            avg_entry,
                            cur_price,
                            raw_qty,
                            mult,
                            bar_prices_by_min=opt_map,
                            stock_prices_by_min=stk_map,
                            is_closed=False,
                            live_marks_by_min=marks_map,
                        )
                        pre_hist = self._build_pre_entry_history(
                            purchased_dt,
                            avg_entry,
                            raw_qty,
                            mult,
                            opt_bars_by_min=opt_map,
                            stk_bars_by_min=stk_map,
                        ) or list((prev_entry or {}).get("pre_entry_history") or [])
                        has_hist_src = bool(
                            opt_map
                            or marks_map
                            or any(
                                pt.get("source") in {"position_log", "option_bar", "live_poll"}
                                for pt in existing_hist
                            )
                        )
                        self.open_contracts[sym] = {
                            "contract": sym,
                            "underlying": und,
                            "is_option": True,
                            "right": right,
                            "strike": strike,
                            "expiry": expiry,
                            "qty": clean_qty,
                            "multiplier": mult,
                            "entry_price": round(avg_entry, 4),
                            "cost_basis": round(cost_b, 2),
                            "purchased_at_utc": purchased_dt.isoformat(),
                            "purchased_minute_utc": minute_utc(purchased_dt).isoformat(),
                            "order_id": (
                                str(buy_oid)
                                if buy_oid
                                else (prev_entry.get("order_id") if prev_entry else None)
                            ),
                            "buy_reason": (
                                prev_entry.get("buy_reason") if prev_entry else None
                            )
                            or f"{self._active_scope()[0]}_open_position",
                            "dry_run": False,
                            "current_price": round(cur_price, 4),
                            "market_value": round(mkt_val, 2),
                            "pnl_dollars": round(upl, 2),
                            "pnl_pct": pnl_pct,
                            "last_updated_utc": end_dt_sym.isoformat(),
                            "history_source": (
                                "backfilled+live" if has_hist_src else "live"
                            ),
                            "pre_entry_history": pre_hist,
                            "history": hist,
                        }

                    for sym in list(self.open_contracts.keys()):
                        if sym not in open_pos_by_sym:
                            self.open_contracts.pop(sym, None)

            # Publish Phase 0 immediately using local state + position/seller logs + in-memory stock history
            in_mem_stock = {}
            coord = self._coordinator
            if coord is not None:
                kin_map = getattr(coord, "kinematics_history", None) or {}
                for und, (s_dt, e_dt) in open_stock_ranges.items():
                    s_min = minute_utc(as_utc(s_dt))
                    e_min = minute_utc(as_utc(e_dt))
                    per_min = in_mem_stock.setdefault(und, {})
                    for prov in _provider_priority_order():
                        for h in kin_map.get((prov, und), []) or []:
                            hm = _hist_minute_utc(h)
                            hc = _opt_safe_float(h.get("close"), None)
                            if hm is not None and hc is not None and hc > 0 and s_min <= hm <= e_min:
                                per_min.setdefault(hm, float(hc))
            _publish_open_contracts({}, open_marks_by_sym, in_mem_stock)

            # Phase 1: Fetch tight per-contract Alpaca option bars + stock bars for open contracts
            open_bars_by_sym = self._fetch_option_bars_map(open_bar_ranges)
            open_stock_bars_by_und = self._fetch_stock_bars_map(open_stock_ranges)
            _publish_open_contracts(open_bars_by_sym, open_marks_by_sym, open_stock_bars_by_und)
            self._persist_option_prices_cache(force=True)

            # Phase 2: Backfill closed contracts in background after open contracts are live
            closed_bar_ranges = {}
            closed_stock_ranges = {}
            closed_entry_prices = {}
            for cm in closed_matches[:25]:
                sym = cm["contract"]
                if cm.get("entry_price") and cm["entry_price"] > 0:
                    closed_entry_prices[sym] = cm["entry_price"]
                fetch_s = cm["purchased_at"] - pre_buf
                if sym in closed_bar_ranges:
                    s_min, e_max = closed_bar_ranges[sym]
                    closed_bar_ranges[sym] = (
                        min(s_min, fetch_s),
                        max(e_max, cm["sold_at"]),
                    )
                else:
                    closed_bar_ranges[sym] = (fetch_s, cm["sold_at"])
                _, und, _, _, _ = _parse_occ_contract(sym)
                if und:
                    us0 = closed_stock_ranges[und][0] if und in closed_stock_ranges else fetch_s
                    us1 = closed_stock_ranges[und][1] if und in closed_stock_ranges else cm["sold_at"]
                    closed_stock_ranges[und] = (min(us0, fetch_s), max(us1, cm["sold_at"]))

            closed_bars_by_sym = self._fetch_option_bars_map(closed_bar_ranges)
            closed_marks_by_sym = self._load_live_marks_map(
                closed_bar_ranges, entry_prices_by_sym=closed_entry_prices
            )
            closed_stock_bars_by_und = self._fetch_stock_bars_map(closed_stock_ranges)

            bars_by_sym = {**open_bars_by_sym}
            for sym, per_min in closed_bars_by_sym.items():
                bars_by_sym.setdefault(sym, {}).update(per_min)
            marks_by_sym = {**open_marks_by_sym}
            for sym, per_min in closed_marks_by_sym.items():
                marks_by_sym.setdefault(sym, {}).update(per_min)
            stock_bars_by_und = {**open_stock_bars_by_und}
            for und, per_min in closed_stock_bars_by_und.items():
                stock_bars_by_und.setdefault(und, {}).update(per_min)

            active_provider_name = self._active_scope()[0]
            with self._lock:
                existing_by_tid = {
                    str(x.get("trade_id") or ""): x
                    for x in self.closed_contracts
                    if x.get("trade_id")
                }
                rebuilt_closed = []
                rebuilt_ids = set()
                for cm in closed_matches:
                    sym = cm["contract"]
                    _, und, right, strike, expiry = _parse_occ_contract(sym)
                    mult = 100.0
                    q = cm["qty"]
                    ep = cm["entry_price"]
                    xp = cm["exit_price"]
                    p_dt = cm["purchased_at"]
                    s_dt = cm["sold_at"]
                    trade_id = (
                        str(cm["sell_order_id"])
                        if cm["sell_order_id"]
                        else f"{sym}@{s_dt.isoformat()}"
                    )
                    existing_closed = existing_by_tid.get(trade_id)
                    existing_hist = (
                        existing_closed.get("history") if existing_closed else []
                    )
                    opt_map = bars_by_sym.get(sym, {})
                    c_marks_map = marks_by_sym.get(sym, {})
                    stk_map = stock_bars_by_und.get(und, {})
                    hist = self._fill_minute_gaps(
                        existing_hist,
                        p_dt,
                        s_dt,
                        ep,
                        xp,
                        q,
                        mult,
                        bar_prices_by_min=opt_map,
                        stock_prices_by_min=stk_map,
                        is_closed=True,
                        live_marks_by_min=c_marks_map,
                    )
                    pre_hist = self._build_pre_entry_history(
                        p_dt,
                        ep,
                        q,
                        mult,
                        opt_bars_by_min=opt_map,
                        stk_bars_by_min=stk_map,
                    ) or list((existing_closed or {}).get("pre_entry_history") or [])
                    cost_b = round(ep * q * mult, 2)
                    proceeds = round(xp * q * mult, 2)
                    pnl_d = round(proceeds - cost_b, 2)
                    pnl_p = round((pnl_d / cost_b) * 100.0, 2) if cost_b > 0 else 0.0
                    rec = {
                        "trade_id": trade_id,
                        "contract": sym,
                        "underlying": und,
                        "is_option": True,
                        "right": right,
                        "strike": strike,
                        "expiry": expiry,
                        "qty": (
                            int(round(q)) if abs(q - round(q)) < 1e-6 else round(q, 4)
                        ),
                        "multiplier": mult,
                        "entry_price": round(ep, 4),
                        "exit_price": round(xp, 4),
                        "cost_basis": cost_b,
                        "proceeds": proceeds,
                        "total_pnl_dollars": pnl_d,
                        "total_pnl_pct": pnl_p,
                        "purchased_at_utc": p_dt.isoformat(),
                        "sold_at_utc": s_dt.isoformat(),
                        "hold_minutes": round(
                            max(0.0, (s_dt - p_dt).total_seconds() / 60.0), 2
                        ),
                        "buy_order_id": (
                            str(cm["buy_order_id"]) if cm["buy_order_id"] else None
                        ),
                        "sell_order_id": (
                            str(cm["sell_order_id"]) if cm["sell_order_id"] else None
                        ),
                        "reason": (
                            existing_closed.get("reason") if existing_closed else None
                        )
                        or f"{active_provider_name}_closed_order",
                        "dry_run": False,
                        "history_source": (
                            "backfilled" if (opt_map or c_marks_map) else "order_fills"
                        ),
                        "pre_entry_history": pre_hist,
                        "history": hist,
                    }
                    if trade_id not in rebuilt_ids:
                        rebuilt_ids.add(trade_id)
                        rebuilt_closed.append(rec)

                # Preserve any closed trades recorded live during this run that haven't appeared in broker orders yet
                run_start = self._run_start_dt()
                for prev_closed in self.closed_contracts:
                    prev_tid = str(prev_closed.get("trade_id") or "")
                    if not prev_tid or prev_tid in rebuilt_ids:
                        continue
                    prev_sold_dt = _opt_parse_utc(prev_closed.get("sold_at_utc"))
                    if prev_sold_dt is not None and prev_sold_dt >= run_start:
                        rebuilt_ids.add(prev_tid)
                        rebuilt_closed.append(prev_closed)

                rebuilt_closed.sort(
                    key=lambda r: str(r.get("sold_at_utc") or ""), reverse=True
                )
                if len(rebuilt_closed) > self.MAX_CLOSED_TRADES:
                    rebuilt_closed = rebuilt_closed[: self.MAX_CLOSED_TRADES]
                self.closed_contracts = rebuilt_closed
                self._closed_ids = {
                    str(r.get("trade_id"))
                    for r in self.closed_contracts
                    if r.get("trade_id")
                }

                self.backfill_status = "completed"
                self.backfill_last_utc = datetime.now(UTC).isoformat()
                open_cnt = len(self.open_contracts)
                closed_cnt = len(self.closed_contracts)

            self._persist_option_prices_cache(force=True)
            logging.info(
                "OPTION_HISTORY_BACKFILL status=completed open_contracts=%d closed_contracts=%d "
                "bar_symbols=%d mark_symbols=%d stock_symbols=%d "
                "open_pos_files=%d open_pos_marks=%d open_seller_marks=%d open_cache_marks=%d",
                open_cnt,
                closed_cnt,
                len(bars_by_sym),
                len(marks_by_sym),
                len(stock_bars_by_und),
                int(open_mark_stats.get("pos_files", 0)),
                int(open_mark_stats.get("pos_marks", 0)),
                int(open_mark_stats.get("seller_marks", 0)),
                int(open_mark_stats.get("cache_marks", 0)),
            )
            return {"open": open_cnt, "closed": closed_cnt}
        except Exception as exc:
            with self._lock:
                self.backfill_status = "error"
                self.backfill_error = f"{type(exc).__name__}: {str(exc)[:420]}"
            logging.warning(
                "OPTION_HISTORY_BACKFILL_FAILED error_type=%s detail=%s",
                type(exc).__name__,
                exc,
            )
            return {"open": 0, "closed": 0, "error": str(exc)}

    def _run_start_dt(self):
        coord = getattr(self, "_coordinator", None)
        started = getattr(coord, "started_at", None) if coord is not None else None
        return as_utc(started or getattr(self, "_started_at", None) or datetime.now(UTC))

    def _compute_overall_order_counts(self):
        """Return deduplicated total executed buy/sell order counts across history + live session."""
        buy_keys, buy_cm = set(), set()
        sell_keys, sell_cm = set(), set()

        def _add(keys, cm_set, oid, contract, ts_raw):
            oid_s = str(oid).strip() if oid else ""
            con_s = str(contract or "").strip().upper()
            ts_dt = _opt_parse_utc(ts_raw)
            min_s = (
                minute_utc(ts_dt).isoformat()
                if ts_dt is not None
                else str(ts_raw or "")[:16]
            )
            if oid_s:
                keys.add(f"id:{oid_s}")
                if con_s and min_s:
                    cm_set.add((con_s, min_s))
            elif con_s or min_s:
                cm = (con_s, min_s)
                if cm not in cm_set:
                    cm_set.add(cm)
                    keys.add(f"cm:{con_s}:{min_s}")

        for fo in self.filled_orders_history:
            if not isinstance(fo, dict) or fo.get("dry_run"):
                continue
            side = str(fo.get("side") or "").lower()
            ts_raw = fo.get("minute_utc") or fo.get("executed_at_utc")
            if side == "buy":
                _add(buy_keys, buy_cm, fo.get("order_id"), fo.get("contract"), ts_raw)
            elif side == "sell":
                _add(sell_keys, sell_cm, fo.get("order_id"), fo.get("contract"), ts_raw)

        for c in self.open_contracts.values():
            if not isinstance(c, dict) or c.get("dry_run"):
                continue
            _add(
                buy_keys,
                buy_cm,
                c.get("order_id"),
                c.get("contract"),
                c.get("purchased_minute_utc") or c.get("purchased_at_utc"),
            )

        for c in self.closed_contracts:
            if not isinstance(c, dict) or c.get("dry_run"):
                continue
            if c.get("buy_order_id") or c.get("purchased_at_utc"):
                _add(
                    buy_keys,
                    buy_cm,
                    c.get("buy_order_id"),
                    c.get("contract"),
                    c.get("purchased_at_utc"),
                )
            _add(
                sell_keys,
                sell_cm,
                c.get("sell_order_id"),
                c.get("contract"),
                c.get("sold_at_utc"),
            )

        coord = getattr(self, "_coordinator", None)
        if coord is not None:
            for ev_list in (getattr(coord, "option_buy_events", {}) or {}).values():
                for ev in ev_list or ():
                    if isinstance(ev, dict) and not ev.get("dry_run"):
                        _add(
                            buy_keys,
                            buy_cm,
                            ev.get("order_id"),
                            ev.get("contract"),
                            ev.get("minute_utc") or ev.get("executed_at_utc"),
                        )
            for ev_list in (getattr(coord, "option_sell_events", {}) or {}).values():
                for ev in ev_list or ():
                    if isinstance(ev, dict) and not ev.get("dry_run"):
                        _add(
                            sell_keys,
                            sell_cm,
                            ev.get("order_id"),
                            ev.get("contract"),
                            ev.get("minute_utc") or ev.get("executed_at_utc"),
                        )

        return len(buy_keys), len(sell_keys)

    def get_buyer_summary(self):
        with self._lock:
            items = list(self.open_contracts.values())
            total_cost = round(
                sum(_opt_safe_float(c.get("cost_basis"), 0.0) or 0.0 for c in items), 2
            )
            total_val = round(
                sum(_opt_safe_float(c.get("market_value"), 0.0) or 0.0 for c in items),
                2,
            )
            total_pnl = round(
                sum(_opt_safe_float(c.get("pnl_dollars"), 0.0) or 0.0 for c in items), 2
            )
            total_pct = (
                round((total_pnl / total_cost) * 100.0, 2) if total_cost > 0 else 0.0
            )
            overall_buys, _ = self._compute_overall_order_counts()
            run_start = self._run_start_dt()
            live_buy_contracts = set()
            coord = getattr(self, "_coordinator", None)
            if coord is not None:
                for ev_list in (getattr(coord, "option_buy_events", {}) or {}).values():
                    for ev in ev_list or ():
                        if isinstance(ev, dict) and not ev.get("dry_run") and ev.get("contract"):
                            ev_dt = _opt_parse_utc(ev.get("executed_at_utc") or ev.get("minute_utc"))
                            if ev_dt is not None and ev_dt >= run_start:
                                live_buy_contracts.add(str(ev.get("contract")).strip().upper())
            run_open = 0
            for c in items:
                con_sym = str(c.get("contract") or "").strip().upper()
                p_dt = _opt_parse_utc(c.get("purchased_at_utc"))
                if (p_dt is not None and p_dt >= run_start) or (con_sym and con_sym in live_buy_contracts):
                    run_open += 1
            provider, env = self._active_scope()
            return {
                "provider": provider,
                "env": env,
                "open_count": len(items),
                "run_open_count": run_open,
                "overall_buy_orders": max(len(items), overall_buys),
                "total_cost_basis": total_cost,
                "total_market_value": total_val,
                "total_pnl_dollars": total_pnl,
                "total_pnl_pct": total_pct,
                "backfill_status": self.backfill_status,
                "backfill_last_utc": self.backfill_last_utc,
                "backfill_error": self.backfill_error,
            }

    def get_seller_summary(self):
        with self._lock:
            items = list(self.closed_contracts)
            total_cost = round(
                sum(_opt_safe_float(c.get("cost_basis"), 0.0) or 0.0 for c in items), 2
            )
            total_proc = round(
                sum(_opt_safe_float(c.get("proceeds"), 0.0) or 0.0 for c in items), 2
            )
            total_pnl = round(
                sum(
                    _opt_safe_float(c.get("total_pnl_dollars"), 0.0) or 0.0
                    for c in items
                ),
                2,
            )
            total_pct = (
                round((total_pnl / total_cost) * 100.0, 2) if total_cost > 0 else 0.0
            )
            wins = sum(
                1
                for c in items
                if (_opt_safe_float(c.get("total_pnl_dollars"), 0.0) or 0.0) > 0
            )
            losses = sum(
                1
                for c in items
                if (_opt_safe_float(c.get("total_pnl_dollars"), 0.0) or 0.0) < 0
            )
            _, overall_sells = self._compute_overall_order_counts()
            run_start = self._run_start_dt()
            run_closed = 0
            for c in items:
                s_dt = _opt_parse_utc(c.get("sold_at_utc"))
                if s_dt is not None and s_dt >= run_start:
                    run_closed += 1
            provider, env = self._active_scope()
            return {
                "provider": provider,
                "env": env,
                "closed_count": len(items),
                "run_closed_count": run_closed,
                "overall_sell_orders": max(len(items), overall_sells),
                "win_count": wins,
                "loss_count": losses,
                "total_cost_basis": total_cost,
                "total_proceeds": total_proc,
                "total_pnl_dollars": total_pnl,
                "total_pnl_pct": total_pct,
                "backfill_status": self.backfill_status,
                "backfill_last_utc": self.backfill_last_utc,
                "backfill_error": self.backfill_error,
            }

    def get_snapshot(self):
        with self._lock:
            provider, env = self._active_scope()
            open_list = [
                {
                    **c,
                    "history": list(c.get("history") or []),
                    "pre_entry_history": list(c.get("pre_entry_history") or []),
                }
                for c in sorted(
                    self.open_contracts.values(),
                    key=lambda x: str(x.get("purchased_at_utc") or ""),
                    reverse=True,
                )
            ]
            closed_list = [
                {
                    **c,
                    "history": list(c.get("history") or []),
                    "pre_entry_history": list(c.get("pre_entry_history") or []),
                }
                for c in self.closed_contracts
            ]
            return {
                "provider": provider,
                "env": env,
                "backfill_status": self.backfill_status,
                "backfill_last_utc": self.backfill_last_utc,
                "backfill_error": self.backfill_error,
                "history_max_bars": self._history_cap(),
                "pre_entry_minutes": self._pre_entry_cap(),
                "open_summary": self.get_buyer_summary(),
                "open_contracts": open_list,
                "closed_summary": self.get_seller_summary(),
                "closed_contracts": closed_list,
            }


class DailyRsi30Tracker:
    """Computes live 30-day daily Wilder RSI in O(1) per minute bar.

    Seeds prior completed daily closes (< today_ny) once on startup (and on NY
    date rollover) using Alpaca historical daily bars with a yfinance fallback,
    matching lib/apGetStockRSI.py :: daily_rsi(..., period=30, interval='1day').
    On each finalized 1-minute bar close, computes today's provisional 30-day
    Wilder RSI without blocking the event loop.
    """

    PERIOD = 30

    def __init__(self, credentials=None):
        self.credentials = dict(credentials or {})
        self._lock = threading.RLock()
        self._states = {}
        self._stock_client = None
        self._last_seed_attempt = {}
        self.logger = logging.getLogger("daily_rsi_30d")

    def set_credentials(self, credentials):
        with self._lock:
            self.credentials = dict(credentials or {})
            self._stock_client = None

    def _get_alpaca_stock_client(self):
        if self._stock_client is not None:
            return self._stock_client
        key = str(
            self.credentials.get("alpaca_key")
            or self.credentials.get("api_key")
            or os.getenv("ALPACA_API_KEY", "")
        ).strip()
        secret = str(
            self.credentials.get("alpaca_secret")
            or self.credentials.get("secret_key")
            or os.getenv("ALPACA_SECRET_KEY", "")
        ).strip()
        if not key or not secret:
            return None
        try:
            self._stock_client = StockHistoricalDataClient(key, secret)
            return self._stock_client
        except Exception as exc:
            logging.warning(
                "RSI_30D_ALPACA_CLIENT_ERROR error_type=%s detail=%s",
                type(exc).__name__,
                exc,
            )
            return None

    @classmethod
    def compute_wilder_baseline(cls, prior_closes, period=None):
        """Return (prev_close, avg_gain, avg_loss, base_rsi) from completed daily closes."""
        p = int(period or cls.PERIOD)
        clean = []
        for raw in prior_closes or []:
            try:
                val = float(raw)
                if math.isfinite(val) and val > 0.0:
                    clean.append(val)
            except (TypeError, ValueError):
                continue
        if len(clean) < p + 1:
            return None
        gains = []
        losses = []
        for i in range(1, len(clean)):
            diff = clean[i] - clean[i - 1]
            gains.append(max(diff, 0.0))
            losses.append(max(-diff, 0.0))
        avg_gain = sum(gains[:p]) / float(p)
        avg_loss = sum(losses[:p]) / float(p)
        for i in range(p, len(gains)):
            avg_gain = (avg_gain * (p - 1) + gains[i]) / float(p)
            avg_loss = (avg_loss * (p - 1) + losses[i]) / float(p)
        if avg_gain == 0.0 and avg_loss == 0.0:
            base_rsi = 50.0
        elif avg_loss == 0.0:
            base_rsi = 100.0
        else:
            base_rsi = 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
        return (clean[-1], avg_gain, avg_loss, round(base_rsi, 2))

    @classmethod
    def compute_from_state(cls, state, current_close, period=None):
        """Apply today's provisional close to prior-day Wilder(30) state."""
        if not isinstance(state, dict):
            return None
        try:
            close = float(current_close)
            prev_close = float(state["prev_daily_close"])
            avg_gain = float(state["avg_gain"])
            avg_loss = float(state["avg_loss"])
        except (KeyError, TypeError, ValueError):
            return None
        if not (math.isfinite(close) and close > 0.0 and math.isfinite(prev_close) and prev_close > 0.0):
            return None
        p = int(period or cls.PERIOD)
        delta = close - prev_close
        gain = max(delta, 0.0)
        loss = max(-delta, 0.0)
        live_avg_gain = (avg_gain * (p - 1) + gain) / float(p)
        live_avg_loss = (avg_loss * (p - 1) + loss) / float(p)
        if live_avg_gain == 0.0 and live_avg_loss == 0.0:
            return 50.0
        if live_avg_loss == 0.0:
            return 100.0
        return round(100.0 - 100.0 / (1.0 + live_avg_gain / live_avg_loss), 2)

    def _fetch_daily_bars_sync(self, symbol, today_ny):
        """Fetch completed daily closes strictly before today_ny (Alpaca primary, yfinance fallback)."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            return [], None, "empty_symbol"

        client = self._get_alpaca_stock_client()
        if client is not None:
            feed_candidates = [FEED] if FEED == DataFeed.IEX else [FEED, DataFeed.IEX]
            for feed_cand in feed_candidates:
                try:
                    now_utc = datetime.now(UTC)
                    start_dt = now_utc - timedelta(days=450)
                    req = StockBarsRequest(
                        symbol_or_symbols=[sym],
                        timeframe=TimeFrame.Day,
                        start=start_dt,
                        end=now_utc,
                        feed=feed_cand,
                    )
                    bars_resp = client.get_stock_bars(req)
                    bar_list = []
                    if hasattr(bars_resp, "data") and isinstance(bars_resp.data, dict):
                        bar_list = list(bars_resp.data.get(sym) or [])
                    elif isinstance(bars_resp, dict):
                        bar_list = list(bars_resp.get(sym) or [])
                    else:
                        try:
                            bar_list = list(bars_resp[sym] or [])
                        except Exception:
                            bar_list = []
                    closes = []
                    last_prior_date = None
                    for b in sorted(bar_list, key=lambda x: getattr(x, "timestamp", now_utc)):
                        ts = getattr(b, "timestamp", None)
                        c_val = getattr(b, "close", None)
                        if ts is None or c_val is None:
                            continue
                        b_date = as_utc(ts).astimezone(MARKET_TZ).date()
                        if b_date < today_ny:
                            closes.append(float(c_val))
                            last_prior_date = b_date
                    if len(closes) >= self.PERIOD + 1:
                        return closes, last_prior_date, "alpaca_1d"
                except Exception as exc:
                    logging.warning(
                        "RSI_30D_ALPACA_FETCH_FAILED symbol=%s feed=%s error_type=%s detail=%s",
                        sym,
                        getattr(feed_cand, "value", feed_cand),
                        type(exc).__name__,
                        exc,
                    )

        try:
            import yfinance as yf

            hist = yf.Ticker(sym).history(
                period="2y", interval="1d", auto_adjust=False, timeout=15
            )
            if hist is not None and not hist.empty and "Close" in hist.columns:
                closes = []
                last_prior_date = None
                for idx_ts, row in hist.iterrows():
                    try:
                        b_date = (
                            idx_ts.tz_convert(MARKET_TZ).date()
                            if getattr(idx_ts, "tzinfo", None) is not None
                            else idx_ts.date()
                        )
                        c_val = float(row["Close"])
                    except Exception:
                        continue
                    if b_date < today_ny and math.isfinite(c_val) and c_val > 0.0:
                        closes.append(c_val)
                        last_prior_date = b_date
                if len(closes) >= self.PERIOD + 1:
                    return closes, last_prior_date, "yfinance_1d"
        except Exception as exc:
            logging.warning(
                "RSI_30D_YFINANCE_FETCH_FAILED symbol=%s error_type=%s detail=%s",
                sym,
                type(exc).__name__,
                exc,
            )

        return [], None, "unavailable"

    def seed_symbol_sync(self, symbol, ref_dt=None):
        """Seed or refresh prior-day Wilder(30) baseline for one symbol."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            return None
        today_ny = as_utc(ref_dt or datetime.now(UTC)).astimezone(MARKET_TZ).date()
        closes, last_prior_date, source = self._fetch_daily_bars_sync(sym, today_ny)
        baseline = self.compute_wilder_baseline(closes, period=self.PERIOD)
        with self._lock:
            self._last_seed_attempt[sym] = (today_ny, datetime.now(UTC))
            if baseline is None:
                logging.warning(
                    "RSI_30D_SEED_INCOMPLETE symbol=%s bars=%d source=%s",
                    sym,
                    len(closes),
                    source,
                )
                return None
            prev_close, avg_gain, avg_loss, base_rsi = baseline
            state = {
                "symbol": sym,
                "trading_date": today_ny,
                "last_prior_date": str(last_prior_date) if last_prior_date else None,
                "prev_daily_close": prev_close,
                "avg_gain": avg_gain,
                "avg_loss": avg_loss,
                "base_rsi": base_rsi,
                "daily_bars": len(closes),
                "source": source,
                "seeded_at_utc": datetime.now(UTC).isoformat(),
            }
            self._states[sym] = state
        logging.info(
            "RSI_30D_SEEDED symbol=%s prior_bars=%d last_prior_date=%s prev_close=%.4f base_rsi=%.2f source=%s",
            sym,
            len(closes),
            last_prior_date,
            prev_close,
            base_rsi,
            source,
        )
        return state

    async def seed_all(self, symbols):
        """Always pre-seed 30-day daily Wilder baselines for all configured symbols."""
        unique_syms = list(dict.fromkeys(str(s or "").strip().upper() for s in (symbols or []) if s))
        if not unique_syms:
            return
        logging.info(
            "RSI_30D_PRE_SEED_START symbols=%d gate_enabled=%s min_gate=%.1f",
            len(unique_syms),
            bool(RSI_30D_ENABLED),
            RSI_30D_MIN,
        )

        def _seed_batch():
            ok = 0
            for sym in unique_syms:
                try:
                    if self.seed_symbol_sync(sym) is not None:
                        ok += 1
                except Exception as exc:
                    logging.warning(
                        "RSI_30D_SEED_ERROR symbol=%s error_type=%s detail=%s",
                        sym,
                        type(exc).__name__,
                        exc,
                    )
            return ok

        seeded_count = await asyncio.to_thread(_seed_batch)
        logging.info(
            "RSI_30D_PRE_SEED_DONE seeded=%d/%d",
            seeded_count,
            len(unique_syms),
        )

    def _maybe_schedule_reseed(self, sym, ref_dt=None):
        """Schedule non-blocking re-seed if a symbol is missing or NY date rolled over."""
        now_utc = datetime.now(UTC)
        today_ny = as_utc(ref_dt or now_utc).astimezone(MARKET_TZ).date()
        with self._lock:
            last_att = self._last_seed_attempt.get(sym)
            if last_att is not None:
                att_day, att_dt = last_att
                if att_day == today_ny and (now_utc - att_dt).total_seconds() < 300.0:
                    return
            self._last_seed_attempt[sym] = (today_ny, now_utc)
        threading.Thread(
            target=self.seed_symbol_sync,
            args=(sym, ref_dt),
            name=f"RSI30-SEED-{sym}",
            daemon=True,
        ).start()

    def compute_live_rsi30(self, symbol, current_close, ref_dt=None):
        """Always return live 30-day Wilder RSI for symbol at current_close (or None if unseeded)."""
        if current_close is None:
            return None
        sym = str(symbol or "").strip().upper()
        if not sym:
            return None
        today_ny = as_utc(ref_dt or datetime.now(UTC)).astimezone(MARKET_TZ).date()
        with self._lock:
            state = self._states.get(sym)
        if state is None or state.get("trading_date") != today_ny:
            self._maybe_schedule_reseed(sym, ref_dt=ref_dt)
            if state is None:
                return None
        return self.compute_from_state(state, current_close, period=self.PERIOD)

    def get_status(self):
        with self._lock:
            seeded = sorted(self._states.keys())
        return {
            "enabled": bool(RSI_30D_ENABLED),
            "gate_enabled": bool(RSI_30D_ENABLED),
            "always_collected": True,
            "min_threshold": float(RSI_30D_MIN),
            "period": self.PERIOD,
            "seeded_count": len(seeded),
            "seeded_symbols": seeded,
        }


class NasdaqMarketTracker:
    """Always tracks the configured NASDAQ proxy symbol (default QQQ) against
    the previous trading day's official close (matching brokers/Yahoo/TradingView)
    and every minute thereafter during RTH.

    When [general] nasdaq_must_be_positive = true, OptionBuyer consults
    evaluate_buy_gate() so buys are only permitted when (current - prev_close) > 0.
    """

    def __init__(self, symbol=None, credentials=None, coordinator=None):
        self.symbol = (str(symbol or NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ")
        self.credentials = dict(credentials or {})
        self.coordinator = coordinator
        self.provider = "NASDAQ_TRACKER"
        self.logger = make_logger("nasdaq", self.symbol)
        self.log_file = next(
            (getattr(h, "baseFilename", None) for h in self.logger.handlers if hasattr(h, "baseFilename")),
            None,
        )
        self._lock = threading.RLock()
        self._async_lock = None
        self._stock_client = None
        self._tt_client = None
        self.trading_date = None
        self.prev_close = None
        self.prev_close_date = None
        self.prev_close_source = None
        self.open_price = None
        self.open_minute_utc = None
        self.open_source = None
        self.current_price = None
        self.current_minute_utc = None
        self.current_source = None
        self.last_refreshed_minute_key = None
        self.last_updated_utc = None
        self.observations_today = 0
        self.last_error = None
        self.session_state = "awaiting_rth"

    def set_credentials(self, credentials):
        with self._lock:
            self.credentials = dict(credentials or {})
            self._stock_client = None
            self._tt_client = None

    @staticmethod
    def _get_session_bounds(day):
        bounds = session_bounds(day)
        if bounds is None:
            return None, None
        return bounds

    @staticmethod
    def _alpaca_feed_candidates():
        return [FEED] if FEED == DataFeed.IEX else [FEED, DataFeed.IEX]

    def _get_alpaca_stock_client(self):
        if self._stock_client is not None:
            return self._stock_client
        key = str(
            self.credentials.get("alpaca_key")
            or self.credentials.get("api_key")
            or os.getenv("ALPACA_API_KEY", "")
        ).strip()
        secret = str(
            self.credentials.get("alpaca_secret")
            or self.credentials.get("secret_key")
            or os.getenv("ALPACA_SECRET_KEY", "")
        ).strip()
        if not key or not secret:
            return None
        try:
            self._stock_client = StockHistoricalDataClient(key, secret)
            return self._stock_client
        except Exception as exc:
            logging.warning(
                "NASDAQ_ALPACA_CLIENT_ERROR symbol=%s error_type=%s detail=%s",
                self.symbol,
                type(exc).__name__,
                exc,
            )
            return None

    def _get_tastytrade_client(self):
        if self._tt_client is not None:
            return self._tt_client
        try:
            if "build_tastytrade_client" in globals():
                client = build_tastytrade_client(self.credentials, env_override="prod")
                if client is not None:
                    self._tt_client = client
                    return client
        except Exception:
            pass
        return None

    def _reset_day_locked(self, day):
        self.trading_date = day
        self.prev_close = None
        self.prev_close_date = None
        self.prev_close_source = None
        self.open_price = None
        self.open_minute_utc = None
        self.open_source = None
        self.current_price = None
        self.current_minute_utc = None
        self.current_source = None
        self.last_refreshed_minute_key = None
        self.observations_today = 0
        self.last_error = None
        self.session_state = "awaiting_rth"

    @staticmethod
    def _get_prev_trading_day(day):
        """Return the most recent NYSE trading date strictly prior to `day`."""
        d = day - timedelta(days=1)
        for _ in range(14):
            try:
                if session_bounds(d) is not None:
                    return d
            except Exception:
                if d.weekday() < 5:
                    return d
            d -= timedelta(days=1)
        return day - timedelta(days=1)

    @staticmethod
    def _daily_bar_date(ts):
        """Extract the US market calendar date from an Alpaca/yfinance daily bar timestamp."""
        if ts is None:
            return None
        if hasattr(ts, "to_pydatetime"):
            ts = ts.to_pydatetime()
        if isinstance(ts, datetime):
            if ts.tzinfo is not None:
                ts_u = ts.astimezone(UTC)
                if ts_u.hour == 0 and ts_u.minute == 0 and ts_u.second == 0:
                    return ts_u.date()
                return ts_u.astimezone(MARKET_TZ).date()
            return ts.date()
        return None

    def _lookup_coordinator_price(self, day, target_min_utc=None, want_open=False):
        """Reuse price from coordinator if nasdaq_symbol is already a tracked symbol."""
        coord = self.coordinator
        if coord is None:
            return None, None, None
        opening_utc, closing_utc = self._get_session_bounds(day)
        if opening_utc is None or closing_utc is None:
            return None, None, None
        candidates = []
        for prov in _provider_priority_order():
            hist = coord.kinematics_history.get((prov, self.symbol))
            if not hist:
                continue
            rth_points = []
            for h in hist:
                c_val = h.get("close")
                m_dt = h.get("minute")
                if c_val is None or not isinstance(m_dt, datetime):
                    continue
                m_u = as_utc(m_dt)
                if opening_utc <= m_u < closing_utc:
                    rth_points.append((m_u, float(c_val), prov))
            if rth_points:
                candidates.append(rth_points)
                break
        if not candidates:
            return None, None, None
        pts = candidates[0]
        if want_open:
            first_m, first_c, prov = pts[0]
            if first_m <= opening_utc + timedelta(minutes=2):
                return first_c, first_m.isoformat(), f"coordinator_{prov.lower()}_rth_open"
            return None, None, None
        if target_min_utc is not None:
            for m_u, c_val, prov in reversed(pts):
                if abs((m_u - target_min_utc).total_seconds()) <= 90.0:
                    return c_val, m_u.isoformat(), f"coordinator_{prov.lower()}"
        last_m, last_c, prov = pts[-1]
        return last_c, last_m.isoformat(), f"coordinator_{prov.lower()}"

    def _fetch_prev_close_yfinance(self, day, prev_day):
        """Fetch official consolidated previous trading day close via yfinance."""
        try:
            import yfinance as yf

            ticker = yf.Ticker(self.symbol)
            hist = ticker.history(
                period="10d", interval="1d", auto_adjust=False, prepost=False, timeout=15
            )
            if hist is not None and not hist.empty and "Close" in hist.columns:
                best_row = None
                for idx_ts, row in hist.iterrows():
                    try:
                        b_date = self._daily_bar_date(idx_ts)
                        if b_date is None or b_date >= day:
                            continue
                        px = float(row["Close"])
                        if math.isfinite(px) and px > 0.0:
                            best_row = (b_date, px)
                    except Exception:
                        continue
                if best_row is not None:
                    return best_row[1], best_row[0], "yfinance_prev_close"
            try:
                fi = getattr(ticker, "fast_info", None)
                fi_pc = None
                if fi is not None:
                    fi_pc = fi.get("previous_close") if hasattr(fi, "get") else getattr(fi, "previous_close", None)
                if fi_pc is not None:
                    px = float(fi_pc)
                    if math.isfinite(px) and px > 0.0:
                        return px, prev_day, "yfinance_fast_info_prev_close"
            except Exception:
                pass
        except Exception as exc:
            logging.warning(
                "NASDAQ_PREV_CLOSE_YFINANCE_FAILED symbol=%s error_type=%s detail=%s",
                self.symbol,
                type(exc).__name__,
                exc,
            )
        return None, None, None

    def _fetch_prev_close_alpaca(self, day, prev_day):
        """Fetch previous trading day close via Alpaca snapshot (previous_daily_bar) or daily bars."""
        client = self._get_alpaca_stock_client()
        if client is None:
            return None, None, None

        # 1a. Alpaca StockSnapshot.previous_daily_bar
        try:
            from alpaca.data.requests import StockSnapshotRequest

            for feed_cand in self._alpaca_feed_candidates():
                try:
                    s_resp = client.get_stock_snapshot(
                        StockSnapshotRequest(symbol_or_symbols=[self.symbol], feed=feed_cand)
                    )
                    snap_obj = (
                        s_resp.get(self.symbol)
                        if isinstance(s_resp, dict)
                        else getattr(s_resp, "data", {}).get(self.symbol)
                    )
                    if snap_obj is None:
                        continue
                    # Opportunistically capture today's RTH open if valid
                    try:
                        dbar = getattr(snap_obj, "daily_bar", None)
                        d_ts = getattr(dbar, "timestamp", None) if dbar is not None else None
                        o_val = getattr(dbar, "open", None) if dbar is not None else None
                        if o_val is not None and self._daily_bar_date(d_ts) == day:
                            o_px = float(o_val)
                            if math.isfinite(o_px) and o_px > 0.0:
                                with self._lock:
                                    if self.open_price is None:
                                        self.open_price = round(o_px, 4)
                                        self.open_source = "alpaca_snapshot_open"
                    except Exception:
                        pass
                    pbar = getattr(snap_obj, "previous_daily_bar", None) or getattr(snap_obj, "prev_daily_bar", None)
                    if pbar is not None:
                        p_ts = getattr(pbar, "timestamp", None)
                        p_date = self._daily_bar_date(p_ts)
                        c_val = getattr(pbar, "close", None)
                        if c_val is not None and (p_date is None or p_date < day):
                            px = float(c_val)
                            if math.isfinite(px) and px > 0.0:
                                feed_lbl = str(getattr(feed_cand, "value", feed_cand) or "").lower()
                                return px, (p_date or prev_day), f"alpaca_snapshot_prev_close_{feed_lbl}"
                except Exception:
                    continue
        except Exception:
            pass

        # 1b. Alpaca daily bars strictly before `day`
        for feed_cand in self._alpaca_feed_candidates():
            try:
                start_dt = datetime.combine(day - timedelta(days=12), clock_time(0), tzinfo=MARKET_TZ).astimezone(UTC)
                end_dt = datetime.combine(day, clock_time(0), tzinfo=MARKET_TZ).astimezone(UTC)
                req = StockBarsRequest(
                    symbol_or_symbols=[self.symbol],
                    timeframe=TimeFrame.Day,
                    start=start_dt,
                    end=end_dt,
                    feed=feed_cand,
                )
                resp = client.get_stock_bars(req)
                bars = []
                if hasattr(resp, "data") and isinstance(resp.data, dict):
                    bars = list(resp.data.get(self.symbol) or [])
                elif isinstance(resp, dict):
                    bars = list(resp.get(self.symbol) or [])
                else:
                    try:
                        bars = list(resp[self.symbol] or [])
                    except Exception:
                        bars = []
                best_bar = None
                for b in sorted(bars, key=lambda x: getattr(x, "timestamp", start_dt)):
                    b_date = self._daily_bar_date(getattr(b, "timestamp", None))
                    c_val = getattr(b, "close", None)
                    if b_date is not None and b_date < day and c_val is not None:
                        px = float(c_val)
                        if math.isfinite(px) and px > 0.0:
                            best_bar = (b_date, px)
                if best_bar is not None:
                    feed_lbl = str(getattr(feed_cand, "value", feed_cand) or "").lower()
                    return best_bar[1], best_bar[0], f"alpaca_1d_prev_close_{feed_lbl}"
            except Exception as exc:
                logging.warning(
                    "NASDAQ_PREV_CLOSE_ALPACA_FAILED symbol=%s feed=%s error_type=%s detail=%s",
                    self.symbol,
                    getattr(feed_cand, "value", feed_cand),
                    type(exc).__name__,
                    exc,
                )
        return None, None, None

    def _fetch_prev_close_sync(self, day):
        """Fetch the previous trading day's official close for self.symbol.

        On Alpaca SIP (consolidated), prefers Alpaca snapshot/daily bars first then yfinance.
        On Alpaca IEX (free tier), prefers yfinance consolidated daily close first so thin
        IEX-only prints cannot skew the official NASDAQ closing price, falling back to Alpaca
        and Tastytrade.
        """
        prev_day = self._get_prev_trading_day(day)
        if FEED == DataFeed.IEX:
            providers = (self._fetch_prev_close_yfinance, self._fetch_prev_close_alpaca)
        else:
            providers = (self._fetch_prev_close_alpaca, self._fetch_prev_close_yfinance)

        for fetcher in providers:
            px, p_date, src = fetcher(day, prev_day)
            if px is not None:
                return px, p_date, src

        # Final fallback: Tastytrade quote prev_close / close_price
        tt_client = self._get_tastytrade_client()
        if tt_client is not None:
            try:
                q = tt_client.get_quote(self.symbol, is_option=False)
                if q is not None:
                    for fld in ("prev_close", "prev_close_price", "close_price", "close"):
                        raw_p = q.get(fld) if isinstance(q, dict) else getattr(q, fld, None)
                        if raw_p is not None:
                            px = float(raw_p)
                            if math.isfinite(px) and px > 0.0:
                                return px, prev_day, f"tastytrade_{fld}"
            except Exception:
                pass

        return None, None, "unavailable"

    def _fetch_rth_open_sync(self, day):
        """Legacy helper retained for compatibility — delegates to _fetch_prev_close_sync."""
        px, p_date, src = self._fetch_prev_close_sync(day)
        return px, (str(p_date) if p_date else None), src

    def _fetch_minute_price_sync(self, day, target_min_utc):
        """Fetch the current/target-minute price for self.symbol during RTH."""
        now_utc = datetime.now(UTC)

        # 1. Reuse coordinator if nasdaq_symbol is already in target_symbols
        c_px, c_ts, c_src = self._lookup_coordinator_price(
            day, target_min_utc=target_min_utc, want_open=False
        )
        if c_px is not None:
            return c_px, c_ts, c_src

        # 2. Alpaca 1m bar (with SIP -> IEX fallback, then snapshot / latest trade)
        client = self._get_alpaca_stock_client()
        if client is not None:
            for feed_cand in self._alpaca_feed_candidates():
                try:
                    start_dt = (target_min_utc or now_utc) - timedelta(minutes=15)
                    req = StockBarsRequest(
                        symbol_or_symbols=[self.symbol],
                        timeframe=TimeFrame.Minute,
                        start=start_dt,
                        end=now_utc,
                        feed=feed_cand,
                    )
                    resp = client.get_stock_bars(req)
                    bars = []
                    if hasattr(resp, "data") and isinstance(resp.data, dict):
                        bars = list(resp.data.get(self.symbol) or [])
                    elif isinstance(resp, dict):
                        bars = list(resp.get(self.symbol) or [])
                    else:
                        try:
                            bars = list(resp[self.symbol] or [])
                        except Exception:
                            bars = []
                    if bars:
                        b = sorted(bars, key=lambda x: getattr(x, "timestamp", now_utc))[-1]
                        c_val = getattr(b, "close", None)
                        ts = getattr(b, "timestamp", None) or now_utc
                        if c_val is not None:
                            px = float(c_val)
                            if math.isfinite(px) and px > 0.0:
                                return px, as_utc(ts).isoformat(), "alpaca_1m_bar"
                except Exception as exc:
                    logging.warning(
                        "NASDAQ_BAR_ALPACA_FAILED symbol=%s feed=%s error_type=%s detail=%s",
                        self.symbol,
                        getattr(feed_cand, "value", feed_cand),
                        type(exc).__name__,
                        exc,
                    )
            try:
                from alpaca.data.requests import StockLatestTradeRequest

                for feed_cand in self._alpaca_feed_candidates():
                    try:
                        t_resp = client.get_stock_latest_trade(
                            StockLatestTradeRequest(symbol_or_symbols=[self.symbol], feed=feed_cand)
                        )
                        trade_obj = (
                            t_resp.get(self.symbol)
                            if isinstance(t_resp, dict)
                            else getattr(t_resp, "data", {}).get(self.symbol)
                        )
                        p_raw = getattr(trade_obj, "price", None) if trade_obj is not None else None
                        if p_raw is not None:
                            px = float(p_raw)
                            if math.isfinite(px) and px > 0.0:
                                ts = getattr(trade_obj, "timestamp", None) or now_utc
                                return px, as_utc(ts).isoformat(), "alpaca_latest_trade"
                    except Exception:
                        continue
            except Exception:
                pass
            try:
                from alpaca.data.requests import StockSnapshotRequest

                for feed_cand in self._alpaca_feed_candidates():
                    try:
                        s_resp = client.get_stock_snapshot(
                            StockSnapshotRequest(symbol_or_symbols=[self.symbol], feed=feed_cand)
                        )
                        snap_obj = (
                            s_resp.get(self.symbol)
                            if isinstance(s_resp, dict)
                            else getattr(s_resp, "data", {}).get(self.symbol)
                        )
                        if snap_obj is not None:
                            for attr, fld in (("minute_bar", "close"), ("latest_trade", "price"), ("daily_bar", "close")):
                                part = getattr(snap_obj, attr, None)
                                raw_p = getattr(part, fld, None) if part is not None else None
                                if raw_p is not None:
                                    px = float(raw_p)
                                    if math.isfinite(px) and px > 0.0:
                                        ts = getattr(part, "timestamp", None) or now_utc
                                        return px, as_utc(ts).isoformat(), f"alpaca_snapshot_{attr}"
                    except Exception:
                        continue
            except Exception:
                pass

        # 3. Tastytrade equity quote if available
        tt_client = self._get_tastytrade_client()
        if tt_client is not None:
            try:
                q = tt_client.get_quote(self.symbol, is_option=False)
                if q is not None:
                    q_fields = (
                        ("last_price", "mark_price", "mid_price", "ask_price", "bid_price", "last", "mark", "mid", "ask", "bid")
                    )
                    for fld in q_fields:
                        raw_p = q.get(fld) if isinstance(q, dict) else getattr(q, fld, None)
                        if raw_p is not None:
                            px = float(raw_p)
                            if math.isfinite(px) and px > 0.0:
                                return px, now_utc.isoformat(), f"tastytrade_{fld}"
            except Exception:
                pass

        # 4. yfinance 1m fallback
        try:
            import yfinance as yf

            hist = yf.Ticker(self.symbol).history(
                period="1d", interval="1m", prepost=False, timeout=15
            )
            if hist is not None and not hist.empty and "Close" in hist.columns:
                last_row = hist.iloc[-1]
                px = float(last_row["Close"])
                if math.isfinite(px) and px > 0.0:
                    idx_ts = hist.index[-1]
                    ts_dt = idx_ts.to_pydatetime()
                    ts_u = as_utc(ts_dt) if ts_dt.tzinfo is not None else ts_dt.replace(tzinfo=MARKET_TZ).astimezone(UTC)
                    return px, ts_u.isoformat(), "yfinance_1m_bar"
        except Exception as exc:
            logging.warning(
                "NASDAQ_BAR_YFINANCE_FAILED symbol=%s error_type=%s detail=%s",
                self.symbol,
                type(exc).__name__,
                exc,
            )

        return None, None, "unavailable"

    def refresh_sync(self, target_minute=None, force=False):
        """Synchronously collect/update previous trading day's close and current-minute NASDAQ price during RTH."""
        now_utc = datetime.now(UTC)
        ref_dt = as_utc(target_minute) if isinstance(target_minute, datetime) else now_utc
        ny_dt = ref_dt.astimezone(MARKET_TZ)
        day = ny_dt.date()
        min_key = minute_utc(ref_dt).isoformat()

        with self._lock:
            if self.trading_date != day:
                self._reset_day_locked(day)
            if not force and self.last_refreshed_minute_key == min_key and self.current_price is not None and self.prev_close is not None:
                return self._build_status_locked()
            need_prev_close = self.prev_close is None

        # Only fetch intraday RTH prices on NYSE trading days during or after 09:30 ET
        opening_utc, closing_utc = self._get_session_bounds(day)
        if opening_utc is None or closing_utc is None or ny_dt.weekday() >= 5:
            with self._lock:
                self.session_state = "market_closed"
                return self._build_status_locked()
        if now_utc < opening_utc:
            with self._lock:
                self.session_state = "pre_market"
                return self._build_status_locked()

        prev_px = None
        prev_dt = None
        prev_src = None
        if need_prev_close:
            prev_px, prev_dt, prev_src = self._fetch_prev_close_sync(day)

        cur_px, cur_ts, cur_src = self._fetch_minute_price_sync(day, ref_dt)

        logged_new_prev_close = False
        with self._lock:
            if self.trading_date != day:
                self._reset_day_locked(day)
            if self.prev_close is None and prev_px is not None:
                self.prev_close = round(float(prev_px), 4)
                self.prev_close_date = prev_dt
                self.prev_close_source = prev_src
                logged_new_prev_close = True
                self.logger.info(
                    "NASDAQ_PREV_CLOSE symbol=%s date=%s prev_close=%.4f prev_close_date=%s source=%s",
                    self.symbol,
                    day,
                    self.prev_close,
                    self.prev_close_date,
                    self.prev_close_source,
                )
            if cur_px is not None:
                self.current_price = round(float(cur_px), 4)
                self.current_minute_utc = cur_ts or ref_dt.isoformat()
                self.current_source = cur_src
                self.last_refreshed_minute_key = min_key
                self.last_updated_utc = now_utc.isoformat()
                self.observations_today += 1
                self.last_error = None if self.prev_close is not None else f"prev_close_unavailable({prev_src})"
                self.session_state = "live" if now_utc <= closing_utc else "after_hours"
            else:
                self.last_error = f"price_unavailable({cur_src})"
                self.session_state = "error"

            snap = self._build_status_locked()

        if logged_new_prev_close:
            logging.info(
                "NASDAQ_PREV_CLOSE symbol=%s date=%s prev_close=%.4f prev_close_date=%s source=%s",
                self.symbol,
                day,
                snap["prev_close"],
                snap["prev_close_date"],
                snap["prev_close_source"],
            )

        if cur_px is not None and snap["prev_close"] is not None:
            self.logger.info(
                "NASDAQ_MINUTE symbol=%s date=%s minute=%s prev_close=%.4f current=%.4f "
                "diff=%+.4f diff_pct=%+.3f%% positive=%s gate_enabled=%s source=%s",
                self.symbol,
                day,
                format_display_iso(ref_dt),
                snap["prev_close"],
                snap["current_price"],
                snap["diff"],
                snap["diff_pct"],
                snap["is_positive"],
                bool(NASDAQ_MUST_BE_POSITIVE),
                cur_src,
            )
        else:
            self.logger.warning(
                "NASDAQ_MINUTE_MISSING symbol=%s date=%s minute=%s prev_close=%s current=%s detail=%s",
                self.symbol,
                day,
                format_display_iso(ref_dt),
                snap["prev_close"],
                snap["current_price"],
                snap["last_error"],
            )
            logging.warning(
                "NASDAQ_MINUTE_MISSING symbol=%s date=%s prev_close=%s current=%s detail=%s",
                self.symbol,
                day,
                snap["prev_close"],
                snap["current_price"],
                snap["last_error"],
            )
        return snap

    async def refresh_for_minute(self, target_minute=None, force=False):
        if self._async_lock is None:
            self._async_lock = asyncio.Lock()
        async with self._async_lock:
            try:
                return await asyncio.wait_for(
                    asyncio.to_thread(self.refresh_sync, target_minute, force),
                    timeout=25.0,
                )
            except asyncio.TimeoutError:
                self.logger.warning(
                    "NASDAQ_REFRESH_TIMEOUT symbol=%s target_minute=%s",
                    self.symbol,
                    target_minute,
                )
                logging.warning(
                    "NASDAQ_REFRESH_TIMEOUT symbol=%s target_minute=%s",
                    self.symbol,
                    target_minute,
                )
                return self.get_status()

    def _build_status_locked(self):
        diff = None
        diff_pct = None
        is_positive = None
        ref_px = self.prev_close
        if ref_px is not None and self.current_price is not None:
            diff = round(self.current_price - ref_px, 4)
            if ref_px > 0:
                diff_pct = round((diff / ref_px) * 100.0, 4)
            is_positive = diff > 0.0
        return {
            "symbol": self.symbol,
            "gate_enabled": bool(NASDAQ_MUST_BE_POSITIVE),
            "status": self.session_state,
            "trading_date": str(self.trading_date) if self.trading_date else None,
            "reference_type": "prev_close",
            "reference_price": ref_px,
            "prev_close": self.prev_close,
            "prev_close_date": str(self.prev_close_date) if self.prev_close_date else None,
            "prev_close_source": self.prev_close_source,
            "open_price": self.open_price,
            "open_minute_utc": self.open_minute_utc,
            "open_source": self.open_source,
            "current_price": self.current_price,
            "current_minute_utc": self.current_minute_utc,
            "current_source": self.current_source,
            "diff": diff,
            "diff_pct": diff_pct,
            "is_positive": is_positive,
            "observations_today": self.observations_today,
            "samples_today": self.observations_today,
            "last_updated_utc": self.last_updated_utc,
            "last_error": self.last_error,
            "log_file": self.log_file,
        }

    def get_status(self):
        with self._lock:
            return self._build_status_locked()

    def evaluate_buy_gate(self):
        """Return (allowed: bool, reason: str, status: dict) for OptionBuyer."""
        snap = self.get_status()
        if not NASDAQ_MUST_BE_POSITIVE:
            return True, "nasdaq_gate_disabled", snap
        ref_px = snap.get("prev_close")
        c_px = snap.get("current_price")
        diff = snap.get("diff")
        diff_pct = snap.get("diff_pct")
        if ref_px is None or c_px is None or diff is None:
            return (
                False,
                f"nasdaq_down({self.symbol}_price_unavailable:prev_close={ref_px},cur={c_px})",
                snap,
            )
        pct_s = f"/{diff_pct:+.2f}%" if diff_pct is not None else ""
        if diff > 0.0:
            return (
                True,
                f"nasdaq_positive({self.symbol}:{c_px:.2f}-prev_close:{ref_px:.2f}={diff:+.2f}{pct_s})",
                snap,
            )
        return (
            False,
            f"nasdaq_down({self.symbol}:{c_px:.2f}-prev_close:{ref_px:.2f}={diff:+.2f}{pct_s}<=0)",
            snap,
        )

    async def run(self):
        """Background 1-minute collector synced to MinuteCoordinator finalization.

        Always collects day-open and 1-minute prices during RTH regardless of
        whether nasdaq_must_be_positive is true or false.
        """
        self.logger.info(
            "NASDAQ_TRACKER_START symbol=%s gate_enabled=%s",
            self.symbol,
            bool(NASDAQ_MUST_BE_POSITIVE),
        )
        logging.info(
            "NASDAQ_TRACKER_START symbol=%s gate_enabled=%s log=%s",
            self.symbol,
            bool(NASDAQ_MUST_BE_POSITIVE),
            self.log_file or "--",
        )
        try:
            await self.refresh_for_minute(datetime.now(UTC))
        except Exception as exc:
            self.logger.warning(
                "NASDAQ_TRACKER_INIT_ERROR symbol=%s error_type=%s detail=%s",
                self.symbol,
                type(exc).__name__,
                exc,
            )
            logging.warning(
                "NASDAQ_TRACKER_INIT_ERROR symbol=%s error_type=%s detail=%s",
                self.symbol,
                type(exc).__name__,
                exc,
            )

        evt = (
            self.coordinator.subscribe_minute_finalized()
            if self.coordinator is not None
            else None
        )
        while True:
            try:
                if evt is not None:
                    try:
                        await asyncio.wait_for(evt.wait(), timeout=65.0)
                        evt.clear()
                        target_min = getattr(self.coordinator, "last_finalized", None) or datetime.now(UTC)
                    except asyncio.TimeoutError:
                        target_min = datetime.now(UTC)
                else:
                    await asyncio.sleep(60.0)
                    target_min = datetime.now(UTC)

                ref_ny = as_utc(target_min).astimezone(MARKET_TZ)
                opening_utc, closing_utc = self._get_session_bounds(ref_ny.date())
                if regular_session(ref_ny) or (
                    opening_utc is not None
                    and closing_utc is not None
                    and ref_ny.weekday() < 5
                    and opening_utc <= as_utc(target_min) <= closing_utc
                ):
                    await self.refresh_for_minute(target_min)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(
                    "NASDAQ_TRACKER_LOOP_ERROR symbol=%s error_type=%s detail=%s",
                    self.symbol,
                    type(exc).__name__,
                    exc,
                )
                await asyncio.sleep(5.0)


class MinuteCoordinator:
    """Single event-loop owner of pending closes, RSI state and summary output.

    Finalization is immutable within this process. Late records are rejected,
    including REST backfills for a minute whose summary already exists.
    No network requests or blocking queue drains occur in finalization.
    """

    def __init__(
        self,
        providers,
        symbols,
        start=None,
        delay=None,
        emit=None,
        early_finalize_on_complete=None,
        early_finalize_min_delay=None,
    ):
        delay_val = SUMMARY_DELAY_SECONDS if delay is None else float(delay)
        if not math.isfinite(delay_val) or not 0 <= delay_val <= 3600:
            raise ValueError("SUMMARY_DELAY_SECONDS must be between 0 and 3600")
        early_flag = (
            EARLY_FINALIZE_ON_COMPLETE
            if early_finalize_on_complete is None
            else bool(early_finalize_on_complete)
        )
        early_min_val = (
            EARLY_FINALIZE_MIN_DELAY_SECONDS
            if early_finalize_min_delay is None
            else float(early_finalize_min_delay)
        )
        if not math.isfinite(early_min_val) or early_min_val < 0:
            early_min_val = 0.0
        early_min_val = min(early_min_val, delay_val)
        self.providers = tuple(dict.fromkeys(providers))
        self.symbols = tuple(dict.fromkeys(symbols))
        if not self.providers or not self.symbols:
            raise ValueError("Coordinator requires providers and symbols")
        self.delay = timedelta(seconds=delay_val)
        self.early_finalize_on_complete = bool(early_flag)
        self.early_finalize_min_delay = timedelta(seconds=early_min_val)
        self.early_finalized_count = 0
        self.last_finalize_latency_seconds = None
        self.started_at = as_utc(start or datetime.now(UTC))
        self.report_start = next_session_minute(self.started_at)
        self.next_minute = self.report_start
        self.last_finalized = None
        self.pending = {}
        self.trackers = {
            (provider, symbol): SessionRSI(symbol, provider)
            for provider in self.providers
            if provider != "TRADINGVIEW"
            for symbol in self.symbols
        }
        self.counts = {}
        self.connected = {provider: False for provider in self.providers}
        self.outages = {
            provider: [(self.started_at, None)] for provider in self.providers
        }
        self.late_counts = {provider: 0 for provider in self.providers}
        self.last_live_received_any = None
        self.last_live_received_by_symbol = {}
        self.kinematics_history = {}
        self.option_chain_cache = {}
        self.option_buy_events = {}
        self.option_sell_events = {}
        self.option_history = OptionContractHistoryTracker()
        self.option_history.attach_coordinator(self)
        self.daily_rsi30_tracker = DailyRsi30Tracker()
        self.nasdaq_tracker = NasdaqMarketTracker(
            symbol=NASDAQ_SYMBOL, coordinator=self
        )
        self.event_loop = None
        self.minute_finalized_event = None
        self.minute_finalized_listeners = []
        logger = None if emit is not None else make_summary_logger()
        self.emit = emit or (
            lambda record: logger.info(
                "%s", json.dumps(record, separators=(",", ":"), allow_nan=False)
            )
        )

    def has_recent_live_data(self, symbol=None, now=None, max_age_seconds=None):
        """Return True iff live submit() data arrived within max_age_seconds."""
        ref_now = as_utc(now or datetime.now(UTC))
        max_age = float(
            CHART_CAPTURE_STALE_AFTER_SECONDS
            if max_age_seconds is None
            else max_age_seconds
        )
        if symbol is None:
            last_dt = self.last_live_received_any
        else:
            last_dt = self.last_live_received_by_symbol.get(str(symbol).strip().upper())
        if last_dt is None:
            return False
        age = (ref_now - as_utc(last_dt)).total_seconds()
        return age <= max(0.0, max_age)

    def attach_event_loop(self, loop):
        self.event_loop = loop
        if self.minute_finalized_event is None:
            self.minute_finalized_event = asyncio.Event()

    def subscribe_minute_finalized(self):
        """Return a dedicated asyncio.Event signaled on each minute finalization."""
        evt = asyncio.Event()
        self.minute_finalized_listeners.append(evt)
        return evt

    def notify_minute_finalized(self):
        def _set_all():
            if self.minute_finalized_event is not None:
                self.minute_finalized_event.set()
            for evt in list(self.minute_finalized_listeners):
                evt.set()

        if self.minute_finalized_event is None and not self.minute_finalized_listeners:
            return
        try:
            running = asyncio.get_running_loop()
            if running is self.event_loop:
                _set_all()
                return
        except RuntimeError:
            pass
        if self.event_loop is not None and not self.event_loop.is_closed():
            self.event_loop.call_soon_threadsafe(_set_all)

    def record_option_contract(
        self,
        symbol,
        contract,
        signal,
        event_time=None,
        clean_payload=None,
        source="collect_option_chain",
    ):
        """Cache the latest contract returned by collect_option_chain per symbol."""
        sym = str(symbol).strip().upper()
        self.option_chain_cache[sym] = {
            "symbol": sym,
            "contract": contract,
            "signal": signal,
            "event_time": event_time,
            "clean_payload": clean_payload,
            "source": source,
            "collected_at_utc": datetime.now(UTC).isoformat(),
        }

    def record_option_buy_event(
        self,
        symbol,
        executed_at,
        contract,
        qty=1,
        order_id=None,
        trigger_minute=None,
        reason=None,
        rsi=None,
        dry_run=False,
    ):
        """Record an executed option buy order aligned to its exact UTC minute."""
        sym = str(symbol).strip().upper()
        if isinstance(executed_at, str):
            exec_dt = as_utc(
                datetime.fromisoformat(executed_at.strip().replace("Z", "+00:00"))
            )
        else:
            exec_dt = as_utc(executed_at or datetime.now(UTC))
        min_dt = minute_utc(exec_dt)

        trig_iso = None
        if isinstance(trigger_minute, datetime):
            trig_iso = minute_utc(trigger_minute).isoformat()
        elif isinstance(trigger_minute, str) and trigger_minute.strip():
            try:
                trig_dt = datetime.fromisoformat(
                    trigger_minute.strip().replace("Z", "+00:00")
                )
                trig_iso = (
                    minute_utc(trig_dt).isoformat()
                    if trig_dt.tzinfo is not None
                    else trigger_minute.strip()
                )
            except ValueError:
                trig_iso = trigger_minute.strip()

        event = {
            "symbol": sym,
            "minute_utc": min_dt.isoformat(),
            "executed_at_utc": exec_dt.isoformat(),
            "trigger_minute_utc": trig_iso,
            "contract": str(contract) if contract is not None else None,
            "qty": int(qty or 1),
            "order_id": str(order_id) if order_id is not None else None,
            "reason": reason,
            "rsi": round(float(rsi), 2) if rsi is not None else None,
            "dry_run": bool(dry_run),
            "parms_snapshot": _capture_active_trade_parms_snapshot(),
        }
        events = self.option_buy_events.setdefault(sym, [])
        oid = event.get("order_id")
        replaced = False
        for idx, existing in enumerate(events):
            if oid and existing.get("order_id") == oid:
                events[idx] = event
                replaced = True
                break
            if (
                not oid
                and not existing.get("order_id")
                and existing.get("minute_utc") == event.get("minute_utc")
                and existing.get("contract") == event.get("contract")
            ):
                events[idx] = event
                replaced = True
                break
        if not replaced:
            events.append(event)
            events.sort(
                key=lambda e: str(e.get("executed_at_utc") or e.get("minute_utc") or "")
            )
        if len(events) > 2000:
            del events[:-2000]
        return event

    def record_option_sell_event(
        self,
        symbol,
        executed_at,
        contract,
        qty=1,
        order_id=None,
        trigger_minute=None,
        reason=None,
        rsi=None,
        dry_run=False,
    ):
        """Record an executed sell order aligned to its exact UTC minute."""
        sym = str(symbol).strip().upper()
        if isinstance(executed_at, str):
            exec_dt = as_utc(
                datetime.fromisoformat(executed_at.strip().replace("Z", "+00:00"))
            )
        else:
            exec_dt = as_utc(executed_at or datetime.now(UTC))
        min_dt = minute_utc(exec_dt)

        trig_iso = None
        if isinstance(trigger_minute, datetime):
            trig_iso = minute_utc(trigger_minute).isoformat()
        elif isinstance(trigger_minute, str) and trigger_minute.strip():
            try:
                trig_dt = datetime.fromisoformat(
                    trigger_minute.strip().replace("Z", "+00:00")
                )
                trig_iso = (
                    minute_utc(trig_dt).isoformat()
                    if trig_dt.tzinfo is not None
                    else trigger_minute.strip()
                )
            except ValueError:
                trig_iso = trigger_minute.strip()

        clean_qty = (
            int(round(qty))
            if isinstance(qty, (int, float)) and abs(qty - round(qty)) < 1e-9
            else qty
        )
        event = {
            "symbol": sym,
            "minute_utc": min_dt.isoformat(),
            "executed_at_utc": exec_dt.isoformat(),
            "trigger_minute_utc": trig_iso,
            "contract": str(contract) if contract is not None else None,
            "qty": clean_qty,
            "order_id": str(order_id) if order_id is not None else None,
            "reason": reason,
            "rsi": round(float(rsi), 2) if rsi is not None else None,
            "dry_run": bool(dry_run),
            "parms_snapshot": _capture_active_trade_parms_snapshot(),
        }
        events = self.option_sell_events.setdefault(sym, [])
        oid = event.get("order_id")
        replaced = False
        for idx, existing in enumerate(events):
            if oid and existing.get("order_id") == oid:
                events[idx] = event
                replaced = True
                break
            if (
                not oid
                and not existing.get("order_id")
                and existing.get("minute_utc") == event.get("minute_utc")
                and existing.get("contract") == event.get("contract")
            ):
                events[idx] = event
                replaced = True
                break
        if not replaced:
            events.append(event)
            events.sort(
                key=lambda e: str(e.get("executed_at_utc") or e.get("minute_utc") or "")
            )
        if len(events) > 2000:
            del events[:-2000]
        return event

    def latest_option_contract(self, symbol, max_age_seconds=None):
        """Return cached collect_option_chain entry for symbol if fresh enough."""
        sym = str(symbol).strip().upper()
        entry = self.option_chain_cache.get(sym)
        if not entry:
            return None
        if max_age_seconds is not None:
            try:
                collected = datetime.fromisoformat(entry["collected_at_utc"])
                age = (datetime.now(UTC) - as_utc(collected)).total_seconds()
                if age > max_age_seconds:
                    return None
            except Exception:
                return None
        return entry

    def set_connected(self, provider, connected, at=None):
        if self.connected[provider] == connected:
            return
        at = as_utc(at or datetime.now(UTC))
        self.connected[provider] = connected
        if connected:
            start, _ = self.outages[provider][-1]
            self.outages[provider][-1] = (start, at)
        else:
            self.outages[provider].append((at, None))

    def submit(
        self,
        provider,
        symbol,
        timestamp,
        close,
        *,
        source,
        kind="bar",
        received_at=None,
        reported_rsi=None,
    ):
        if provider not in self.providers or symbol not in self.symbols:
            raise ValueError("Unconfigured provider or symbol")
        if kind not in {"bar", "tick", "webhook"}:
            raise ValueError("Unknown candidate kind")
        received_at = as_utc(received_at or datetime.now(UTC))
        event_time = as_utc(timestamp)
        minute = minute_utc(event_time)
        if kind != "tick" and minute != event_time:
            raise ValueError("Bar timestamps must identify the exact minute start")
        if event_time > received_at + timedelta(seconds=30):
            raise ValueError("Future event timestamp")
        if provider == "TRADINGVIEW":
            if not regular_session(minute):
                return False
        elif not session_allowed(minute):
            return False
        price = positive_price(close)
        if provider == "TRADINGVIEW" and kind != "webhook":
            raise ValueError("TradingView requires aligned webhook records")
        if reported_rsi is not None:
            if isinstance(reported_rsi, bool):
                raise ValueError("Invalid RSI")
            reported_rsi = float(reported_rsi)
            if not math.isfinite(reported_rsi) or not 0 <= reported_rsi <= 100:
                raise ValueError("Invalid RSI")
        warmup = minute < self.next_minute
        first_deadline = self.next_minute + MINUTE + self.delay
        deadline = first_deadline if warmup else minute + MINUTE + self.delay
        if (
            self.last_finalized is not None and minute <= self.last_finalized
        ) or received_at > deadline:
            self.late_counts[provider] += 1
            return False
        if kind == "webhook" and received_at < minute + MINUTE:
            raise ValueError("bar_closed=true cannot precede the minute end")
        if provider == "TRADINGVIEW" and warmup:
            return False
        # Retain extended/pre-market warmup bars leading into the next RTH open,
        # but reject ancient historical bars older than one prior session.
        if warmup and (self.next_minute - minute) > timedelta(days=5):
            return False
        key = (provider, symbol, minute)
        old = self.pending.get(key)
        priority = 3 if source == "REST_BACKFILL" else (1 if kind == "tick" else 2)
        old_priority = (
            (3 if old.source == "REST_BACKFILL" else (1 if old.kind == "tick" else 2))
            if old
            else -1
        )
        if old and (
            priority < old_priority
            or (priority == old_priority and event_time < old.event_time)
        ):
            return False
        self.pending[key] = MinuteCandidate(
            price, event_time, received_at, source, kind, reported_rsi
        )
        self.last_live_received_any = received_at
        self.last_live_received_by_symbol[symbol] = received_at
        return True

    def seed_history(self, provider, symbol, bars):
        """Warm a provider's RSI state with historical bars (startup only).

        Bars are applied oldest-first through the normal SessionRSI recursion
        with warmup=True, so they never emit observations or touch pending
        candidates. Only the local RSI state is affected; TradingView's
        webhook-reported values are never seeded.
        """
        if provider == "TRADINGVIEW" or (provider, symbol) not in self.trackers:
            return 0
        tracker = self.trackers[(provider, symbol)]
        applied = 0
        deduped_by_min = {}
        for bar in sorted(bars, key=lambda item: item.timestamp):
            deduped_by_min[normalized_time(bar.timestamp)] = bar
        sorted_bars = [deduped_by_min[k] for k in sorted(deduped_by_min.keys())]
        per_bar_metrics = {}
        for bar in sorted_bars:
            before = tracker.changes
            bar_ts = normalized_time(bar.timestamp)
            tracker.process_bar(bar, "WARMUP_BACKFILL", warmup=True)
            if tracker.changes != before or tracker.previous_close is not None:
                applied += 1
            snap = getattr(tracker, "_last_metrics", None)
            if snap is not None and snap.get("timestamp") == bar_ts:
                per_bar_metrics[bar_ts] = snap
        # Seed warmup kinematics history so initial live summaries & charts retain deep intraday/multi-session context
        if sorted_bars:
            history = self.kinematics_history.setdefault((provider, symbol), [])
            existing_by_min = {
                entry.get("minute"): idx_existing
                for idx_existing, entry in enumerate(history)
                if entry.get("minute") is not None
            }
            seed_slice = sorted_bars[-KINEMATICS_HISTORY_MAX_BARS:]
            seed_closes = [b.close for b in seed_slice]
            smoothed_seed = compute_smoothed_series(seed_closes)
            prev_sv = None
            prev_sa = None
            for idx, b in enumerate(seed_slice):
                b_ts = normalized_time(b.timestamp)
                m = per_bar_metrics.get(b_ts)
                sc = round(smoothed_seed[idx], 4)
                sv = round(sc - smoothed_seed[idx - 1], 4) if idx >= 1 else None
                sa = (
                    round(sv - prev_sv, 4)
                    if (sv is not None and prev_sv is not None)
                    else None
                )
                pv = (
                    m["price_velocity"]
                    if (m is not None and m.get("price_velocity") is not None)
                    else (
                        round(b.close - seed_slice[idx - 1].close, 4)
                        if idx >= 1
                        else None
                    )
                )
                pv_pct = m.get("price_velocity_pct") if m is not None else None
                pa = m.get("price_acceleration") if m is not None else None
                rv = m.get("rsi_velocity") if m is not None else None
                ra = m.get("rsi_acceleration") if m is not None else None
                if m is not None:
                    rsi_val = m.get("rsi")
                    rsi_changes = m.get("changes")
                elif idx == len(seed_slice) - 1:
                    rsi_val = (
                        tracker.latest["rsi"]
                        if tracker.latest is not None
                        else tracker.previous_rsi
                    )
                    rsi_changes = tracker.changes
                else:
                    rsi_val = None
                    rsi_changes = None
                reg = classify_kinematic_regime(
                    rv, ra, sv if sv is not None else pv, sa if sa is not None else pa
                )
                fc = compute_kinematic_forecast(
                    b.close,
                    sv if sv is not None else pv,
                    sa if sa is not None else pa,
                    rsi_val,
                    prev_velocity=prev_sv,
                    prev_acceleration=prev_sa,
                )
                b_min = minute_utc(b.timestamp)
                if b_min in existing_by_min and m is None:
                    prev_sv = sv
                    prev_sa = sa
                    continue
                seed_entry = {
                    "minute": b_min,
                    "timestamp": (
                        b.timestamp.isoformat()
                        if hasattr(b.timestamp, "isoformat")
                        else str(b.timestamp)
                    ),
                    "close": b.close,
                    "smoothed_close": sc,
                    "rsi": rsi_val,
                    "price_velocity": pv,
                    "price_velocity_pct": pv_pct,
                    "price_acceleration": pa,
                    "smoothed_velocity": sv,
                    "smoothed_acceleration": sa,
                    "rsi_velocity": rv,
                    "rsi_acceleration": ra,
                    "projected_price_next": fc["projected_price_next"],
                    "projected_delta_pct": fc["projected_delta_pct"],
                    "rsi_zone": fc["rsi_zone"],
                    "forecast_direction": fc["forecast_direction"],
                    "trading_action": fc["trading_action"],
                    "crossover_signal": fc["crossover_signal"],
                    "regime": reg,
                    "rsi_changes": rsi_changes,
                    "rsi_period": tracker.period,
                }
                if b_min in existing_by_min:
                    history[existing_by_min[b_min]] = seed_entry
                else:
                    existing_by_min[b_min] = len(history)
                    history.append(seed_entry)
                prev_sv = sv
                prev_sa = sa
            if len(history) > KINEMATICS_HISTORY_MAX_BARS:
                del history[:-KINEMATICS_HISTORY_MAX_BARS]
        logging.info(
            "RSI_WARMUP provider=%s symbol=%s bars=%d applied=%d changes=%d "
            "converged=%s",
            provider,
            symbol,
            len(bars),
            applied,
            tracker.changes,
            tracker.average_gain is not None,
        )
        return applied

    def _apply_warmup_candidate(self, provider, symbol, minute, candidate):
        tracker = self.trackers[(provider, symbol)]
        return tracker.process_bar(
            Bar(minute, candidate.close), candidate.source, warmup=True
        )

    def _apply(self, provider, symbol, minute, candidate, rsi_30d=None):
        tracker = self.trackers[(provider, symbol)]
        result = tracker.process_bar(
            Bar(minute, candidate.close), candidate.source, rsi_30d=rsi_30d
        )
        day = minute.astimezone(MARKET_TZ).date()
        count_key = (provider, symbol, day)
        self.counts[count_key] = self.counts.get(count_key, 0) + 1
        return result

    def _compute_rsi_30d(self, symbol, close, ref_dt=None):
        if close is None:
            return None
        tracker = getattr(self, "daily_rsi30_tracker", None)
        if tracker is None:
            return None
        try:
            return tracker.compute_live_rsi30(symbol, close, ref_dt=ref_dt)
        except Exception:
            return None

    def _symbol_record(self, provider, symbol, minute):
        key = (provider, symbol, minute)
        candidate = self.pending.pop(key, None)
        base = {"close": None, "rsi": None, "rsi_30d": None, "status": "missing"}
        curr_rsi_30d = (
            self._compute_rsi_30d(symbol, candidate.close, ref_dt=minute)
            if candidate is not None and candidate.close is not None
            else None
        )
        if provider != "TRADINGVIEW":
            tracker = self.trackers[(provider, symbol)]
            day = minute.astimezone(MARKET_TZ).date()
            if tracker.session_date != day:
                tracker.begin_session(day)
            opening, _ = session_bounds(day)
            # Apply pre-market/extended or earlier-today pending bars strictly in order
            # before evaluating the current RTH minute. Pre-open bars warm Wilder state
            # without inflating RTH observed_closes.
            warmup = sorted(
                other
                for other in self.pending
                if other[0] == provider
                and other[1] == symbol
                and other[2] < minute
                and (
                    RSI_SESSION_MODE == "extended"
                    or other[2].astimezone(MARKET_TZ).date() == day
                )
            )
            for other in warmup:
                w_cand = self.pending.pop(other)
                if other[2] < opening:
                    self._apply_warmup_candidate(provider, symbol, other[2], w_cand)
                else:
                    w_rsi30 = self._compute_rsi_30d(symbol, w_cand.close, ref_dt=other[2])
                    self._apply(provider, symbol, other[2], w_cand, rsi_30d=w_rsi30)
            observation = None
            if candidate:
                observation = self._apply(
                    provider, symbol, minute, candidate, rsi_30d=curr_rsi_30d
                )
            expected = int((minute - opening) / MINUTE) + 1
            observed = self.counts.get((provider, symbol, day), 0)
            base.update(
                {
                    "rsi_source": "local_session_rsi",
                    "rsi_session_mode": RSI_SESSION_MODE,
                    "rsi_converged": tracker.average_gain is not None,
                    "rsi_total_changes": tracker.changes,
                    "rsi_warmup_bars": tracker.warmup_bars,
                    "observed_closes": observed,
                    "expected_minutes": expected,
                    "missing_minutes": max(0, expected - observed),
                }
            )
            if observation:
                base["rsi"] = observation["rsi"]
            if curr_rsi_30d is not None:
                base["rsi_30d"] = curr_rsi_30d
            if candidate:
                base["status"] = "ok" if observation else "warming_up"
        elif candidate:
            signal = rsi_signal(candidate.reported_rsi)
            base.update(
                {
                    "rsi": candidate.reported_rsi,
                    "rsi_30d": curr_rsi_30d,
                    "rsi_source": "webhook_reported",
                    # BUY when rsi <= OPTION_CHAIN_RSI_LOW, SELL when
                    # rsi >= OPTION_CHAIN_RSI_HIGH, else null (neutral band).
                    "signal": signal,
                    "status": (
                        "ok"
                        if candidate.reported_rsi is not None
                        else "rsi_unavailable"
                    ),
                }
            )
        if candidate:
            base.update(
                {
                    "close": candidate.close,
                    "source": candidate.source,
                    "event_time_utc": candidate.event_time.isoformat(),
                    "received_at_utc": candidate.received_at.isoformat(),
                    "aggregation": (
                        "last_received_event"
                        if candidate.kind == "tick"
                        else "source_bar"
                    ),
                }
            )
            if candidate.kind == "tick":
                partial = self.started_at > minute or any(
                    start < minute + MINUTE and (end is None or end > minute)
                    for start, end in self.outages[provider]
                )
                base["partial"] = partial
                if partial:
                    base["status"] = "partial"

        # Compute 1-minute velocity, acceleration, and multi-period momentum metrics
        history = self.kinematics_history.setdefault((provider, symbol), [])
        curr_close = base.get("close")
        curr_rsi = base.get("rsi")

        price_velocity = None
        price_velocity_pct = None
        price_acceleration = None
        price_acceleration_pct = None
        rsi_velocity = None
        rsi_acceleration = None
        rsi_velocity_3m = None
        price_velocity_3m_pct = None
        regime = "neutral"

        if curr_close is not None:
            # Find the most recent history entry with a valid close
            prev_entry = next(
                (e for e in reversed(history) if e.get("close") is not None), None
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
                if (
                    price_velocity_pct is not None
                    and prev_entry.get("price_velocity_pct") is not None
                ):
                    price_acceleration_pct = round(
                        price_velocity_pct - prev_entry["price_velocity_pct"], 4
                    )

            valid_closes = [e for e in history[-16:] if e.get("close") is not None]
            if len(valid_closes) >= 3:
                c3m = valid_closes[-3]["close"]
                if c3m > 0:
                    price_velocity_3m_pct = round(((curr_close - c3m) / c3m) * 100.0, 4)

        if curr_rsi is not None:
            # Find the most recent history entry with a valid rsi
            prev_rsi_entry = next(
                (e for e in reversed(history) if e.get("rsi") is not None), None
            )
            if prev_rsi_entry is not None:
                prev_rsi = prev_rsi_entry["rsi"]
                rsi_velocity = round(curr_rsi - prev_rsi, 4)
                if prev_rsi_entry.get("rsi_velocity") is not None:
                    rsi_acceleration = round(
                        rsi_velocity - prev_rsi_entry["rsi_velocity"], 4
                    )

            valid_rsis = [e for e in history[-16:] if e.get("rsi") is not None]
            if len(valid_rsis) >= 3:
                r3m = valid_rsis[-3]["rsi"]
                rsi_velocity_3m = round(curr_rsi - r3m, 4)

        smoothed_close = None
        smoothed_velocity = None
        smoothed_acceleration = None
        if curr_close is not None:
            close_series = [
                e["close"] for e in history[-120:] if e.get("close") is not None
            ] + [curr_close]
            smoothed_vals = compute_smoothed_series(close_series)
            if smoothed_vals:
                smoothed_close = round(smoothed_vals[-1], 4)
                if len(smoothed_vals) >= 2:
                    smoothed_velocity = round(smoothed_vals[-1] - smoothed_vals[-2], 4)
                if len(smoothed_vals) >= 3:
                    prev_smoothed_vel = smoothed_vals[-2] - smoothed_vals[-3]
                    smoothed_acceleration = round(
                        smoothed_velocity - prev_smoothed_vel, 4
                    )

        prev_vel_for_cross = None
        prev_acc_for_cross = None
        if history:
            prev_hist = next(
                (
                    e
                    for e in reversed(history)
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

        active_pv = (
            smoothed_velocity if smoothed_velocity is not None else price_velocity
        )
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

        # Classify kinematics regime
        regime = classify_kinematic_regime(
            rsi_velocity,
            rsi_acceleration,
            active_pv,
            active_pa,
        )

        if curr_close is not None or curr_rsi is not None:
            history.append(
                {
                    "minute": minute,
                    "timestamp": (
                        minute.isoformat()
                        if hasattr(minute, "isoformat")
                        else str(minute)
                    ),
                    "close": curr_close,
                    "smoothed_close": smoothed_close,
                    "rsi": curr_rsi,
                    "rsi_30d": curr_rsi_30d,
                    "price_velocity": price_velocity,
                    "price_velocity_pct": price_velocity_pct,
                    "price_acceleration": price_acceleration,
                    "price_acceleration_pct": price_acceleration_pct,
                    "smoothed_velocity": smoothed_velocity,
                    "smoothed_acceleration": smoothed_acceleration,
                    "rsi_velocity": rsi_velocity,
                    "rsi_acceleration": rsi_acceleration,
                    "momentum_3m_pct": price_velocity_3m_pct,
                    "projected_price_next": forecast["projected_price_next"],
                    "projected_delta": forecast["projected_delta"],
                    "projected_delta_pct": forecast["projected_delta_pct"],
                    "rsi_zone": forecast["rsi_zone"],
                    "forecast_direction": forecast["forecast_direction"],
                    "trading_action": forecast["trading_action"],
                    "crossover_signal": forecast["crossover_signal"],
                    "regime": regime,
                    "rsi_changes": (
                        self.trackers[(provider, symbol)].changes
                        if provider != "TRADINGVIEW"
                        and (provider, symbol) in self.trackers
                        else None
                    ),
                    "rsi_period": (
                        self.trackers[(provider, symbol)].period
                        if provider != "TRADINGVIEW"
                        and (provider, symbol) in self.trackers
                        else None
                    ),
                }
            )
            if len(history) > KINEMATICS_HISTORY_MAX_BARS:
                del history[:-KINEMATICS_HISTORY_MAX_BARS]

        base.update(
            {
                "rsi_30d": curr_rsi_30d,
                "price_velocity": price_velocity,
                "price_velocity_pct": price_velocity_pct,
                "price_acceleration": price_acceleration,
                "smoothed_close": smoothed_close,
                "smoothed_velocity": smoothed_velocity,
                "smoothed_acceleration": smoothed_acceleration,
                "rsi_velocity": rsi_velocity,
                "rsi_acceleration": rsi_acceleration,
                "projected_price_next": forecast["projected_price_next"],
                "forecast_direction": forecast["forecast_direction"],
                "kinematics": {
                    "rsi_30d": curr_rsi_30d,
                    "price_velocity_1m": price_velocity,
                    "price_velocity_1m_pct": price_velocity_pct,
                    "price_acceleration_1m": price_acceleration,
                    "price_acceleration_1m_pct": price_acceleration_pct,
                    "smooth_method": KINEMATICS_SMOOTH_METHOD,
                    "smooth_period": KINEMATICS_SMOOTH_PERIOD,
                    "smoothed_close": smoothed_close,
                    "smoothed_velocity": smoothed_velocity,
                    "smoothed_acceleration": smoothed_acceleration,
                    "rsi_velocity_1m": rsi_velocity,
                    "rsi_acceleration_1m": rsi_acceleration,
                    "rsi_velocity_3m": rsi_velocity_3m,
                    "price_velocity_3m_pct": price_velocity_3m_pct,
                    "projected_price_next": forecast["projected_price_next"],
                    "projected_delta": forecast["projected_delta"],
                    "projected_delta_pct": forecast["projected_delta_pct"],
                    "rsi_zone": forecast["rsi_zone"],
                    "forecast_direction": forecast["forecast_direction"],
                    "trading_action": forecast["trading_action"],
                    "crossover_signal": forecast["crossover_signal"],
                    "regime": regime,
                },
            }
        )

        return base

    def _can_finalize_early(self, minute, now):
        """Return True when early finalization is enabled, the minimum settling
        floor after minute close has elapsed, at least one active connected
        provider applies to this minute, and every connected provider has a
        completed candidate for every configured symbol.

        For bar/webhook feeds (Alpaca, TradingView, Yahoo, etc.) a candidate
        with kind in {'bar', 'webhook'} proves closure. For streaming tick
        feeds (e.g., Tastytrade DXLink developing candles), either a post-close
        'bar' or a subsequent-minute (minute + 1m) tick/bar proves closure.
        """
        if not self.early_finalize_on_complete:
            return False
        if now < minute + MINUTE + self.early_finalize_min_delay:
            return False
        is_rth = regular_session(minute)
        required_providers = [
            p
            for p in self.providers
            if self.connected.get(p) and (p != "TRADINGVIEW" or is_rth)
        ]
        if not required_providers:
            return False
        next_min = minute + MINUTE
        for provider in required_providers:
            for symbol in self.symbols:
                cand = self.pending.get((provider, symbol, minute))
                if cand is None:
                    return False
                if cand.kind in {"bar", "webhook"}:
                    continue
                if (provider, symbol, next_min) not in self.pending:
                    return False
        return True

    def finalize_due(self, now=None):
        now = as_utc(now or datetime.now(UTC))
        emitted = 0
        while True:
            minute = self.next_minute
            due_by_deadline = now >= minute + MINUTE + self.delay
            due_by_early = (not due_by_deadline) and self._can_finalize_early(
                minute, now
            )
            if not due_by_deadline and not due_by_early:
                break
            local = minute.astimezone(MARKET_TZ)
            for provider in self.providers:
                symbols_data = {
                    symbol: self._symbol_record(provider, symbol, minute)
                    for symbol in self.symbols
                }

                # Compile kinematics summary across symbols for this provider
                kinematics_summary = {
                    "regimes": {
                        "accelerating_bullish": 0,
                        "decelerating_bullish": 0,
                        "accelerating_bearish": 0,
                        "decelerating_bearish": 0,
                        "neutral": 0,
                    },
                    "forecasts": {
                        "bearish_reversal": 0,
                        "bullish_reversal": 0,
                        "bullish_continuation": 0,
                        "bearish_continuation": 0,
                    },
                    "max_rsi_velocity": None,
                    "min_rsi_velocity": None,
                    "max_price_velocity_pct": None,
                    "min_price_velocity_pct": None,
                }
                for sym, rec in symbols_data.items():
                    k = rec.get("kinematics") or {}
                    r = k.get("regime")
                    if r in kinematics_summary["regimes"]:
                        kinematics_summary["regimes"][r] += 1
                    fc_dir = k.get("forecast_direction")
                    if fc_dir in kinematics_summary["forecasts"]:
                        kinematics_summary["forecasts"][fc_dir] += 1

                    rv = rec.get("rsi_velocity")
                    if rv is not None:
                        if (
                            kinematics_summary["max_rsi_velocity"] is None
                            or rv > kinematics_summary["max_rsi_velocity"]["value"]
                        ):
                            kinematics_summary["max_rsi_velocity"] = {
                                "symbol": sym,
                                "value": rv,
                            }
                        if (
                            kinematics_summary["min_rsi_velocity"] is None
                            or rv < kinematics_summary["min_rsi_velocity"]["value"]
                        ):
                            kinematics_summary["min_rsi_velocity"] = {
                                "symbol": sym,
                                "value": rv,
                            }

                    pv_pct = rec.get("price_velocity_pct")
                    if pv_pct is not None:
                        if (
                            kinematics_summary["max_price_velocity_pct"] is None
                            or pv_pct
                            > kinematics_summary["max_price_velocity_pct"]["value"]
                        ):
                            kinematics_summary["max_price_velocity_pct"] = {
                                "symbol": sym,
                                "value": pv_pct,
                            }
                        if (
                            kinematics_summary["min_price_velocity_pct"] is None
                            or pv_pct
                            < kinematics_summary["min_price_velocity_pct"]["value"]
                        ):
                            kinematics_summary["min_price_velocity_pct"] = {
                                "symbol": sym,
                                "value": pv_pct,
                            }

                record = {
                    "type": "MINUTE_SUMMARY",
                    "run_id": RUN_ID,
                    "provider": provider,
                    "minute_start_utc": minute.isoformat(),
                    "minute_start": local.isoformat(),
                    "minute_end_utc": (minute + MINUTE).isoformat(),
                    "deadline_utc": (minute + MINUTE + self.delay).isoformat(),
                    "emitted_at_utc": now.isoformat(),
                    "finalized_early": bool(due_by_early),
                    "connection_at_emission": (
                        "connected" if self.connected[provider] else "disconnected"
                    ),
                    "late_records_since_previous_summary": self.late_counts[provider],
                    "nasdaq_market": (
                        self.nasdaq_tracker.get_status()
                        if hasattr(self, "nasdaq_tracker") and self.nasdaq_tracker is not None
                        else None
                    ),
                    "rsi_30d_enabled": bool(RSI_30D_ENABLED),
                    "symbols": symbols_data,
                    "kinematics_summary": kinematics_summary,
                }
                self.emit(record)
                self.late_counts[provider] = 0
                emitted += 1
            if due_by_early:
                self.early_finalized_count += 1
            self.last_finalize_latency_seconds = round(
                max(0.0, (now - (minute + MINUTE)).total_seconds()), 2
            )
            self.last_finalized = minute
            if hasattr(self, "option_history") and self.option_history is not None:
                self.option_history.refresh_stock_prices_for_minute(minute)
            self.next_minute = next_session_minute(minute + MINUTE)
            # Discard pending records already at or before the just-finalized minute.
            next_day = self.next_minute.astimezone(MARKET_TZ).date()
            self.pending = {
                key: value for key, value in self.pending.items() if key[2] > minute
            }
            self.counts = {
                key: value for key, value in self.counts.items() if key[2] >= next_day
            }
            for provider in self.providers:
                self.outages[provider] = [
                    (a, b) for a, b in self.outages[provider] if b is None or b > minute
                ]
        if emitted > 0:
            self.notify_minute_finalized()
        return emitted

    async def run(self):
        self.attach_event_loop(asyncio.get_running_loop())
        while True:
            try:
                self.finalize_due()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logging.exception(
                    "MINUTE_COORDINATOR_FINALIZE_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
            await asyncio.sleep(0.25)


class ProviderRouter:
    def __init__(self, provider, symbols, credentials, coordinator):
        self.provider = provider
        self.symbols = tuple(symbols)
        self.credentials = credentials
        self.coordinator = coordinator
        self.trackers = {s: coordinator.trackers[(provider, s)] for s in self.symbols}
        self.logger = make_logger(provider, "_STREAM")
        self.history_lock = asyncio.Lock()
        self.history_requests = asyncio.Queue(maxsize=1000)
        self.recovery_pending = set()
        self.historical = None
        self.stream = None
        self._tt_access_cache = {}
        self._tt_quote_cache = None
        self._tt_token_lock = asyncio.Lock()
        self.session = None
        self._initial_warmup_done = False
        if provider == "ALPACA":
            self.historical = StockHistoricalDataClient(
                credentials["alpaca_key"], credentials["alpaca_secret"]
            )
            self.stream = StockDataStream(
                credentials["alpaca_key"], credentials["alpaca_secret"], feed=FEED
            )

    def enqueue(self, symbol, kind, value):
        if symbol not in self.symbols:
            return
        if kind == "recover":
            through = minute_utc(value)
            key = (symbol, through)
            if key not in self.recovery_pending:
                self.history_requests.put_nowait(key)
                self.recovery_pending.add(key)
        elif kind == "bar":
            self.coordinator.submit(
                self.provider,
                symbol,
                value.timestamp,
                value.close,
                source=f"{self.provider}_BAR",
            )
        elif kind == "tick":
            timestamp, price = value
            self.coordinator.submit(
                self.provider,
                symbol,
                timestamp,
                price,
                source=f"{self.provider}_WS_MINUTE",
                kind="tick",
            )
        else:
            raise ValueError(f"Unknown event kind: {kind!r}")

    async def run(self):
        """Run this provider and attach its identity to failures."""
        self.logger.info(
            "PROVIDER_START provider=%s symbols=%s",
            self.provider,
            self.symbols,
        )

        try:
            return await self._run()
        except asyncio.CancelledError:
            raise
        except FatalProviderError as exc:
            message = (
                f"provider={self.provider} "
                f"error_type=FatalProviderError detail={exc}"
            )
            self.logger.error("%s", message)
            raise FatalProviderError(message) from None
        except Exception as exc:
            message = f"provider={self.provider} " f"error_type={type(exc).__name__}"
            self.logger.error("%s", message)
            raise RuntimeError(message) from exc

    async def _run(self):
        timeout = aiohttp.ClientTimeout(total=30, connect=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            self.session = session
            # Ensure RSI state is warmed up before live streaming starts (skips if
            # main() already warmed this router and trackers are converged).
            needs_warmup = (not self._initial_warmup_done) or any(
                t.average_gain is None for t in self.trackers.values()
            )
            if needs_warmup and RSI_WARMUP_SESSIONS > 0:
                await self.warmup()
            collector = {
                "ALPACA": self.run_alpaca,
                "YAHOOFINANCE": self.run_yfinance,
                "TWELVEDATA": self.run_websocket,
                "TRADIER": self.run_websocket,
                "TASTYTRADE": self.run_tastytrade,
            }[self.provider]
            tasks = [
                asyncio.create_task(self.consume()),
                asyncio.create_task(collector()),
            ]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
                raise RuntimeError("Provider worker exited unexpectedly")
            finally:
                self.coordinator.set_connected(self.provider, False)
                self.session = None
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if self.stream is not None:
                    await self.stream.close()

    def alpaca_history(self, symbol, start, end):
        request = StockBarsRequest(
            symbol_or_symbols=symbol,
            timeframe=TimeFrame.Minute,
            start=start,
            end=end - timedelta(microseconds=1),
            feed=FEED,
            adjustment=Adjustment.RAW,
            sort=Sort.ASC,
        )
        response = self.historical.get_stock_bars(request)

        return [Bar(b.timestamp, b.close) for b in response.data.get(symbol, [])]

    def _yf_history(self, symbol, start, end):
        """Retrieve one-minute bars using timezone-aware datetime bounds."""
        start = normalized_time(start)
        end = normalized_time(end)

        if start >= end:
            return []

        df = yf.download(
            symbol,
            start=start,
            end=end,
            interval="1m",
            auto_adjust=False,
            prepost=(RSI_SESSION_MODE == "extended"),
            threads=False,
            progress=False,
            timeout=20,
        )

        if df is None or df.empty:
            self.logger.warning(
                "YAHOOFINANCE_NO_DATA symbol=%s start=%s end=%s",
                symbol,
                start.isoformat(),
                end.isoformat(),
            )
            return []

        # A single-symbol download can still have MultiIndex columns.
        if isinstance(df.columns, pd.MultiIndex):
            close_columns = [
                column
                for column in df.columns
                if any(str(part).strip().lower() == "close" for part in column)
            ]
        else:
            close_columns = [
                column
                for column in df.columns
                if str(column).strip().lower() == "close"
            ]

        if len(close_columns) != 1:
            raise ValueError(
                f"Yahoo Finance returned ambiguous or missing "
                f"Close columns for {symbol}"
            )

        closes = df[close_columns[0]]

        if not isinstance(closes, pd.Series):
            raise ValueError(f"Yahoo Finance Close data is not a Series for {symbol}")

        # Only accept minutes that have finished, including a grace period.
        watermark = datetime.now(MARKET_TZ) - timedelta(seconds=FINALIZE_GRACE_SECONDS)
        unique = {}

        for ts, raw_close in closes.items():
            if pd.isna(raw_close):
                continue

            timestamp = pd.Timestamp(ts)

            if timestamp.tzinfo is None:
                raise ValueError(
                    f"Yahoo Finance returned a timezone-naive "
                    f"intraday timestamp for {symbol}: {timestamp}"
                )

            timestamp = normalized_time(timestamp.to_pydatetime())

            if not start <= timestamp < end:
                continue

            if timestamp.second or timestamp.microsecond:
                raise ValueError(
                    f"Yahoo Finance returned a non-minute-aligned "
                    f"timestamp for {symbol}: {timestamp.isoformat()}"
                )

            if not session_allowed(timestamp):
                continue

            if timestamp + MINUTE > watermark:
                continue

            unique[timestamp] = Bar(
                timestamp=timestamp,
                close=positive_price(raw_close),
            )

        return [unique[timestamp] for timestamp in sorted(unique)]

    async def fetch_history(self, symbol, start, end):
        start, end = normalized_time(start), normalized_time(end)
        if self.provider == "ALPACA":
            return await asyncio.to_thread(
                self.alpaca_history,
                symbol,
                start,
                end,
            )

        if self.provider == "YAHOOFINANCE":
            return await asyncio.to_thread(
                self._yf_history,
                symbol,
                start,
                end,
            )

        if self.provider == "TWELVEDATA":
            payload = await request_json(
                self.session,
                "GET",
                "https://api.twelvedata.com/time_series",
                params={
                    "symbol": symbol,
                    "interval": "1min",
                    "order": "asc",
                    "timezone": "America/New_York",
                    "outputsize": 5000,
                    "start_date": start.strftime("%Y-%m-%d %H:%M:%S"),
                    "end_date": (end - timedelta(seconds=1)).strftime(
                        "%Y-%m-%d %H:%M:%S"
                    ),
                    "apikey": self.credentials["twelvedata_key"],
                },
            )

            if payload.get("status") == "error":
                raise FatalProviderError("Twelve Data historical API returned an error")

            rows = payload.get("values")

            if not isinstance(rows, list):
                raise ValueError("Twelve Data response missing values")

            return [Bar(parse_local(r["datetime"]), r["close"]) for r in rows]

        if self.provider == "TRADIER":
            payload = await request_json(
                self.session,
                "GET",
                "https://api.tradier.com/v1/markets/timesales",
                headers=self.tradier_headers(),
                params={
                    "symbol": symbol,
                    "interval": "1min",
                    "session_filter": (
                        "all" if RSI_SESSION_MODE == "extended" else "open"
                    ),
                    "start": start.strftime("%Y-%m-%d %H:%M"),
                    "end": end.strftime("%Y-%m-%d %H:%M"),
                },
            )

            if payload.get("errors"):
                safe_errors = sanitize_provider_event(
                    payload["errors"],
                    secrets=tuple(self.credentials.values()),
                )
                raise FatalProviderError(
                    "Tradier historical request failed: "
                    + json.dumps(safe_errors, default=str)
                )

            if "series" not in payload:
                raise ValueError("Tradier historical response missing series")

            series = payload["series"]

            if series is None:
                self.logger.warning(
                    "NO_HISTORY provider=TRADIER symbol=%s start=%s end=%s",
                    symbol,
                    start.isoformat(),
                    end.isoformat(),
                )
                return []

            if not isinstance(series, dict):
                raise ValueError("Tradier historical series must be an object")

            if "data" not in series:
                raise ValueError("Tradier historical response missing series.data")

            rows = series["data"]

            if rows is None:
                return []

            if isinstance(rows, dict):
                rows = [rows]

            if not isinstance(rows, list):
                raise ValueError("Tradier historical series.data must be a list")

            bars = []

            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError("Tradier historical bar must be an object")

                if row.get("timestamp") is not None:
                    epoch = float(row["timestamp"])

                    if not math.isfinite(epoch):
                        raise ValueError("Invalid Tradier historical timestamp")

                    timestamp = datetime.fromtimestamp(
                        epoch,
                        tz=MARKET_TZ,
                    )
                else:
                    timestamp = parse_local(row["time"])

                bars.append(
                    Bar(
                        timestamp=timestamp,
                        close=positive_price(row["close"]),
                    )
                )

            return bars

        if self.provider == "TASTYTRADE":
            grouped = await self._dxlink_fetch_candles_batch([symbol], start, end)
            return grouped.get(symbol, [])

        raise ValueError(f"Unsupported historical provider: {self.provider}")

    def prior_sessions(self):
        """Return the last RSI_WARMUP_SESSIONS completed NYSE sessions.

        Each entry is (date, (open_utc, close_utc)), ordered oldest first.
        Today's session is never included: its minutes are covered by the live
        streams and the existing same-session recovery path.
        """
        if RSI_WARMUP_SESSIONS <= 0:
            return []
        sessions = []
        day = datetime.now(MARKET_TZ).date() - timedelta(days=1)
        # A generous scan window handles holidays and weekends.
        for _ in range(RSI_WARMUP_SESSIONS * 5 + 10):
            if len(sessions) >= RSI_WARMUP_SESSIONS:
                break
            bounds = session_bounds(day)
            if bounds is not None:
                sessions.append((day, bounds))
            day -= timedelta(days=1)
        return list(reversed(sessions))

    async def warmup(self):
        """Seed each symbol's RSI state with continuous prior + pre-market/pre-start 1m closes.

        Pulls bars continuously from `oldest_start` (RSI_WARMUP_SESSIONS back) right
        up to `min(now_minute, coordinator.report_start)` so local_session_rsi is
        already converged and synced with extended/regular session history before
        the first minute finalizes.
        """
        sessions = self.prior_sessions()
        if not sessions:
            self._initial_warmup_done = True
            return

        oldest_day, (oldest_rth_open, _oldest_rth_close) = sessions[0]
        if RSI_SESSION_MODE == "extended":
            ext = extended_bounds(oldest_day)
            oldest_start = ext[0] if ext is not None else oldest_rth_open
        else:
            oldest_start = oldest_rth_open

        now_utc = minute_utc(datetime.now(UTC))
        report_start = getattr(self.coordinator, "report_start", None)
        seed_end = (
            min(now_utc, as_utc(report_start)) if report_start is not None else now_utc
        )
        if seed_end <= oldest_start:
            seed_end = sessions[-1][1][1]

        # Yahoo Finance 1-minute endpoints reject lookbacks > ~7 calendar days.
        fetch_start = oldest_start
        if self.provider == "YAHOOFINANCE":
            yf_floor = datetime.now(UTC) - timedelta(days=6, hours=20)
            if fetch_start < yf_floor:
                fetch_start = minute_utc(yf_floor)

        owns_session = self.session is None and self.provider in {
            "TASTYTRADE",
            "TWELVEDATA",
            "TRADIER",
        }
        temp_session = None
        if owns_session:
            timeout = aiohttp.ClientTimeout(total=30, connect=10)
            temp_session = aiohttp.ClientSession(timeout=timeout)
            self.session = temp_session

        try:
            if self.provider == "TASTYTRADE":
                grouped = {}
                sym_list = list(self.symbols)
                chunk_size = 10
                for start_idx in range(0, len(sym_list), chunk_size):
                    chunk = sym_list[start_idx : start_idx + chunk_size]
                    chunk_res = None
                    for attempt in range(2):
                        try:
                            async with self.history_lock:
                                chunk_res = await self._dxlink_fetch_candles_batch(
                                    chunk,
                                    fetch_start,
                                    seed_end,
                                    idle_timeout=4.0,
                                    overall_timeout=max(30.0, len(chunk) * 3.5),
                                )
                            break
                        except FatalProviderError:
                            raise
                        except Exception as exc:
                            if attempt == 0:
                                await asyncio.sleep(1.0)
                                continue
                            self.logger.warning(
                                "RSI_WARMUP_SKIP provider=%s symbols=%s error_type=%s",
                                self.provider,
                                ",".join(chunk),
                                type(exc).__name__,
                            )
                    if isinstance(chunk_res, dict):
                        grouped.update(chunk_res)
                for symbol in self.symbols:
                    bars = [
                        b
                        for b in grouped.get(symbol, [])
                        if fetch_start <= as_utc(b.timestamp) < seed_end
                        and session_allowed(b.timestamp)
                    ]
                    applied_total = (
                        self.coordinator.seed_history(self.provider, symbol, bars)
                        if bars
                        else 0
                    )
                    last_bar_str = (
                        bars[-1].timestamp.astimezone(MARKET_TZ).strftime("%Y-%m-%d %H:%M ET")
                        if bars
                        else "none"
                    )
                    self.logger.info(
                        "RSI_WARMUP_DONE provider=%s symbol=%s mode=%s sessions=%d bars_applied=%d last_bar=%s",
                        self.provider,
                        symbol,
                        RSI_SESSION_MODE,
                        len(sessions),
                        applied_total,
                        last_bar_str,
                    )
                self._initial_warmup_done = True
                return

            for symbol in self.symbols:
                bars = []
                fetched_ok = False
                for attempt in range(2):
                    try:
                        async with self.history_lock:
                            bars = await self.fetch_history(
                                symbol, fetch_start, seed_end
                            )
                        fetched_ok = True
                        break
                    except FatalProviderError:
                        raise
                    except Exception as exc:
                        if attempt == 0:
                            await asyncio.sleep(1.0)
                            continue
                        self.logger.warning(
                            "RSI_WARMUP_SKIP provider=%s symbol=%s error_type=%s",
                            self.provider,
                            symbol,
                            type(exc).__name__,
                        )
                if not fetched_ok:
                    continue
                valid_bars = [
                    b
                    for b in (bars or [])
                    if fetch_start <= as_utc(b.timestamp) < seed_end
                    and session_allowed(b.timestamp)
                ]
                applied_total = (
                    self.coordinator.seed_history(self.provider, symbol, valid_bars)
                    if valid_bars
                    else 0
                )
                last_bar_str = (
                    valid_bars[-1].timestamp.astimezone(MARKET_TZ).strftime("%Y-%m-%d %H:%M ET")
                    if valid_bars
                    else "none"
                )
                feed_tag = (
                    f" feed={'sip' if FEED == DataFeed.SIP else 'iex'}"
                    if self.provider == "ALPACA"
                    else ""
                )
                self.logger.info(
                    "RSI_WARMUP_DONE provider=%s%s symbol=%s mode=%s sessions=%d bars_applied=%d last_bar=%s",
                    self.provider,
                    feed_tag,
                    symbol,
                    RSI_SESSION_MODE,
                    len(sessions),
                    applied_total,
                    last_bar_str,
                )
            self._initial_warmup_done = True
        finally:
            if temp_session is not None:
                self.session = None
                await temp_session.close()

    async def recover(self, symbol, through):
        through = minute_utc(through)
        day = through.astimezone(MARKET_TZ).date()
        bounds = session_bounds(day)
        if bounds is None:
            return
        rth_open, closing = bounds
        if RSI_SESSION_MODE == "extended":
            ext = extended_bounds(day)
            session_start = ext[0] if ext is not None else rth_open
            tracker = self.trackers.get(symbol)
            last_ts = (
                as_utc(tracker.last_timestamp)
                if (tracker and tracker.last_timestamp)
                else None
            )
            start = (
                max(session_start, last_ts + MINUTE)
                if (last_ts is not None and last_ts.astimezone(MARKET_TZ).date() == day)
                else session_start
            )
            end = min(through, closing, minute_utc(datetime.now(UTC)))
        else:
            start = rth_open
            end = min(through, closing, minute_utc(datetime.now(UTC)))
        if self.coordinator.last_finalized is not None:
            start = max(start, self.coordinator.last_finalized + MINUTE)
        if start >= end:
            return
        async with self.history_lock:
            bars = await self.fetch_history(symbol, start, end)
        accepted = 0
        for bar in sorted(bars, key=lambda item: item.timestamp):
            timestamp = as_utc(bar.timestamp)
            if start <= timestamp < end and session_allowed(timestamp):
                accepted += self.coordinator.submit(
                    self.provider, symbol, timestamp, bar.close, source="REST_BACKFILL"
                )
        self.logger.info(
            "BACKFILL symbol=%s received=%d accepted=%d start=%s end=%s",
            symbol,
            len(bars),
            accepted,
            start.isoformat(),
            end.isoformat(),
        )

    async def consume(self):
        """Serialized recovery worker; streaming events bypass this queue."""
        while True:
            symbol, through = await self.history_requests.get()
            try:
                await self.recover(symbol, through)
            except FatalProviderError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(
                    "RECOVERY_FAILED symbol=%s error_type=%s",
                    symbol,
                    type(exc).__name__,
                )
            finally:
                self.recovery_pending.discard((symbol, through))
                self.history_requests.task_done()

    async def accept_bar(self, symbol, bar, source):
        return self.coordinator.submit(
            self.provider, symbol, bar.timestamp, bar.close, source=source
        )

    async def run_alpaca(self):
        async def callback(bar):
            if bar.symbol not in self.symbols:
                return
            self.coordinator.set_connected(self.provider, True)
            self.enqueue(bar.symbol, "bar", Bar(bar.timestamp, bar.close))

        async def bootstrap():
            for symbol in self.symbols:
                self.enqueue(symbol, "recover", datetime.now(UTC))

            orig_subscribe_all = getattr(self.stream, "_subscribe_all", None)
            if callable(orig_subscribe_all):

                async def _wrapped_subscribe_all(*args, **kwargs):
                    res = await orig_subscribe_all(*args, **kwargs)
                    self.coordinator.set_connected(self.provider, True)
                    return res

                self.stream._subscribe_all = _wrapped_subscribe_all

            async def watch_connection():
                # StockDataStream._run_forever() keeps the WebSocket open internally,
                # whereas callback(bar) only fires when a live 1m bar trades. Track
                # underlying WebSocket state so ALPACA reports ONLINE outside market
                # hours / before the first bar as well as OFFLINE on disconnects.
                while True:
                    ws = getattr(self.stream, "_ws", None)
                    state = getattr(ws, "state", None) if ws is not None else None
                    state_name = (
                        getattr(state, "name", str(state or "")).upper()
                        if state is not None
                        else ""
                    )
                    ws_closed = (
                        ws is None
                        or bool(getattr(ws, "closed", False))
                        or state_name in {"CLOSED", "CLOSING"}
                    )
                    if not ws_closed and getattr(self.stream, "_running", True):
                        self.coordinator.set_connected(self.provider, True)
                    elif self.coordinator.connected.get(self.provider):
                        self.coordinator.set_connected(self.provider, False)
                    await asyncio.sleep(1.0)

            watcher = asyncio.create_task(watch_connection())
            try:
                await self.stream._run_forever()
            finally:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)
                self.coordinator.set_connected(self.provider, False)

        self.stream.subscribe_bars(callback, *self.symbols)
        # Corrections received before the common deadline replace the candidate.
        subscribe_updates = getattr(self.stream, "subscribe_updated_bars", None)
        if subscribe_updates is not None:
            subscribe_updates(callback, *self.symbols)
        await bootstrap()

    async def run_yfinance(self):
        for symbol in self.symbols:
            self.enqueue(symbol, "recover", datetime.now(UTC))
        self.logger.info("POLLING_STARTED symbols=%s", self.symbols)
        while True:
            # A full cycle takes request time plus the configured polling pause.
            for symbol in self.symbols:
                try:
                    now = datetime.now(UTC)
                    async with self.history_lock:
                        bars = await self.fetch_history(
                            symbol, now - timedelta(minutes=5), now
                        )
                    self.coordinator.set_connected(self.provider, True)
                    for bar in bars:
                        self.enqueue(symbol, "bar", bar)
                except asyncio.CancelledError:
                    raise
                except FatalProviderError:
                    raise
                except Exception as exc:
                    self.coordinator.set_connected(self.provider, False)
                    self.logger.warning(
                        "YAHOOFINANCE_POLL_ERROR symbol=%s error_type=%s",
                        symbol,
                        type(exc).__name__,
                    )
            await asyncio.sleep(YAHOO_POLL_SECONDS)

    def tradier_headers(self):
        return {
            "Authorization": (f"Bearer {self.credentials['tradier_token']}"),
            "Accept": "application/json",
        }

    async def td_heartbeat(self, websocket):
        while True:
            await asyncio.sleep(10)
            await websocket.send_json({"action": "heartbeat"})

    async def run_websocket(self):
        delay = 1

        while True:
            heartbeat = None

            try:
                if self.provider == "TWELVEDATA":
                    url = "wss://ws.twelvedata.com/v1/quotes/price"
                    params = {"apikey": self.credentials["twelvedata_key"]}
                    subscription = {
                        "action": "subscribe",
                        "params": {"symbols": ",".join(self.symbols)},
                    }
                else:
                    payload = await request_json(
                        self.session,
                        "POST",
                        "https://api.tradier.com/v1/markets/events/session",
                        headers=self.tradier_headers(),
                    )
                    stream = payload.get("stream", {})
                    session_id = stream.get("sessionid")

                    if not session_id:
                        raise FatalProviderError(
                            "Tradier returned no streaming session ID"
                        )

                    url = "wss://ws.tradier.com/v1/markets/events"
                    params = None
                    subscription = {
                        "symbols": self.symbols,
                        "filter": ["trade"],
                        "sessionid": session_id,
                        "linebreak": True,
                        "validOnly": True,
                    }

                async with self.session.ws_connect(
                    url,
                    params=params,
                    heartbeat=20,
                ) as websocket:
                    await websocket.send_json(subscription)
                    self.coordinator.set_connected(self.provider, True)
                    cutoff = datetime.now(MARKET_TZ)

                    for symbol in self.symbols:
                        self.enqueue(symbol, "recover", cutoff)

                    self.logger.info(
                        "CONNECTED symbols=%s " "partial_connection_minute=true",
                        self.symbols,
                    )

                    if self.provider == "TWELVEDATA":
                        heartbeat = asyncio.create_task(self.td_heartbeat(websocket))

                    async for message in websocket:
                        if message.type == aiohttp.WSMsgType.ERROR:
                            raise ConnectionError("Websocket transport failed")

                        if message.type != aiohttp.WSMsgType.TEXT:
                            continue

                        for line in message.data.splitlines():
                            if not line.strip():
                                continue

                            try:
                                event = json.loads(line)
                            except json.JSONDecodeError:
                                self.logger.warning("INVALID_JSON")
                                continue

                            self.handle_event(event)

                    delay = 1
                    self.logger.warning("DISCONNECTED; recovering on reconnect")
            except asyncio.CancelledError:
                raise
            except aiohttp.WSServerHandshakeError as exc:
                if exc.status in {401, 403}:
                    raise FatalProviderError(
                        f"Websocket HTTP {exc.status}: "
                        "authentication/access rejected"
                    ) from None
            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
                ConnectionError,
            ) as exc:
                self.logger.warning(
                    "WS_RETRY error_type=%s",
                    type(exc).__name__,
                )
            finally:
                self.coordinator.set_connected(self.provider, False)
                if heartbeat is not None:
                    heartbeat.cancel()
                    await asyncio.gather(
                        heartbeat,
                        return_exceptions=True,
                    )

            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

    def handle_event(self, event):
        if not isinstance(event, dict):
            self.logger.warning("INVALID_EVENT non_object=true")
            return
        is_tick = (
            event.get("event") == "price"
            if self.provider == "TWELVEDATA"
            else event.get("type") == "trade"
        )
        if not is_tick:
            safe = sanitize_provider_event(
                event, secrets=tuple(self.credentials.values())
            )
            details = json.dumps(safe, separators=(",", ":"), default=str)
            event_type = str(event.get("event", event.get("type", ""))).lower()
            status = str(event.get("status", "")).lower()
            code = event.get("code")
            is_error = (
                event_type == "error"
                or status in {"error", "failed", "failure"}
                or (isinstance(code, int) and code >= 400)
            )
            self.logger.log(
                logging.ERROR if is_error else logging.INFO,
                "WS_CONTROL provider=%s payload=%s",
                self.provider,
                details,
            )
            if is_error:
                raise FatalProviderError(f"WebSocket rejected request: {details}")
            return
        symbol = str(event.get("symbol", "")).upper()
        if symbol not in self.symbols:
            return
        try:
            raw = event["timestamp"] if self.provider == "TWELVEDATA" else event["date"]
            epoch = float(raw) / (1 if self.provider == "TWELVEDATA" else 1000)
            if not math.isfinite(epoch):
                raise ValueError("Nonfinite timestamp")
            timestamp = datetime.fromtimestamp(epoch, UTC)
            price = positive_price(event["price"])
            self.enqueue(symbol, "tick", (timestamp, price))
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            self.logger.warning("INVALID_TICK symbol=%s", symbol)

    def _tastytrade_env_config(self, env="prod"):
        env_key = "sandbox" if str(env).strip().lower() == "sandbox" else "prod"
        if env_key == "sandbox":
            return {
                "env": "sandbox",
                "base_url": TASTYTRADE_SANDBOX_BASE_URL,
                "client_id": TastytradeClient._clean_credential(
                    self.credentials.get("tastytrade_sandbox_client_id", "")
                ),
                "client_secret": TastytradeClient._clean_credential(
                    self.credentials.get("tastytrade_sandbox_client_secret", "")
                ),
                "refresh_token": TastytradeClient._clean_credential(
                    self.credentials.get("tastytrade_sandbox_refresh_token", "")
                ),
            }
        return {
            "env": "prod",
            "base_url": TASTYTRADE_PROD_BASE_URL,
            "client_id": TastytradeClient._clean_credential(
                self.credentials.get("tastytrade_prod_client_id", "")
            ),
            "client_secret": TastytradeClient._clean_credential(
                self.credentials.get("tastytrade_prod_client_secret", "")
            ),
            "refresh_token": TastytradeClient._clean_credential(
                self.credentials.get("tastytrade_prod_refresh_token", "")
            ),
        }

    async def _tastytrade_get_access_token(self, env="prod", force_refresh=False):
        """Exchange OAuth2 refresh_token for a 15-minute access token (prod or sandbox)."""
        cfg = self._tastytrade_env_config(env)
        env_key = cfg["env"]
        if not cfg["client_secret"] or not cfg["refresh_token"]:
            raise FatalProviderError(
                f"Tastytrade {env_key} client_secret/refresh_token not configured"
            )
        async with self._tt_token_lock:
            now_mono = time.monotonic()
            cached = self._tt_access_cache.get(env_key)
            if (
                not force_refresh
                and cached
                and cached.get("token")
                and now_mono < cached.get("expires_at", 0) - 60.0
            ):
                return cached["token"]

            body = {
                "grant_type": "refresh_token",
                "refresh_token": cfg["refresh_token"],
                "client_secret": cfg["client_secret"],
            }
            if cfg["client_id"]:
                body["client_id"] = cfg["client_id"]

            headers = {
                "User-Agent": TASTYTRADE_USER_AGENT,
                "Accept": "application/json",
                "Content-Type": "application/json",
            }
            url = f"{cfg['base_url']}/oauth/token"
            for attempt in range(4):
                try:
                    async with self.session.post(
                        url, headers=headers, json=body
                    ) as resp:
                        text = await resp.text()
                        if resp.status in {401, 403}:
                            raise FatalProviderError(
                                f"Tastytrade {env_key} OAuth HTTP {resp.status}: access rejected"
                            )
                        if resp.status == 400:
                            lower = text.lower()
                            if (
                                "invalid_grant" in lower
                                or "invalid_client" in lower
                                or "unauthorized" in lower
                            ):
                                raise FatalProviderError(
                                    f"Tastytrade {env_key} OAuth rejected (invalid credentials/grant)"
                                )
                            raise RuntimeError(f"Tastytrade OAuth HTTP 400")
                        if resp.status == 429 or resp.status >= 500:
                            if attempt == 3:
                                raise RuntimeError(
                                    f"Tastytrade OAuth HTTP {resp.status}"
                                )
                            await asyncio.sleep(2**attempt)
                            continue
                        if resp.status >= 400:
                            raise RuntimeError(f"Tastytrade OAuth HTTP {resp.status}")
                        data = json.loads(text)
                        break
                except (aiohttp.ClientConnectionError, asyncio.TimeoutError):
                    if attempt == 3:
                        raise RuntimeError(
                            "Tastytrade OAuth network retries exhausted"
                        ) from None
                    await asyncio.sleep(2**attempt)

            token = data.get("access_token") if isinstance(data, dict) else None
            if not isinstance(token, str) or not token.strip():
                raise FatalProviderError(
                    "Tastytrade OAuth response missing access_token"
                )
            expires_in = float(data.get("expires_in", 900) or 900)
            token = token.strip()
            self._tt_access_cache[env_key] = {
                "token": token,
                "expires_at": time.monotonic() + max(120.0, expires_in),
            }
            return token

    async def _tastytrade_get_quote_token(self, force_refresh=False):
        """Fetch production DXLink quote token + URL via GET /api-quote-tokens."""
        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._tt_quote_cache
            and now_mono < self._tt_quote_cache.get("expires_at", 0)
        ):
            return self._tt_quote_cache["dxlink_url"], self._tt_quote_cache["token"]

        for retry_auth in (False, True):
            access_token = await self._tastytrade_get_access_token(
                env="prod", force_refresh=(force_refresh or retry_auth)
            )
            url = f"{TASTYTRADE_PROD_BASE_URL}/api-quote-tokens"
            headers = {
                "Authorization": f"Bearer {access_token}",
                "User-Agent": TASTYTRADE_USER_AGENT,
                "Accept": "application/json",
            }
            try:
                payload = await request_json(self.session, "GET", url, headers=headers)
            except FatalProviderError:
                if not retry_auth:
                    continue
                raise
            data = payload.get("data", payload) if isinstance(payload, dict) else {}
            if not isinstance(data, dict):
                raise RuntimeError("Tastytrade /api-quote-tokens invalid payload")
            quote_token = str(data.get("token") or "").strip()
            dxlink_url = str(
                data.get("dxlink-url") or data.get("dxlink_url") or ""
            ).strip()
            if not quote_token or not dxlink_url:
                raise RuntimeError(
                    "Tastytrade /api-quote-tokens missing dxlink-url or token"
                )
            # Tokens last 24h; proactively refresh after 20h.
            self._tt_quote_cache = {
                "token": quote_token,
                "dxlink_url": dxlink_url,
                "expires_at": time.monotonic() + 20 * 3600.0,
            }
            return dxlink_url, quote_token

        raise FatalProviderError("Tastytrade /api-quote-tokens authentication rejected")

    @staticmethod
    def _dxlink_parse_candle_data(data, field_order=None):
        """Parse DXLink FEED_DATA payload (COMPACT or FULL) into list of (symbol, ts_ms, close, flags)."""
        order = list(field_order or ("eventSymbol", "time", "close", "eventFlags"))
        results = []

        def _extract_dict(obj):
            if not isinstance(obj, dict):
                return None
            ev_sym = obj.get("eventSymbol") or obj.get("symbol")
            raw_time = obj.get("time")
            raw_close = obj.get("close")
            raw_flags = obj.get("eventFlags", 0)
            if ev_sym is None or raw_time is None:
                return None
            return (str(ev_sym), raw_time, raw_close, raw_flags)

        def _extract_row(row_vals):
            if not isinstance(row_vals, (list, tuple)) or len(row_vals) < len(order):
                return None
            mapping = {field: row_vals[idx] for idx, field in enumerate(order)}
            return _extract_dict(mapping)

        if not isinstance(data, list):
            return results

        if data and all(isinstance(item, dict) for item in data):
            for item in data:
                ev_type = str(item.get("eventType") or "Candle")
                if ev_type != "Candle":
                    continue
                parsed = _extract_dict(item)
                if parsed:
                    results.append(parsed)
            return results

        idx = 0
        n = len(data)
        while idx < n:
            head = data[idx]
            if isinstance(head, str):
                ev_name = head
                idx += 1
                while idx < n and not isinstance(data[idx], str):
                    chunk = data[idx]
                    idx += 1
                    if ev_name != "Candle" or not isinstance(chunk, list) or not chunk:
                        continue
                    if isinstance(chunk[0], list):
                        for sub in chunk:
                            parsed = _extract_row(sub)
                            if parsed:
                                results.append(parsed)
                    elif isinstance(chunk[0], dict):
                        for sub in chunk:
                            parsed = _extract_dict(sub)
                            if parsed:
                                results.append(parsed)
                    else:
                        step = len(order)
                        if step > 0:
                            for pos in range(0, len(chunk) - step + 1, step):
                                parsed = _extract_row(chunk[pos : pos + step])
                                if parsed:
                                    results.append(parsed)
                continue
            elif isinstance(head, dict):
                if str(head.get("eventType") or "Candle") == "Candle":
                    parsed = _extract_dict(head)
                    if parsed:
                        results.append(parsed)
            idx += 1

        return results

    @staticmethod
    def _dxlink_normalize_candle(raw_sym, raw_time, raw_close, raw_flags):
        """Return (base_symbol, candle_minute_utc, close_float, flags_int) or (base_symbol, None, None, flags_int)."""
        base_sym = str(raw_sym or "").split("{", 1)[0].strip().upper()
        try:
            flags = int(raw_flags or 0) if not isinstance(raw_flags, bool) else 0
        except (TypeError, ValueError):
            flags = 0

        # 0x02 = REMOVE_EVENT in dxFeed IndexedEvent bitmask
        if flags & 0x02:
            return base_sym, None, None, flags
        if raw_close is None or isinstance(raw_close, bool):
            return base_sym, None, None, flags
        try:
            price = positive_price(raw_close)
            epoch_ms = float(raw_time)
            if not math.isfinite(epoch_ms) or epoch_ms <= 0:
                return base_sym, None, None, flags
            dt = minute_utc(datetime.fromtimestamp(epoch_ms / 1000.0, UTC))
            return base_sym, dt, price, flags
        except (TypeError, ValueError, OverflowError, OSError):
            return base_sym, None, None, flags

    async def _dxlink_keepalive(self, ws):
        while True:
            await asyncio.sleep(25.0)
            await ws.send_json({"type": "KEEPALIVE", "channel": 0})

    async def _dxlink_fetch_candles_batch(
        self, symbols, start, end, idle_timeout=3.5, overall_timeout=30.0
    ):
        """Dedicated aiohttp DXLink #1 client for historical 1m Candle snapshots (warmup/recovery)."""
        start_utc = as_utc(start)
        end_utc = as_utc(end)
        target_syms = [str(s).strip().upper() for s in symbols if str(s).strip()]
        out = {s: {} for s in target_syms}
        if not target_syms or start_utc >= end_utc:
            return {s: [] for s in target_syms}

        start_ms = int(start_utc.timestamp() * 1000)
        dxlink_url, quote_token = await self._tastytrade_get_quote_token()
        field_order = ["eventSymbol", "time", "close", "eventFlags"]
        completed_syms = set()
        target_set = set(target_syms)
        deadline = time.monotonic() + float(overall_timeout)
        last_activity = time.monotonic()

        async with self.session.ws_connect(
            dxlink_url, heartbeat=20, max_msg_size=16 * 1024 * 1024
        ) as ws:
            await ws.send_json(
                {
                    "type": "SETUP",
                    "channel": 0,
                    "version": "0.1-DXF-JS/0.3.0",
                    "keepaliveTimeout": 60,
                    "acceptKeepaliveTimeout": 60,
                }
            )
            channel_opened = False
            subscribed = False

            while time.monotonic() < deadline:
                wait_for = min(
                    float(idle_timeout), max(0.05, deadline - time.monotonic())
                )
                try:
                    msg = await ws.receive(timeout=wait_for)
                except asyncio.TimeoutError:
                    if (
                        subscribed
                        and (time.monotonic() - last_activity) >= idle_timeout
                    ):
                        break
                    continue

                if msg.type in {
                    aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSED,
                    aiohttp.WSMsgType.ERROR,
                }:
                    break
                if msg.type != aiohttp.WSMsgType.TEXT:
                    continue

                try:
                    frame = json.loads(msg.data)
                except json.JSONDecodeError:
                    continue
                if not isinstance(frame, dict):
                    continue

                ftype = str(frame.get("type") or "").upper()
                if ftype == "AUTH_STATE":
                    state = str(frame.get("state") or "").upper()
                    if state == "UNAUTHORIZED":
                        await ws.send_json(
                            {"type": "AUTH", "channel": 0, "token": quote_token}
                        )
                    elif state == "AUTHORIZED" and not channel_opened:
                        await ws.send_json(
                            {
                                "type": "CHANNEL_REQUEST",
                                "channel": 1,
                                "service": "FEED",
                                "parameters": {"contract": "AUTO"},
                            }
                        )
                elif ftype == "CHANNEL_OPENED" and frame.get("channel") == 1:
                    channel_opened = True
                    await ws.send_json(
                        {
                            "type": "FEED_SETUP",
                            "channel": 1,
                            "acceptAggregationPeriod": 0.0,
                            "acceptDataFormat": "COMPACT",
                            "acceptEventFields": {
                                "Candle": ["eventSymbol", "time", "close", "eventFlags"]
                            },
                        }
                    )
                    await ws.send_json(
                        {
                            "type": "FEED_SUBSCRIPTION",
                            "channel": 1,
                            "add": [
                                {
                                    "type": "Candle",
                                    "symbol": f"{sym}{{=1m}}",
                                    "fromTime": start_ms,
                                }
                                for sym in target_syms
                            ],
                        }
                    )
                    subscribed = True
                    last_activity = time.monotonic()
                elif ftype == "FEED_CONFIG" and frame.get("channel") == 1:
                    ev_fields = frame.get("eventFields") or {}
                    if isinstance(ev_fields, dict) and isinstance(
                        ev_fields.get("Candle"), list
                    ):
                        field_order = list(ev_fields["Candle"])
                elif ftype == "ERROR":
                    err_msg = str(frame.get("message") or frame.get("error") or "")
                    if (
                        "token" in err_msg.lower()
                        or "auth" in err_msg.lower()
                        or "unauth" in err_msg.lower()
                    ):
                        self._tt_quote_cache = None
                    raise RuntimeError(f"DXLink history error: {err_msg[:120]}")
                elif ftype == "FEED_DATA" and frame.get("channel") == 1:
                    last_activity = time.monotonic()
                    events = self._dxlink_parse_candle_data(
                        frame.get("data"), field_order
                    )
                    for raw_sym, raw_time, raw_close, raw_flags in events:
                        base_sym, dt, price, flags = self._dxlink_normalize_candle(
                            raw_sym, raw_time, raw_close, raw_flags
                        )
                        if base_sym not in target_set:
                            continue
                        if dt is not None and price is not None:
                            if start_utc <= dt < end_utc and session_allowed(dt):
                                out[base_sym][dt] = price
                        # 0x08 = SNAPSHOT_END, 0x10 = SNAPSHOT_SNIP
                        if flags & 0x18:
                            completed_syms.add(base_sym)
                    if completed_syms >= target_set:
                        break

        missing_end = sorted(target_set - completed_syms)
        if missing_end:
            self.logger.warning(
                "DXLINK_HISTORY_INCOMPLETE completed=%d/%d missing_snapshot_end=%s",
                len(completed_syms),
                len(target_set),
                ",".join(missing_end[:10]),
            )

        return {
            sym: [Bar(ts, px) for ts, px in sorted(candles.items())]
            for sym, candles in out.items()
        }

    async def run_tastytrade(self):
        """Dedicated aiohttp DXLink #2 persistent client streaming live Candle{=1m} closes."""
        delay = 1
        force_quote_refresh = False

        while True:
            keepalive_task = None
            try:
                dxlink_url, quote_token = await self._tastytrade_get_quote_token(
                    force_refresh=force_quote_refresh
                )
                force_quote_refresh = False
                field_order = ["eventSymbol", "time", "close", "eventFlags"]
                token_started_at = time.monotonic()

                async with self.session.ws_connect(
                    dxlink_url, heartbeat=20, max_msg_size=16 * 1024 * 1024
                ) as ws:
                    await ws.send_json(
                        {
                            "type": "SETUP",
                            "channel": 0,
                            "version": "0.1-DXF-JS/0.3.0",
                            "keepaliveTimeout": 60,
                            "acceptKeepaliveTimeout": 60,
                        }
                    )
                    keepalive_task = asyncio.create_task(self._dxlink_keepalive(ws))
                    channel_opened = False

                    async for message in ws:
                        if message.type == aiohttp.WSMsgType.ERROR:
                            raise ConnectionError(
                                "Tastytrade DXLink WebSocket transport failed"
                            )
                        if message.type != aiohttp.WSMsgType.TEXT:
                            continue

                        for line in message.data.splitlines():
                            if not line.strip():
                                continue
                            try:
                                frame = json.loads(line)
                            except json.JSONDecodeError:
                                self.logger.warning("INVALID_JSON")
                                continue
                            if not isinstance(frame, dict):
                                continue

                            ftype = str(frame.get("type") or "").upper()
                            if ftype == "AUTH_STATE":
                                state = str(frame.get("state") or "").upper()
                                if state == "UNAUTHORIZED":
                                    await ws.send_json(
                                        {
                                            "type": "AUTH",
                                            "channel": 0,
                                            "token": quote_token,
                                        }
                                    )
                                elif state == "AUTHORIZED" and not channel_opened:
                                    await ws.send_json(
                                        {
                                            "type": "CHANNEL_REQUEST",
                                            "channel": 1,
                                            "service": "FEED",
                                            "parameters": {"contract": "AUTO"},
                                        }
                                    )
                            elif (
                                ftype == "CHANNEL_OPENED" and frame.get("channel") == 1
                            ):
                                channel_opened = True
                                self.coordinator.set_connected(self.provider, True)
                                now_utc = datetime.now(UTC)
                                for symbol in self.symbols:
                                    self.enqueue(symbol, "recover", now_utc)
                                recent_floor = minute_utc(now_utc) - timedelta(
                                    minutes=2
                                )
                                if self.coordinator.last_finalized is not None:
                                    recent_floor = max(
                                        recent_floor,
                                        self.coordinator.last_finalized + MINUTE,
                                    )
                                from_ms = int(recent_floor.timestamp() * 1000)
                                await ws.send_json(
                                    {
                                        "type": "FEED_SETUP",
                                        "channel": 1,
                                        "acceptAggregationPeriod": 1.0,
                                        "acceptDataFormat": "COMPACT",
                                        "acceptEventFields": {
                                            "Candle": [
                                                "eventSymbol",
                                                "time",
                                                "close",
                                                "eventFlags",
                                            ]
                                        },
                                    }
                                )
                                await ws.send_json(
                                    {
                                        "type": "FEED_SUBSCRIPTION",
                                        "channel": 1,
                                        "add": [
                                            {
                                                "type": "Candle",
                                                "symbol": f"{sym}{{=1m}}",
                                                "fromTime": from_ms,
                                            }
                                            for sym in self.symbols
                                        ],
                                    }
                                )
                                self.logger.info(
                                    "CONNECTED provider=%s env=prod symbols=%s from_utc=%s",
                                    self.provider,
                                    self.symbols,
                                    recent_floor.isoformat(),
                                )
                            elif ftype == "FEED_CONFIG" and frame.get("channel") == 1:
                                ev_fields = frame.get("eventFields") or {}
                                if isinstance(ev_fields, dict) and isinstance(
                                    ev_fields.get("Candle"), list
                                ):
                                    field_order = list(ev_fields["Candle"])
                            elif ftype == "FEED_DATA" and frame.get("channel") == 1:
                                events = self._dxlink_parse_candle_data(
                                    frame.get("data"), field_order
                                )
                                for raw_sym, raw_time, raw_close, raw_flags in events:
                                    base_sym, dt, price, _flags = (
                                        self._dxlink_normalize_candle(
                                            raw_sym, raw_time, raw_close, raw_flags
                                        )
                                    )
                                    if (
                                        base_sym not in self.symbols
                                        or dt is None
                                        or price is None
                                    ):
                                        continue
                                    if (
                                        self.coordinator.last_finalized is not None
                                        and dt <= self.coordinator.last_finalized
                                    ):
                                        continue
                                    now_bar_utc = datetime.now(UTC)
                                    if now_bar_utc < dt + MINUTE:
                                        # Developing intra-minute candle: submit as 'tick' so the
                                        # pending close tracks live 1s updates up to :59 without
                                        # hijacking the dashboard row into a permanent PENDING preview.
                                        tick_ts = max(
                                            dt,
                                            min(
                                                now_bar_utc,
                                                dt + timedelta(seconds=59, microseconds=999999),
                                            ),
                                        )
                                        self.enqueue(base_sym, "tick", (tick_ts, price))
                                    else:
                                        self.enqueue(base_sym, "bar", Bar(dt, price))
                                delay = 1
                            elif ftype == "ERROR":
                                safe = sanitize_provider_event(
                                    frame, secrets=tuple(self.credentials.values())
                                )
                                details = json.dumps(
                                    safe, separators=(",", ":"), default=str
                                )
                                self.logger.warning(
                                    "WS_CONTROL provider=%s payload=%s",
                                    self.provider,
                                    details,
                                )
                                err_lower = str(
                                    frame.get("message") or frame.get("error") or ""
                                ).lower()
                                if (
                                    "token" in err_lower
                                    or "auth" in err_lower
                                    or "unauth" in err_lower
                                ):
                                    force_quote_refresh = True
                                    self._tt_quote_cache = None
                                    raise ConnectionError("DXLink quote token rejected")
                            elif ftype == "KEEPALIVE":
                                continue

                        # Rotate DXLink session cleanly before the 24h quote token expires
                        if time.monotonic() - token_started_at >= 19 * 3600.0:
                            force_quote_refresh = True
                            break

                    self.logger.warning("DISCONNECTED; recovering on reconnect")
            except asyncio.CancelledError:
                raise
            except aiohttp.WSServerHandshakeError as exc:
                if exc.status in {401, 403}:
                    force_quote_refresh = True
                    self._tt_quote_cache = None
                    self.logger.warning(
                        "TASTYTRADE_WS_AUTH_RETRY status=%s", exc.status
                    )
                else:
                    self.logger.warning(
                        "WS_RETRY error_type=%s status=%s",
                        type(exc).__name__,
                        exc.status,
                    )
            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
                ConnectionError,
                RuntimeError,
            ) as exc:
                self.logger.warning(
                    "WS_RETRY provider=%s error_type=%s detail=%s",
                    self.provider,
                    type(exc).__name__,
                    str(exc)[:120],
                )
            finally:
                self.coordinator.set_connected(self.provider, False)
                if keepalive_task is not None:
                    keepalive_task.cancel()
                    await asyncio.gather(keepalive_task, return_exceptions=True)

            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


# INI parsing, sanitization, provider priority, _apply_ini_feature_settings,
# load_settings, and webhook/option config defaults live in lib/multistream/config.py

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
        else OPTION_SELL_DYNAMIC_RULES_MODE
    ) or "off"
    static_ts_act = float(
        sp.get("trailing_activation_pct", OPTION_SELL_TRAILING_ACTIVATION_PCT) or 0.0
    )
    static_ts_dd = float(
        sp.get("trailing_drawdown_pct", OPTION_SELL_TRAILING_DRAWDOWN_PCT) or 0.0
    )
    static_ts_req_v = bool(
        sp.get(
            "trailing_require_negative_velocity",
            OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY,
        )
    )
    static_sl_pct = float(sp.get("stop_loss_pct", OPTION_SELL_STOP_LOSS_PCT) or 0.0)
    static_sl_hard = float(
        sp.get("stop_loss_hard_pct", OPTION_SELL_STOP_LOSS_HARD_PCT) or 0.0
    )
    static_sl_mins = int(
        sp.get("stop_loss_consecutive_minutes", OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES)
        or 5
    )
    static_min_hold = int(
        sp.get("min_hold_minutes", OPTION_SELL_MIN_HOLD_MINUTES) or 0
    )

    tiers = OPTION_SELL_DYNAMIC_RATCHET_TIERS or ((5.0, 4.0), (10.0, 3.0), (20.0, 2.0))
    be_act_pct = float(OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT or 0.0)
    be_floor_pct = 0.5
    vol_adapt_on = bool(OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED)
    min_samples = max(2, int(OPTION_SELL_DYNAMIC_MIN_SAMPLES or 3))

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
    sl_enabled = bool(sp.get("stop_loss_enabled", OPTION_SELL_STOP_LOSS_ENABLED))
    sl_mins = max(
        1,
        int(sp.get("stop_loss_consecutive_minutes", OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES) or 5),
    )
    sl_req_kin = bool(sp.get("stop_loss_require_kinematics", OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS))
    min_hold = max(0, int(sp.get("min_hold_minutes", OPTION_SELL_MIN_HOLD_MINUTES) or 0))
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

def _normalize_tv_timeframe(raw_tf):
    if raw_tf is None:
        return "1m"
    tf = str(raw_tf).strip().lower()
    if tf in {"1m", "1", "1min", "1t"}:
        return "1m"
    return None


def _parse_tv_bar_start(raw_time, now):
    timestamp = None
    if isinstance(raw_time, (int, float)) and not isinstance(raw_time, bool):
        if math.isfinite(raw_time) and raw_time > 0:
            epoch_sec = float(raw_time) / (1000.0 if raw_time > 1e11 else 1.0)
            timestamp = minute_utc(datetime.fromtimestamp(epoch_sec, UTC))
    elif isinstance(raw_time, str) and raw_time.strip() and len(raw_time) <= 100:
        try:
            parsed = as_utc(
                datetime.fromisoformat(raw_time.strip().replace("Z", "+00:00"))
            )
            timestamp = minute_utc(parsed)
        except (TypeError, ValueError, OverflowError):
            timestamp = None

    if timestamp is None:
        raise ValueError(
            "bar_start must be a timezone-aware ISO-8601 minute-start string or Unix timestamp"
        )
    if (now + timedelta(seconds=5)) < timestamp:
        raise ValueError("bar_start cannot be in the future")
    if not regular_session(timestamp):
        raise ValueError("bar_start must identify a completed regular-session minute")
    return timestamp


def _validate_tradingview_item(
    item,
    allowed_symbols,
    now,
    *,
    default_timestamp=None,
    default_timeframe="1m",
    default_bar_closed=True,
):
    if not isinstance(item, dict):
        raise ValueError("Each symbol item must be a JSON object")

    raw_ticker = (
        item.get("ticker")
        if "ticker" in item
        else (item.get("symbol") if "symbol" in item else item.get("sym"))
    )
    if (
        not isinstance(raw_ticker, str)
        or not raw_ticker.strip()
        or len(raw_ticker) > 100
    ):
        raise ValueError("ticker must be a nonempty string of at most 100 characters")
    ticker = raw_ticker.strip().upper()
    if ticker in allowed_symbols:
        symbol = ticker
    else:
        base_ticker = ticker.rsplit(":", 1)[-1].strip()
        if base_ticker in allowed_symbols:
            symbol = base_ticker
        elif base_ticker.endswith(".US") and base_ticker[:-3] in allowed_symbols:
            symbol = base_ticker[:-3]
        else:
            symbol = base_ticker
    if symbol not in allowed_symbols:
        return None, symbol  # Unconfigured symbol; caller records as skipped

    raw_price = item.get("price") if "price" in item else item.get("close")
    try:
        price = positive_price(raw_price)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{symbol}: price must be finite and positive") from None

    raw_rsi = item.get("rsi_value") if "rsi_value" in item else item.get("rsi")
    if raw_rsi is None or raw_rsi == "" or raw_rsi == "N/A":
        rsi = None
    else:
        try:
            if isinstance(raw_rsi, bool):
                raise ValueError()
            rsi = float(raw_rsi)
            if not math.isfinite(rsi) or not 0 <= rsi <= 100:
                raise ValueError()
        except (TypeError, ValueError, OverflowError):
            raise ValueError(
                f"{symbol}: rsi_value must be between 0 and 100, or omitted"
            ) from None

    norm_tf = _normalize_tv_timeframe(item.get("timeframe", default_timeframe))
    if norm_tf != "1m":
        raise ValueError(f'{symbol}: timeframe must be "1m" or "1"')

    bar_closed = item.get("bar_closed", default_bar_closed)
    if isinstance(bar_closed, str):
        bar_closed = bar_closed.strip().lower() == "true"
    if bar_closed is not True:
        raise ValueError(f"{symbol}: bar_closed must be JSON true")

    raw_time = (
        item.get("bar_start")
        if item.get("bar_start") is not None
        else (
            item.get("timestamp")
            if item.get("timestamp") is not None
            else item.get("time")
        )
    )
    if raw_time is not None:
        timestamp = _parse_tv_bar_start(raw_time, now)
    elif default_timestamp is not None:
        timestamp = default_timestamp
    else:
        timestamp = minute_utc(now) - MINUTE
        if not regular_session(timestamp):
            raise ValueError(
                f"{symbol}: missing bar_start timestamp outside regular session"
            )

    return (
        {
            "symbol": symbol,
            "ticker": ticker,
            "price": price,
            "rsi_value": rsi,
            "signal": item.get("signal"),
            "event_time": timestamp.isoformat(),
            "received_at": now.isoformat(),
            "timeframe": "1m",
            "bar_closed": True,
        },
        None,
    )


def validate_tradingview_payload(payload, allowed_symbols):
    """Parse and validate TradingView 1-minute webhook payloads (batch or single-symbol).

    Accepts consolidated batch payloads:
      {
        "event": "rsi_batch",
        "timeframe": "1m",
        "bar_start": "2026-11-15T14:30:00Z",
        "bar_closed": true,
        "count": 21,
        "data": [
          {"ticker": "NASDAQ:NVDA", "rsi_value": 54.32, "price": 142.50, "signal": "neutral"},
          ...
        ]
      }
    Also accepts single-symbol Watchlist/Chart Alert JSON objects
    ({"ticker": "NASDAQ:NVDA", "rsi_value": ..., "price": ..., ...}), top-level
    arrays, or "symbols" / "items" / "records" / "bars" lists or symbol-keyed dicts.
    """
    now = datetime.now(UTC)

    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            raise ValueError("JSON payload must be a batch or symbol object") from None

    if isinstance(payload, dict) and isinstance(payload.get("payload"), dict):
        if not any(
            k in payload for k in ("data", "symbols", "items", "ticker", "symbol")
        ):
            payload = payload["payload"]

    if isinstance(payload, list):
        raw_items = payload
        envelope = {}
    elif isinstance(payload, dict):
        envelope = payload
        raw_items = None
        for key in ("data", "symbols", "items", "records", "bars"):
            if key in payload:
                candidate = payload[key]
                if isinstance(candidate, dict):
                    raw_items = [
                        {"ticker": k, **v} if isinstance(v, dict) else v
                        for k, v in candidate.items()
                    ]
                else:
                    raw_items = candidate
                break
        if raw_items is None and (
            "ticker" in payload or "symbol" in payload or "sym" in payload
        ):
            raw_items = [payload]
        if raw_items is None:
            raise ValueError(
                'Payload must be a single symbol object (with "ticker"/"symbol") '
                'or a batch object containing a "data" (or "symbols") array'
            )
    else:
        raise ValueError("JSON payload must be a batch or symbol object")

    if not isinstance(raw_items, list) or len(raw_items) == 0:
        raise ValueError("Batch payload symbol list must be a non-empty JSON array")

    default_timeframe = _normalize_tv_timeframe(envelope.get("timeframe", "1m"))
    if default_timeframe != "1m":
        raise ValueError('Batch timeframe must be "1m" or "1"')

    default_bar_closed = envelope.get("bar_closed", True)
    if isinstance(default_bar_closed, str):
        default_bar_closed = default_bar_closed.strip().lower() == "true"
    if default_bar_closed is not True:
        raise ValueError("Batch bar_closed must be JSON true")

    default_timestamp = None
    raw_env_time = (
        envelope.get("bar_start")
        if envelope.get("bar_start") is not None
        else (
            envelope.get("timestamp")
            if envelope.get("timestamp") is not None
            else envelope.get("time")
        )
    )
    if raw_env_time is not None:
        default_timestamp = _parse_tv_bar_start(raw_env_time, now)

    events = []
    skipped = []
    errors = []

    for idx, item in enumerate(raw_items):
        try:
            event, skipped_sym = _validate_tradingview_item(
                item,
                allowed_symbols,
                now,
                default_timestamp=default_timestamp,
                default_timeframe=default_timeframe,
                default_bar_closed=default_bar_closed,
            )
            if skipped_sym is not None:
                skipped.append(skipped_sym)
            elif event is not None:
                events.append(event)
        except ValueError as exc:
            errors.append(f"item[{idx}]: {exc}")

    if not events:
        if errors:
            raise ValueError("; ".join(errors[:5]))
        if skipped:
            raise ValueError(
                f"None of the submitted tickers match configured target_symbols: {', '.join(skipped[:10])}"
            )
        raise ValueError("No valid symbol records in batch payload")

    return {
        "events": events,
        "skipped": skipped,
        "errors": errors,
        "bar_start": (
            default_timestamp.isoformat()
            if default_timestamp is not None
            else events[0]["event_time"]
        ),
    }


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


class TradingviewProvider:
    def __init__(
        self,
        symbols,
        coordinator,
        host=None,
        port=None,
        credentials=None,
        option_client=None,
    ):
        import queue
        import threading

        eff_host = WEBHOOK_HOST if host is None else host
        eff_port = int(WEBHOOK_PORT if port is None else port)
        if not WEBHOOK_TOKEN and eff_host not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("Set WEBHOOK_TOKEN before binding a non-loopback host")
        self.provider = "TRADINGVIEW"
        self.symbols = set(symbols)
        self.coordinator = coordinator
        self.host, self.port = eff_host, eff_port
        self.credentials = dict(credentials or {})
        self.option_client = option_client
        self.option_chain_lock = asyncio.Lock()
        self.option_chain_scheduled = set()
        self.queue = queue.Queue(maxsize=WEBHOOK_QUEUE_LIMIT)
        self.stop = threading.Event()
        self.server = None
        self.thread = None
        self.thread_error = None
        self.logger = make_logger(self.provider, "_STREAM")
        self.latest = {}
        self.stats_lock = threading.Lock()
        self.stats = {
            "requests_total": 0,
            "events_queued": 0,
            "rejected_count": 0,
            "last_webhook_utc": None,
            "last_received_symbols": [],
            "last_skipped_symbols": [],
            "last_error": None,
        }
        self.app = self.create_app()

    def get_stats(self):
        with self.stats_lock:
            return {
                "requests_total": self.stats["requests_total"],
                "events_queued": self.stats["events_queued"],
                "rejected_count": self.stats["rejected_count"],
                "last_webhook_utc": self.stats["last_webhook_utc"],
                "last_received_symbols": list(self.stats["last_received_symbols"]),
                "last_skipped_symbols": list(self.stats["last_skipped_symbols"]),
                "last_error": self.stats["last_error"],
                "latest_symbols": sorted(list(self.latest.keys())),
            }

    def _record_stat_error(self, message):
        with self.stats_lock:
            self.stats["rejected_count"] += 1
            self.stats["last_error"] = str(message)[:160]

    def create_app(self):
        from flask import Flask, request, jsonify

        app = Flask("tradingview_webhook")
        app.config["MAX_CONTENT_LENGTH"] = WEBHOOK_MAX_BYTES

        @app.errorhandler(413)
        def too_large(_error):
            return (
                jsonify(
                    status="error",
                    message="Payload too large",
                ),
                413,
            )

        @app.get("/")
        def index():
            host_ip = request.host.split(":")[0]
            scheme = (
                "https"
                if (
                    request.is_secure
                    or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
                )
                else "http"
            )
            dashboard_url = f"{scheme}://{host_ip}:{DASHBOARD_PORT}/"
            tv_stats = self.get_stats()
            html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>TradingView Webhook Gateway</title>
    <meta http-equiv="refresh" content="2; url={dashboard_url}">
    <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen flex items-center justify-center p-6 antialiased">
    <div class="max-w-md w-full bg-slate-900/90 border border-slate-800 rounded-2xl p-8 text-center shadow-2xl backdrop-blur">
        <div class="w-14 h-14 bg-indigo-500/20 text-indigo-400 border border-indigo-500/30 rounded-2xl flex items-center justify-center mx-auto mb-4 text-2xl font-black">
            K
        </div>
        <h1 class="text-xl font-bold mb-2">TradingView Webhook Gateway</h1>
        <p class="text-xs text-slate-400 leading-relaxed mb-4">
            Webhook ingestion active on port {self.port} (<code class="text-indigo-300">/webhook</code>).<br>
            Requests: <strong>{tv_stats['requests_total']}</strong> &bull; Events queued: <strong>{tv_stats['events_queued']}</strong><br>
            Redirecting to the <strong>RSI & Price Kinematics Dashboard</strong> on port {DASHBOARD_PORT}...
        </p>
        <a href="{dashboard_url}" class="inline-flex items-center gap-2 px-5 py-2.5 bg-indigo-600 hover:bg-indigo-500 text-white font-medium rounded-xl text-sm transition shadow-lg shadow-indigo-600/30">
            Open Kinematics Dashboard &rarr;
        </a>
    </div>
</body>
</html>"""
            return html, 200, {"Content-Type": "text/html"}

        @app.get("/health")
        def health():
            return jsonify(status="ok", provider=self.provider, **self.get_stats()), 200

        @app.post("/webhook")
        def receive():
            import traceback

            with self.stats_lock:
                self.stats["requests_total"] += 1
                self.stats["last_webhook_utc"] = datetime.now(UTC).isoformat()

            payload = request.get_json(force=True, silent=True)
            if payload is None:
                raw_text = request.get_data(as_text=True) or ""
                if raw_text.strip():
                    try:
                        payload = json.loads(raw_text.strip().lstrip("\ufeff"))
                    except Exception:
                        payload = None

            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except Exception:
                    payload = None

            if not isinstance(payload, (dict, list)):
                self._record_stat_error("JSON payload must be a batch or symbol object")
                return (
                    jsonify(
                        status="error",
                        message="JSON payload must be a batch or symbol object",
                    ),
                    400,
                )

            if WEBHOOK_TOKEN:
                supplied = request.headers.get("X-Webhook-Token")
                if supplied is None and isinstance(payload, dict):
                    supplied = payload.get("webhook_token", "")
                if not isinstance(supplied, str) or not hmac.compare_digest(
                    supplied.encode("utf-8"), WEBHOOK_TOKEN.encode("utf-8")
                ):
                    self._record_stat_error("Unauthorized (invalid webhook token)")
                    return jsonify(status="error", message="Unauthorized"), 401

            try:
                parsed = validate_tradingview_payload(
                    payload,
                    self.symbols,
                )
                events = parsed.get("events") or []
                skipped = parsed.get("skipped") or []
                errors = parsed.get("errors") or []

                if not events:
                    self._record_stat_error(
                        "Batch payload yielded no valid symbol events"
                    )
                    return (
                        jsonify(
                            status="error",
                            message="Batch payload yielded no valid symbol events",
                        ),
                        400,
                    )

                queued_symbols = []
                for event in events:
                    self.queue.put_nowait(event)
                    queued_symbols.append(event["symbol"])

                with self.stats_lock:
                    self.stats["events_queued"] += len(queued_symbols)
                    self.stats["last_received_symbols"] = list(queued_symbols[:50])
                    if skipped:
                        self.stats["last_skipped_symbols"] = list(
                            dict.fromkeys(skipped)
                        )[:30]
                    self.stats["last_error"] = "; ".join(errors[:3]) if errors else None

                if skipped:
                    self.logger.warning(
                        "WEBHOOK_BATCH_SKIPPED symbols=%s reason=not_in_target_symbols",
                        ",".join(skipped),
                    )
                if errors:
                    self.logger.warning(
                        "WEBHOOK_BATCH_PARTIAL_ERRORS count=%d details=%s",
                        len(errors),
                        "; ".join(errors[:5]),
                    )

                self.logger.info(
                    "WEBHOOK_BATCH_RECEIVED queued=%d skipped=%d errors=%d bar_start=%s",
                    len(queued_symbols),
                    len(skipped),
                    len(errors),
                    parsed.get("bar_start"),
                )

                return (
                    jsonify(
                        status="queued",
                        provider=self.provider,
                        event="rsi_batch",
                        queued_count=len(queued_symbols),
                        received=queued_symbols,
                        skipped=skipped,
                        errors=errors,
                    ),
                    200,
                )

            except ValueError as exc:
                self._record_stat_error(str(exc))
                payload_keys = (
                    list(payload.keys())[:12]
                    if isinstance(payload, dict)
                    else f"len={len(payload)}"
                )
                self.logger.warning(
                    "WEBHOOK_VALIDATION_FAILED reason=%s payload_keys=%s",
                    exc,
                    payload_keys,
                )
                print(f"[VALIDATION FAILED]: {exc} (keys={payload_keys})")
                return jsonify(status="error", message=str(exc)), 400

            except queue.Full:
                self._record_stat_error("Receiver busy; alert not queued")
                return (
                    jsonify(status="error", message="Receiver busy; alert not queued"),
                    503,
                )

            except Exception as exc:
                self._record_stat_error(f"Internal error: {type(exc).__name__}")
                # This block captures exactly what line crashed inside your processing pipeline
                print(
                    "\n=================== CRITICAL SERVER TRACEBACK (500) ==================="
                )
                traceback.print_exc()
                print(
                    "=======================================================================\n"
                )
                return (
                    jsonify(status="error", message="Internal Server Processing Error"),
                    500,
                )

        return app

    def serve(self):
        try:
            while not self.stop.is_set():
                self.server.handle_request()
        except Exception as exc:
            self.thread_error = type(exc).__name__
        finally:
            self.server.server_close()

    def record(self, event):
        accepted = self.coordinator.submit(
            self.provider,
            event["symbol"],
            datetime.fromisoformat(event["event_time"]),
            event["price"],
            source="TRADINGVIEW_WEBHOOK",
            kind="webhook",
            # Use event-loop acceptance time for the strict deadline. The original
            # HTTP receipt time remains in the diagnostic event, not the snapshot.
            reported_rsi=event["rsi_value"],
        )
        self.latest[event["symbol"]] = {**event, "accepted_for_summary": accepted}
        self.logger.debug(
            "WEBHOOK_ACCEPTED symbol=%s accepted=%s", event["symbol"], accepted
        )

    def schedule_option_chain(self, event):
        """Queue option-chain collection on a BUY or SELL RSI signal.

        rsi <= OPTION_CHAIN_RSI_LOW is the BUY signal (oversold);
        rsi >= OPTION_CHAIN_RSI_HIGH is the SELL signal (overbought).
        Called on the event loop right after record(); collection itself runs
        as a background task so a slow Alpaca call never blocks the webhook
        drain loop. Only one collection runs at a time per provider.
        """
        rsi = event.get("rsi_value")
        if rsi is None:
            return
        signal = rsi_signal(rsi)
        if signal is None:
            return
        symbol = event["symbol"]
        self.logger.info(
            "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
            self.provider,
            symbol,
            rsi,
            signal.upper(),
        )
        # Also surface the signal on the console/root multiStreamRSI log.
        logging.info(
            "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
            self.provider,
            symbol,
            rsi,
            signal.upper(),
        )
        chain_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        if chain_prov == "tastytrade":
            if (
                not self.credentials.get("tastytrade_prod_client_secret")
                or not self.credentials.get("tastytrade_prod_refresh_token")
            ) and not isinstance(self.option_client, TastytradeClient):
                self.logger.warning(
                    "OPTION_CHAIN_SKIPPED provider=tastytrade signal=%s symbol=%s rsi=%.4f reason=missing_tastytrade_prod_credentials",
                    signal.upper(),
                    symbol,
                    rsi,
                )
                return
        elif not self.credentials.get("alpaca_key") or not self.credentials.get(
            "alpaca_secret"
        ):
            self.logger.warning(
                "OPTION_CHAIN_SKIPPED provider=alpaca signal=%s symbol=%s rsi=%.4f reason=missing_alpaca_credentials",
                signal.upper(),
                symbol,
                rsi,
            )
            return
        if self.option_client is None:
            self.logger.warning(
                "OPTION_CHAIN_SKIPPED provider=%s signal=%s symbol=%s rsi=%.4f reason=no_option_client",
                chain_prov,
                signal.upper(),
                symbol,
                rsi,
            )
            return
        dedup_key = (symbol, event.get("event_time"))
        if dedup_key in self.option_chain_scheduled:
            return
        if len(self.option_chain_scheduled) > 500:
            self.option_chain_scheduled.clear()
        self.option_chain_scheduled.add(dedup_key)
        asyncio.create_task(self.collect_option_chain(event, signal))

    async def collect_option_chain(self, event, signal):
        """Fetch the pruned option chain from the configured optionchainprovider and persist the full clean payload."""
        symbol = event["symbol"]
        rsi = event["rsi_value"]
        label = signal.upper()
        chain_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        async with self.option_chain_lock:
            try:
                if chain_prov == "tastytrade":
                    if not isinstance(self.option_client, TastytradeClient):
                        raise RuntimeError(
                            "optionchainprovider=tastytrade requires a TastytradeClient (no fallbacks)"
                        )
                    raw_chain_res = await asyncio.to_thread(
                        get_pruned_option_chain_tastytrade,
                        symbol,
                        self.option_client,
                    )
                else:
                    raw_chain_res = await asyncio.to_thread(
                        get_pruned_option_chain,
                        symbol,
                        self.credentials["alpaca_key"],
                        self.credentials["alpaca_secret"],
                        self.option_client,
                    )
                contract, clean_payload = _unpack_pruned_option_chain_result(
                    raw_chain_res
                )
            except Exception as exc:
                self.logger.error(
                    "OPTION_CHAIN_FAILED provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                    chain_prov,
                    label,
                    symbol,
                    rsi,
                    type(exc).__name__,
                    exc,
                )
                return
            try:
                path = self.write_option_chain_payload(
                    symbol, rsi, signal, event, clean_payload
                )
            except Exception as exc:
                self.logger.error(
                    "OPTION_CHAIN_WRITE_FAILED signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                    label,
                    symbol,
                    rsi,
                    type(exc).__name__,
                    exc,
                )
                return
            parsed_sym, _, _ = OptionBuyer._extract_contract_details(
                contract, clean_payload
            )
            if contract is None or not parsed_sym:
                err_detail = (
                    _extract_option_chain_error_message(contract, clean_payload)
                    or "empty_chain"
                )
                self.logger.warning(
                    "OPTION_CHAIN_NO_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f detail=%s file=%s",
                    self.provider,
                    chain_prov,
                    label,
                    symbol,
                    rsi,
                    err_detail,
                    path.name,
                )
                return
            self.coordinator.record_option_contract(
                symbol=symbol,
                contract=contract,
                signal=signal,
                event_time=event.get("event_time"),
                clean_payload=clean_payload,
                source=f"{self.provider}:{chain_prov.upper()}",
            )
            self.logger.info(
                "OPTION_CHAIN_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f contract=%s file=%s",
                self.provider,
                chain_prov,
                label,
                symbol,
                rsi,
                parsed_sym,
                path.name,
            )

    def write_option_chain_payload(self, symbol, rsi, signal, event, clean_payload):
        """Write the entire clean payload to a uniquely named JSON file."""
        directory = LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in symbol)
        try:
            bar_time = as_display_tz(event["event_time"])
        except (KeyError, TypeError, ValueError):
            bar_time = as_display_tz()
        tz_lbl = "".join(c for c in display_tz_abbr(bar_time) if c.isalnum()) or "TZ"
        stamp = f"{bar_time.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        # The short random suffix guarantees uniqueness even if two alerts
        # fire for the same symbol, RSI and minute.
        filename = (
            f"optionchain-{self.provider}-{safe}-{signal.upper()}-rsi{rsi:.2f}-"
            f"{stamp}-{uuid4().hex[:6]}.json"
        )
        path = directory / filename
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    async def run(self):
        import queue
        import threading

        from werkzeug.serving import make_server, WSGIRequestHandler

        class BoundedRequestHandler(WSGIRequestHandler):
            def setup(self):
                super().setup()
                self.connection.settimeout(2.0)

        self.server = make_server(
            self.host,
            self.port,
            self.app,
            threaded=True,
            request_handler=BoundedRequestHandler,
        )
        self.server.request_queue_size = 128
        self.server.timeout = 0.5
        self.thread = threading.Thread(
            target=self.serve,
            name="TRADINGVIEW-webhook",
            daemon=True,
        )
        self.thread.start()
        self.coordinator.set_connected(self.provider, True)

        logging.info(
            "TRADINGVIEW listening host=%s port=%d " "route=/webhook authentication=%s",
            self.host,
            self.port,
            "token" if WEBHOOK_TOKEN else "none-loopback-only",
        )

        try:
            while True:
                for _ in range(100):
                    try:
                        event = self.queue.get_nowait()
                    except queue.Empty:
                        break

                    try:
                        self.record(event)
                        # Eager RSI-signal option-chain collection is handled centrally by
                        # RsiOptionChainCollector on finalized minutes using [market_signal_providers] priority
                        # (with per-symbol cooldown, pacing, and single-call safeguards) so
                        # TradingView, Tastytrade, and Alpaca never double-fetch.
                    finally:
                        self.queue.task_done()

                if not self.thread.is_alive():
                    raise RuntimeError(
                        "TRADINGVIEW server thread stopped: " + str(self.thread_error)
                    )

                await asyncio.sleep(0.05)
        finally:
            self.coordinator.set_connected(self.provider, False)
            self.stop.set()
            await asyncio.to_thread(self.thread.join, 3.0)

            if self.thread.is_alive():
                logging.error("TRADINGVIEW thread did not stop within timeout")

            while True:
                try:
                    event = self.queue.get_nowait()
                except queue.Empty:
                    break

                try:
                    self.record(event)
                finally:
                    self.queue.task_done()


class RsiOptionChainCollector:
    """Always-on, rate-limit-safe RSI option-chain collector driven by [market_signal_providers] priority.

    Listens for finalized minutes on MinuteCoordinator, selects each symbol's best
    healthy provider according to [market_signal_providers] priority (e.g. TRADINGVIEW first or
    TASTYTRADE first, with automatic failover), and collects pruned option-chain
    snapshots whenever RSI crosses OPTION_CHAIN_RSI_LOW (BUY) or OPTION_CHAIN_RSI_HIGH (SELL).

    Built-in rate-limit safeguards:
      1. Per-(symbol, signal) cooldown aligned with OPTION_BUY_MAX_AGE_SECONDS (default 180s).
      2. Skips redundant fetches when a fresh cached snapshot for the same signal already exists.
      3. Tastytrade eager fetches pass include_greeks=False and prefer_spot_hint=True
         (1 REST call total, 0 extra DXLink WebSocket sessions).
      4. Strictly serialized behind a single asyncio.Lock with gentle inter-call pacing
         and automatic HTTP 429 cooldown backoff.
    """

    def __init__(self, credentials, coordinator, option_client=None):
        self.provider = "OPTION_CHAIN_COLLECTOR"
        self.credentials = dict(credentials or {})
        self.coordinator = coordinator
        self.option_client = (
            option_client
            if option_client is not None
            else build_option_chain_client(self.credentials)
        )
        self.option_chain_lock = asyncio.Lock()
        self.logger = make_logger("OPTION_CHAIN_COLLECTOR", "_RSI")
        self._last_collected_monotonic = {}
        self._scheduled_keys = set()
        self._rate_limited_until = 0.0
        self._warned_missing_creds = False
        self._stats = {
            "collected": 0,
            "skipped_cooldown": 0,
            "skipped_cached": 0,
            "skipped_rate_limit": 0,
            "errors": 0,
            "last_collected_utc": None,
            "last_symbol": None,
            "last_provider": None,
        }

    def effective_cooldown_seconds(self):
        if OPTION_CHAIN_RSI_COOLDOWN_SECONDS > 0:
            return float(OPTION_CHAIN_RSI_COOLDOWN_SECONDS)
        return float(max(60, int(OPTION_BUY_MAX_AGE_SECONDS)))

    def _credentials_ready(self, chain_prov):
        if chain_prov == "tastytrade":
            has_creds = bool(
                self.credentials.get("tastytrade_prod_client_secret")
                and self.credentials.get("tastytrade_prod_refresh_token")
            )
            return isinstance(self.option_client, TastytradeClient) and (
                has_creds or self.option_client.has_env_credentials("prod")
            )
        return bool(
            self.credentials.get("alpaca_key")
            and self.credentials.get("alpaca_secret")
            and self.option_client is not None
        )

    def _has_fresh_same_signal_cache(self, symbol, signal, max_age_seconds):
        cached = self.coordinator.latest_option_contract(
            symbol, max_age_seconds=max_age_seconds
        )
        if not cached:
            return False
        cached_sig = str(cached.get("signal") or "").strip().lower()
        return cached_sig == str(signal or "").strip().lower()

    def write_option_chain_payload(
        self, provider, symbol, rsi, signal, event_time, clean_payload
    ):
        """Write the full clean payload using the standard optionchain filename format."""
        directory = LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in str(symbol))
        prov_tag = "".join(
            c if c.isalnum() or c in "-_" else "_" for c in str(provider or "UNKNOWN").upper()
        )
        try:
            bar_time = as_display_tz(event_time)
        except (TypeError, ValueError):
            bar_time = as_display_tz()
        tz_lbl = "".join(c for c in display_tz_abbr(bar_time) if c.isalnum()) or "TZ"
        stamp = f"{bar_time.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        filename = (
            f"optionchain-{prov_tag}-{safe}-{str(signal).upper()}-rsi{float(rsi):.2f}-"
            f"{stamp}-{uuid4().hex[:6]}.json"
        )
        path = directory / filename
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    async def collect_for_finalized_minute(self, finalized_minute=None):
        """Evaluate all symbols for the finalized minute using [market_signal_providers] priority."""
        target_minute = (
            minute_utc(finalized_minute)
            if finalized_minute is not None
            else self.coordinator.last_finalized
        )
        if target_minute is None:
            return 0
        target_minute = minute_utc(target_minute)
        finalized_iso = target_minute.isoformat()
        chain_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()

        if not self._credentials_ready(chain_prov):
            if not self._warned_missing_creds:
                self._warned_missing_creds = True
                self.logger.warning(
                    "OPTION_CHAIN_COLLECTOR_DISABLED chain_provider=%s reason=missing_credentials_or_client",
                    chain_prov,
                )
            return 0

        cooldown_sec = self.effective_cooldown_seconds()
        now_mono = time.monotonic()
        candidates = []

        for symbol in self.coordinator.symbols:
            provider, entry = _select_best_kinematics_entry(self.coordinator, symbol)
            if not provider or not isinstance(entry, dict):
                continue
            entry_min = _hist_minute_utc(entry)
            if entry_min is None or entry_min != target_minute:
                continue
            rsi = entry.get("rsi")
            if rsi is None:
                continue
            signal = rsi_signal(rsi)
            if signal is None:
                continue

            self.logger.info(
                "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
                provider,
                symbol,
                rsi,
                signal.upper(),
            )
            logging.info(
                "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
                provider,
                symbol,
                rsi,
                signal.upper(),
            )

            dedup_key = (symbol, finalized_iso, signal)
            if dedup_key in self._scheduled_keys:
                continue
            if len(self._scheduled_keys) > 1000:
                self._scheduled_keys.clear()
            self._scheduled_keys.add(dedup_key)

            last_ts = self._last_collected_monotonic.get((symbol, signal))
            if last_ts is not None and (now_mono - last_ts) < cooldown_sec:
                self._stats["skipped_cooldown"] += 1
                self.logger.debug(
                    "OPTION_CHAIN_COOLDOWN_SKIP provider=%s symbol=%s signal=%s rsi=%.4f remaining_s=%.1f",
                    provider,
                    symbol,
                    signal.upper(),
                    rsi,
                    cooldown_sec - (now_mono - last_ts),
                )
                continue

            if self._has_fresh_same_signal_cache(symbol, signal, cooldown_sec):
                self._stats["skipped_cached"] += 1
                self.logger.debug(
                    "OPTION_CHAIN_CACHE_SKIP provider=%s symbol=%s signal=%s rsi=%.4f",
                    provider,
                    symbol,
                    signal.upper(),
                    rsi,
                )
                continue

            candidates.append((symbol, provider, entry, signal))

        if not candidates:
            return 0

        collected_count = 0
        async with self.option_chain_lock:
            for idx, (symbol, provider, entry, signal) in enumerate(candidates):
                now_loop = time.monotonic()
                if now_loop < self._rate_limited_until:
                    self._stats["skipped_rate_limit"] += 1
                    self.logger.warning(
                        "OPTION_CHAIN_RATE_LIMIT_SKIP provider=%s symbol=%s signal=%s backoff_remaining_s=%.1f",
                        provider,
                        symbol,
                        signal.upper(),
                        self._rate_limited_until - now_loop,
                    )
                    continue

                # Re-check cache right before network call in case OptionBuyer fetched concurrently
                if self._has_fresh_same_signal_cache(symbol, signal, cooldown_sec):
                    self._stats["skipped_cached"] += 1
                    continue

                rsi = float(entry["rsi"])
                label = signal.upper()
                event_time = entry.get("timestamp") or finalized_iso
                try:
                    if chain_prov == "tastytrade":
                        if not isinstance(self.option_client, TastytradeClient):
                            raise RuntimeError(
                                "optionchainprovider=tastytrade requires a TastytradeClient (no fallbacks)"
                            )
                        raw_chain_res = await asyncio.to_thread(
                            get_pruned_option_chain_tastytrade,
                            symbol,
                            self.option_client,
                            right="CALL",
                            spot_hint=entry.get("close"),
                            include_greeks=OPTION_CHAIN_INCLUDE_GREEKS,
                            prefer_spot_hint=False,
                        )
                    else:
                        raw_chain_res = await asyncio.to_thread(
                            get_pruned_option_chain,
                            symbol,
                            self.credentials["alpaca_key"],
                            self.credentials["alpaca_secret"],
                            self.option_client,
                        )
                    contract, clean_payload = _unpack_pruned_option_chain_result(
                        raw_chain_res
                    )
                except Exception as exc:
                    self._stats["errors"] += 1
                    err_str = str(exc)
                    if "HTTP 429" in err_str or "429" in err_str:
                        self._rate_limited_until = (
                            time.monotonic() + OPTION_CHAIN_429_BACKOFF_SECONDS
                        )
                        self.logger.warning(
                            "OPTION_CHAIN_RATE_LIMITED provider=%s chain_provider=%s symbol=%s backoff_s=%.1f",
                            provider,
                            chain_prov,
                            symbol,
                            OPTION_CHAIN_429_BACKOFF_SECONDS,
                        )
                    self.logger.error(
                        "OPTION_CHAIN_FAILED provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                        provider,
                        chain_prov,
                        label,
                        symbol,
                        rsi,
                        type(exc).__name__,
                        exc,
                    )
                    continue

                self._last_collected_monotonic[(symbol, signal)] = time.monotonic()

                try:
                    path = await asyncio.to_thread(
                        self.write_option_chain_payload,
                        provider,
                        symbol,
                        rsi,
                        signal,
                        event_time,
                        clean_payload,
                    )
                except Exception as exc:
                    self._stats["errors"] += 1
                    self.logger.error(
                        "OPTION_CHAIN_WRITE_FAILED provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                        provider,
                        label,
                        symbol,
                        rsi,
                        type(exc).__name__,
                        exc,
                    )
                    continue

                parsed_sym, _, _ = OptionBuyer._extract_contract_details(
                    contract, clean_payload
                )
                if contract is None or not parsed_sym:
                    err_detail = (
                        _extract_option_chain_error_message(contract, clean_payload)
                        or "empty_chain"
                    )
                    self.logger.warning(
                        "OPTION_CHAIN_NO_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f detail=%s file=%s",
                        provider,
                        chain_prov,
                        label,
                        symbol,
                        rsi,
                        err_detail,
                        path.name,
                    )
                else:
                    self.coordinator.record_option_contract(
                        symbol=symbol,
                        contract=contract,
                        signal=signal,
                        event_time=event_time,
                        clean_payload=clean_payload,
                        source=f"{provider}:{chain_prov.upper()}",
                    )
                    self._stats["collected"] += 1
                    self._stats["last_collected_utc"] = datetime.now(UTC).isoformat()
                    self._stats["last_symbol"] = symbol
                    self._stats["last_provider"] = provider
                    collected_count += 1
                    self.logger.info(
                        "OPTION_CHAIN_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f contract=%s file=%s",
                        provider,
                        chain_prov,
                        label,
                        symbol,
                        rsi,
                        parsed_sym,
                        path.name,
                    )

                if OPTION_CHAIN_PACING_SECONDS > 0 and idx < len(candidates) - 1:
                    await asyncio.sleep(OPTION_CHAIN_PACING_SECONDS)

        return collected_count

    async def run(self):
        minute_event = self.coordinator.subscribe_minute_finalized()
        self.logger.info(
            "OPTION_CHAIN_COLLECTOR_START chain_provider=%s priority=%s cooldown_s=%.0f pacing_s=%.2f include_greeks=%s",
            str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower(),
            ",".join(_provider_priority_order()),
            self.effective_cooldown_seconds(),
            OPTION_CHAIN_PACING_SECONDS,
            OPTION_CHAIN_INCLUDE_GREEKS,
        )
        while True:
            await minute_event.wait()
            minute_event.clear()
            try:
                await self.collect_for_finalized_minute()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._stats["errors"] += 1
                self.logger.error(
                    "OPTION_CHAIN_COLLECTOR_LOOP_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )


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
    use_paper = ALPACA_PAPER if paper is None else bool(paper)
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
    prov = str(provider or OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
    if env_label is None:
        if prov == "tastytrade":
            env_label = str(TASTYTRADE_TRANSACTION_ENV or "sandbox").strip().lower()
        else:
            env_label = "paper" if ALPACA_PAPER else "live"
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
    withhold_pct = min(100.0, max(0.0, float(OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT)))
    single_trade_cap = max(0.0, float(OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS))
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
            str(OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = make_logger("POSITIONS", self.transaction_provider.upper())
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
            5, min(60, int(OPTION_POSITION_POLL_SECONDS or 15))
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
            5, min(60, int(OPTION_POSITION_POLL_SECONDS or 15))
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
                        self.credentials, paper=ALPACA_PAPER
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
        poll_sec = max(5, min(60, int(OPTION_POSITION_POLL_SECONDS or 15)))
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
            target = self._next_poll_target_utc(now, OPTION_POSITION_POLL_SECONDS)
            await asyncio.sleep(max(1.0, (target - now).total_seconds()))


def _fmt_log_price(val):
    if val is None or isinstance(val, bool):
        return "n/a"
    try:
        f = float(val)
        return f"{f:.2f}" if math.isfinite(f) and f > 0 else "n/a"
    except (TypeError, ValueError):
        return "n/a"


def _compute_order_total(unit_price, qty, is_option=True):
    if (
        unit_price is None
        or qty is None
        or isinstance(unit_price, bool)
        or isinstance(qty, bool)
    ):
        return None
    try:
        p = float(unit_price)
        q = float(qty)
        if not (math.isfinite(p) and math.isfinite(q)) or p <= 0 or q <= 0:
            return None
        mult = 100.0 if is_option else 1.0
        return round(p * q * mult, 2)
    except (TypeError, ValueError):
        return None


def _fmt_log_total(val):
    if val is None or isinstance(val, bool):
        return "n/a"
    try:
        f = float(val)
        return f"${f:.2f}" if math.isfinite(f) and f >= 0 else "n/a"
    except (TypeError, ValueError):
        return "n/a"


def _is_no_quote_market_rejection(exc):
    """Return True when Alpaca rejects a Market order because no quote is available (code 40310000)."""
    msg = str(exc or "").lower()
    return (
        "40310000" in msg
        or "no available quote" in msg
        or "reenter with a limit" in msg
        or "market orders are not available" in msg
    )


def _extract_analysis_metrics(entry):
    """Return formatted (rsi, v, a, projected_delta) strings from a kinematics entry."""
    if not isinstance(entry, dict):
        return "n/a", "n/a", "n/a", "n/a"

    def _fmt(raw, fmt):
        if raw is None or isinstance(raw, bool):
            return "n/a"
        try:
            f = float(raw)
            return format(f, fmt) if math.isfinite(f) else "n/a"
        except (TypeError, ValueError):
            return "n/a"

    raw_v = (
        entry.get("smoothed_velocity")
        if entry.get("smoothed_velocity") is not None
        else entry.get("price_velocity")
    )
    raw_a = (
        entry.get("smoothed_acceleration")
        if entry.get("smoothed_acceleration") is not None
        else entry.get("price_acceleration")
    )
    return (
        _fmt(entry.get("rsi"), ".2f"),
        _fmt(raw_v, "+.4f"),
        _fmt(raw_a, "+.4f"),
        _fmt(entry.get("projected_delta"), "+.4f"),
    )


def _extract_rsi_30d_metric(entry):
    """Return formatted 30-day RSI string ('42.15' or 'n/a') from a kinematics entry."""
    if not isinstance(entry, dict):
        return "n/a"
    raw = entry.get("rsi_30d")
    if raw is None or isinstance(raw, bool):
        return "n/a"
    try:
        f = float(raw)
        return f"{f:.2f}" if math.isfinite(f) else "n/a"
    except (TypeError, ValueError):
        return "n/a"


class OptionBuyer:
    """Async task synced to 1-minute finalization that uses kinematics to buy
    an option contract returned in `contract` by collect_option_chain."""

    def __init__(
        self,
        keys,
        coordinator,
        client=None,
        option_chain_client=None,
        option_data_client=None,
    ):
        self.provider = "OPTION_BUYER"
        self.credentials = dict(keys or {})
        self.coordinator = coordinator
        self.transaction_provider = (
            str(OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.option_chain_provider = (
            str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = make_logger("OPTION_BUYER", self.transaction_provider.upper())
        self.client = (
            client if client is not None else build_trading_client(self.credentials)
        )
        # Strict zero-fallback between optionchainprovider and transactionprovider:
        self.option_chain_client = (
            option_chain_client
            if option_chain_client is not None
            else build_option_chain_client(self.credentials)
        )
        self.option_data_client = option_data_client
        self.last_status = "uninitialized"
        if OPTION_BUY_DRY_RUN:
            self.mode = "dry_run"
        elif self.transaction_provider == "tastytrade":
            self.mode = (
                self.client.transaction_env
                if isinstance(self.client, TastytradeClient)
                else TASTYTRADE_TRANSACTION_ENV
            )
        else:
            self.mode = "paper" if ALPACA_PAPER else "live"
        self.last_eval_minute_utc = None
        self.last_order_utc = None
        self.last_order_contract = None
        self.last_order_symbol = None
        self.last_order_reason = None
        self.last_error_detail = None
        self.orders_submitted = 0
        self.dry_run_orders = 0
        self.last_buy_by_symbol = {}
        self.attempted_minutes = set()

    @staticmethod
    def _infer_occ_right(contract_symbol):
        import re

        m = re.match(
            r"^[A-Z]{1,6}\d{6}([CP])\d{8}$", str(contract_symbol or "").strip().upper()
        )
        if not m:
            return None
        return "CALL" if m.group(1) == "C" else "PUT"

    @staticmethod
    def _infer_occ_underlying(contract_symbol):
        import re

        m = re.match(
            r"^([A-Z]{1,6})\d{6}[CP]\d{8}$", str(contract_symbol or "").strip().upper()
        )
        return m.group(1) if m else None

    @classmethod
    def _extract_contract_details(
        cls, contract, clean_payload=None, desired_right=None
    ):
        """Extract (contract_symbol, limit_price, inferred_right) strictly from the
        `contract` returned by get_pruned_option_chain / collect_option_chain."""
        if contract is None:
            return None, None, None
        desired_key = desired_right.lower() if desired_right else None
        candidates = [contract]
        if clean_payload is not None and clean_payload is not contract:
            candidates.append(clean_payload)

        best_fallback = None
        for cand in candidates:
            extracted = None
            if isinstance(cand, list):
                matched = []
                fallback = []
                for el in cand:
                    sym, lp, right = cls._extract_contract_details(
                        el, None, desired_right
                    )
                    if sym:
                        if desired_right and right == desired_right:
                            matched.append((sym, lp, right))
                        else:
                            fallback.append((sym, lp, right))
                if matched:
                    extracted = matched[0]
                elif fallback:
                    extracted = fallback[0]
            elif isinstance(cand, str) and cand.strip():
                sym = cand.strip().upper()
                if _is_valid_occ_symbol(sym):
                    extracted = (sym, None, cls._infer_occ_right(sym))
            elif isinstance(cand, dict):
                if desired_key and cand.get(desired_key) is not None:
                    nested = cand[desired_key]
                    sym, lp, right = cls._extract_contract_details(
                        nested, None, desired_right
                    )
                    if sym:
                        extracted = (sym, lp, right)
                if extracted is None and isinstance(cand.get("contracts"), list):
                    sym, lp, right = cls._extract_contract_details(
                        cand["contracts"], None, desired_right
                    )
                    if sym:
                        extracted = (sym, lp, right)
                if extracted is None:
                    for key in (
                        "symbol",
                        "contract_symbol",
                        "option_symbol",
                        "contract",
                    ):
                        raw_sym = cand.get(key)
                        if isinstance(raw_sym, str) and _is_valid_occ_symbol(raw_sym):
                            sym = raw_sym.strip().upper()
                            lp = None
                            for pk in (
                                "limit_price",
                                "ask_price",
                                "ask",
                                "close_price",
                                "last_price",
                            ):
                                try:
                                    pv = cand.get(pk)
                                    if pv is not None and not isinstance(pv, bool):
                                        f = float(pv)
                                        if math.isfinite(f) and f > 0:
                                            lp = round(f, 2)
                                            break
                                except (TypeError, ValueError):
                                    pass
                            extracted = (sym, lp, cls._infer_occ_right(sym))
                            break
            elif hasattr(cand, "symbol") and getattr(cand, "symbol", None):
                sym = str(getattr(cand, "symbol")).strip().upper()
                if _is_valid_occ_symbol(sym):
                    lp = None
                    for pk in ("limit_price", "ask_price", "close_price"):
                        try:
                            pv = getattr(cand, pk, None)
                            if pv is not None and not isinstance(pv, bool):
                                f = float(pv)
                                if math.isfinite(f) and f > 0:
                                    lp = round(f, 2)
                                    break
                        except (TypeError, ValueError):
                            pass
                    extracted = (sym, lp, cls._infer_occ_right(sym))

            if extracted and extracted[0]:
                if (not desired_right) or (extracted[2] == desired_right):
                    return extracted
                if best_fallback is None:
                    best_fallback = extracted
        return best_fallback if best_fallback is not None else (None, None, None)

    @staticmethod
    def _first_pos_float(obj, keys):
        if obj is None:
            return None
        for key in keys:
            raw = obj.get(key) if isinstance(obj, dict) else getattr(obj, key, None)
            if raw is None or isinstance(raw, bool):
                continue
            try:
                f = float(raw)
                if math.isfinite(f) and f > 0:
                    return round(f, 4)
            except (TypeError, ValueError):
                continue
        return None

    @classmethod
    def _extract_contract_quote(
        cls, contract, clean_payload=None, contract_symbol=None, desired_right=None
    ):
        """Extract best-effort (bid, ask) from contract or option-chain payload."""
        bid_keys = ("bid_price", "bid", "bp")
        ask_keys = ("ask_price", "ask", "ap")
        target_sym = str(contract_symbol or "").strip().upper()
        right_key = str(desired_right or "").strip().lower()

        bid = None
        ask = None

        def _scan_item(item):
            nonlocal bid, ask
            if item is None:
                return
            if (
                isinstance(item, dict)
                and right_key
                and isinstance(item.get(right_key), (dict, object))
            ):
                nested = item.get(right_key)
                if nested is not None and not isinstance(
                    nested, (str, int, float, bool)
                ):
                    _scan_item(nested)
            b = cls._first_pos_float(item, bid_keys)
            a = cls._first_pos_float(item, ask_keys)
            if bid is None and b is not None:
                bid = b
            if ask is None and a is not None:
                ask = a
            if isinstance(item, dict) and isinstance(
                item.get("latest_quote"), (dict, object)
            ):
                lq = item.get("latest_quote")
                if lq is not None and not isinstance(lq, (str, int, float, bool)):
                    _scan_item(lq)
            elif (
                hasattr(item, "latest_quote")
                and getattr(item, "latest_quote", None) is not None
            ):
                _scan_item(getattr(item, "latest_quote"))

        _scan_item(contract)

        def _walk_payload(node):
            nonlocal bid, ask
            if (bid is not None and ask is not None) or node is None:
                return
            if isinstance(node, list):
                for el in node:
                    _walk_payload(el)
                    if bid is not None and ask is not None:
                        return
            elif isinstance(node, dict):
                node_sym = ""
                for sk in ("symbol", "contract_symbol", "option_symbol", "contract"):
                    sv = node.get(sk)
                    if isinstance(sv, str) and sv.strip():
                        node_sym = sv.strip().upper()
                        break
                if not target_sym or node_sym == target_sym:
                    _scan_item(node)
                for val in node.values():
                    if isinstance(val, (dict, list)):
                        _walk_payload(val)
                        if bid is not None and ask is not None:
                            return

        if (bid is None or ask is None) and clean_payload is not None:
            _walk_payload(clean_payload)

        return bid, ask

    def _fetch_option_quote(self, contract_symbol):
        """Fetch live (bid, ask) for an OCC option contract via configured transaction provider (Prod quotes for Tastytrade)."""
        if self.transaction_provider == "tastytrade" or isinstance(
            self.client, TastytradeClient
        ):
            try:
                tt_client = (
                    self.client
                    if isinstance(self.client, TastytradeClient)
                    else (
                        self.option_data_client
                        if isinstance(self.option_data_client, TastytradeClient)
                        else _build_tastytrade_quote_client(self.credentials)
                    )
                )
                if tt_client is None:
                    return None, None
                q = tt_client.get_quote(contract_symbol, is_option=True)
                bid = self._first_pos_float(q, ("bid_price", "bid"))
                ask = self._first_pos_float(q, ("ask_price", "ask"))
                return bid, ask
            except Exception as exc:
                self.logger.warning(
                    "OPTION_BUY_QUOTE_FAILED provider=tastytrade contract=%s error_type=%s detail=%s",
                    contract_symbol,
                    type(exc).__name__,
                    exc,
                )
                return None, None

        key = self.credentials.get("alpaca_key")
        secret = self.credentials.get("alpaca_secret")
        try:
            if self.option_data_client is None:
                if not key or not secret:
                    return None, None
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                self.option_data_client = OptionHistoricalDataClient(key, secret)
            from alpaca.data.requests import OptionLatestQuoteRequest

            quotes = self.option_data_client.get_option_latest_quote(
                OptionLatestQuoteRequest(symbol_or_symbols=contract_symbol)
            )
        except Exception as exc:
            self.logger.warning(
                "OPTION_BUY_QUOTE_FAILED provider=alpaca contract=%s error_type=%s detail=%s",
                contract_symbol,
                type(exc).__name__,
                exc,
            )
            return None, None

        quote = quotes.get(contract_symbol) if isinstance(quotes, dict) else None
        if quote is None and isinstance(quotes, dict) and quotes:
            quote = next(iter(quotes.values()), None)
        if quote is None:
            return None, None
        bid = self._first_pos_float(quote, ("bid_price", "bid"))
        ask = self._first_pos_float(quote, ("ask_price", "ask"))
        return bid, ask

    @staticmethod
    def _find_recent_oversold_entry(entry, recent_history, lookback_minutes, rsi_low):
        """Return (prev_entry, prev_rsi, mins_ago) if a finalized bar within
        `lookback_minutes` prior to `entry` had finite RSI <= `rsi_low`."""
        if not recent_history or lookback_minutes <= 0:
            return None
        curr_min = _hist_minute_utc(entry)
        max_delta_sec = lookback_minutes * 60
        seen_prior = 0
        for prev in reversed(recent_history):
            if prev is entry or not isinstance(prev, dict):
                continue
            prev_min = _hist_minute_utc(prev)
            mins_ago = None
            if curr_min is not None and prev_min is not None:
                delta_sec = (curr_min - prev_min).total_seconds()
                if delta_sec <= 0:
                    continue
                if delta_sec > max_delta_sec:
                    break
                mins_ago = max(1, int(round(delta_sec / 60.0)))
            else:
                seen_prior += 1
                if seen_prior > lookback_minutes:
                    break
                mins_ago = seen_prior
            raw_prev_rsi = prev.get("rsi")
            if raw_prev_rsi is None or isinstance(raw_prev_rsi, bool):
                continue
            try:
                prev_rsi = float(raw_prev_rsi)
            except (TypeError, ValueError):
                continue
            if math.isfinite(prev_rsi) and prev_rsi <= rsi_low:
                return prev, prev_rsi, mins_ago
        return None

    @staticmethod
    def _evaluate_kinematics(entry, recent_history=None):
        """Determine whether a finalized 1m snapshot triggers an option BUY.

        Mandatory rule:
        1. RSI must be present and either:
           (a) strictly <= OPTION_CHAIN_RSI_LOW on the current bar, OR
           (b) within [OPTION_CHAIN_RSI_LOW, OPTION_BUY_BOUNCE_RSI_MAX] while
               a finalized bar within the last OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES
               had RSI <= OPTION_CHAIN_RSI_LOW (confirmed bounce lookback, which
               always requires positive upward velocity v > 0).
        2. Kinematic metrics must be favorable for buying (positive upward
           acceleration a > 0 with either an oversold decelerating bottom or
           upward velocity thrust, or a bullish zero-line crossover), and
           projected P_hat_{t+1} must align > 0 when enabled.

        Returns (qualifies: bool, desired_right: Optional[str], reason: str).
        """
        if not entry:
            return False, None, "no_entry"

        win_ok, win_reject = _is_within_entry_window_et(
            entry.get("timestamp"),
            OPTION_BUY_ENTRY_WINDOW_START_ET,
            OPTION_BUY_ENTRY_WINDOW_END_ET,
        )
        if not win_ok:
            return False, None, win_reject

        raw_rsi = entry.get("rsi")
        if raw_rsi is None or isinstance(raw_rsi, bool):
            return False, None, _format_rsi_unavailable_reason(entry)
        try:
            rsi = float(raw_rsi)
        except (TypeError, ValueError):
            return False, None, "rsi_invalid"
        if not math.isfinite(rsi):
            return False, None, "rsi_nonfinite"

        used_lookback = False
        lb_rsi = None
        lb_mins = None
        bounce_rsi_cap = max(OPTION_CHAIN_RSI_LOW, OPTION_BUY_BOUNCE_RSI_MAX)
        if rsi <= OPTION_CHAIN_RSI_LOW:
            rsi_tag = f"rsi={rsi:.2f}<=low"
        elif OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES > 0 and rsi <= bounce_rsi_cap:
            lb_match = OptionBuyer._find_recent_oversold_entry(
                entry,
                recent_history,
                OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
                OPTION_CHAIN_RSI_LOW,
            )
            if lb_match is None:
                return (
                    False,
                    None,
                    f"rsi_above_buy_threshold(rsi={rsi:.2f}>{OPTION_CHAIN_RSI_LOW:.2f},"
                    f"no_oversold_in_{OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES}m)",
                )
            _, lb_rsi, lb_mins = lb_match
            used_lookback = True
            rsi_tag = (
                f"rsi={rsi:.2f}<={bounce_rsi_cap:.2f}"
                f"(oversold_{lb_mins}m_ago={lb_rsi:.2f})"
            )
        else:
            return (
                False,
                None,
                f"rsi_above_buy_threshold(rsi={rsi:.2f}>{OPTION_CHAIN_RSI_LOW:.2f})",
            )

        raw_vel = (
            entry.get("smoothed_velocity")
            if entry.get("smoothed_velocity") is not None
            else entry.get("price_velocity")
        )
        raw_acc = (
            entry.get("smoothed_acceleration")
            if entry.get("smoothed_acceleration") is not None
            else entry.get("price_acceleration")
        )

        # Opt-in forecast-independent entry mode (rsi_ex_ante):
        # Qualifies on RSI oversold / bounce lookback without requiring 1-minute Taylor
        # forecast_direction or projected_delta > 0, while still enforcing positive velocity
        # on bounces (or when require_positive_velocity=true) and blocking accelerating freefalls.
        if OPTION_BUY_ENTRY_MODE == "rsi_ex_ante":
            vel = _opt_safe_float(raw_vel, None)
            acc = _opt_safe_float(raw_acc, None)
            if used_lookback:
                if vel is None:
                    return False, None, "kinematics_unavailable(v=n/a)"
                if vel <= 0:
                    return (
                        False,
                        None,
                        f"bounce_velocity_not_positive(rsi={rsi:.2f},prev_rsi={lb_rsi:.2f}@{lb_mins}m,"
                        f"v={vel:+.4f},a={f'{acc:+.4f}' if acc is not None else 'n/a'})",
                    )
            if OPTION_BUY_REQUIRE_POSITIVE_VELOCITY:
                if vel is None:
                    return False, None, "kinematics_unavailable(v=n/a)"
                if vel <= 0:
                    return (
                        False,
                        None,
                        f"velocity_not_positive(rsi={rsi:.2f},v={vel:+.4f},a={f'{acc:+.4f}' if acc is not None else 'n/a'})",
                    )
            elif vel is not None and acc is not None and vel < 0 and acc <= 0:
                return (
                    False,
                    None,
                    f"kinematics_unfavorable[v={vel:+.4f}<0,a={acc:+.4f}<=0(accelerating_drop)]"
                    f"(rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
                )
            v_str = f"{vel:+.4f}" if vel is not None else "n/a"
            a_str = f"{acc:+.4f}" if acc is not None else "n/a"
            return True, "CALL", f"{rsi_tag}&rsi_ex_ante(v={v_str},a={a_str})"

        if raw_vel is None and raw_acc is None:
            return False, None, "kinematics_unavailable(no_v_or_a)"
        if raw_vel is not None and raw_acc is None:
            try:
                vf = float(raw_vel)
                if math.isfinite(vf):
                    return False, None, f"kinematics_warming(v={vf:+.4f},a=n/a)"
            except (TypeError, ValueError):
                pass
            return False, None, "kinematics_unavailable(a=n/a)"
        if raw_vel is None or raw_acc is None:
            return False, None, "kinematics_unavailable(v=n/a)"
        try:
            vel = float(raw_vel)
            acc = float(raw_acc)
        except (TypeError, ValueError):
            return False, None, "kinematics_invalid"
        if not (math.isfinite(vel) and math.isfinite(acc)):
            return False, None, "kinematics_nonfinite"

        forecast = str(entry.get("forecast_direction") or "").lower()
        crossover = str(entry.get("crossover_signal") or "none").lower()
        proj_delta = entry.get("projected_delta")

        if used_lookback and vel <= 0:
            return (
                False,
                None,
                f"bounce_velocity_not_positive(rsi={rsi:.2f},prev_rsi={lb_rsi:.2f}@{lb_mins}m,"
                f"v={vel:+.4f},a={acc:+.4f})",
            )

        if OPTION_BUY_REQUIRE_POSITIVE_VELOCITY and vel <= 0:
            return (
                False,
                None,
                f"velocity_not_positive(rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
            )

        require_pos_vel = OPTION_BUY_REQUIRE_POSITIVE_VELOCITY or used_lookback
        reason = None
        if vel > 0 and acc > 0:
            reason = f"{rsi_tag}&bullish_thrust(v={vel:+.4f},a={acc:+.4f})"
        elif not require_pos_vel and vel < 0 and acc > 0:
            tag = (
                forecast
                if forecast in OPTION_BUY_ALLOWED_FORECASTS
                else "oversold_decel_bottom"
            )
            reason = f"{rsi_tag}&{tag}(v={vel:+.4f},a={acc:+.4f})"
        elif (
            crossover in {"leading_bullish", "confirmed_bullish"}
            and acc >= 0
            and (not require_pos_vel or vel > 0)
        ):
            reason = f"{rsi_tag}&crossover={crossover}"
        elif (
            forecast in OPTION_BUY_ALLOWED_FORECASTS
            and acc > 0
            and (not require_pos_vel or vel > 0)
        ):
            reason = f"{rsi_tag}&forecast={forecast}"

        if reason is None:
            details = []
            if vel <= 0:
                details.append(f"v={vel:+.4f}<=0")
            if acc <= 0:
                details.append(f"a={acc:+.4f}<=0(no_upward_accel)")
            if crossover not in {"leading_bullish", "confirmed_bullish"}:
                details.append(f"cross={crossover}")
            if forecast not in OPTION_BUY_ALLOWED_FORECASTS:
                details.append(f"forecast={forecast or 'none'}")

            why = ",".join(details) if details else "no_buy_trigger"
            return (
                False,
                None,
                f"kinematics_unfavorable[{why}](rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
            )

        if OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT and proj_delta is not None:
            try:
                pdelta = float(proj_delta)
                if pdelta <= 0:
                    return (
                        False,
                        None,
                        f"projection_misaligned(CALL,delta={pdelta:+.4f})",
                    )
            except (TypeError, ValueError):
                pass

        return True, "CALL", reason

    def _select_kinematics_entry(self, symbol):
        """Return (provider, latest_entry) for symbol, prioritizing complete kinematics and finite RSI."""
        return _select_best_kinematics_entry(self.coordinator, symbol)

    def _log_buy_analysis(
        self,
        minute_key,
        symbol,
        provider,
        entry,
        decision,
        reason,
        contract_symbol=None,
    ):
        rsi_s, v_s, a_s, pdelta_s = _extract_analysis_metrics(entry)
        rsi_30d_s = _extract_rsi_30d_metric(entry)
        self.logger.info(
            "OPTION_BUY_ANALYSIS minute=%s symbol=%s provider=%s rsi=%s rsi_30d=%s v=%s a=%s "
            "projected_delta=%s pnl%%=n/a decision=%s reason=%s contract=%s",
            minute_key,
            symbol,
            provider or "none",
            rsi_s,
            rsi_30d_s,
            v_s,
            a_s,
            pdelta_s,
            decision,
            reason,
            contract_symbol or "n/a",
        )

    def _submit_option_order(
        self, contract_symbol, qty, limit_price=None, force_limit=False
    ):
        """Place the option BUY order on configured TradingClient / TastytradeClient (blocking)."""
        use_limit = (OPTION_BUY_ORDER_TYPE == "limit" or force_limit) and (
            limit_price is not None and limit_price > 0
        )
        if self.transaction_provider == "tastytrade" or isinstance(
            self.client, TastytradeClient
        ):
            return self.client.submit_order(
                symbol=contract_symbol,
                qty=qty,
                side="buy",
                order_type="limit" if use_limit else "market",
                limit_price=(
                    round(max(0.01, float(limit_price)), 2) if use_limit else None
                ),
                time_in_force="Day",
                is_option=True,
                underlying_symbol=self._infer_occ_underlying(contract_symbol),
            )

        from alpaca.trading.enums import OrderSide, TimeInForce
        from alpaca.trading.requests import LimitOrderRequest, MarketOrderRequest

        if use_limit:
            req = LimitOrderRequest(
                symbol=contract_symbol,
                qty=qty,
                side=OrderSide.BUY,
                time_in_force=TimeInForce.DAY,
                limit_price=round(max(0.01, float(limit_price)), 2),
            )
        else:
            req = MarketOrderRequest(
                symbol=contract_symbol,
                qty=qty,
                side=OrderSide.BUY,
                time_in_force=TimeInForce.DAY,
            )
        return self.client.submit_order(order_data=req)

    def _write_fallback_option_chain(self, symbol, rsi, signal, clean_payload):
        """Persist option-chain payload fetched directly by OptionBuyer."""
        directory = LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in symbol)
        dt_disp = as_display_tz()
        tz_lbl = "".join(c for c in display_tz_abbr(dt_disp) if c.isalnum()) or "TZ"
        stamp = f"{dt_disp.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        rsi_tag = f"{rsi:.2f}" if rsi is not None else "na"
        path = (
            directory
            / f"optionchain-OPTION_BUYER-{self.option_chain_provider.upper()}-{safe}-{signal.upper()}-rsi{rsi_tag}-{stamp}-{uuid4().hex[:6]}.json"
        )
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    async def evaluate_and_buy(self, target_minute=None):
        """Evaluate all configured symbols on the 1-minute boundary and submit
        qualifying option orders using contracts returned by optionchainprovider."""
        now = datetime.now(UTC)
        if isinstance(target_minute, datetime):
            minute_key = format_display_iso(target_minute)
        elif isinstance(target_minute, str) and target_minute.strip():
            try:
                minute_key = format_display_iso(target_minute)
            except Exception:
                minute_key = str(target_minute)
        else:
            minute_key = format_display_iso(now.replace(second=0, microsecond=0))
        self.last_eval_minute_utc = now.isoformat()
        self.last_status = "evaluating"

        # Ensure NASDAQ day-open & current-minute price are refreshed before evaluating buys
        nq_tracker = getattr(self.coordinator, "nasdaq_tracker", None)
        if nq_tracker is not None:
            try:
                await nq_tracker.refresh_for_minute(target_minute)
            except Exception as exc:
                self.logger.warning(
                    "OPTION_BUY_NASDAQ_REFRESH_ERROR symbol=%s error_type=%s detail=%s",
                    getattr(nq_tracker, "symbol", NASDAQ_SYMBOL),
                    type(exc).__name__,
                    exc,
                )

        if len(self.attempted_minutes) > 1000:
            self.attempted_minutes.clear()

        positions_loaded = False
        loaded_positions = []
        open_contracts = set()
        open_underlyings = set()
        open_option_count = 0
        buys_this_cycle = 0
        spent_this_cycle = 0.0
        account_snapshot_cache = None
        account_snapshot_loaded = False

        async def ensure_open_positions():
            nonlocal positions_loaded, loaded_positions, open_contracts, open_underlyings, open_option_count
            if positions_loaded:
                return
            positions = list(
                await asyncio.to_thread(self.client.get_all_positions) or []
            )
            loaded_positions = positions
            for pos in positions:
                if PositionMonitor._is_option(pos):
                    open_option_count += 1
                    raw_psym = (
                        pos.get("symbol")
                        if isinstance(pos, dict)
                        else getattr(pos, "symbol", "")
                    )
                    psym = str(raw_psym or "").strip().upper()
                    if psym:
                        open_contracts.add(psym)
                        und = self._infer_occ_underlying(psym)
                        if und:
                            open_underlyings.add(und)
            positions_loaded = True

        async def ensure_account_snapshot():
            nonlocal account_snapshot_cache, account_snapshot_loaded
            if account_snapshot_loaded:
                return account_snapshot_cache
            pm_router = (
                (PROVIDER_REGISTRY.get("POSITIONS_MONITOR") or {}).get("router")
                if "PROVIDER_REGISTRY" in globals()
                else None
            )
            pm_snap = getattr(pm_router, "account_snapshot", None) if pm_router else None
            if isinstance(pm_snap, dict) and pm_snap.get("updated_utc"):
                upd_dt = _opt_parse_utc(pm_snap.get("updated_utc"))
                if upd_dt is not None and (now - upd_dt).total_seconds() <= 60.0:
                    account_snapshot_cache = pm_snap
                    account_snapshot_loaded = True
                    return account_snapshot_cache
            if self.client is not None:
                acct_obj = await asyncio.to_thread(self.client.get_account)
                account_snapshot_cache = extract_account_snapshot(
                    acct_obj,
                    positions=loaded_positions,
                    provider=self.transaction_provider,
                    coordinator=self.coordinator,
                    now_utc=now,
                )
            account_snapshot_loaded = True
            return account_snapshot_cache

        cap_logged = False
        for symbol in self.coordinator.symbols:
            if (
                OPTION_BUY_MAX_BUYS_PER_MINUTE > 0
                and buys_this_cycle >= OPTION_BUY_MAX_BUYS_PER_MINUTE
            ):
                if not cap_logged:
                    self.logger.info(
                        "OPTION_BUY_CYCLE_CAP_REACHED count=%d limit=%d minute=%s",
                        buys_this_cycle,
                        OPTION_BUY_MAX_BUYS_PER_MINUTE,
                        minute_key,
                    )
                    cap_logged = True
                provider, entry = self._select_kinematics_entry(symbol)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"max_buys_per_minute_reached({buys_this_cycle}/{OPTION_BUY_MAX_BUYS_PER_MINUTE})",
                )
                continue

            dedup_key = (symbol, minute_key)
            if dedup_key in self.attempted_minutes:
                provider, entry = self._select_kinematics_entry(symbol)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "SKIPPED",
                    "already_attempted_minute",
                )
                continue

            provider, entry = self._select_kinematics_entry(symbol)
            if not entry:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "no_kinematics_entry",
                )
                continue

            recent_history = (
                self.coordinator.kinematics_history.get((provider, symbol))
                if provider is not None
                else None
            )
            qualifies, desired_right, reason = self._evaluate_kinematics(
                entry, recent_history=recent_history
            )
            if not qualifies:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reason,
                )
                continue

            self.attempted_minutes.add(dedup_key)

            # Ex-ante gate: NASDAQ must be positive vs. previous trading day's close
            if NASDAQ_MUST_BE_POSITIVE:
                if nq_tracker is not None:
                    nq_ok, nq_reason, nq_snap = nq_tracker.evaluate_buy_gate()
                else:
                    nq_ok, nq_reason, nq_snap = (
                        False,
                        f"nasdaq_down({NASDAQ_SYMBOL}_tracker_unavailable)",
                        {"symbol": NASDAQ_SYMBOL},
                    )
                if not nq_ok:
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        nq_reason,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=nasdaq_down detail=%s "
                        "nasdaq_symbol=%s prev_close=%s current=%s diff=%s minute=%s",
                        symbol,
                        nq_reason,
                        nq_snap.get("symbol", NASDAQ_SYMBOL),
                        nq_snap.get("prev_close") if nq_snap.get("prev_close") is not None else nq_snap.get("open_price"),
                        nq_snap.get("current_price"),
                        nq_snap.get("diff"),
                        minute_key,
                    )
                    continue

            # Ex-ante gate: 30-day daily RSI must strictly exceed rsi_30d_min
            if RSI_30D_ENABLED:
                rsi_30d_val = entry.get("rsi_30d")
                if rsi_30d_val is None and hasattr(self.coordinator, "_compute_rsi_30d"):
                    rsi_30d_val = self.coordinator._compute_rsi_30d(
                        symbol, entry.get("close")
                    )
                    if rsi_30d_val is not None:
                        entry = dict(entry)
                        entry["rsi_30d"] = rsi_30d_val
                rsi_30d_f = None
                if rsi_30d_val is not None and not isinstance(rsi_30d_val, bool):
                    try:
                        cand_f = float(rsi_30d_val)
                        if math.isfinite(cand_f):
                            rsi_30d_f = cand_f
                    except (TypeError, ValueError):
                        rsi_30d_f = None
                if rsi_30d_f is None:
                    r30_reason = f"rsi_30d_unavailable(min>{RSI_30D_MIN:.1f})"
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        r30_reason,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=rsi_30d_unavailable "
                        "detail=%s rsi_30d=n/a min=%s minute=%s",
                        symbol,
                        r30_reason,
                        RSI_30D_MIN,
                        minute_key,
                    )
                    continue
                if rsi_30d_f <= float(RSI_30D_MIN):
                    r30_reason = f"rsi_30d_below_min({rsi_30d_f:.2f}<={RSI_30D_MIN:.1f})"
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        r30_reason,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=rsi_30d_below_min "
                        "detail=%s rsi_30d=%.2f min=%s minute=%s",
                        symbol,
                        r30_reason,
                        rsi_30d_f,
                        RSI_30D_MIN,
                        minute_key,
                    )
                    continue

            last_buy = self.last_buy_by_symbol.get(symbol)
            if (
                last_buy is not None
                and OPTION_BUY_COOLDOWN_MINUTES > 0
                and (now - last_buy).total_seconds() < OPTION_BUY_COOLDOWN_MINUTES * 60
            ):
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "cooldown_active",
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=cooldown_active minute=%s",
                    symbol,
                    minute_key,
                )
                continue

            try:
                await ensure_open_positions()
            except Exception as exc:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"positions_check_failed({type(exc).__name__})",
                )
                self.logger.warning(
                    "OPTION_BUY_POSITIONS_CHECK_FAILED symbol=%s error_type=%s detail=%s",
                    symbol,
                    type(exc).__name__,
                    exc,
                )
                continue

            if open_option_count >= OPTION_BUY_MAX_OPEN_CONTRACTS:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"max_open_contracts({open_option_count}/{OPTION_BUY_MAX_OPEN_CONTRACTS})",
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=max_open_contracts count=%d limit=%d",
                    symbol,
                    open_option_count,
                    OPTION_BUY_MAX_OPEN_CONTRACTS,
                )
                continue

            if not OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING and symbol in open_underlyings:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "underlying_option_already_held",
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=underlying_option_already_held",
                    symbol,
                )
                continue

            cached = self.coordinator.latest_option_contract(
                symbol, max_age_seconds=OPTION_BUY_MAX_AGE_SECONDS
            )
            contract = cached["contract"] if cached else None
            clean_payload = cached.get("clean_payload") if cached else None
            contract_source = cached.get("source") if cached else None

            if contract is None and OPTION_BUY_FETCH_IF_MISSING:
                chain_prov = str(self.option_chain_provider or "alpaca").strip().lower()
                if chain_prov == "tastytrade":
                    tt_chain_client = (
                        self.option_chain_client
                        if isinstance(self.option_chain_client, TastytradeClient)
                        else _build_tastytrade_quote_client(self.credentials)
                    )
                    if tt_chain_client is None:
                        self._log_buy_analysis(
                            minute_key,
                            symbol,
                            provider,
                            entry,
                            "REJECTED",
                            "missing_tastytrade_prod_credentials",
                        )
                        self.logger.warning(
                            "OPTION_BUY_SKIPPED provider=tastytrade symbol=%s reason=missing_tastytrade_prod_credentials",
                            symbol,
                        )
                        continue
                elif not self.credentials.get("alpaca_key") or not self.credentials.get(
                    "alpaca_secret"
                ):
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        "missing_alpaca_credentials",
                    )
                    self.logger.warning(
                        "OPTION_BUY_SKIPPED provider=alpaca symbol=%s reason=missing_alpaca_credentials",
                        symbol,
                    )
                    continue
                try:
                    if chain_prov == "tastytrade":
                        raw_chain_res = await asyncio.to_thread(
                            get_pruned_option_chain_tastytrade,
                            symbol,
                            tt_chain_client,
                            right=desired_right,
                            spot_hint=entry.get("close"),
                            include_greeks=OPTION_CHAIN_INCLUDE_GREEKS,
                            prefer_spot_hint=False,
                        )
                    else:
                        try:
                            _alp_sig_params = inspect.signature(
                                get_pruned_option_chain
                            ).parameters
                        except (TypeError, ValueError):
                            _alp_sig_params = {}
                        _alp_kwargs = {}
                        if "option_type" in _alp_sig_params:
                            _alp_kwargs["option_type"] = str(
                                desired_right or "CALL"
                            ).strip().lower()
                        raw_chain_res = await asyncio.to_thread(
                            get_pruned_option_chain,
                            symbol,
                            self.credentials["alpaca_key"],
                            self.credentials["alpaca_secret"],
                            self.option_chain_client,
                            **_alp_kwargs,
                        )
                    contract, clean_payload = _unpack_pruned_option_chain_result(
                        raw_chain_res
                    )
                    signal_label = "buy"
                    parsed_sym, _, _ = self._extract_contract_details(
                        contract, clean_payload, desired_right=desired_right
                    )
                    src_tag = f"{chain_prov.upper()}_OPTION_BUYER"
                    if contract is not None and parsed_sym:
                        self.coordinator.record_option_contract(
                            symbol=symbol,
                            contract=contract,
                            signal=signal_label,
                            event_time=entry.get("timestamp"),
                            clean_payload=clean_payload,
                            source=src_tag,
                        )
                        contract_source = src_tag
                    await asyncio.to_thread(
                        self._write_fallback_option_chain,
                        symbol,
                        entry.get("rsi"),
                        signal_label,
                        clean_payload,
                    )
                except Exception as exc:
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        f"option_chain_failed({type(exc).__name__}:{str(exc)[:100]})",
                    )
                    self.logger.error(
                        "OPTION_BUY_CHAIN_FAILED provider=%s chain_provider=%s symbol=%s error_type=%s detail=%s",
                        provider or "none",
                        chain_prov,
                        symbol,
                        type(exc).__name__,
                        exc,
                    )
                    continue

            if contract is None:
                chain_err = _extract_option_chain_error_message(contract, clean_payload)
                reject_reason = (
                    f"no_option_contract({chain_err})"
                    if chain_err
                    else "no_contract_from_collect_option_chain"
                )
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_reason,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=%s trigger=%s",
                    symbol,
                    reject_reason,
                    reason,
                )
                continue

            acct_snap = None
            if OPTION_BUY_CONTRACT_SELECTION_MODE != "plus2_otm":
                max_1ct_budget = None
                if OPTION_BUY_CONTRACT_BUDGET_STEPDOWN and (
                    OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0
                    or OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT > 0
                ):
                    try:
                        acct_snap = await ensure_account_snapshot()
                    except Exception as acct_exc:
                        self.logger.warning(
                            "OPTION_BUY_ACCOUNT_CHECK_FAILED symbol=%s stage=contract_selection error_type=%s detail=%s",
                            symbol,
                            type(acct_exc).__name__,
                            acct_exc,
                        )
                        acct_snap = None
                    max_1ct_budget = _compute_max_single_contract_budget(
                        max_single_trade_dollars=OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                        invest_buffer_withhold_pct=OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                        available_to_invest=(
                            acct_snap.get("available_to_invest")
                            if isinstance(acct_snap, dict)
                            else None
                        ),
                        balance_invested=(
                            acct_snap.get("balance_invested")
                            if isinstance(acct_snap, dict)
                            else None
                        ),
                        spent_this_cycle=spent_this_cycle,
                    )
                sel_contract, sel_meta, sel_reject = _select_ex_ante_option_contract(
                    clean_payload,
                    mode=OPTION_BUY_CONTRACT_SELECTION_MODE,
                    desired_right=desired_right,
                    spot_hint=entry.get("close"),
                    max_spread_pct=OPTION_BUY_MAX_SPREAD_PCT,
                    target_delta=OPTION_BUY_CONTRACT_TARGET_DELTA,
                    delta_min=OPTION_BUY_CONTRACT_DELTA_MIN,
                    delta_max=OPTION_BUY_CONTRACT_DELTA_MAX,
                    min_open_interest=OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
                    min_volume=OPTION_BUY_CONTRACT_MIN_VOLUME,
                    max_contract_dollars=max_1ct_budget,
                    budget_stepdown=OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
                    limit_aggression=OPTION_BUY_LIMIT_AGGRESSION,
                    order_type=OPTION_BUY_ORDER_TYPE,
                    open_contracts=open_contracts,
                    require_right_match=OPTION_BUY_REQUIRE_RIGHT_MATCH,
                )
                if sel_contract is None:
                    reject_reason = sel_reject or f"no_candidate_matched(mode={OPTION_BUY_CONTRACT_SELECTION_MODE})"
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        reject_reason,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=%s mode=%s",
                        symbol,
                        reject_reason,
                        OPTION_BUY_CONTRACT_SELECTION_MODE,
                    )
                    continue
                contract = sel_contract
                sel_parts = [f"rank={sel_meta.get('otm_rank'):+d}"]
                if sel_meta.get("spread_pct") is not None:
                    sel_parts.append(f"spr={sel_meta['spread_pct']:.2f}%")
                if sel_meta.get("delta") is not None:
                    sel_parts.append(f"d={abs(float(sel_meta['delta'])):.2f}")
                if sel_meta.get("score") is not None:
                    sel_parts.append(f"score={sel_meta['score']:.2f}")
                if sel_meta.get("stepped_down"):
                    sel_parts.append("stepdown")
                reason = f"{reason}|sel={OPTION_BUY_CONTRACT_SELECTION_MODE}({','.join(sel_parts)})"

            contract_symbol, limit_price, inferred_right = (
                self._extract_contract_details(
                    contract, clean_payload, desired_right=desired_right
                )
            )
            if not contract_symbol:
                chain_err = _extract_option_chain_error_message(contract, clean_payload)
                reject_reason = (
                    f"unparseable_contract({chain_err})"
                    if chain_err
                    else "unparseable_contract"
                )
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_reason,
                )
                self.logger.warning(
                    "OPTION_BUY_SKIPPED symbol=%s reason=%s raw_contract=%s",
                    symbol,
                    reject_reason,
                    contract,
                )
                continue

            if OPTIONS_ONLY and not _is_option_contract_symbol(contract_symbol):
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"options_only_non_option_contract(contract={contract_symbol})",
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=options_only_non_option_contract",
                    symbol,
                    contract_symbol,
                )
                continue

            if (
                OPTION_BUY_REQUIRE_RIGHT_MATCH
                and inferred_right is not None
                and inferred_right != desired_right
            ):
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"right_mismatch(expected={desired_right},got={inferred_right})",
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=right_mismatch expected=%s got=%s",
                    symbol,
                    contract_symbol,
                    desired_right,
                    inferred_right,
                )
                continue

            if contract_symbol in open_contracts:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "contract_already_held",
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=contract_already_held",
                    symbol,
                    contract_symbol,
                )
                continue

            contract_bid, contract_ask = self._extract_contract_quote(
                contract,
                clean_payload,
                contract_symbol=contract_symbol,
                desired_right=desired_right,
            )
            if contract_bid is not None and contract_bid <= 0:
                contract_bid = None
            if contract_ask is not None and contract_ask <= 0:
                contract_ask = None
            if contract_bid is None or contract_ask is None:
                live_bid, live_ask = await asyncio.to_thread(
                    self._fetch_option_quote, contract_symbol
                )
                if contract_bid is None and live_bid is not None and live_bid > 0:
                    contract_bid = live_bid
                if contract_ask is None and live_ask is not None and live_ask > 0:
                    contract_ask = live_ask

            if (
                contract_bid is not None
                and contract_ask is not None
                and contract_bid > 0
                and contract_ask >= contract_bid
            ):
                mid_quote = (contract_bid + contract_ask) / 2.0
                spread_pct = (
                    ((contract_ask - contract_bid) / mid_quote) * 100.0
                    if mid_quote > 0
                    else 0.0
                )
                if (
                    OPTION_BUY_MAX_SPREAD_PCT > 0
                    and spread_pct > OPTION_BUY_MAX_SPREAD_PCT
                ):
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        f"spread_too_wide({spread_pct:.2f}%>{OPTION_BUY_MAX_SPREAD_PCT:.2f}%)",
                        contract_symbol=contract_symbol,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=spread_too_wide "
                        "spread_pct=%.2f%% max=%.2f%% bid=%.2f ask=%.2f",
                        symbol,
                        contract_symbol,
                        spread_pct,
                        OPTION_BUY_MAX_SPREAD_PCT,
                        contract_bid,
                        contract_ask,
                    )
                    continue
            elif OPTION_BUY_MAX_SPREAD_PCT > 0:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"missing_quote_for_spread_check(bid={contract_bid},ask={contract_ask})",
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=missing_quote_for_spread_check bid=%s ask=%s",
                    symbol,
                    contract_symbol,
                    contract_bid,
                    contract_ask,
                )
                continue

            if OPTION_BUY_ORDER_TYPE == "limit":
                if (
                    contract_bid is not None
                    and contract_ask is not None
                    and contract_ask >= contract_bid
                ):
                    raw_lp = (
                        contract_bid
                        + (contract_ask - contract_bid) * OPTION_BUY_LIMIT_AGGRESSION
                    )
                    limit_price = round(
                        max(0.01, min(contract_ask, max(contract_bid, raw_lp))), 2
                    )
                elif (
                    limit_price is None or limit_price <= 0
                ) and contract_ask is not None:
                    limit_price = round(max(0.01, contract_ask), 2)
                elif (
                    limit_price is None or limit_price <= 0
                ) and contract_bid is not None:
                    limit_price = round(max(0.01, contract_bid), 2)

            est_unit_price = (
                limit_price
                if (
                    OPTION_BUY_ORDER_TYPE == "limit"
                    and limit_price is not None
                    and limit_price > 0
                )
                else (
                    contract_ask
                    if contract_ask is not None
                    else (contract_bid if contract_bid is not None else limit_price)
                )
            )
            if acct_snap is None and (
                OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0
                or OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT > 0
            ):
                try:
                    acct_snap = await ensure_account_snapshot()
                except Exception as acct_exc:
                    self.logger.warning(
                        "OPTION_BUY_ACCOUNT_CHECK_FAILED symbol=%s contract=%s error_type=%s detail=%s",
                        symbol,
                        contract_symbol,
                        type(acct_exc).__name__,
                        acct_exc,
                    )
                    acct_snap = None

            order_qty, budget_reject, budget_info = _calculate_budget_scaled_qty(
                OPTION_BUY_QTY,
                est_unit_price,
                max_single_trade_dollars=OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                invest_buffer_withhold_pct=OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                available_to_invest=(
                    acct_snap.get("available_to_invest")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                balance_invested=(
                    acct_snap.get("balance_invested")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                spent_this_cycle=spent_this_cycle,
                multiplier=100.0,
            )
            if budget_reject or order_qty < 1:
                c_cost = budget_info.get("contract_cost")
                rem_b = budget_info.get("remaining_investable_budget")
                reject_detail = (
                    f"{budget_reject}("
                    f"1ct=${c_cost:.2f}" if c_cost is not None else f"{budget_reject}(1ct=n/a"
                )
                if OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0:
                    reject_detail += f",single_cap=${OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS:.2f}"
                if rem_b is not None:
                    reject_detail += f",rem_budget=${rem_b:.2f},withhold={OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT:.1f}%"
                reject_detail += ")"
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_detail,
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=%s desired_qty=%d "
                    "contract_cost=%s single_cap=%.2f remaining_budget=%s withhold_pct=%.1f%%",
                    symbol,
                    contract_symbol,
                    budget_reject or "budget_limit",
                    OPTION_BUY_QTY,
                    _fmt_log_total(c_cost),
                    OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                    _fmt_log_total(rem_b),
                    OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                )
                continue

            if budget_info.get("scaled_down"):
                reason = f"{reason}|qty_scaled({OPTION_BUY_QTY}->{order_qty}:{budget_info.get('scale_reason')})"
                self.logger.info(
                    "OPTION_BUY_QTY_SCALED_DOWN symbol=%s contract=%s orig_qty=%d scaled_qty=%d "
                    "unit_price=%s contract_cost=%s total_purchase=%s single_cap=%.2f "
                    "remaining_budget=%s withhold_pct=%.1f%% reason=%s",
                    symbol,
                    contract_symbol,
                    OPTION_BUY_QTY,
                    order_qty,
                    _fmt_log_price(est_unit_price),
                    _fmt_log_total(budget_info.get("contract_cost")),
                    _fmt_log_total(_compute_order_total(est_unit_price, order_qty, is_option=True)),
                    OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                    _fmt_log_total(budget_info.get("remaining_investable_budget")),
                    OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                    budget_info.get("scale_reason"),
                )

            total_purchase = _compute_order_total(
                est_unit_price, order_qty, is_option=True
            )

            if OPTION_BUY_DRY_RUN:
                tt_dry_info = "local"
                if isinstance(self.client, TastytradeClient):
                    try:
                        tt_dry_res = await asyncio.to_thread(
                            self.client.dry_run_order,
                            contract_symbol,
                            order_qty,
                            "buy",
                            OPTION_BUY_ORDER_TYPE,
                            limit_price if OPTION_BUY_ORDER_TYPE == "limit" else None,
                            "Day",
                            True,
                            symbol,
                        )
                        tt_dry_info = f"server_{getattr(tt_dry_res, 'status', 'ok')}"
                    except Exception as dry_exc:
                        tt_dry_info = f"server_err:{type(dry_exc).__name__}"
                        self.logger.warning(
                            "OPTION_BUY_SERVER_DRY_RUN_FAILED provider=tastytrade symbol=%s contract=%s detail=%s",
                            symbol,
                            contract_symbol,
                            dry_exc,
                        )
                self.dry_run_orders += 1
                buys_this_cycle += 1
                if total_purchase is not None and total_purchase > 0:
                    spent_this_cycle += float(total_purchase)
                self.last_buy_by_symbol[symbol] = now
                self.last_order_utc = now.isoformat()
                self.last_order_contract = contract_symbol
                self.last_order_symbol = symbol
                self.last_order_reason = reason
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "QUALIFIED_DRY_RUN",
                    reason,
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s provider=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s limit_price=%s total_purchase=%s "
                    "right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    provider,
                    symbol,
                    contract_symbol,
                    order_qty,
                    OPTION_BUY_ORDER_TYPE,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    (
                        _fmt_log_price(limit_price)
                        if OPTION_BUY_ORDER_TYPE == "limit"
                        else "n/a"
                    ),
                    _fmt_log_total(total_purchase),
                    inferred_right or desired_right,
                    contract_source,
                    reason,
                    entry.get("projected_price_next"),
                    entry.get("rsi"),
                )
                logging.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s symbol=%s contract=%s qty=%d order_type=%s "
                    "bid=%s ask=%s total_purchase=%s trigger=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    symbol,
                    contract_symbol,
                    order_qty,
                    OPTION_BUY_ORDER_TYPE,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_total(total_purchase),
                    reason,
                )
                continue

            eff_buy_order_type = OPTION_BUY_ORDER_TYPE
            eff_buy_limit = limit_price
            try:
                try:
                    order = await asyncio.to_thread(
                        self._submit_option_order,
                        contract_symbol,
                        order_qty,
                        eff_buy_limit,
                        False,
                    )
                except Exception as submit_exc:
                    if eff_buy_order_type != "limit" and _is_no_quote_market_rejection(
                        submit_exc
                    ):
                        fallback_candidates = [
                            eff_buy_limit,
                            contract_ask,
                            contract_bid,
                            self._first_pos_float(
                                contract, ("close_price", "mark_price", "last_price")
                            ),
                        ]
                        fallback_lp = next(
                            (
                                round(max(0.01, float(p)), 2)
                                for p in fallback_candidates
                                if p is not None
                                and math.isfinite(float(p))
                                and float(p) > 0
                            ),
                            None,
                        )
                        if fallback_lp is None:
                            raise
                        fb_qty, fb_reject, _ = _calculate_budget_scaled_qty(
                            order_qty,
                            fallback_lp,
                            max_single_trade_dollars=OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                            invest_buffer_withhold_pct=OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                            available_to_invest=(
                                acct_snap.get("available_to_invest")
                                if isinstance(acct_snap, dict)
                                else None
                            ),
                            balance_invested=(
                                acct_snap.get("balance_invested")
                                if isinstance(acct_snap, dict)
                                else None
                            ),
                            spent_this_cycle=spent_this_cycle,
                            multiplier=100.0,
                        )
                        if fb_reject or fb_qty < 1:
                            raise ValueError(
                                f"fallback_limit_exceeds_budget:{fb_reject or 'budget_limit'}@limit={fallback_lp:.2f}"
                            )
                        order_qty = fb_qty
                        eff_buy_order_type = "limit"
                        eff_buy_limit = fallback_lp
                        est_unit_price = fallback_lp
                        total_purchase = _compute_order_total(
                            est_unit_price, order_qty, is_option=True
                        )
                        self.logger.warning(
                            "OPTION_BUY_MARKET_FALLBACK_TO_LIMIT symbol=%s contract=%s "
                            "qty=%d limit_price=%.2f reason=no_available_quote",
                            symbol,
                            contract_symbol,
                            order_qty,
                            fallback_lp,
                        )
                        order = await asyncio.to_thread(
                            self._submit_option_order,
                            contract_symbol,
                            order_qty,
                            fallback_lp,
                            True,
                        )
                    else:
                        raise

                order_id = getattr(order, "id", None)
                order_status = getattr(order, "status", "submitted")
                filled_avg = self._first_pos_float(order, ("filled_avg_price",))
                actual_unit_price = (
                    filled_avg if filled_avg is not None else est_unit_price
                )
                actual_total_purchase = _compute_order_total(
                    actual_unit_price, order_qty, is_option=True
                )
                exec_at = datetime.now(UTC)
                raw_submitted = getattr(order, "submitted_at", None) or getattr(
                    order, "created_at", None
                )
                if (
                    isinstance(raw_submitted, datetime)
                    and raw_submitted.tzinfo is not None
                ):
                    exec_at = as_utc(raw_submitted)
                elif isinstance(raw_submitted, str) and raw_submitted.strip():
                    try:
                        parsed_sub = datetime.fromisoformat(
                            raw_submitted.strip().replace("Z", "+00:00")
                        )
                        if parsed_sub.tzinfo is not None:
                            exec_at = as_utc(parsed_sub)
                    except ValueError:
                        pass

                self.orders_submitted += 1
                buys_this_cycle += 1
                committed_amt = (
                    actual_total_purchase
                    if actual_total_purchase is not None
                    else total_purchase
                )
                if committed_amt is not None and committed_amt > 0:
                    spent_this_cycle += float(committed_amt)
                self.last_error_detail = None
                open_option_count += 1
                open_contracts.add(contract_symbol)
                open_underlyings.add(symbol)
                self.last_buy_by_symbol[symbol] = exec_at
                self.last_order_utc = exec_at.isoformat()
                self.last_order_contract = contract_symbol
                self.last_order_symbol = symbol
                self.last_order_reason = reason
                self.coordinator.record_option_buy_event(
                    symbol=symbol,
                    executed_at=exec_at,
                    contract=contract_symbol,
                    qty=order_qty,
                    order_id=order_id,
                    trigger_minute=minute_key,
                    reason=reason,
                    rsi=entry.get("rsi"),
                    dry_run=False,
                )
                if hasattr(self.coordinator, "option_history"):
                    self.coordinator.option_history.attach_clients(
                        credentials=self.credentials,
                        trading_client=self.client,
                        option_data_client=self.option_data_client,
                    )
                    self.coordinator.option_history.record_buy(
                        contract=contract_symbol,
                        underlying=symbol,
                        qty=order_qty,
                        entry_price=actual_unit_price,
                        executed_at=exec_at,
                        order_id=order_id,
                        reason=reason,
                        dry_run=False,
                        is_option=True,
                    )
                    if filled_avg is None and order_id is not None:
                        self.coordinator.option_history.schedule_order_fill_refresh(
                            self.client, order_id, contract_symbol, side="buy"
                        )
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "QUALIFIED_SUBMITTED",
                    reason,
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SUBMITTED order_id=%s status=%s provider=%s symbol=%s "
                    "contract=%s qty=%d order_type=%s bid=%s ask=%s limit_price=%s "
                    "total_purchase=%s right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s",
                    order_id,
                    order_status,
                    provider,
                    symbol,
                    contract_symbol,
                    order_qty,
                    eff_buy_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    (
                        _fmt_log_price(eff_buy_limit)
                        if eff_buy_order_type == "limit"
                        else "n/a"
                    ),
                    _fmt_log_total(actual_total_purchase),
                    inferred_right or desired_right,
                    contract_source,
                    reason,
                    entry.get("projected_price_next"),
                    entry.get("rsi"),
                )
                logging.info(
                    "OPTION_BUY_SUBMITTED order_id=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s total_purchase=%s trigger=%s",
                    order_id,
                    symbol,
                    contract_symbol,
                    order_qty,
                    eff_buy_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_total(actual_total_purchase),
                    reason,
                )
            except Exception as exc:
                self.last_status = f"order_error: {type(exc).__name__}"
                self.last_error_detail = (
                    f"{symbol} ({contract_symbol}): {str(exc)[:140]}"
                )
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "QUALIFIED_ORDER_FAILED",
                    f"{type(exc).__name__}:{str(exc)[:120]}",
                    contract_symbol=contract_symbol,
                )
                self.logger.error(
                    "OPTION_BUY_FAILED provider=%s symbol=%s contract=%s error_type=%s detail=%s",
                    provider or "none",
                    symbol,
                    contract_symbol,
                    type(exc).__name__,
                    exc,
                )

        if not str(self.last_status).startswith("order_error"):
            self.last_status = (
                "watching_dry_run" if OPTION_BUY_DRY_RUN else "watching_live"
            )

    async def run(self):
        self.coordinator.attach_event_loop(asyncio.get_running_loop())
        if not OPTION_BUY_ENABLED:
            self.last_status = "disabled"
            self.logger.info("OPTION_BUYER_DISABLED reason=OPTION_BUY_ENABLED=false")
            return
        if self.client is None:
            self.last_status = "disabled"
            self.logger.warning(
                "OPTION_BUYER_DISABLED provider=%s reason=missing_credentials",
                self.transaction_provider,
            )
            return

        self.last_status = "watching_dry_run" if OPTION_BUY_DRY_RUN else "watching_live"
        self.logger.info(
            "OPTION_BUYER_START mode=%s options_only=%s entry_mode=%s sel_mode=%s win_et=%s..%s rsi_low<=%.2f lookback=%dm bounce_rsi<=%.2f qty=%d order_type=%s aggr=%.2f "
            "max_spread=%.2f%% pos_vel=%s max_per_min=%d cooldown_min=%d max_open=%d allowed=%s",
            self.mode,
            OPTIONS_ONLY,
            OPTION_BUY_ENTRY_MODE,
            OPTION_BUY_CONTRACT_SELECTION_MODE,
            OPTION_BUY_ENTRY_WINDOW_START_ET or "*",
            OPTION_BUY_ENTRY_WINDOW_END_ET or "*",
            OPTION_CHAIN_RSI_LOW,
            OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
            OPTION_BUY_BOUNCE_RSI_MAX,
            OPTION_BUY_QTY,
            OPTION_BUY_ORDER_TYPE,
            OPTION_BUY_LIMIT_AGGRESSION,
            OPTION_BUY_MAX_SPREAD_PCT,
            OPTION_BUY_REQUIRE_POSITIVE_VELOCITY,
            OPTION_BUY_MAX_BUYS_PER_MINUTE,
            OPTION_BUY_COOLDOWN_MINUTES,
            OPTION_BUY_MAX_OPEN_CONTRACTS,
            sorted(OPTION_BUY_ALLOWED_FORECASTS),
        )
        wake_event = self.coordinator.subscribe_minute_finalized()
        last_processed_minute = self.coordinator.last_finalized
        while True:
            try:
                now = datetime.now(UTC)
                next_wake = (
                    now.replace(second=0, microsecond=0)
                    + MINUTE
                    + self.coordinator.delay
                    + timedelta(seconds=1)
                )
                wait_sec = max(1.0, (next_wake - now).total_seconds())
                try:
                    await asyncio.wait_for(wake_event.wait(), timeout=wait_sec)
                    wake_event.clear()
                except asyncio.TimeoutError:
                    pass

                cur_finalized = self.coordinator.last_finalized
                if cur_finalized is not None and cur_finalized != last_processed_minute:
                    await self.evaluate_and_buy(cur_finalized)
                    last_processed_minute = cur_finalized
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_status = f"error: {type(exc).__name__}"
                self.logger.warning(
                    "OPTION_BUYER_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
                await asyncio.sleep(2.0)


class OptionSeller:
    """Async task synced to 1-minute finalization that inspects all held positions
    in the configured broker account (Alpaca or Tastytrade) and submits SELL orders
    when underlying RSI >= OPTION_CHAIN_RSI_HIGH and kinematic metrics are favorable."""

    def __init__(
        self,
        keys,
        coordinator,
        client=None,
        option_data_client=None,
        stock_data_client=None,
    ):
        self.provider = "OPTION_SELLER"
        self.credentials = dict(keys or {})
        self.coordinator = coordinator
        self.transaction_provider = (
            str(OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = make_logger("OPTION_SELLER", self.transaction_provider.upper())
        self.client = (
            client
            if client is not None
            else build_trading_client(self.credentials, paper=OPTION_SELL_PAPER)
        )
        self.option_data_client = option_data_client
        self.stock_data_client = stock_data_client
        self.last_status = "uninitialized"
        if OPTION_SELL_DRY_RUN:
            self.mode = "dry_run"
        elif self.transaction_provider == "tastytrade":
            self.mode = (
                self.client.transaction_env
                if isinstance(self.client, TastytradeClient)
                else TASTYTRADE_TRANSACTION_ENV
            )
        else:
            self.mode = "paper" if OPTION_SELL_PAPER else "live"
        self.last_eval_minute_utc = None
        self.last_order_utc = None
        self.last_order_contract = None
        self.last_order_symbol = None
        self.last_order_reason = None
        self.last_error_detail = None
        self.last_positions_checked = 0
        self.orders_submitted = 0
        self.dry_run_orders = 0
        self.profit_target_orders = 0
        self.trailing_stop_orders = 0
        self.stop_loss_orders = 0
        self.last_sell_by_symbol = {}
        self.first_seen_at_by_symbol = {}
        self.peak_profit_state_by_symbol = {}
        self.stop_loss_state_by_symbol = {}
        self.dynamic_rules_state_by_symbol = {}
        self.dynamic_shadow_alerts = 0
        self.dynamic_action_orders = 0
        self.attempted_minutes = set()
        self._exit_chain_client = None
        self._exit_chain_dry_captured = set()
        self._open_capture_lock = asyncio.Lock()
        self._open_capture_minutes = set()
        self.open_capture_count = 0
        self.open_capture_errors = 0
        self.last_open_capture_utc = None

    def _resolve_exit_chain_client(self, chain_prov):
        if self._exit_chain_client is not None:
            return self._exit_chain_client
        if chain_prov == "tastytrade":
            if isinstance(self.client, TastytradeClient) and self.client.has_env_credentials("prod"):
                self._exit_chain_client = self.client
                return self._exit_chain_client
            if isinstance(self.option_data_client, TastytradeClient):
                self._exit_chain_client = self.option_data_client
                return self._exit_chain_client
            self._exit_chain_client = _build_tastytrade_quote_client(self.credentials)
            return self._exit_chain_client
        if self.stock_data_client is not None and not isinstance(
            self.stock_data_client, TastytradeClient
        ):
            self._exit_chain_client = self.stock_data_client
            return self._exit_chain_client
        self._exit_chain_client = build_option_chain_client(self.credentials)
        return self._exit_chain_client

    def _capture_exit_option_chain_sync(
        self, underlying, contract_sym, trigger_kind, rsi, sell_dt
    ):
        is_opt, parsed_und, parsed_right, _, parsed_expiry = _parse_occ_contract(
            contract_sym
        )
        if not is_opt or not parsed_expiry:
            return None
        und = str(underlying or parsed_und or "").strip().upper()
        if not und:
            return None
        chain_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        chain_client = self._resolve_exit_chain_client(chain_prov)
        if chain_client is None:
            return None

        eff_right = "PUT" if parsed_right == "PUT" else "CALL"
        if chain_prov == "tastytrade":
            raw_res = get_pruned_option_chain_tastytrade(
                und,
                chain_client,
                right=eff_right,
                expiration_date=parsed_expiry,
                include_greeks=OPTION_CHAIN_INCLUDE_GREEKS,
            )
        else:
            api_key = self.credentials.get("alpaca_key")
            api_secret = self.credentials.get("alpaca_secret")
            if not api_key or not api_secret:
                return None
            try:
                sig_params = inspect.signature(get_pruned_option_chain).parameters
            except (TypeError, ValueError):
                sig_params = {}
            kwargs = {}
            if "expiration_date" in sig_params:
                kwargs["expiration_date"] = parsed_expiry
            if "option_type" in sig_params:
                kwargs["option_type"] = eff_right.lower()
            raw_res = get_pruned_option_chain(
                und, api_key, api_secret, chain_client, **kwargs
            )

        _, clean_payload = _unpack_pruned_option_chain_result(raw_res)
        if not isinstance(clean_payload, dict) or clean_payload.get("error"):
            return None

        enriched_payload = dict(clean_payload)
        enriched_payload["exit_contract"] = str(contract_sym or "").strip().upper()
        enriched_payload["exit_trigger"] = str(trigger_kind or "sell").strip()
        enriched_payload["sell_utc_timestamp"] = as_utc(sell_dt).isoformat()

        directory = LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe_und = "".join(c if c.isalnum() or c in "-_." else "_" for c in und)
        safe_trig = "".join(
            c if c.isalnum() or c in "-_" else "_"
            for c in str(trigger_kind or "sell")
        ).upper()
        dt_disp = as_display_tz(sell_dt)
        tz_lbl = "".join(c for c in display_tz_abbr(dt_disp) if c.isalnum()) or "TZ"
        stamp = f"{dt_disp.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        rsi_val = _opt_safe_float(rsi, None)
        rsi_tag = f"{rsi_val:.2f}" if rsi_val is not None else "na"
        path = (
            directory
            / f"optionchain-OPTION_SELLER-{chain_prov.upper()}-{safe_und}-SELL-{safe_trig}-rsi{rsi_tag}-{stamp}-{uuid4().hex[:6]}.json"
        )
        path.write_text(
            json.dumps(enriched_payload, indent=2, default=str), encoding="utf-8"
        )
        self.logger.info(
            "OPTION_SELL_CHAIN_CAPTURED provider=%s underlying=%s contract=%s trigger=%s expiry=%s file=%s",
            chain_prov,
            und,
            contract_sym,
            trigger_kind,
            parsed_expiry,
            path.name,
        )
        return path

    async def _capture_exit_option_chain_async(
        self, underlying, contract_sym, trigger_kind, rsi, sell_dt
    ):
        try:
            await asyncio.to_thread(
                self._capture_exit_option_chain_sync,
                underlying,
                contract_sym,
                trigger_kind,
                rsi,
                sell_dt,
            )
        except Exception as exc:
            self.logger.warning(
                "OPTION_SELL_CHAIN_CAPTURE_FAILED underlying=%s contract=%s trigger=%s error_type=%s detail=%s",
                underlying,
                contract_sym,
                trigger_kind,
                type(exc).__name__,
                exc,
            )

    def _schedule_exit_option_chain_capture(
        self, underlying, contract_sym, trigger_kind, rsi, sell_dt, is_dry_run=False
    ):
        sym = str(contract_sym or "").strip().upper()
        if not sym or not _is_option_contract_symbol(sym):
            return
        if is_dry_run:
            if sym in self._exit_chain_dry_captured:
                return
            if len(self._exit_chain_dry_captured) > 500:
                self._exit_chain_dry_captured.clear()
            self._exit_chain_dry_captured.add(sym)
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(
                self._capture_exit_option_chain_async(
                    underlying, sym, trigger_kind, rsi, sell_dt
                )
            )
        except RuntimeError:
            pass

    def _fetch_open_contract_quotes_sync(self, contract_symbols):
        """Approach 1 (contract_quote): Batched live bid/ask/spread/Greeks snapshot for open OCC contracts."""
        syms = sorted(
            {
                str(s or "").strip().upper()
                for s in (contract_symbols or [])
                if _is_option_contract_symbol(str(s or "").strip().upper())
            }
        )
        if not syms:
            return {}

        chain_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        results = {}

        if chain_prov == "tastytrade":
            tt_client = self._resolve_exit_chain_client("tastytrade")
            if not isinstance(tt_client, TastytradeClient):
                return {}
            opt_quotes = tt_client.get_quotes_batch(syms, is_option=True) or {}
            need_greeks_map = {}

            def _raw_num(raw_dict, *keys):
                if not isinstance(raw_dict, dict):
                    return None
                for k in keys:
                    if raw_dict.get(k) is not None:
                        v = _opt_safe_float(raw_dict.get(k), None)
                        if v is not None:
                            return v
                return None

            for sym in syms:
                q = opt_quotes.get(sym)
                if q is None:
                    continue
                raw_q = getattr(q, "raw", None)
                bid_v = _opt_safe_float(getattr(q, "bid_price", None), None)
                ask_v = _opt_safe_float(getattr(q, "ask_price", None), None)
                bid_v = round(bid_v, 4) if (bid_v is not None and bid_v > 0) else None
                ask_v = round(ask_v, 4) if (ask_v is not None and ask_v > 0) else None
                mid_v = (
                    round((bid_v + ask_v) / 2.0, 4)
                    if (bid_v is not None and ask_v is not None and ask_v >= bid_v)
                    else _opt_safe_float(getattr(q, "mid_price", None), None)
                )
                if mid_v is not None and mid_v <= 0:
                    mid_v = None
                spr_v = (
                    round(((ask_v - bid_v) / mid_v) * 100.0, 2)
                    if (bid_v is not None and ask_v is not None and mid_v and mid_v > 0 and ask_v >= bid_v)
                    else None
                )
                delta_v = _raw_num(raw_q, "delta")
                gamma_v = _raw_num(raw_q, "gamma")
                theta_v = _raw_num(raw_q, "theta")
                vega_v = _raw_num(raw_q, "vega")
                iv_v = _raw_num(raw_q, "volatility", "implied-volatility", "implied_volatility", "iv")
                vol_v = _raw_num(raw_q, "volume")
                oi_v = _raw_num(raw_q, "open-interest", "open_interest", "openInterest")
                if delta_v is None:
                    need_greeks_map[sym] = _to_dxlink_option_symbol(sym)
                results[sym] = {
                    "bid": bid_v,
                    "ask": ask_v,
                    "mid": round(mid_v, 4) if mid_v is not None else None,
                    "spread_pct": spr_v,
                    "delta": round(delta_v, 4) if delta_v is not None else None,
                    "gamma": round(gamma_v, 4) if gamma_v is not None else None,
                    "theta": round(theta_v, 4) if theta_v is not None else None,
                    "vega": round(vega_v, 4) if vega_v is not None else None,
                    "iv": round(iv_v, 4) if iv_v is not None else None,
                    "volume": int(vol_v) if vol_v is not None else None,
                    "open_interest": int(oi_v) if oi_v is not None else None,
                }
            if (
                OPTION_CHAIN_INCLUDE_GREEKS
                and need_greeks_map
                and hasattr(tt_client, "get_option_greeks_batch")
            ):
                try:
                    gmap = tt_client.get_option_greeks_batch(need_greeks_map) or {}
                    for sym, g in gmap.items():
                        if sym in results and isinstance(g, dict):
                            for gk in ("delta", "gamma", "theta", "vega", "iv"):
                                if results[sym].get(gk) is None and g.get(gk) is not None:
                                    results[sym][gk] = round(float(g[gk]), 4)
                except Exception as exc:
                    self.logger.debug(
                        "OPEN_CAPTURE_GREEKS_FAILED provider=tastytrade detail=%s", exc
                    )
            return results

        # Alpaca single batched REST snapshot call for all open OCC contracts
        api_key = self.credentials.get("alpaca_key")
        api_secret = self.credentials.get("alpaca_secret")
        if not api_key or not api_secret:
            return {}

        snapshots = {}
        for feed_opt in ("indicative", None):
            params = {"symbols": ",".join(syms)}
            if feed_opt:
                params["feed"] = feed_opt
            url = (
                "https://data.alpaca.markets/v1beta1/options/snapshots?"
                + urllib.parse.urlencode(params)
            )
            req = urllib.request.Request(url)
            req.add_header("APCA-API-KEY-ID", api_key)
            req.add_header("APCA-API-SECRET-KEY", api_secret)
            req.add_header("accept", "application/json")
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                snaps = payload.get("snapshots") if isinstance(payload, dict) else None
                if isinstance(snaps, dict) and snaps:
                    snapshots = snaps
                    break
            except Exception as exc:
                if feed_opt is None:
                    self.logger.warning(
                        "OPEN_CAPTURE_QUOTE_FAILED provider=alpaca symbols=%s error_type=%s detail=%s",
                        ",".join(syms),
                        type(exc).__name__,
                        exc,
                    )

        for sym in syms:
            details = snapshots.get(sym)
            if not isinstance(details, dict):
                continue
            lq = details.get("latestQuote") or {}
            gr = details.get("greeks") or {}
            db = details.get("dailyBar") or {}
            bid_v = _opt_safe_float(lq.get("bp"), None)
            ask_v = _opt_safe_float(lq.get("ap"), None)
            bid_v = round(bid_v, 4) if (bid_v is not None and bid_v > 0) else None
            ask_v = round(ask_v, 4) if (ask_v is not None and ask_v > 0) else None
            mid_v = (
                round((bid_v + ask_v) / 2.0, 4)
                if (bid_v is not None and ask_v is not None and ask_v >= bid_v)
                else None
            )
            spr_v = (
                round(((ask_v - bid_v) / mid_v) * 100.0, 2)
                if (bid_v is not None and ask_v is not None and mid_v and mid_v > 0 and ask_v >= bid_v)
                else None
            )
            delta_v = _opt_safe_float(gr.get("delta"), None)
            gamma_v = _opt_safe_float(gr.get("gamma"), None)
            theta_v = _opt_safe_float(gr.get("theta"), None)
            vega_v = _opt_safe_float(gr.get("vega"), None)
            iv_v = _opt_safe_float(details.get("impliedVolatility"), None)
            vol_v = _opt_safe_float(db.get("v"), None)
            oi_v = _opt_safe_float(details.get("openInterest"), None)
            results[sym] = {
                "bid": bid_v,
                "ask": ask_v,
                "mid": mid_v,
                "spread_pct": spr_v,
                "delta": round(delta_v, 4) if delta_v is not None else None,
                "gamma": round(gamma_v, 4) if gamma_v is not None else None,
                "theta": round(theta_v, 4) if theta_v is not None else None,
                "vega": round(vega_v, 4) if vega_v is not None else None,
                "iv": round(iv_v, 4) if iv_v is not None else None,
                "volume": int(vol_v) if vol_v is not None else None,
                "open_interest": int(oi_v) if oi_v is not None else None,
            }
        return results

    def _capture_hold_option_chain_sync(
        self, underlying, right, expiry, contracts, rsi, capture_dt
    ):
        """Approach 2 (full_chain): Capture & persist a full pruned option chain snapshot for an open position."""
        und = str(underlying or "").strip().upper()
        if not und or not expiry:
            return None
        chain_prov = str(OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        chain_client = self._resolve_exit_chain_client(chain_prov)
        if chain_client is None:
            return None

        eff_right = "PUT" if str(right or "").upper() == "PUT" else "CALL"
        if chain_prov == "tastytrade":
            raw_res = get_pruned_option_chain_tastytrade(
                und,
                chain_client,
                right=eff_right,
                expiration_date=expiry,
                include_greeks=OPTION_CHAIN_INCLUDE_GREEKS,
            )
        else:
            api_key = self.credentials.get("alpaca_key")
            api_secret = self.credentials.get("alpaca_secret")
            if not api_key or not api_secret:
                return None
            try:
                sig_params = inspect.signature(get_pruned_option_chain).parameters
            except (TypeError, ValueError):
                sig_params = {}
            kwargs = {}
            if "expiration_date" in sig_params:
                kwargs["expiration_date"] = expiry
            if "option_type" in sig_params:
                kwargs["option_type"] = eff_right.lower()
            raw_res = get_pruned_option_chain(
                und, api_key, api_secret, chain_client, **kwargs
            )

        _, clean_payload = _unpack_pruned_option_chain_result(raw_res)
        if not isinstance(clean_payload, dict) or clean_payload.get("error"):
            return None

        enriched_payload = dict(clean_payload)
        enriched_payload["hold_contracts"] = sorted(
            {str(c).strip().upper() for c in (contracts or []) if c}
        )
        enriched_payload["hold_trigger"] = "hold_1m"
        enriched_payload["utc_timestamp"] = as_utc(capture_dt).isoformat()

        directory = LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe_und = "".join(c if c.isalnum() or c in "-_." else "_" for c in und)
        dt_disp = as_display_tz(capture_dt)
        tz_lbl = "".join(c for c in display_tz_abbr(dt_disp) if c.isalnum()) or "TZ"
        stamp = f"{dt_disp.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        rsi_val = _opt_safe_float(rsi, None)
        rsi_tag = f"{rsi_val:.2f}" if rsi_val is not None else "na"
        path = (
            directory
            / f"optionchain-OPTION_SELLER-{chain_prov.upper()}-{safe_und}-HOLD_1M-rsi{rsi_tag}-{stamp}-{uuid4().hex[:6]}.json"
        )
        path.write_text(
            json.dumps(enriched_payload, indent=2, default=str), encoding="utf-8"
        )
        self.logger.info(
            "OPTION_HOLD_CHAIN_CAPTURED provider=%s underlying=%s contracts=%s expiry=%s file=%s",
            chain_prov,
            und,
            ",".join(enriched_payload["hold_contracts"]),
            expiry,
            path.name,
        )
        return path

    async def _capture_open_positions_async(
        self, mode, open_opt_entries, capture_dt
    ):
        """Background serialized capture for open option positions (contract_quote or full_chain)."""
        async with self._open_capture_lock:
            try:
                if mode == "contract_quote":
                    syms = [e["contract"] for e in open_opt_entries if e.get("contract")]
                    quotes = await asyncio.to_thread(
                        self._fetch_open_contract_quotes_sync, syms
                    )
                    if quotes and hasattr(self.coordinator, "option_history"):
                        n_upd = self.coordinator.option_history.enrich_minute_quotes(
                            quotes, timestamp=capture_dt
                        )
                        if n_upd > 0:
                            self.open_capture_count += n_upd
                            self.last_open_capture_utc = as_utc(capture_dt).isoformat()
                            self.logger.info(
                                "OPEN_POSITION_QUOTES_CAPTURED mode=contract_quote contracts=%d/%d",
                                n_upd,
                                len(syms),
                            )
                elif mode == "full_chain":
                    # Deduplicate by (underlying, right, expiry) so multiple strikes share 1 chain fetch
                    grouped = {}
                    for e in open_opt_entries:
                        gkey = (e["underlying"], e["right"], e["expiry"])
                        grp = grouped.setdefault(
                            gkey, {"contracts": [], "rsi": e.get("rsi")}
                        )
                        grp["contracts"].append(e["contract"])
                        if grp["rsi"] is None and e.get("rsi") is not None:
                            grp["rsi"] = e.get("rsi")

                    pace = max(0.0, float(OPTION_CHAIN_PACING_SECONDS or 0.0))
                    for idx, ((und, right, exp), info) in enumerate(grouped.items()):
                        if idx > 0 and pace > 0:
                            await asyncio.sleep(pace)
                        try:
                            out_path = await asyncio.to_thread(
                                self._capture_hold_option_chain_sync,
                                und,
                                right,
                                exp,
                                info["contracts"],
                                info["rsi"],
                                capture_dt,
                            )
                            if out_path is not None:
                                self.open_capture_count += 1
                                self.last_open_capture_utc = as_utc(capture_dt).isoformat()
                        except Exception as exc:
                            self.open_capture_errors += 1
                            self.logger.warning(
                                "OPEN_HOLD_CHAIN_CAPTURE_FAILED underlying=%s expiry=%s error_type=%s detail=%s",
                                und,
                                exp,
                                type(exc).__name__,
                                exc,
                            )
            except Exception as exc:
                self.open_capture_errors += 1
                self.logger.warning(
                    "OPEN_POSITION_CAPTURE_FAILED mode=%s error_type=%s detail=%s",
                    mode,
                    type(exc).__name__,
                    exc,
                )

    def _schedule_open_position_capture(self, open_opt_entries, target_min_dt, capture_dt):
        mode = str(OPTION_SELL_OPEN_POSITION_CAPTURE_MODE or "none").strip().lower()
        if mode not in {"contract_quote", "full_chain"} or not open_opt_entries:
            return
        dedup_key = (mode, minute_utc(target_min_dt).isoformat())
        if dedup_key in self._open_capture_minutes:
            return
        if len(self._open_capture_minutes) > 500:
            self._open_capture_minutes.clear()
        self._open_capture_minutes.add(dedup_key)
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(
                self._capture_open_positions_async(mode, list(open_opt_entries), capture_dt)
            )
        except RuntimeError:
            pass

    @staticmethod
    def _extract_underlying(pos, pos_sym, is_option):
        raw_und = (
            pos.get("underlying_symbol")
            if isinstance(pos, dict)
            else getattr(pos, "underlying_symbol", None)
        )
        if isinstance(raw_und, str) and raw_und.strip():
            return raw_und.strip().upper()
        if is_option:
            inferred = OptionBuyer._infer_occ_underlying(pos_sym)
            if inferred:
                return inferred
        return pos_sym

    @staticmethod
    def _evaluate_sell_kinematics(entry):
        """Determine whether a finalized 1m snapshot triggers a SELL decision.

        Mandatory rule:
        1. RSI must be present and strictly >= OPTION_CHAIN_RSI_HIGH.
        2. Kinematic metrics must be favorable for selling (downward acceleration
           a < 0 with either an overbought decelerating top v > 0 or bearish thrust
           v < 0, or a bearish zero-line crossover), and projected P_hat_{t+1} must
           align < 0 when enabled.

        Returns (qualifies: bool, reason: str).
        """
        if not entry:
            return False, "no_entry"

        raw_rsi = entry.get("rsi")
        if raw_rsi is None or isinstance(raw_rsi, bool):
            return False, _format_rsi_unavailable_reason(entry)
        try:
            rsi = float(raw_rsi)
        except (TypeError, ValueError):
            return False, "rsi_invalid"
        if not math.isfinite(rsi):
            return False, "rsi_nonfinite"

        if rsi < OPTION_CHAIN_RSI_HIGH:
            return (
                False,
                f"rsi_below_sell_threshold(rsi={rsi:.2f}<{OPTION_CHAIN_RSI_HIGH:.2f})",
            )

        raw_vel = (
            entry.get("smoothed_velocity")
            if entry.get("smoothed_velocity") is not None
            else entry.get("price_velocity")
        )
        raw_acc = (
            entry.get("smoothed_acceleration")
            if entry.get("smoothed_acceleration") is not None
            else entry.get("price_acceleration")
        )
        if raw_vel is None and raw_acc is None:
            return False, "kinematics_unavailable(no_v_or_a)"
        if raw_vel is not None and raw_acc is None:
            try:
                vf = float(raw_vel)
                if math.isfinite(vf):
                    return False, f"kinematics_warming(v={vf:+.4f},a=n/a)"
            except (TypeError, ValueError):
                pass
            return False, "kinematics_unavailable(a=n/a)"
        if raw_vel is None or raw_acc is None:
            return False, "kinematics_unavailable(v=n/a)"
        try:
            vel = float(raw_vel)
            acc = float(raw_acc)
        except (TypeError, ValueError):
            return False, "kinematics_invalid"
        if not (math.isfinite(vel) and math.isfinite(acc)):
            return False, "kinematics_nonfinite"

        forecast = str(entry.get("forecast_direction") or "").lower()
        crossover = str(entry.get("crossover_signal") or "none").lower()
        proj_delta = entry.get("projected_delta")

        reason = None
        if vel < 0 and acc < 0:
            reason = f"rsi={rsi:.2f}>=high&bearish_thrust(v={vel:+.4f},a={acc:+.4f})"
        elif vel > 0 and acc < 0:
            tag = (
                forecast
                if forecast in OPTION_SELL_ALLOWED_FORECASTS
                else "overbought_decel_top"
            )
            reason = f"rsi={rsi:.2f}>=high&{tag}(v={vel:+.4f},a={acc:+.4f})"
        elif crossover in {"leading_bearish", "confirmed_bearish"} and acc <= 0:
            reason = f"rsi={rsi:.2f}>=high&crossover={crossover}"
        elif forecast in OPTION_SELL_ALLOWED_FORECASTS and acc < 0:
            reason = f"rsi={rsi:.2f}>=high&forecast={forecast}"

        if reason is None:
            details = []
            if vel > 0 and acc >= 0:
                details.append(f"still_accelerating_up(v={vel:+.4f}>0,a={acc:+.4f}>=0)")
            elif vel < 0 and acc > 0:
                details.append(f"downside_decelerating(v={vel:+.4f}<0,a={acc:+.4f}>0)")
            elif vel == 0 and acc >= 0:
                details.append(f"flat_or_rising_accel(v=0,a={acc:+.4f}>=0)")
            else:
                if vel >= 0:
                    details.append(f"v={vel:+.4f}>=0")
                if acc >= 0:
                    details.append(f"a={acc:+.4f}>=0")

            if crossover not in {"leading_bearish", "confirmed_bearish"}:
                details.append(f"cross={crossover}")
            if forecast not in OPTION_SELL_ALLOWED_FORECASTS:
                details.append(f"forecast={forecast or 'none'}")

            why = ",".join(details) if details else "no_sell_trigger"
            return (
                False,
                f"kinematics_unfavorable[{why}](rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
            )

        if OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT and proj_delta is not None:
            try:
                pdelta = float(proj_delta)
                if pdelta >= 0:
                    return (
                        False,
                        f"projection_misaligned(SELL,delta={pdelta:+.4f})",
                    )
            except (TypeError, ValueError):
                pass

        return True, reason

    @staticmethod
    def _position_pnl_pct(pos):
        """Return position unrealized return as a percentage (e.g., -4.5 for -4.5%)."""
        plpc = PositionMonitor._num(pos, "unrealized_plpc", None)
        if plpc is not None:
            return plpc * 100.0
        avg_entry = PositionMonitor._num(pos, "avg_entry_price", None)
        cur_price = PositionMonitor._num(pos, "current_price", None)
        if (
            avg_entry is not None
            and cur_price is not None
            and avg_entry > 0
            and cur_price > 0
        ):
            return ((cur_price - avg_entry) / avg_entry) * 100.0
        upl = PositionMonitor._num(pos, "unrealized_pl", None)
        cost_basis = PositionMonitor._num(pos, "cost_basis", None)
        if upl is not None and cost_basis is not None and cost_basis > 0:
            return (upl / cost_basis) * 100.0
        return None

    @staticmethod
    def _evaluate_stop_loss_kinematics(entry):
        """Check whether underlying kinematics show downward price pressure.

        Unlike profit-taking sells, stop-loss exits do NOT require RSI >=
        OPTION_CHAIN_RSI_HIGH, but still confirm downward price pressure
        (negative velocity with flat/negative acceleration or negative next-step
        projection, avoiding panic-selling into an active upward rebound).
        """
        if not entry:
            return False, "kinematics_unavailable"

        raw_vel = (
            entry.get("smoothed_velocity")
            if entry.get("smoothed_velocity") is not None
            else entry.get("price_velocity")
        )
        raw_acc = (
            entry.get("smoothed_acceleration")
            if entry.get("smoothed_acceleration") is not None
            else entry.get("price_acceleration")
        )
        if raw_vel is None or raw_acc is None:
            return False, "kinematics_unavailable"
        try:
            vel = float(raw_vel)
            acc = float(raw_acc)
        except (TypeError, ValueError):
            return False, "kinematics_invalid"
        if not (math.isfinite(vel) and math.isfinite(acc)):
            return False, "kinematics_nonfinite"

        forecast = str(entry.get("forecast_direction") or "").lower()
        crossover = str(entry.get("crossover_signal") or "none").lower()
        raw_proj = entry.get("projected_delta")
        proj_delta = None
        if raw_proj is not None and not isinstance(raw_proj, bool):
            try:
                cand = float(raw_proj)
                if math.isfinite(cand):
                    proj_delta = cand
            except (TypeError, ValueError):
                pass
        eff_proj = proj_delta if proj_delta is not None else (vel + 0.5 * acc)

        if vel < 0 and acc <= 0:
            return True, f"downward_pressure(v={vel:+.4f},a={acc:+.4f})"
        if vel < 0 and eff_proj < 0:
            return (
                True,
                f"downward_bleed(v={vel:+.4f},a={acc:+.4f},p_delta={eff_proj:+.4f})",
            )
        if (
            vel <= 0
            and acc < 0
            and (
                crossover in {"leading_bearish", "confirmed_bearish"}
                or forecast in OPTION_SELL_ALLOWED_FORECASTS
            )
        ):
            return (
                True,
                f"bearish_rollover(v={vel:+.4f},a={acc:+.4f},cross={crossover})",
            )

        return (
            False,
            f"kinematics_recovering_or_flat(v={vel:+.4f},a={acc:+.4f},p_delta={eff_proj:+.4f})",
        )

    def _update_stop_loss_streak(
        self, pos_sym, pnl_pct, minute_key, minute_dt, threshold_override=None
    ):
        """Track consecutive 1-minute evaluations where position loss > threshold%."""
        st = self.stop_loss_state_by_symbol.setdefault(
            pos_sym,
            {
                "streak": 0,
                "last_minute_key": None,
                "last_minute_dt": None,
                "last_pnl_pct": None,
            },
        )
        if st["last_minute_key"] == minute_key:
            return st["streak"]

        threshold = (
            float(threshold_override)
            if (threshold_override is not None and threshold_override > 0)
            else OPTION_SELL_STOP_LOSS_PCT
        )
        is_breached = (
            threshold > 0
            and pnl_pct is not None
            and math.isfinite(pnl_pct)
            and pnl_pct < -threshold
        )
        if is_breached:
            prev_dt = st.get("last_minute_dt")
            if prev_dt is not None and minute_dt is not None:
                gap_sec = (minute_dt - prev_dt).total_seconds()
                streak = st["streak"] + 1 if 0 < gap_sec <= 95 else 1
            else:
                streak = st["streak"] + 1
        else:
            streak = 0

        st["streak"] = streak
        st["last_minute_key"] = minute_key
        st["last_minute_dt"] = minute_dt
        st["last_pnl_pct"] = pnl_pct
        return streak

    @staticmethod
    def _is_call_contract(pos_sym, is_option):
        if not is_option:
            return False
        return OptionBuyer._infer_occ_right(pos_sym) == "CALL"

    def _update_peak_profit_state(self, pos_sym, pnl_pct, now_iso):
        """Update session high-water mark return and compute drawdown from peak (%)."""
        if pnl_pct is None or not math.isfinite(pnl_pct):
            st = self.peak_profit_state_by_symbol.get(pos_sym)
            if not st:
                return None, 0.0
            return st.get("peak_pnl_pct"), 0.0

        st = self.peak_profit_state_by_symbol.get(pos_sym)
        if st is None:
            st = {
                "peak_pnl_pct": pnl_pct,
                "peak_at_utc": now_iso,
                "last_pnl_pct": pnl_pct,
            }
            self.peak_profit_state_by_symbol[pos_sym] = st
            return pnl_pct, 0.0

        if pnl_pct > st["peak_pnl_pct"]:
            st["peak_pnl_pct"] = pnl_pct
            st["peak_at_utc"] = now_iso
        st["last_pnl_pct"] = pnl_pct

        peak_pnl = st["peak_pnl_pct"]
        peak_factor = 1.0 + (peak_pnl / 100.0)
        cur_factor = 1.0 + (pnl_pct / 100.0)
        if peak_factor > 0 and cur_factor < peak_factor:
            drawdown_pct = ((peak_factor - cur_factor) / peak_factor) * 100.0
        else:
            drawdown_pct = 0.0
        st["drawdown_pct"] = drawdown_pct
        return peak_pnl, drawdown_pct

    @staticmethod
    def _evaluate_trailing_stop_velocity(entry):
        """Confirm downward underlying velocity (v < 0) for trailing-stop exit."""
        if not entry:
            return False, None, "velocity_unavailable"
        raw_vel = (
            entry.get("smoothed_velocity")
            if entry.get("smoothed_velocity") is not None
            else entry.get("price_velocity")
        )
        if raw_vel is None or isinstance(raw_vel, bool):
            return False, None, "velocity_unavailable"
        try:
            vel = float(raw_vel)
        except (TypeError, ValueError):
            return False, None, "velocity_invalid"
        if not math.isfinite(vel):
            return False, None, "velocity_nonfinite"
        if vel < 0:
            return True, vel, f"v={vel:+.4f}<0"
        return False, vel, f"v={vel:+.4f}>=0"

    def _select_kinematics_entry(self, symbol):
        """Return (provider, latest_entry) for symbol, prioritizing complete kinematics and finite RSI."""
        return _select_best_kinematics_entry(self.coordinator, symbol)

    def _log_sell_analysis(
        self,
        minute_key,
        contract_symbol,
        underlying,
        provider,
        entry,
        pnl_pct,
        decision,
        reason,
    ):
        rsi_s, v_s, a_s, pdelta_s = _extract_analysis_metrics(entry)
        rsi_30d_s = _extract_rsi_30d_metric(entry)
        if pnl_pct is not None and not isinstance(pnl_pct, bool):
            try:
                pf = float(pnl_pct)
                pnl_s = f"{pf:+.2f}%" if math.isfinite(pf) else "n/a"
            except (TypeError, ValueError):
                pnl_s = "n/a"
        else:
            pnl_s = "n/a"
        self.logger.info(
            "OPTION_SELL_ANALYSIS minute=%s contract=%s underlying=%s provider=%s "
            "rsi=%s rsi_30d=%s v=%s a=%s projected_delta=%s pnl%%=%s decision=%s reason=%s",
            minute_key,
            contract_symbol or "none",
            underlying or "n/a",
            provider or "none",
            rsi_s,
            rsi_30d_s,
            v_s,
            a_s,
            pdelta_s,
            pnl_s,
            decision,
            reason,
        )

    def _fetch_live_quote(self, pos_sym, is_option):
        """Fetch latest live (bid, ask) prices for an option contract or equity symbol via configured transaction provider (Prod quotes for Tastytrade)."""
        if self.transaction_provider == "tastytrade" or isinstance(
            self.client, TastytradeClient
        ):
            try:
                tt_client = (
                    self.client
                    if isinstance(self.client, TastytradeClient)
                    else (
                        self.option_data_client
                        if is_option
                        and isinstance(self.option_data_client, TastytradeClient)
                        else (
                            self.stock_data_client
                            if (not is_option)
                            and isinstance(self.stock_data_client, TastytradeClient)
                            else _build_tastytrade_quote_client(self.credentials)
                        )
                    )
                )
                if tt_client is None:
                    return None, None
                q = tt_client.get_quote(pos_sym, is_option=is_option)
                bid = PositionMonitor._num(q, "bid_price", None)
                if bid is None:
                    bid = PositionMonitor._num(q, "bid", None)
                ask = PositionMonitor._num(q, "ask_price", None)
                if ask is None:
                    ask = PositionMonitor._num(q, "ask", None)
                valid_bid = (
                    bid
                    if (bid is not None and math.isfinite(bid) and bid > 0)
                    else None
                )
                valid_ask = (
                    ask
                    if (ask is not None and math.isfinite(ask) and ask > 0)
                    else None
                )
                return valid_bid, valid_ask
            except Exception as exc:
                self.logger.warning(
                    "OPTION_SELL_QUOTE_FAILED provider=tastytrade symbol=%s is_option=%s error_type=%s detail=%s",
                    pos_sym,
                    is_option,
                    type(exc).__name__,
                    exc,
                )
                return None, None

        key = self.credentials.get("alpaca_key")
        secret = self.credentials.get("alpaca_secret")
        try:
            if is_option:
                if self.option_data_client is None:
                    if not key or not secret:
                        return None, None
                    try:
                        from alpaca.data.historical.option import (
                            OptionHistoricalDataClient,
                        )
                    except ImportError:
                        from alpaca.data.historical import OptionHistoricalDataClient
                    self.option_data_client = OptionHistoricalDataClient(key, secret)
                from alpaca.data.requests import OptionLatestQuoteRequest

                quotes = self.option_data_client.get_option_latest_quote(
                    OptionLatestQuoteRequest(symbol_or_symbols=pos_sym)
                )
            else:
                if self.stock_data_client is None:
                    if not key or not secret:
                        return None, None
                    from alpaca.data.historical import StockHistoricalDataClient

                    self.stock_data_client = StockHistoricalDataClient(key, secret)
                from alpaca.data.requests import StockLatestQuoteRequest

                quotes = self.stock_data_client.get_stock_latest_quote(
                    StockLatestQuoteRequest(symbol_or_symbols=pos_sym)
                )
        except Exception as exc:
            self.logger.warning(
                "OPTION_SELL_QUOTE_FAILED provider=alpaca symbol=%s is_option=%s error_type=%s detail=%s",
                pos_sym,
                is_option,
                type(exc).__name__,
                exc,
            )
            return None, None

        quote = quotes.get(pos_sym) if isinstance(quotes, dict) else None
        if quote is None and isinstance(quotes, dict) and quotes:
            quote = next(iter(quotes.values()), None)
        if quote is None:
            return None, None
        bid = PositionMonitor._num(quote, "bid_price", None)
        if bid is None:
            bid = PositionMonitor._num(quote, "bid", None)
        ask = PositionMonitor._num(quote, "ask_price", None)
        if ask is None:
            ask = PositionMonitor._num(quote, "ask", None)
        valid_bid = (
            bid if (bid is not None and math.isfinite(bid) and bid > 0) else None
        )
        valid_ask = (
            ask if (ask is not None and math.isfinite(ask) and ask > 0) else None
        )
        return valid_bid, valid_ask

    def _fetch_live_bid(self, pos_sym, is_option):
        """Fetch the latest live bid price for an option contract or equity symbol."""
        bid, _ = self._fetch_live_quote(pos_sym, is_option)
        return bid

    @staticmethod
    def _extract_position_fallback_price(pos, raw_qty, is_option, live_bid, cur_price):
        """Return best available positive per-unit price from quote or Alpaca position fields."""
        candidates = [
            live_bid,
            cur_price,
            PositionMonitor._num(pos, "lastday_price", None),
            PositionMonitor._num(pos, "avg_entry_price", None),
        ]
        try:
            q = float(raw_qty or 0.0)
        except (TypeError, ValueError):
            q = 0.0
        if q > 0:
            mult = 100.0 if is_option else 1.0
            mkt_val = PositionMonitor._num(pos, "market_value", None)
            cost_basis = PositionMonitor._num(pos, "cost_basis", None)
            if mkt_val is not None and mkt_val > 0:
                candidates.append(mkt_val / (q * mult))
            if cost_basis is not None and cost_basis > 0:
                candidates.append(cost_basis / (q * mult))

        for cand in candidates:
            if cand is None or isinstance(cand, bool):
                continue
            try:
                val = float(cand)
                if math.isfinite(val) and val > 0:
                    return val
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def _compute_discounted_limit_price(ref_price, trigger_kind):
        """Compute a marketable SELL limit price slightly below ref_price."""
        discount_pct = (
            OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT
            if trigger_kind == "stop_loss"
            else OPTION_SELL_LIMIT_DISCOUNT_PCT
        )
        discounted = ref_price * (1.0 - (discount_pct / 100.0))
        limit_price = round(max(0.01, discounted), 2)
        if discount_pct > 0 and limit_price >= round(ref_price, 2) and ref_price > 0.01:
            limit_price = round(max(0.01, ref_price - 0.01), 2)
        return limit_price

    async def _resolve_sell_order_params(
        self, pos_sym, cur_price, is_option, trigger_kind
    ):
        """Compute (order_type, live_bid, live_ask, limit_price) for SELL orders.

        Profit/kinematic exits price from Mid (floored at Bid) so they don't
        needlessly undercut the Bid, while stop-loss exits discount below Bid
        or optionally submit Market orders when configured.
        """
        live_bid, live_ask = await asyncio.to_thread(
            self._fetch_live_quote, pos_sym, is_option
        )
        if OPTION_SELL_ORDER_TYPE != "limit":
            return "market", live_bid, live_ask, None
        if trigger_kind == "stop_loss" and OPTION_SELL_STOP_LOSS_FORCE_MARKET:
            return "market", live_bid, live_ask, None

        cur_val = (
            cur_price
            if (cur_price is not None and math.isfinite(cur_price) and cur_price > 0)
            else None
        )
        if (
            trigger_kind != "stop_loss"
            and live_bid is not None
            and live_ask is not None
            and live_ask >= live_bid
        ):
            mid = (live_bid + live_ask) / 2.0
            raw_limit = mid * (1.0 - (OPTION_SELL_LIMIT_DISCOUNT_PCT / 100.0))
            limit_price = round(max(0.01, max(live_bid, min(live_ask, raw_limit))), 2)
            return "limit", live_bid, live_ask, limit_price

        candidates = [p for p in (live_bid, cur_val) if p is not None]
        if not candidates:
            return "market", live_bid, live_ask, None

        ref_price = min(candidates)
        limit_price = self._compute_discounted_limit_price(ref_price, trigger_kind)
        return "limit", live_bid, live_ask, limit_price

    def _submit_sell_order(
        self, contract_or_symbol, qty, limit_price=None, order_type=None
    ):
        """Place a SELL order on configured TradingClient / TastytradeClient (blocking)."""
        eff_type = (order_type or OPTION_SELL_ORDER_TYPE).strip().lower()
        use_limit = eff_type == "limit" and limit_price is not None and limit_price > 0
        if self.transaction_provider == "tastytrade" or isinstance(
            self.client, TastytradeClient
        ):
            is_opt = PositionMonitor._is_option({"symbol": contract_or_symbol})
            return self.client.submit_order(
                symbol=contract_or_symbol,
                qty=qty,
                side="sell",
                order_type="limit" if use_limit else "market",
                limit_price=limit_price if use_limit else None,
                time_in_force="Day",
                is_option=is_opt,
                underlying_symbol=(
                    OptionBuyer._infer_occ_underlying(contract_or_symbol)
                    if is_opt
                    else contract_or_symbol
                ),
            )

        from alpaca.trading.enums import OrderSide, TimeInForce
        from alpaca.trading.requests import LimitOrderRequest, MarketOrderRequest

        if use_limit:
            req = LimitOrderRequest(
                symbol=contract_or_symbol,
                qty=qty,
                side=OrderSide.SELL,
                time_in_force=TimeInForce.DAY,
                limit_price=limit_price,
            )
        else:
            req = MarketOrderRequest(
                symbol=contract_or_symbol,
                qty=qty,
                side=OrderSide.SELL,
                time_in_force=TimeInForce.DAY,
            )
        return self.client.submit_order(order_data=req)

    async def evaluate_and_sell(self, target_minute=None):
        """Inspect all positions in the account and submit SELL orders when
        underlying RSI >= OPTION_CHAIN_RSI_HIGH + bearish kinematics OR when the
        stop-loss trigger fires (down > stop_loss_pct for consecutive minutes +
        downward kinematic price pressure)."""
        now = datetime.now(UTC)
        if isinstance(target_minute, datetime):
            target_min_dt = as_utc(target_minute).replace(second=0, microsecond=0)
        elif isinstance(target_minute, str) and target_minute.strip():
            try:
                parsed_tm = datetime.fromisoformat(
                    target_minute.strip().replace("Z", "+00:00")
                )
                target_min_dt = (
                    as_utc(parsed_tm).replace(second=0, microsecond=0)
                    if parsed_tm.tzinfo is not None
                    else now.replace(second=0, microsecond=0)
                )
            except ValueError:
                target_min_dt = now.replace(second=0, microsecond=0)
        else:
            target_min_dt = now.replace(second=0, microsecond=0)

        minute_key = format_display_iso(target_min_dt)
        self.last_eval_minute_utc = now.isoformat()
        self.last_status = "evaluating"

        if len(self.attempted_minutes) > 1000:
            self.attempted_minutes.clear()

        try:
            positions = list(
                await asyncio.to_thread(self.client.get_all_positions) or []
            )
        except Exception as exc:
            self.last_status = f"positions_error: {type(exc).__name__}"
            self.logger.warning(
                "OPTION_SELL_POSITIONS_FAILED error_type=%s detail=%s",
                type(exc).__name__,
                exc,
            )
            return

        if hasattr(self.coordinator, "option_history"):
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(
                        self.coordinator.option_history.record_positions_snapshot,
                        positions,
                        now,
                    ),
                    timeout=20.0,
                )
            except Exception as exc:
                self.logger.warning(
                    "OPTION_SELL_HISTORY_SNAPSHOT_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )

        self.last_positions_checked = len(positions)
        if not positions:
            self.stop_loss_state_by_symbol.clear()
            self.peak_profit_state_by_symbol.clear()
            self._log_sell_analysis(
                minute_key,
                "none",
                "none",
                "none",
                None,
                None,
                "SKIPPED",
                "no_open_positions",
            )
            self.last_status = (
                "watching_dry_run" if OPTION_SELL_DRY_RUN else "watching_live"
            )
            return

        seen_long_symbols = set()
        open_opt_capture_entries = []
        for pos in positions:
            pos_sym = (
                str(
                    (
                        pos.get("symbol")
                        if isinstance(pos, dict)
                        else getattr(pos, "symbol", "")
                    )
                    or ""
                )
                .strip()
                .upper()
            )
            if not pos_sym:
                continue

            raw_qty = PositionMonitor._num(pos, "qty", 0.0)
            raw_side = (
                pos.get("side") if isinstance(pos, dict) else getattr(pos, "side", None)
            )
            side = str(getattr(raw_side, "value", raw_side) or "long").lower()
            if raw_qty <= 0 or side == "short":
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    pos_sym,
                    "none",
                    None,
                    self._position_pnl_pct(pos),
                    "SKIPPED",
                    f"non_long_position(side={side},qty={raw_qty})",
                )
                continue

            is_option = PositionMonitor._is_option(pos)
            underlying = self._extract_underlying(pos, pos_sym, is_option)
            if OPTIONS_ONLY and not is_option:
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    "none",
                    None,
                    self._position_pnl_pct(pos),
                    "SKIPPED",
                    "options_only_equity_ignored",
                )
                continue

            is_call = self._is_call_contract(pos_sym, is_option)
            seen_long_symbols.add(pos_sym)
            if is_option and OPTION_SELL_OPEN_POSITION_CAPTURE_MODE in {"contract_quote", "full_chain"}:
                _, _p_und, _p_right, _, _p_exp = _parse_occ_contract(pos_sym)
                _, _cap_kin = _select_best_kinematics_entry(self.coordinator, underlying)
                open_opt_capture_entries.append(
                    {
                        "contract": pos_sym,
                        "underlying": underlying or _p_und,
                        "right": _p_right or ("CALL" if is_call else "PUT"),
                        "expiry": _p_exp,
                        "rsi": _cap_kin.get("rsi") if isinstance(_cap_kin, dict) else None,
                    }
                )
            if pos_sym not in self.first_seen_at_by_symbol:
                inferred_entry_dt = now
                for buy_evt in reversed(
                    self.coordinator.option_buy_events.get(underlying, []) or []
                ):
                    buy_ts = buy_evt.get("executed_at_utc") or buy_evt.get(
                        "executed_at"
                    )
                    if (
                        str(buy_evt.get("contract") or "").strip().upper() == pos_sym
                        and buy_ts
                    ):
                        try:
                            parsed_buy = datetime.fromisoformat(
                                str(buy_ts).replace("Z", "+00:00")
                            )
                            if parsed_buy.tzinfo is not None:
                                inferred_entry_dt = as_utc(parsed_buy)
                                break
                        except Exception:
                            pass
                self.first_seen_at_by_symbol[pos_sym] = inferred_entry_dt
            hold_minutes = max(
                0.0,
                (now - self.first_seen_at_by_symbol[pos_sym]).total_seconds() / 60.0,
            )
            pnl_pct = self._position_pnl_pct(pos)
            peak_pnl, drawdown_pct = self._update_peak_profit_state(
                pos_sym, pnl_pct, now.isoformat()
            )
            provider, entry = self._select_kinematics_entry(underlying)

            # Dynamic Exit Rules (Peak-Ratcheting Trailing Stop + Vol/Spread-Adaptive Thresholds)
            dyn_eval = None
            dyn_mode = OPTION_SELL_DYNAMIC_RULES_MODE
            if dyn_mode in {"view_only", "view_and_act"}:
                try:
                    hist_pnls = []
                    latest_spread = None
                    oh_ref = getattr(self.coordinator, "option_history", None)
                    if oh_ref is not None:
                        with oh_ref._lock:
                            oc_rec = oh_ref.open_contracts.get(pos_sym)
                            if isinstance(oc_rec, dict):
                                for hpt in (oc_rec.get("history") or [])[-30:]:
                                    if isinstance(hpt, dict) and not hpt.get("pre_entry"):
                                        hp = _opt_safe_float(hpt.get("pnl_pct"), None)
                                        if hp is not None:
                                            hist_pnls.append(hp)
                                        hs = _opt_safe_float(hpt.get("spread_pct"), None)
                                        if hs is not None and hs >= 0:
                                            latest_spread = hs
                    if pnl_pct is not None and math.isfinite(pnl_pct):
                        if not hist_pnls or abs(hist_pnls[-1] - pnl_pct) > 1e-6:
                            hist_pnls.append(pnl_pct)
                    raw_v_dyn = (
                        entry.get("smoothed_velocity")
                        if (isinstance(entry, dict) and entry.get("smoothed_velocity") is not None)
                        else (entry.get("price_velocity") if isinstance(entry, dict) else None)
                    )
                    prev_sl_streak = int(
                        (self.stop_loss_state_by_symbol.get(pos_sym) or {}).get("streak", 0)
                    )
                    dyn_eval = _evaluate_dynamic_contract_rules(
                        pnl_pct=pnl_pct,
                        peak_pnl_pct=peak_pnl,
                        drawdown_pct=drawdown_pct,
                        pnl_series=hist_pnls,
                        spread_pct=latest_spread,
                        hold_minutes=hold_minutes,
                        underlying_v=raw_v_dyn,
                        loss_streak=prev_sl_streak,
                        mode=dyn_mode,
                    )
                    dyn_eval["underlying"] = underlying
                    dyn_eval["updated_utc"] = now.isoformat()
                    self.dynamic_rules_state_by_symbol[pos_sym] = dyn_eval
                    if dyn_mode == "view_only" and (
                        dyn_eval.get("would_trigger") or dyn_eval.get("ratchet_armed") or dyn_eval.get("breakeven_armed")
                    ):
                        if dyn_eval.get("would_trigger"):
                            self.dynamic_shadow_alerts += 1
                        self.logger.info(
                            "OPTION_SELL_DYNAMIC_SHADOW symbol=%s underlying=%s status=%s pnl=%.2f%% peak=%.2f%% dd=%.2f%% "
                            "dyn_ts=%.1f%%/%.2f%%(static=%.1f%%/%.1f%%) dyn_sl=%.2f%%(static=%.1f%%) mult=%.2fx sigma=%s spr=%s would_trigger=%s reason=%s",
                            pos_sym,
                            underlying,
                            dyn_eval.get("status"),
                            pnl_pct if pnl_pct is not None else 0.0,
                            peak_pnl if peak_pnl is not None else 0.0,
                            drawdown_pct,
                            dyn_eval.get("eff_ts_activation_pct", 0.0),
                            dyn_eval.get("eff_ts_drawdown_pct", 0.0),
                            dyn_eval.get("static_ts_activation_pct", 0.0),
                            dyn_eval.get("static_ts_drawdown_pct", 0.0),
                            dyn_eval.get("eff_sl_pct", 0.0),
                            dyn_eval.get("static_sl_pct", 0.0),
                            dyn_eval.get("adapt_mult", 1.0),
                            dyn_eval.get("vol_sigma_pct"),
                            dyn_eval.get("spread_pct"),
                            dyn_eval.get("would_trigger"),
                            dyn_eval.get("trigger_reason") or "n/a",
                        )
                except Exception as dyn_exc:
                    self.logger.warning(
                        "OPTION_SELL_DYNAMIC_EVAL_FAILED symbol=%s error_type=%s detail=%s",
                        pos_sym,
                        type(dyn_exc).__name__,
                        dyn_exc,
                    )

            eff_sl_threshold = (
                dyn_eval["eff_sl_pct"]
                if (
                    dyn_mode == "view_and_act"
                    and isinstance(dyn_eval, dict)
                    and dyn_eval.get("eff_sl_pct", 0) > 0
                )
                else OPTION_SELL_STOP_LOSS_PCT
            )
            loss_streak = 0
            if OPTION_SELL_STOP_LOSS_ENABLED:
                loss_streak = self._update_stop_loss_streak(
                    pos_sym,
                    pnl_pct,
                    minute_key,
                    target_min_dt,
                    threshold_override=eff_sl_threshold,
                )

            dedup_key = (pos_sym, minute_key)
            if dedup_key in self.attempted_minutes:
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    "SKIPPED",
                    "already_attempted_minute",
                )
                continue

            qty_avail = PositionMonitor._num(pos, "qty_available", None)
            if qty_avail is not None and qty_avail <= 0:
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    "REJECTED",
                    f"no_qty_available(qty_avail={qty_avail})",
                )
                continue

            qualifies = False
            reason = None
            trigger_kind = "take_profit"
            peak_eligible = (not OPTIONS_ONLY) or is_option
            rejection_notes = []

            # 1. Fixed Profit Target (lock in spikes before RSI >= OPTION_CHAIN_RSI_HIGH)
            if (
                peak_eligible
                and OPTION_SELL_PROFIT_TARGET_ENABLED
                and OPTION_SELL_PROFIT_TARGET_PCT > 0
            ):
                if (
                    pnl_pct is not None
                    and math.isfinite(pnl_pct)
                    and pnl_pct >= OPTION_SELL_PROFIT_TARGET_PCT
                ):
                    qualifies = True
                    trigger_kind = "profit_target"
                    reason = (
                        f"profit_target(pnl={pnl_pct:+.2f}%>="
                        f"{OPTION_SELL_PROFIT_TARGET_PCT:.2f}%)"
                    )
                else:
                    pt_cur = (
                        f"{pnl_pct:+.2f}%"
                        if (pnl_pct is not None and math.isfinite(pnl_pct))
                        else "n/a"
                    )
                    rejection_notes.append(
                        f"pt={pt_cur}<{OPTION_SELL_PROFIT_TARGET_PCT:.2f}%"
                    )

            # 2. Overbought RSI + Bearish Kinematics
            if not qualifies:
                rsi_ok, rsi_reason = self._evaluate_sell_kinematics(entry)
                if rsi_ok:
                    if OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT:
                        min_tp_pnl = max(
                            0.0, float(OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT or 0.0)
                        )
                        if pnl_pct is None or not math.isfinite(pnl_pct):
                            rejection_notes.append(
                                f"take_profit_pnl_unavailable({rsi_reason})"
                            )
                        elif (min_tp_pnl <= 0.0 and pnl_pct <= 0.0) or (
                            min_tp_pnl > 0.0 and pnl_pct < min_tp_pnl
                        ):
                            cmp_op = "<=" if min_tp_pnl <= 0.0 else "<"
                            rejection_notes.append(
                                f"take_profit_no_profit(pnl={pnl_pct:+.2f}%{cmp_op}{min_tp_pnl:.2f}%)"
                            )
                        else:
                            qualifies = True
                            trigger_kind = "take_profit"
                            reason = f"{rsi_reason}&pnl={pnl_pct:+.2f}%"
                    else:
                        qualifies = True
                        trigger_kind = "take_profit"
                        reason = rsi_reason
                else:
                    rejection_notes.append(rsi_reason)

            # 3. Session High-Water Mark Trailing Stop (exit when drawdown > X% with v < 0)
            #    When dynamic_rules_mode = view_and_act, uses contract-adaptive Peak-Ratcheting & Vol/Spread thresholds
            eff_ts_act_cfg = OPTION_SELL_TRAILING_ACTIVATION_PCT
            eff_ts_dd_cfg = OPTION_SELL_TRAILING_DRAWDOWN_PCT
            use_dynamic_t3 = (
                dyn_mode == "view_and_act"
                and isinstance(dyn_eval, dict)
                and dyn_eval.get("eff_ts_drawdown_pct", 0) > 0
            )
            if use_dynamic_t3:
                eff_ts_act_cfg = float(dyn_eval["eff_ts_activation_pct"])
                eff_ts_dd_cfg = float(dyn_eval["eff_ts_drawdown_pct"])

            if (
                not qualifies
                and peak_eligible
                and OPTION_SELL_TRAILING_STOP_ENABLED
                and eff_ts_dd_cfg > 0
                and peak_pnl is not None
            ):
                if (
                    peak_pnl >= eff_ts_act_cfg
                    and drawdown_pct > eff_ts_dd_cfg
                ):
                    if OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY:
                        ts_vel_ok, _, ts_vel_reason = (
                            self._evaluate_trailing_stop_velocity(entry)
                        )
                    else:
                        ts_vel_ok, _, ts_vel_reason = True, None, "velocity_bypassed"

                    if ts_vel_ok:
                        qualifies = True
                        trigger_kind = "trailing_stop"
                        dyn_tag = (
                            f"[dynamic:x{dyn_eval['adapt_mult']:.2f}]"
                            if use_dynamic_t3
                            else ""
                        )
                        reason = (
                            f"trailing_stop{dyn_tag}(peak={peak_pnl:+.2f}%,pnl={pnl_pct:+.2f}%,"
                            f"dd={drawdown_pct:.2f}%>{eff_ts_dd_cfg:.2f}%)&"
                            f"{ts_vel_reason}"
                        )
                        if use_dynamic_t3:
                            self.dynamic_action_orders += 1
                    else:
                        rejection_notes.append(
                            f"ts_hold(dd={drawdown_pct:.2f}%,{ts_vel_reason})"
                        )
                        self.logger.info(
                            "OPTION_SELL_TRAILING_HOLD symbol=%s underlying=%s "
                            "peak=%.2f%% pnl=%.2f%% dd=%.2f%% reason=%s",
                            pos_sym,
                            underlying,
                            peak_pnl,
                            pnl_pct if pnl_pct is not None else 0.0,
                            drawdown_pct,
                            ts_vel_reason,
                        )
                elif (
                    use_dynamic_t3
                    and dyn_eval.get("breakeven_armed")
                    and pnl_pct is not None
                    and pnl_pct <= float(dyn_eval.get("breakeven_floor_pct", 0.5))
                ):
                    if OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY:
                        be_vel_ok, _, be_vel_reason = (
                            self._evaluate_trailing_stop_velocity(entry)
                        )
                    else:
                        be_vel_ok, _, be_vel_reason = True, None, "velocity_bypassed"
                    if be_vel_ok:
                        qualifies = True
                        trigger_kind = "trailing_stop"
                        reason = (
                            f"dynamic_breakeven(peak={peak_pnl:+.2f}%>={dyn_eval['breakeven_activation_pct']:.1f}%,"
                            f"pnl={pnl_pct:+.2f}%<=+{dyn_eval['breakeven_floor_pct']:.1f}%)&{be_vel_reason}"
                        )
                        self.dynamic_action_orders += 1
                    else:
                        rejection_notes.append(f"dyn_be_hold({be_vel_reason})")
                elif peak_pnl >= eff_ts_act_cfg:
                    rejection_notes.append(
                        f"ts_dd={drawdown_pct:.2f}%<={eff_ts_dd_cfg:.2f}%"
                    )
                else:
                    rejection_notes.append(
                        f"ts_peak={peak_pnl:+.2f}%<{eff_ts_act_cfg:.2f}%"
                    )

            # 4. Stop-Loss Protection (respects min_hold_minutes grace period to avoid Ask/Bid spread liquidation)
            if not qualifies and OPTION_SELL_STOP_LOSS_ENABLED:
                in_hold_grace = (
                    OPTION_SELL_MIN_HOLD_MINUTES > 0
                    and hold_minutes < OPTION_SELL_MIN_HOLD_MINUTES
                )
                hard_pct = OPTION_SELL_STOP_LOSS_HARD_PCT
                if (
                    hard_pct > 0
                    and pnl_pct is not None
                    and math.isfinite(pnl_pct)
                    and pnl_pct < -hard_pct
                ):
                    if in_hold_grace:
                        rejection_notes.append(
                            f"hard_sl_hold_grace({hold_minutes:.2f}m<{OPTION_SELL_MIN_HOLD_MINUTES}m)"
                        )
                        self.logger.info(
                            "OPTION_SELL_HOLD_GRACE_ACTIVE symbol=%s underlying=%s "
                            "pnl_pct=%.2f%% hold_min=%.2f<%d (suppressing hard_stop_loss)",
                            pos_sym,
                            underlying,
                            pnl_pct,
                            hold_minutes,
                            OPTION_SELL_MIN_HOLD_MINUTES,
                        )
                    else:
                        qualifies = True
                        trigger_kind = "stop_loss"
                        reason = (
                            f"hard_stop_loss(pnl={pnl_pct:.2f}%<-{hard_pct:.2f}%,"
                            f"streak={loss_streak})"
                        )
                elif (
                    eff_sl_threshold > 0
                    and loss_streak >= OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES
                ):
                    if in_hold_grace:
                        rejection_notes.append(
                            f"sl_hold_grace({hold_minutes:.2f}m<{OPTION_SELL_MIN_HOLD_MINUTES}m,streak={loss_streak})"
                        )
                        self.logger.info(
                            "OPTION_SELL_HOLD_GRACE_ACTIVE symbol=%s underlying=%s "
                            "pnl_pct=%.2f%% hold_min=%.2f<%d streak=%d (suppressing stop_loss)",
                            pos_sym,
                            underlying,
                            pnl_pct if pnl_pct is not None else 0.0,
                            hold_minutes,
                            OPTION_SELL_MIN_HOLD_MINUTES,
                            loss_streak,
                        )
                    else:
                        if OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS:
                            sl_kin_ok, sl_kin_reason = (
                                self._evaluate_stop_loss_kinematics(entry)
                            )
                        else:
                            sl_kin_ok, sl_kin_reason = True, "kinematics_bypassed"

                        if sl_kin_ok:
                            qualifies = True
                            trigger_kind = "stop_loss"
                            dyn_sl_tag = (
                                f"[dynamic:x{dyn_eval['adapt_mult']:.2f}]"
                                if (dyn_mode == "view_and_act" and isinstance(dyn_eval, dict))
                                else ""
                            )
                            reason = (
                                f"stop_loss{dyn_sl_tag}(pnl={pnl_pct:.2f}%<-{eff_sl_threshold:.2f}%,"
                                f"streak={loss_streak}/{OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES})&"
                                f"{sl_kin_reason}"
                            )
                            if dyn_sl_tag:
                                self.dynamic_action_orders += 1
                        else:
                            rejection_notes.append(
                                f"sl_hold(streak={loss_streak}/{OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES},{sl_kin_reason})"
                            )
                            self.logger.info(
                                "OPTION_SELL_STOP_LOSS_HOLD symbol=%s underlying=%s "
                                "pnl_pct=%.2f%% streak=%d/%d reason=%s",
                                pos_sym,
                                underlying,
                                pnl_pct if pnl_pct is not None else 0.0,
                                loss_streak,
                                OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
                                sl_kin_reason,
                            )
                elif loss_streak > 0:
                    rejection_notes.append(
                        f"sl_watch(streak={loss_streak}/{OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES})"
                    )
                    self.logger.info(
                        "OPTION_SELL_STOP_LOSS_WATCH symbol=%s underlying=%s "
                        "pnl_pct=%.2f%% threshold=-%.2f%% streak=%d/%d hold_min=%.2f",
                        pos_sym,
                        underlying,
                        pnl_pct if pnl_pct is not None else 0.0,
                        eff_sl_threshold,
                        loss_streak,
                        OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
                        hold_minutes,
                    )

            if not qualifies:
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    "REJECTED",
                    (
                        "; ".join(rejection_notes)
                        if rejection_notes
                        else "no_sell_trigger"
                    ),
                )
                continue

            self.attempted_minutes.add(dedup_key)

            last_sell = self.last_sell_by_symbol.get(pos_sym)
            if (
                last_sell is not None
                and OPTION_SELL_COOLDOWN_MINUTES > 0
                and (now - last_sell).total_seconds()
                < OPTION_SELL_COOLDOWN_MINUTES * 60
            ):
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    "REJECTED",
                    f"cooldown_active(trigger={reason})",
                )
                self.logger.info(
                    "OPTION_SELL_SKIPPED symbol=%s underlying=%s reason=cooldown_active minute=%s",
                    pos_sym,
                    underlying,
                    minute_key,
                )
                continue

            target_qty = (
                raw_qty
                if OPTION_SELL_CLOSE_FULL_POSITION
                else min(float(OPTION_SELL_QTY), raw_qty)
            )
            if target_qty <= 0:
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    "REJECTED",
                    f"zero_target_qty(trigger={reason})",
                )
                continue
            if is_option or abs(target_qty - round(target_qty)) < 1e-9:
                order_qty = max(1, int(round(target_qty)))
            else:
                order_qty = round(target_qty, 6)

            cur_price = PositionMonitor._num(pos, "current_price", 0.0)
            eff_order_type, live_bid, live_ask, limit_price = (
                await self._resolve_sell_order_params(
                    pos_sym, cur_price, is_option, trigger_kind
                )
            )
            est_sell_unit = (
                limit_price
                if (
                    eff_order_type == "limit"
                    and limit_price is not None
                    and limit_price > 0
                )
                else (
                    live_bid
                    if live_bid is not None
                    else (
                        cur_price
                        if (
                            cur_price is not None
                            and math.isfinite(cur_price)
                            and cur_price > 0
                        )
                        else live_ask
                    )
                )
            )
            est_total_sale = _compute_order_total(
                est_sell_unit, order_qty, is_option=is_option
            )

            if OPTION_SELL_DRY_RUN:
                tt_dry_info = "local"
                if isinstance(self.client, TastytradeClient):
                    try:
                        tt_dry_res = await asyncio.to_thread(
                            self.client.dry_run_order,
                            pos_sym,
                            order_qty,
                            "sell",
                            eff_order_type,
                            limit_price if eff_order_type == "limit" else None,
                            "Day",
                            is_option,
                            underlying,
                        )
                        tt_dry_info = f"server_{getattr(tt_dry_res, 'status', 'ok')}"
                    except Exception as dry_exc:
                        tt_dry_info = f"server_err:{type(dry_exc).__name__}"
                        self.logger.warning(
                            "OPTION_SELL_SERVER_DRY_RUN_FAILED provider=tastytrade underlying=%s symbol=%s detail=%s",
                            underlying,
                            pos_sym,
                            dry_exc,
                        )
                self.dry_run_orders += 1
                if trigger_kind == "profit_target":
                    self.profit_target_orders += 1
                elif trigger_kind == "trailing_stop":
                    self.trailing_stop_orders += 1
                elif trigger_kind == "stop_loss":
                    self.stop_loss_orders += 1
                self.stop_loss_state_by_symbol.pop(pos_sym, None)
                self.peak_profit_state_by_symbol.pop(pos_sym, None)
                self.last_sell_by_symbol[pos_sym] = now
                self.last_order_utc = now.isoformat()
                self.last_order_contract = pos_sym
                self.last_order_symbol = underlying
                self.last_order_reason = reason
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    f"QUALIFIED_DRY_RUN({trigger_kind})",
                    reason,
                )
                self._schedule_exit_option_chain_capture(
                    underlying,
                    pos_sym,
                    trigger_kind,
                    entry.get("rsi") if entry else None,
                    now,
                    is_dry_run=True,
                )
                self.logger.info(
                    "OPTION_SELL_DRY_RUN tx_provider=%s dry_mode=%s kind=%s order_type=%s bid=%s ask=%s "
                    "limit_price=%s total_sale=%s provider=%s underlying=%s symbol=%s "
                    "is_option=%s qty=%s trigger=%s p_hat=%s rsi=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    trigger_kind,
                    eff_order_type,
                    _fmt_log_price(live_bid),
                    _fmt_log_price(live_ask),
                    _fmt_log_price(limit_price),
                    _fmt_log_total(est_total_sale),
                    provider,
                    underlying,
                    pos_sym,
                    is_option,
                    order_qty,
                    reason,
                    entry.get("projected_price_next") if entry else None,
                    entry.get("rsi") if entry else None,
                )
                logging.info(
                    "OPTION_SELL_DRY_RUN tx_provider=%s dry_mode=%s kind=%s order_type=%s bid=%s ask=%s "
                    "limit_price=%s total_sale=%s underlying=%s symbol=%s qty=%s trigger=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    trigger_kind,
                    eff_order_type,
                    _fmt_log_price(live_bid),
                    _fmt_log_price(live_ask),
                    _fmt_log_price(limit_price),
                    _fmt_log_total(est_total_sale),
                    underlying,
                    pos_sym,
                    order_qty,
                    reason,
                )
                continue

            try:
                try:
                    order = await asyncio.to_thread(
                        self._submit_sell_order,
                        pos_sym,
                        order_qty,
                        limit_price,
                        eff_order_type,
                    )
                except Exception as submit_exc:
                    if eff_order_type != "limit" and _is_no_quote_market_rejection(
                        submit_exc
                    ):
                        fallback_ref = self._extract_position_fallback_price(
                            pos, raw_qty, is_option, live_bid, cur_price
                        )
                        if fallback_ref is None:
                            raise
                        fallback_limit = self._compute_discounted_limit_price(
                            fallback_ref, trigger_kind
                        )
                        eff_order_type = "limit"
                        limit_price = fallback_limit
                        est_sell_unit = fallback_limit
                        est_total_sale = _compute_order_total(
                            est_sell_unit, order_qty, is_option=is_option
                        )
                        self.logger.warning(
                            "OPTION_SELL_MARKET_FALLBACK_TO_LIMIT underlying=%s symbol=%s "
                            "ref_price=%.4f limit_price=%.2f reason=no_available_quote",
                            underlying,
                            pos_sym,
                            fallback_ref,
                            fallback_limit,
                        )
                        order = await asyncio.to_thread(
                            self._submit_sell_order,
                            pos_sym,
                            order_qty,
                            fallback_limit,
                            "limit",
                        )
                    else:
                        raise

                order_id = getattr(order, "id", None)
                order_status = getattr(order, "status", "submitted")
                filled_avg = PositionMonitor._num(order, "filled_avg_price", None)
                actual_sell_unit = (
                    filled_avg
                    if (
                        filled_avg is not None
                        and math.isfinite(filled_avg)
                        and filled_avg > 0
                    )
                    else est_sell_unit
                )
                actual_total_sale = _compute_order_total(
                    actual_sell_unit, order_qty, is_option=is_option
                )
                exec_at = datetime.now(UTC)
                raw_submitted = getattr(order, "submitted_at", None) or getattr(
                    order, "created_at", None
                )
                if (
                    isinstance(raw_submitted, datetime)
                    and raw_submitted.tzinfo is not None
                ):
                    exec_at = as_utc(raw_submitted)
                elif isinstance(raw_submitted, str) and raw_submitted.strip():
                    try:
                        parsed_sub = datetime.fromisoformat(
                            raw_submitted.strip().replace("Z", "+00:00")
                        )
                        if parsed_sub.tzinfo is not None:
                            exec_at = as_utc(parsed_sub)
                    except ValueError:
                        pass

                self.orders_submitted += 1
                self.last_error_detail = None
                if trigger_kind == "profit_target":
                    self.profit_target_orders += 1
                elif trigger_kind == "trailing_stop":
                    self.trailing_stop_orders += 1
                elif trigger_kind == "stop_loss":
                    self.stop_loss_orders += 1
                self.stop_loss_state_by_symbol.pop(pos_sym, None)
                self.peak_profit_state_by_symbol.pop(pos_sym, None)
                self.last_sell_by_symbol[pos_sym] = exec_at
                self.last_order_utc = exec_at.isoformat()
                self.last_order_contract = pos_sym
                self.last_order_symbol = underlying
                self.last_order_reason = reason
                self.coordinator.record_option_sell_event(
                    symbol=underlying,
                    executed_at=exec_at,
                    contract=pos_sym,
                    qty=order_qty,
                    order_id=order_id,
                    trigger_minute=minute_key,
                    reason=reason,
                    rsi=entry.get("rsi") if entry else None,
                    dry_run=False,
                )
                if hasattr(self.coordinator, "option_history"):
                    self.coordinator.option_history.attach_clients(
                        credentials=self.credentials,
                        trading_client=self.client,
                        option_data_client=self.option_data_client,
                        stock_data_client=self.stock_data_client,
                    )
                    self.coordinator.option_history.record_sell(
                        contract=pos_sym,
                        underlying=underlying,
                        is_option=is_option,
                        qty=order_qty,
                        exit_price=actual_sell_unit,
                        sold_at=exec_at,
                        order_id=order_id,
                        reason=reason,
                        entry_price=PositionMonitor._num(
                            pos, "avg_entry_price", None
                        ),
                        cost_basis=PositionMonitor._num(pos, "cost_basis", None),
                        purchased_at=self.first_seen_at_by_symbol.get(pos_sym),
                        dry_run=False,
                    )
                    if filled_avg is None and order_id is not None:
                        self.coordinator.option_history.schedule_order_fill_refresh(
                            self.client, order_id, pos_sym, side="sell"
                        )
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    f"QUALIFIED_SUBMITTED({trigger_kind})",
                    reason,
                )
                self._schedule_exit_option_chain_capture(
                    underlying,
                    pos_sym,
                    trigger_kind,
                    entry.get("rsi") if entry else None,
                    exec_at,
                    is_dry_run=False,
                )
                self.logger.info(
                    "OPTION_SELL_SUBMITTED kind=%s order_type=%s bid=%s ask=%s "
                    "limit_price=%s total_sale=%s order_id=%s status=%s provider=%s "
                    "underlying=%s symbol=%s is_option=%s qty=%s trigger=%s p_hat=%s rsi=%s",
                    trigger_kind,
                    eff_order_type,
                    _fmt_log_price(live_bid),
                    _fmt_log_price(live_ask),
                    _fmt_log_price(limit_price),
                    _fmt_log_total(actual_total_sale),
                    order_id,
                    order_status,
                    provider,
                    underlying,
                    pos_sym,
                    is_option,
                    order_qty,
                    reason,
                    entry.get("projected_price_next") if entry else None,
                    entry.get("rsi") if entry else None,
                )
                logging.info(
                    "OPTION_SELL_SUBMITTED kind=%s order_type=%s bid=%s ask=%s "
                    "limit_price=%s total_sale=%s order_id=%s underlying=%s symbol=%s "
                    "qty=%s trigger=%s",
                    trigger_kind,
                    eff_order_type,
                    _fmt_log_price(live_bid),
                    _fmt_log_price(live_ask),
                    _fmt_log_price(limit_price),
                    _fmt_log_total(actual_total_sale),
                    order_id,
                    underlying,
                    pos_sym,
                    order_qty,
                    reason,
                )
            except Exception as exc:
                self.last_status = f"order_error: {type(exc).__name__}"
                self.last_error_detail = f"{underlying} ({pos_sym}): {str(exc)[:140]}"
                self._log_sell_analysis(
                    minute_key,
                    pos_sym,
                    underlying,
                    provider,
                    entry,
                    pnl_pct,
                    f"QUALIFIED_ORDER_FAILED({trigger_kind})",
                    f"{type(exc).__name__}:{str(exc)[:120]}",
                )
                self.logger.error(
                    "OPTION_SELL_FAILED underlying=%s symbol=%s error_type=%s detail=%s",
                    underlying,
                    pos_sym,
                    type(exc).__name__,
                    exc,
                )

        for stale_sym in list(self.stop_loss_state_by_symbol.keys()):
            if stale_sym not in seen_long_symbols:
                self.stop_loss_state_by_symbol.pop(stale_sym, None)
        for stale_sym in list(self.peak_profit_state_by_symbol.keys()):
            if stale_sym not in seen_long_symbols:
                self.peak_profit_state_by_symbol.pop(stale_sym, None)
        for stale_sym in list(self.first_seen_at_by_symbol.keys()):
            if stale_sym not in seen_long_symbols:
                self.first_seen_at_by_symbol.pop(stale_sym, None)
        for stale_sym in list(self.dynamic_rules_state_by_symbol.keys()):
            if stale_sym not in seen_long_symbols:
                self.dynamic_rules_state_by_symbol.pop(stale_sym, None)

        if open_opt_capture_entries:
            self._schedule_open_position_capture(
                open_opt_capture_entries, target_min_dt, now
            )

        if not str(self.last_status).startswith(("order_error", "positions_error")):
            self.last_status = (
                "watching_dry_run" if OPTION_SELL_DRY_RUN else "watching_live"
            )

    async def run(self):
        self.coordinator.attach_event_loop(asyncio.get_running_loop())
        if not OPTION_SELL_ENABLED:
            self.last_status = "disabled"
            self.logger.info("OPTION_SELLER_DISABLED reason=OPTION_SELL_ENABLED=false")
            return
        if self.client is None:
            self.last_status = "disabled"
            self.logger.warning(
                "OPTION_SELLER_DISABLED provider=%s reason=missing_credentials",
                self.transaction_provider,
            )
            return

        self.last_status = (
            "watching_dry_run" if OPTION_SELL_DRY_RUN else "watching_live"
        )
        self.logger.info(
            "OPTION_SELLER_START mode=%s rsi_high>=%.2f qty=%d close_full=%s "
            "options_only=%s cooldown_min=%d min_hold=%dm order_type=%s limit_disc=%.2f%% sl_disc=%.2f%% "
            "pt_enabled=%s pt=%.1f%% tp_req_profit=%s tp_min_pnl=%.2f%% ts_enabled=%s ts_act=%.1f%% ts_dd=%.1f%% ts_vel=%s "
            "allowed=%s sl_enabled=%s sl_pct=%.2f%% sl_mins=%d sl_kin=%s sl_hard=%.2f%% open_capture=%s",
            self.mode,
            OPTION_CHAIN_RSI_HIGH,
            OPTION_SELL_QTY,
            OPTION_SELL_CLOSE_FULL_POSITION,
            OPTIONS_ONLY,
            OPTION_SELL_COOLDOWN_MINUTES,
            OPTION_SELL_MIN_HOLD_MINUTES,
            OPTION_SELL_ORDER_TYPE,
            OPTION_SELL_LIMIT_DISCOUNT_PCT,
            OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT,
            OPTION_SELL_PROFIT_TARGET_ENABLED,
            OPTION_SELL_PROFIT_TARGET_PCT,
            OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT,
            OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT,
            OPTION_SELL_TRAILING_STOP_ENABLED,
            OPTION_SELL_TRAILING_ACTIVATION_PCT,
            OPTION_SELL_TRAILING_DRAWDOWN_PCT,
            OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY,
            sorted(OPTION_SELL_ALLOWED_FORECASTS),
            OPTION_SELL_STOP_LOSS_ENABLED,
            OPTION_SELL_STOP_LOSS_PCT,
            OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
            OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS,
            OPTION_SELL_STOP_LOSS_HARD_PCT,
            OPTION_SELL_OPEN_POSITION_CAPTURE_MODE,
        )
        wake_event = self.coordinator.subscribe_minute_finalized()
        last_processed_minute = self.coordinator.last_finalized
        while True:
            try:
                now = datetime.now(UTC)
                next_wake = (
                    now.replace(second=0, microsecond=0)
                    + MINUTE
                    + self.coordinator.delay
                    + timedelta(seconds=1)
                )
                wait_sec = max(1.0, (next_wake - now).total_seconds())
                try:
                    await asyncio.wait_for(wake_event.wait(), timeout=wait_sec)
                    wake_event.clear()
                except asyncio.TimeoutError:
                    pass

                cur_finalized = self.coordinator.last_finalized
                if cur_finalized is not None and cur_finalized != last_processed_minute:
                    await self.evaluate_and_sell(cur_finalized)
                    last_processed_minute = cur_finalized
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_status = f"error: {type(exc).__name__}"
                self.logger.warning(
                    "OPTION_SELLER_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
                await asyncio.sleep(2.0)


# Backwards-compatible aliases for any external scripts importing legacy class names
AlpacaPositionMonitor = PositionMonitor
AlpacaOptionBuyer = OptionBuyer
AlpacaOptionSeller = OptionSeller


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


def _hist_minute_utc(hist_entry):
    if not hist_entry:
        return None
    m = hist_entry.get("minute")
    if isinstance(m, datetime):
        return as_utc(m)
    raw = hist_entry.get("timestamp")
    if isinstance(raw, str) and raw.strip():
        try:
            return minute_utc(
                as_utc(datetime.fromisoformat(raw.strip().replace("Z", "+00:00")))
            )
        except Exception:
            return None
    return None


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


# Create a dictionary to keep track of active provider instances and tasks across the engine
PROVIDER_REGISTRY = {}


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
