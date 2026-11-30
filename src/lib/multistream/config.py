"""Centralized configuration, INI parsing, parameter snapshots, and settings loader.

Extracted from ``multiStreamRSI.py`` (Refactor Step 4) with zero changes to
trading logic, risk filters, or ``lib/parms.ini`` semantics.

All mutable settings live in this module and are automatically mirrored into
any registered caller namespace (such as ``multiStreamRSI``) via
:func:`register_config_mirror` / :func:`sync_config_mirrors` whenever
:func:`load_settings`, :func:`_apply_ini_feature_settings`,
:func:`update_chart_capture_ini`, :func:`set_cli_ini_path`, or
:func:`_persist_full_parms_snapshot` updates runtime state.
"""

import configparser
import hashlib
import json
import logging
import math
import os
import re
import sys
import tempfile
import threading
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional

from alpaca.data.enums import DataFeed
from lib.utils import JsonIniParser

from lib.multistream.time_utils import (
    DISPLAY_TIMEZONE_SETTING,
    DISPLAY_TZ,
    DISPLAY_TZ_IANA,
    RSI_SESSION_MODE,
    UTC,
    _parse_et_clock_minutes,
    _reconfigure_logging_timezone,
    set_display_timezone,
    set_rsi_session_mode,
)
from lib.multistream.indicators import (
    KINEMATICS_RSI_OVERBOUGHT,
    KINEMATICS_RSI_OVERSOLD,
    KINEMATICS_SMOOTH_METHOD,
    KINEMATICS_SMOOTH_PERIOD,
    RSI_PERIOD,
    configure_indicator_defaults,
)

# ---------------------------------------------------------------------------
# Runtime App Root, Version, Log Root & Namespace Mirroring
# ---------------------------------------------------------------------------

APP_VERSION = "0.0.0"
_APP_ROOT = Path(__file__).resolve().parents[2]
_CONFIG_MIRRORS: list[dict] = []


def _get_app_base_dir():
    """Return runtime app root (CWD for Nuitka/frozen binaries, script dir when uncompiled)."""
    if ("__compiled__" in globals()) or bool(getattr(sys, "frozen", False)):
        try:
            return Path.cwd()
        except Exception:
            return Path(sys.executable).resolve().parent
    return _APP_ROOT


def _resolve_log_root():
    for env_key in ("LOG_ROOT", "LOGS_DIR"):
        raw = os.getenv(env_key, "").strip()
        if raw:
            return Path(raw).expanduser()
    if ("__compiled__" in globals()) or bool(getattr(sys, "frozen", False)):
        try:
            cwd_logs = Path.cwd() / "logs"
            if cwd_logs.exists():
                return cwd_logs
        except Exception:
            pass
        try:
            return Path(sys.executable).resolve().parent / "logs"
        except Exception:
            return Path("logs")
    return _APP_ROOT / "logs"


LOG_ROOT = _resolve_log_root()


def _clean_credential_value(value):
    """Strip quotes, accidental Bearer prefix, and internal whitespace from OAuth credentials."""
    txt = str(value or "").strip()
    if len(txt) >= 2 and txt[0] == txt[-1] and txt[0] in {"'", '"'}:
        txt = txt[1:-1].strip()
    if txt.lower().startswith("bearer "):
        txt = txt[7:].strip()
    return re.sub(r"\s+", "", txt)


def set_app_version(version: str) -> None:
    """Register the active APP_VERSION from multiStreamRSI.py for parameter snapshots."""
    global APP_VERSION
    APP_VERSION = str(version or "0.0.0")
    sync_config_mirrors()


def set_app_root(root_path) -> None:
    """Register the uncompiled application root directory and refresh LOG_ROOT."""
    global _APP_ROOT, LOG_ROOT
    if root_path is not None:
        _APP_ROOT = Path(root_path).resolve()
        LOG_ROOT = _resolve_log_root()
        sync_config_mirrors()


def set_cli_ini_path(ini_path) -> None:
    """Store explicit CLI --ini path override and sync mirrors."""
    global _CLI_INI_PATH
    _CLI_INI_PATH = str(ini_path).strip() or None if ini_path else None
    sync_config_mirrors()


def register_config_mirror(target_globals: dict) -> None:
    """Register a module globals dict to receive live updates for all config settings."""
    if target_globals not in _CONFIG_MIRRORS:
        _CONFIG_MIRRORS.append(target_globals)
    sync_config_mirrors()


def sync_config_mirrors() -> None:
    """Push current config globals into all registered mirror namespaces."""
    if not _CONFIG_MIRRORS:
        return
    mod_globals = globals()
    for target in _CONFIG_MIRRORS:
        for name in _SYNCED_CONFIG_NAMES:
            if name == "APP_VERSION" and mod_globals.get(name) == "0.0.0":
                continue
            if name in mod_globals:
                target[name] = mod_globals[name]


# ---------------------------------------------------------------------------
# Core Engine, Provider, History & Polling Defaults
# ---------------------------------------------------------------------------

# Cross-session warmup: at startup each provider's SessionRSI is seeded with
# this many prior NYSE sessions of 1-minute closes (including pre-market /
# extended hours when rsi_session=extended) so the Wilder averages are
# converged at the 09:30 ET open, matching TradingView's continuous RSI.
RSI_WARMUP_SESSIONS = int(os.getenv("RSI_WARMUP_SESSIONS", "5"))
FEED = (
    DataFeed.SIP
    if os.getenv("ALPACA_FEED", "iex").strip().lower() == "sip"
    else DataFeed.IEX
)
# Populated by load_settings(); provider startup is controlled only by parms.ini.
selected: list[str] = []
required: dict[str, list[str]] = {}
DEFAULT_PROVIDER_PRIORITY: tuple[str, ...] = (
    "TRADINGVIEW",
    "ALPACA",
    "TASTYTRADE",
    "TRADIER",
    "TWELVEDATA",
    "YAHOOFINANCE",
)
PROVIDER_PRIORITY: tuple[str, ...] = DEFAULT_PROVIDER_PRIORITY
FINALIZE_GRACE_SECONDS = 2.0
QUEUE_LIMIT = 20000
LOG_RAW_EVENTS = False

SUMMARY_DELAY_SECONDS = float(os.getenv("SUMMARY_DELAY_SECONDS", "45"))
EARLY_FINALIZE_ON_COMPLETE = os.getenv(
    "EARLY_FINALIZE_ON_COMPLETE", "false"
).strip().lower() in {"1", "true", "yes", "on"}
EARLY_FINALIZE_MIN_DELAY_SECONDS = float(
    os.getenv("EARLY_FINALIZE_MIN_DELAY_SECONDS", "2.0")
)
SUMMARY_TO_CONSOLE = os.getenv("SUMMARY_TO_CONSOLE", "true").lower() in {
    "1",
    "true",
    "yes",
}
YAHOO_POLL_SECONDS = float(os.getenv("YAHOO_POLL_SECONDS", "30"))
if not math.isfinite(YAHOO_POLL_SECONDS) or YAHOO_POLL_SECONDS <= 0:
    raise ValueError("YAHOO_POLL_SECONDS must be finite and positive")
TASTYTRADE_PROD_BASE_URL = os.getenv(
    "TASTYTRADE_PROD_BASE_URL", "https://api.tastyworks.com"
).rstrip("/")
TASTYTRADE_SANDBOX_BASE_URL = os.getenv(
    "TASTYTRADE_SANDBOX_BASE_URL", "https://api.cert.tastyworks.com"
).rstrip("/")
TASTYTRADE_USER_AGENT = os.getenv("TASTYTRADE_USER_AGENT", "multiStreamRSI/1.0")

INSTANCE_OWNER = os.getenv("INSTANCE_OWNER", "").strip()

HISTORY_MAX_BARS = max(
    60,
    int(
        os.getenv(
            "HISTORY_MAX_BARS",
            os.getenv("KINEMATICS_HISTORY_MAX_BARS", "2400"),
        )
    ),
)
KINEMATICS_HISTORY_MAX_BARS = HISTORY_MAX_BARS
OPTION_HISTORY_MAX_BARS = max(
    60,
    int(os.getenv("OPTION_HISTORY_MAX_BARS", str(HISTORY_MAX_BARS))),
)
OPTION_HISTORY_PRE_ENTRY_MINUTES = max(
    0, int(os.getenv("OPTION_HISTORY_PRE_ENTRY_MINUTES", "390"))
)
OPTION_POSITION_POLL_SECONDS = max(
    5, min(60, int(os.getenv("OPTION_POSITION_POLL_SECONDS", "15")))
)


# ---------------------------------------------------------------------------
# Webhook, Option Chain, Option Buyer, Option Seller & Dynamic Rules Defaults
# ---------------------------------------------------------------------------

WEBHOOK_HOST = os.getenv("WEBHOOK_HOST", "127.0.0.1")
WEBHOOK_PORT = int(os.getenv("WEBHOOK_PORT", "5000"))
WEBHOOK_QUEUE_LIMIT = 2000
WEBHOOK_MAX_BYTES = 65536
WEBHOOK_TOKEN = os.getenv("WEBHOOK_TOKEN", "").strip()
# Option-chain collection trigger: a TradingView webhook RSI at or below the
# low threshold is the BUY signal (oversold); at or above the high threshold
# is the SELL signal (overbought). Either signal fetches the pruned option
# chain and writes it to logs/optionchains/.
OPTION_CHAIN_RSI_LOW = float(os.getenv("OPTION_CHAIN_RSI_LOW", "35"))
OPTION_CHAIN_RSI_HIGH = float(os.getenv("OPTION_CHAIN_RSI_HIGH", "65"))
ALPACA_PAPER = os.getenv("ALPACA_PAPER", "true").strip().lower() not in {
    "0",
    "false",
    "no",
}
OPTION_BUY_ENABLED = os.getenv("OPTION_BUY_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
OPTION_BUY_DRY_RUN = os.getenv("OPTION_BUY_DRY_RUN", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
OPTION_BUY_QTY = max(1, int(os.getenv("OPTION_BUY_QTY", "1")))
OPTION_BUY_ORDER_TYPE = os.getenv("OPTION_BUY_ORDER_TYPE", "limit").strip().lower()
OPTION_BUY_COOLDOWN_MINUTES = max(
    0, int(os.getenv("OPTION_BUY_COOLDOWN_MINUTES", "15"))
)
OPTION_BUY_MAX_OPEN_CONTRACTS = max(
    1, int(os.getenv("OPTION_BUY_MAX_OPEN_CONTRACTS", "5"))
)
OPTION_BUY_MAX_AGE_SECONDS = max(
    30, int(os.getenv("OPTION_BUY_MAX_AGE_SECONDS", "180"))
)
OPTION_CHAIN_RSI_COOLDOWN_SECONDS = max(
    0, int(os.getenv("OPTION_CHAIN_RSI_COOLDOWN_SECONDS", "0"))
)
OPTION_CHAIN_PACING_SECONDS = max(
    0.0, float(os.getenv("OPTION_CHAIN_PACING_SECONDS", "0.20"))
)
OPTION_CHAIN_429_BACKOFF_SECONDS = max(
    5.0, float(os.getenv("OPTION_CHAIN_429_BACKOFF_SECONDS", "20.0"))
)
OPTION_CHAIN_INCLUDE_GREEKS = os.getenv(
    "OPTION_CHAIN_INCLUDE_GREEKS", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_BUY_FETCH_IF_MISSING = os.getenv(
    "OPTION_BUY_FETCH_IF_MISSING", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING = os.getenv(
    "OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING", "false"
).strip().lower() in {"1", "true", "yes"}
OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT = os.getenv(
    "OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_BUY_REQUIRE_RIGHT_MATCH = os.getenv(
    "OPTION_BUY_REQUIRE_RIGHT_MATCH", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_BUY_REQUIRE_POSITIVE_VELOCITY = os.getenv(
    "OPTION_BUY_REQUIRE_POSITIVE_VELOCITY", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES = max(
    0, int(os.getenv("OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES", "3"))
)
OPTION_BUY_BOUNCE_RSI_MAX = max(
    OPTION_CHAIN_RSI_LOW,
    float(os.getenv("OPTION_BUY_BOUNCE_RSI_MAX", "45.0")),
)
OPTION_BUY_MAX_SPREAD_PCT = max(
    0.0, abs(float(os.getenv("OPTION_BUY_MAX_SPREAD_PCT", "5.0")))
)
OPTION_BUY_LIMIT_AGGRESSION = min(
    1.0, max(0.0, float(os.getenv("OPTION_BUY_LIMIT_AGGRESSION", "0.25")))
)
OPTION_BUY_MAX_BUYS_PER_MINUTE = max(
    0, int(os.getenv("OPTION_BUY_MAX_BUYS_PER_MINUTE", "1"))
)
OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS = max(
    0.0, float(os.getenv("OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS", "8000.0"))
)
OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT = min(
    100.0, max(0.0, float(os.getenv("OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT", "10.0")))
)
OPTION_BUY_ALLOWED_FORECASTS = {
    s.strip().lower()
    for s in os.getenv(
        "OPTION_BUY_ALLOWED_FORECASTS",
        "bullish_reversal,bullish_continuation,bullish_momentum",
    ).split(",")
    if s.strip()
}
VALID_OPTION_BUY_CONTRACT_SELECTION_MODES = frozenset(
    {
        "plus2_otm",
        "atm",
        "itm1",
        "itm2",
        "otm1",
        "atm_itm_low_spread",
        "delta_mid",
        "delta_itm_low_spread",
        "composite_score",
    }
)
VALID_OPTION_BUY_ENTRY_MODES = frozenset(
    {
        "kinematics_forecast",
        "rsi_ex_ante",
    }
)
_env_sel_mode = os.getenv("OPTION_BUY_CONTRACT_SELECTION_MODE", "plus2_otm").strip().lower()
OPTION_BUY_CONTRACT_SELECTION_MODE = (
    _env_sel_mode
    if _env_sel_mode in VALID_OPTION_BUY_CONTRACT_SELECTION_MODES
    else "plus2_otm"
)
OPTION_BUY_CONTRACT_TARGET_DELTA = min(
    0.95, max(0.05, abs(float(os.getenv("OPTION_BUY_CONTRACT_TARGET_DELTA", "0.55"))))
)
OPTION_BUY_CONTRACT_DELTA_MIN = min(
    1.0, max(0.0, abs(float(os.getenv("OPTION_BUY_CONTRACT_DELTA_MIN", "0.45"))))
)
OPTION_BUY_CONTRACT_DELTA_MAX = min(
    1.0,
    max(
        OPTION_BUY_CONTRACT_DELTA_MIN,
        abs(float(os.getenv("OPTION_BUY_CONTRACT_DELTA_MAX", "0.70"))),
    ),
)
OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST = max(
    0, int(os.getenv("OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST", "0"))
)
OPTION_BUY_CONTRACT_MIN_VOLUME = max(
    0, int(os.getenv("OPTION_BUY_CONTRACT_MIN_VOLUME", "0"))
)
OPTION_BUY_CONTRACT_BUDGET_STEPDOWN = os.getenv(
    "OPTION_BUY_CONTRACT_BUDGET_STEPDOWN", "true"
).strip().lower() in {"1", "true", "yes"}
_env_entry_mode = os.getenv("OPTION_BUY_ENTRY_MODE", "kinematics_forecast").strip().lower()
OPTION_BUY_ENTRY_MODE = (
    _env_entry_mode
    if _env_entry_mode in VALID_OPTION_BUY_ENTRY_MODES
    else "kinematics_forecast"
)
OPTION_BUY_ENTRY_WINDOW_START_ET = os.getenv(
    "OPTION_BUY_ENTRY_WINDOW_START_ET", ""
).strip()
OPTION_BUY_ENTRY_WINDOW_END_ET = os.getenv(
    "OPTION_BUY_ENTRY_WINDOW_END_ET", ""
).strip()
OPTION_SELL_PAPER = os.getenv(
    "OPTION_SELL_PAPER", "true" if ALPACA_PAPER else "false"
).strip().lower() not in {"0", "false", "no"}
OPTION_SELL_ENABLED = os.getenv("OPTION_SELL_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
OPTION_SELL_DRY_RUN = os.getenv("OPTION_SELL_DRY_RUN", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
OPTION_SELL_QTY = max(1, int(os.getenv("OPTION_SELL_QTY", "1")))
OPTION_SELL_CLOSE_FULL_POSITION = os.getenv(
    "OPTION_SELL_CLOSE_FULL_POSITION", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_ORDER_TYPE = os.getenv("OPTION_SELL_ORDER_TYPE", "limit").strip().lower()
OPTION_SELL_COOLDOWN_MINUTES = max(
    0, int(os.getenv("OPTION_SELL_COOLDOWN_MINUTES", "15"))
)
OPTION_SELL_MIN_HOLD_MINUTES = max(
    0, int(os.getenv("OPTION_SELL_MIN_HOLD_MINUTES", "5"))
)
OPTION_SELL_OPTIONS_ONLY = os.getenv(
    "OPTIONS_ONLY", os.getenv("OPTION_SELL_OPTIONS_ONLY", "true")
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT = os.getenv(
    "OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_ALLOWED_FORECASTS = {
    s.strip().lower()
    for s in os.getenv(
        "OPTION_SELL_ALLOWED_FORECASTS",
        "bearish_reversal,bearish_continuation,bearish_momentum",
    ).split(",")
    if s.strip()
}
OPTION_SELL_LIMIT_DISCOUNT_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_LIMIT_DISCOUNT_PCT", "0.5")))
)
OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT", "3.0")))
)
OPTION_SELL_STOP_LOSS_FORCE_MARKET = os.getenv(
    "OPTION_SELL_STOP_LOSS_FORCE_MARKET", "false"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_PROFIT_TARGET_ENABLED = os.getenv(
    "OPTION_SELL_PROFIT_TARGET_ENABLED", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_PROFIT_TARGET_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_PROFIT_TARGET_PCT", "25.0")))
)
OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT = os.getenv(
    "OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT", "0.0")))
)
OPTION_SELL_TRAILING_STOP_ENABLED = os.getenv(
    "OPTION_SELL_TRAILING_STOP_ENABLED", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_TRAILING_ACTIVATION_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_TRAILING_ACTIVATION_PCT", "10.0")))
)
OPTION_SELL_TRAILING_DRAWDOWN_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_TRAILING_DRAWDOWN_PCT", "5.0")))
)
OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY = os.getenv(
    "OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_STOP_LOSS_ENABLED = os.getenv(
    "OPTION_SELL_STOP_LOSS_ENABLED", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_STOP_LOSS_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_STOP_LOSS_PCT", "10.0")))
)
OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES = max(
    1, int(os.getenv("OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES", "5"))
)
OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS = os.getenv(
    "OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_STOP_LOSS_HARD_PCT = max(
    0.0, abs(float(os.getenv("OPTION_SELL_STOP_LOSS_HARD_PCT", "25.0")))
)
VALID_OPTION_SELL_OPEN_POSITION_CAPTURE_MODES = frozenset(
    {"none", "contract_quote", "full_chain"}
)


def _normalize_open_position_capture_mode(raw_val):
    cleaned = str(raw_val or "").strip().lower()
    if cleaned in {"", "none", "off", "disabled", "false", "0"}:
        return "none"
    if cleaned in {"contract_quote", "quote", "quotes", "contract", "1"}:
        return "contract_quote"
    if cleaned in {"full_chain", "chain", "full", "2"}:
        return "full_chain"
    return None


OPTION_SELL_OPEN_POSITION_CAPTURE_MODE = (
    _normalize_open_position_capture_mode(
        os.getenv("OPTION_SELL_OPEN_POSITION_CAPTURE_MODE", "none")
    )
    or "none"
)
VALID_OPTION_SELL_DYNAMIC_RULES_MODES = frozenset(
    {"off", "view_only", "view_and_act"}
)


def _normalize_dynamic_rules_mode(raw_val):
    cleaned = str(raw_val or "").strip().lower().replace("-", "_").replace(" ", "_")
    if cleaned in {"", "off", "none", "disabled", "false", "0"}:
        return "off"
    if cleaned in {"view_only", "view", "shadow", "log_only", "monitor", "1"}:
        return "view_only"
    if cleaned in {
        "view_and_act",
        "view_take_action",
        "take_action",
        "active",
        "act",
        "live",
        "on",
        "true",
        "2",
    }:
        return "view_and_act"
    return None


def _parse_dynamic_ratchet_tiers(raw_str):
    """Parse 'peak:dd,peak:dd' into sorted tuple of (peak_pnl_pct, drawdown_pct)."""
    default_tiers = ((5.0, 4.0), (10.0, 3.0), (20.0, 2.0))
    txt = str(raw_str or "").strip()
    if not txt:
        return default_tiers
    parsed = []
    for part in txt.split(","):
        tok = part.strip()
        if not tok or ":" not in tok:
            continue
        p_s, d_s = tok.split(":", 1)
        try:
            pk = float(p_s.strip())
            dd = float(d_s.strip())
            if math.isfinite(pk) and math.isfinite(dd) and pk > 0 and dd > 0:
                parsed.append((round(pk, 2), round(dd, 2)))
        except (TypeError, ValueError):
            continue
    if not parsed:
        return default_tiers
    # Deduplicate by peak threshold (keep last), sort ascending by peak
    by_pk = {pk: dd for pk, dd in parsed}
    return tuple(sorted(by_pk.items(), key=lambda kv: kv[0]))


OPTION_SELL_DYNAMIC_RULES_MODE = (
    _normalize_dynamic_rules_mode(
        os.getenv("OPTION_SELL_DYNAMIC_RULES_MODE", "off")
    )
    or "off"
)
OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW = os.getenv(
    "OPTION_SELL_DYNAMIC_RATCHET_TIERS", "5:4.0,10:3.0,20:2.0"
).strip() or "5:4.0,10:3.0,20:2.0"
OPTION_SELL_DYNAMIC_RATCHET_TIERS = _parse_dynamic_ratchet_tiers(
    OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW
)
OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT = max(
    0.0, float(os.getenv("OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT", "8.0"))
)
OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED = os.getenv(
    "OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_DYNAMIC_MIN_SAMPLES = max(
    2, int(os.getenv("OPTION_SELL_DYNAMIC_MIN_SAMPLES", "3"))
)

# Optional OptionSeller upgrades — all master toggles strictly False (disabled) by default
OPTION_SELL_EOD_FLATTEN_ENABLED = os.getenv(
    "OPTION_SELL_EOD_FLATTEN_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_EOD_FLATTEN_TIME_ET = (
    os.getenv("OPTION_SELL_EOD_FLATTEN_TIME_ET", "15:45").strip() or "15:45"
)
OPTION_SELL_EOD_FLATTEN_FORCE_MARKET = os.getenv(
    "OPTION_SELL_EOD_FLATTEN_FORCE_MARKET", "true"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT = max(
    0.0, float(os.getenv("OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT", "0.0"))
)

OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED = os.getenv(
    "OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_STALE_LIMIT_TTL_SECONDS = max(
    5, int(os.getenv("OPTION_SELL_STALE_LIMIT_TTL_SECONDS", "30"))
)
OPTION_SELL_STALE_LIMIT_MAX_REPLACES = min(
    10, max(0, int(os.getenv("OPTION_SELL_STALE_LIMIT_MAX_REPLACES", "2")))
)
OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET = os.getenv(
    "OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET", "true"
).strip().lower() in {"1", "true", "yes"}

OPTION_SELL_STAGNANT_EXIT_ENABLED = os.getenv(
    "OPTION_SELL_STAGNANT_EXIT_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
OPTION_SELL_STAGNANT_EXIT_MINUTES = max(
    5, int(os.getenv("OPTION_SELL_STAGNANT_EXIT_MINUTES", "60"))
)
OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT = float(
    os.getenv("OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT", "-3.0")
)
OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT = float(
    os.getenv("OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT", "3.0")
)
OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY = os.getenv(
    "OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY", "true"
).strip().lower() in {"1", "true", "yes"}


# ---------------------------------------------------------------------------
# Chart Capture, Broker Routing, Dashboard & General Feature Defaults
# ---------------------------------------------------------------------------

CHART_CAPTURE_ENABLED = os.getenv("CHART_CAPTURE_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
CHART_CAPTURE_DIR = os.getenv("CHART_CAPTURE_DIR", "logs/charts").strip()
CHART_CAPTURE_HISTORY_BARS = min(
    120, max(5, int(os.getenv("CHART_CAPTURE_HISTORY_BARS", "20")))
)
CHART_CAPTURE_WIDTH = min(2560, max(960, int(os.getenv("CHART_CAPTURE_WIDTH", "1440"))))
CHART_CAPTURE_HEIGHT = min(
    1600, max(620, int(os.getenv("CHART_CAPTURE_HEIGHT", "860")))
)
CHART_CAPTURE_ONLY_UPDATED = os.getenv(
    "CHART_CAPTURE_ONLY_UPDATED", "true"
).strip().lower() in {"1", "true", "yes"}
CHART_CAPTURE_WRITE_LATEST = os.getenv(
    "CHART_CAPTURE_WRITE_LATEST", "true"
).strip().lower() in {"1", "true", "yes"}
CHART_CAPTURE_STALE_AFTER_SECONDS = max(
    0, int(os.getenv("CHART_CAPTURE_STALE_AFTER_SECONDS", "180"))
)

OPTION_CHAIN_PROVIDER = (
    os.getenv("OPTION_CHAIN_PROVIDER", "alpaca").strip().lower() or "alpaca"
)
OPTION_TRANSACTION_PROVIDER = (
    os.getenv("OPTION_TRANSACTION_PROVIDER", "alpaca").strip().lower() or "alpaca"
)
_raw_tt_tx_env = (
    os.getenv("TASTYTRADE_TRANSACTION_ENV", "sandbox").strip().lower() or "sandbox"
)
TASTYTRADE_TRANSACTION_ENV = "prod" if _raw_tt_tx_env == "live" else _raw_tt_tx_env
TASTYTRADE_ACCOUNT_NUMBER = os.getenv("TASTYTRADE_ACCOUNT_NUMBER", "").strip()
TASTYTRADE_PROD_ACCOUNT_NUMBER = os.getenv("TASTYTRADE_PROD_ACCOUNT_NUMBER", "").strip()
TASTYTRADE_SANDBOX_ACCOUNT_NUMBER = os.getenv(
    "TASTYTRADE_SANDBOX_ACCOUNT_NUMBER", ""
).strip()

DASHBOARD_SSL_ENABLED = os.getenv("DASHBOARD_SSL_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
DASHBOARD_SSL_MODE = os.getenv("DASHBOARD_SSL_MODE", "auto").strip().lower() or "auto"
DASHBOARD_SSL_CERT = os.getenv("DASHBOARD_SSL_CERT", "certs/dashboard.crt").strip()
DASHBOARD_SSL_KEY = os.getenv("DASHBOARD_SSL_KEY", "certs/dashboard.key").strip()
DASHBOARD_SSL_AUTO_SELF_SIGNED = os.getenv(
    "DASHBOARD_SSL_AUTO_SELF_SIGNED", "true"
).strip().lower() in {"1", "true", "yes"}
DASHBOARD_AUTH_ENABLED = os.getenv(
    "DASHBOARD_AUTH_ENABLED", "true"
).strip().lower() in {
    "1",
    "true",
    "yes",
}
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "")
try:
    DASHBOARD_SESSION_TTL_HOURS = max(
        1, int(os.getenv("DASHBOARD_SESSION_TTL_HOURS", "24"))
    )
except ValueError:
    DASHBOARD_SESSION_TTL_HOURS = 24
try:
    DASHBOARD_INACTIVITY_TIMEOUT_MINUTES = max(
        0, int(os.getenv("DASHBOARD_INACTIVITY_TIMEOUT_MINUTES", "15"))
    )
except ValueError:
    DASHBOARD_INACTIVITY_TIMEOUT_MINUTES = 15
STRIKE_ANALYZER_ENABLED = os.getenv(
    "STRIKE_ANALYZER_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
FINDBEST_ENABLED = os.getenv(
    "FINDBEST_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
ANALYZE_DAY_ENABLED = os.getenv(
    "ANALYZE_DAY_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
NASDAQ_MUST_BE_POSITIVE = os.getenv(
    "NASDAQ_MUST_BE_POSITIVE", "false"
).strip().lower() in {"1", "true", "yes"}
NASDAQ_SYMBOL = os.getenv("NASDAQ_SYMBOL", "QQQ").strip().upper() or "QQQ"
RSI_30D_ENABLED = os.getenv(
    "RSI_30D_ENABLED", "false"
).strip().lower() in {"1", "true", "yes"}
try:
    RSI_30D_MIN = float(os.getenv("RSI_30D_MIN", "30.0"))
except ValueError:
    RSI_30D_MIN = 30.0
OPTIONS_ONLY = os.getenv(
    "OPTIONS_ONLY", os.getenv("OPTION_SELL_OPTIONS_ONLY", "true")
).strip().lower() in {"1", "true", "yes"}

DASHBOARD_HOST = os.getenv("DASHBOARD_HOST", os.getenv("ADMIN_HOST", "0.0.0.0"))
DASHBOARD_PORT = int(os.getenv("DASHBOARD_PORT", os.getenv("ADMIN_PORT", "5001")))


# ---------------------------------------------------------------------------
# Redacted Parameter Snapshots (logs/parms_snapshots/)
# ---------------------------------------------------------------------------

_PARMS_SNAPSHOT_LOCK = threading.Lock()
_ACTIVE_PARMS_SNAPSHOT_ID: Optional[str] = None
_ACTIVE_PARMS_SNAPSHOT_MEMO: Dict[str, dict] = {}
_PARMS_SNAPSHOT_ID_RE = re.compile(r"^[a-f0-9]{8,64}$")

_SECRET_INI_KEY_SUBSTRINGS = (
    "secret",
    "token",
    "password",
    "passwd",
    "passphrase",
    "api_key",
    "apikey",
    "auth_key",
    "private_key",
    "client_id",
    "credential",
    "bearer",
    "cookie",
    "jwt",
    "ssl_key",
    "cert_key",
    "key_file",
    "account_number",
    "account_id",
)

_CREDENTIAL_INI_SECTIONS = frozenset({
    "alpaca_api",
    "tradier",
    "twelvedata_api",
    "tastytrade_api",
    "llm_configuration",
    "credentials",
    "dashboard",
    "webhook",
})

_CREDENTIAL_SECTION_SECRET_KEYS = frozenset({
    "key",
    "api",
    "username",
    "user",
    "email",
    "login",
    "account",
    "acct",
    "secret",
})


def _get_parms_snapshots_dir() -> Path:
    return LOG_ROOT / "parms_snapshots"


def _is_secret_ini_key(section: str, key: str) -> bool:
    """Return True if an INI (section, key) may hold credentials, tokens, or private secrets."""
    sec_l = str(section or "").strip().lower()
    key_l = str(key or "").strip().lower()
    if any(tok in key_l for tok in _SECRET_INI_KEY_SUBSTRINGS):
        return True
    if sec_l in _CREDENTIAL_INI_SECTIONS and key_l in _CREDENTIAL_SECTION_SECRET_KEYS:
        return True
    if sec_l in _CREDENTIAL_INI_SECTIONS and (key_l.endswith("_key") or key_l.endswith("_user")):
        return True
    return False


def _build_redacted_ini_snapshot_payload(cfg=None, ini_path=None):
    """Build a canonical redacted full-parms.ini snapshot dict + human-readable INI string."""
    resolved_path = None
    try:
        if "resolve_parms_ini_path" in globals():
            resolved_path = resolve_parms_ini_path(ini_path)
    except Exception:
        resolved_path = None

    if cfg is None and resolved_path is not None and resolved_path.is_file():
        try:
            raw_text = resolved_path.read_text(encoding="utf-8")
            if "_parse_ini_text_tolerant" in globals():
                cfg = _parse_ini_text_tolerant(raw_text, source_label=str(resolved_path))
            else:
                cp = configparser.ConfigParser(interpolation=None, strict=False)
                cp.read_string(raw_text)
                cfg = cp
        except Exception as exc:
            logging.warning("PARMS_SNAPSHOT_READ_ERROR path=%s detail=%s", resolved_path, exc)
            cfg = None

    sections_out = {}
    redacted_count = 0
    if cfg is not None:
        for sec in sorted(cfg.sections()):
            sec_dict = {}
            for k in sorted(cfg.options(sec)):
                raw_val = cfg.get(sec, k, fallback="")
                clean_val = _strip_ini_value(raw_val) if "_strip_ini_value" in globals() else str(raw_val).strip()
                if _is_secret_ini_key(sec, k):
                    if clean_val != "":
                        sec_dict[k] = "<REDACTED>"
                        redacted_count += 1
                    else:
                        sec_dict[k] = ""
                else:
                    sec_dict[k] = clean_val
            sections_out[sec] = sec_dict

    active_trading = {
        "profit_target_enabled": bool(OPTION_SELL_PROFIT_TARGET_ENABLED),
        "profit_target_pct": round(float(OPTION_SELL_PROFIT_TARGET_PCT), 2),
        "rsi_high": round(float(OPTION_CHAIN_RSI_HIGH), 2),
        "take_profit_require_profit": bool(OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT),
        "take_profit_min_pnl_pct": round(float(OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT), 2),
        "trailing_stop_enabled": bool(OPTION_SELL_TRAILING_STOP_ENABLED),
        "trailing_activation_pct": round(float(OPTION_SELL_TRAILING_ACTIVATION_PCT), 2),
        "trailing_drawdown_pct": round(float(OPTION_SELL_TRAILING_DRAWDOWN_PCT), 2),
        "trailing_require_negative_velocity": bool(OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY),
        "stop_loss_enabled": bool(OPTION_SELL_STOP_LOSS_ENABLED),
        "stop_loss_pct": round(float(OPTION_SELL_STOP_LOSS_PCT), 2),
        "stop_loss_consecutive_minutes": int(OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES),
        "stop_loss_require_kinematics": bool(OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS),
        "stop_loss_hard_pct": round(float(OPTION_SELL_STOP_LOSS_HARD_PCT), 2),
        "min_hold_minutes": int(OPTION_SELL_MIN_HOLD_MINUTES),
        "buy_max_spread_pct": round(float(OPTION_BUY_MAX_SPREAD_PCT), 2),
        "open_position_capture_mode": str(OPTION_SELL_OPEN_POSITION_CAPTURE_MODE),
        "dynamic_rules_mode": str(OPTION_SELL_DYNAMIC_RULES_MODE),
        "dynamic_ratchet_tiers": str(OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW),
        "dynamic_breakeven_activation_pct": round(float(OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT), 2),
        "dynamic_vol_adapt_enabled": bool(OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED),
        "dynamic_min_samples": int(OPTION_SELL_DYNAMIC_MIN_SAMPLES),
        "eod_flatten_enabled": bool(OPTION_SELL_EOD_FLATTEN_ENABLED),
        "eod_flatten_time_et": str(OPTION_SELL_EOD_FLATTEN_TIME_ET),
        "eod_flatten_force_market": bool(OPTION_SELL_EOD_FLATTEN_FORCE_MARKET),
        "eod_flatten_min_profit_hold_pct": round(float(OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT), 2),
        "stale_limit_cancel_replace_enabled": bool(OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED),
        "stale_limit_ttl_seconds": int(OPTION_SELL_STALE_LIMIT_TTL_SECONDS),
        "stale_limit_max_replaces": int(OPTION_SELL_STALE_LIMIT_MAX_REPLACES),
        "stale_limit_fallback_market": bool(OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET),
        "stagnant_exit_enabled": bool(OPTION_SELL_STAGNANT_EXIT_ENABLED),
        "stagnant_exit_minutes": int(OPTION_SELL_STAGNANT_EXIT_MINUTES),
        "stagnant_exit_min_pnl_pct": round(float(OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT), 2),
        "stagnant_exit_max_pnl_pct": round(float(OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT), 2),
        "stagnant_exit_require_nonpositive_velocity": bool(OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY),
        "nasdaq_must_be_positive": bool(NASDAQ_MUST_BE_POSITIVE),
        "rsi_30d_enabled": bool(RSI_30D_ENABLED),
        "rsi_30d_min": round(float(RSI_30D_MIN), 2),
        "smooth_method": str(KINEMATICS_SMOOTH_METHOD),
        "smooth_period": int(KINEMATICS_SMOOTH_PERIOD),
    }

    canonical_basis = {
        "sections": sections_out,
        "active_trading_parms": active_trading,
    }
    digest = hashlib.sha256(
        json.dumps(canonical_basis, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    snap_id = digest[:12]

    ini_lines = [
        f"; Redacted JBOA-RSI parms.ini snapshot (id={snap_id}, app_version={APP_VERSION})",
        f"; Captured UTC: {datetime.now(UTC).isoformat()}",
        f"; Redacted secret keys: {redacted_count}",
        "",
    ]
    for sec, kv in sections_out.items():
        ini_lines.append(f"[{sec}]")
        for k, v in kv.items():
            ini_lines.append(f"{k} = {v}")
        ini_lines.append("")
    redacted_ini_text = "\n".join(ini_lines).rstrip() + "\n"

    payload = {
        "snapshot_id": snap_id,
        "sha256": digest,
        "app_version": str(APP_VERSION),
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source_ini": resolved_path.name if resolved_path is not None else "parms.ini",
        "redacted_key_count": redacted_count,
        "section_count": len(sections_out),
        "sections": sections_out,
        "active_trading_parms": active_trading,
    }
    return snap_id, payload, redacted_ini_text


def _persist_full_parms_snapshot(cfg=None, ini_path=None):
    """Deduplicate and atomically persist the full redacted parms.ini into logs/parms_snapshots/."""
    global _ACTIVE_PARMS_SNAPSHOT_ID
    try:
        snap_id, payload, redacted_ini_text = _build_redacted_ini_snapshot_payload(cfg=cfg, ini_path=ini_path)
        snap_dir = _get_parms_snapshots_dir()
        json_path = snap_dir / f"parms_{snap_id}.json"
        ini_out_path = snap_dir / f"parms_{snap_id}.ini"

        with _PARMS_SNAPSHOT_LOCK:
            _ACTIVE_PARMS_SNAPSHOT_ID = snap_id
            _ACTIVE_PARMS_SNAPSHOT_MEMO[snap_id] = payload
            snap_dir.mkdir(parents=True, exist_ok=True)
            wrote_new = False
            if not json_path.is_file():
                tmp_json = snap_dir / f".parms_{snap_id}.json.tmp.{os.getpid()}"
                tmp_json.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
                os.replace(tmp_json, json_path)
                wrote_new = True
            if not ini_out_path.is_file():
                tmp_ini = snap_dir / f".parms_{snap_id}.ini.tmp.{os.getpid()}"
                tmp_ini.write_text(redacted_ini_text, encoding="utf-8")
                os.replace(tmp_ini, ini_out_path)
                wrote_new = True

        if wrote_new:
            logging.info(
                "PARMS_SNAPSHOT_SAVED id=%s sections=%d redacted_keys=%d json=%s ini=%s",
                snap_id,
                payload["section_count"],
                payload["redacted_key_count"],
                json_path,
                ini_out_path,
            )
        sync_config_mirrors()
        return snap_id, payload
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_PERSIST_ERROR detail=%s", exc)
        return _ACTIVE_PARMS_SNAPSHOT_ID, None


def _load_parms_snapshot_by_id(snapshot_id: Optional[str]):
    """Load a persisted redacted full parms.ini snapshot from logs/parms_snapshots/ by hash ID."""
    clean_id = str(snapshot_id or "").strip().lower()
    if not clean_id or not _PARMS_SNAPSHOT_ID_RE.fullmatch(clean_id):
        return None
    with _PARMS_SNAPSHOT_LOCK:
        cached = _ACTIVE_PARMS_SNAPSHOT_MEMO.get(clean_id)
        if isinstance(cached, dict):
            return dict(cached)
    try:
        snap_dir = _get_parms_snapshots_dir().resolve()
        json_path = (snap_dir / f"parms_{clean_id}.json").resolve()
        if json_path.parent != snap_dir or not json_path.is_file():
            return None
        loaded = json.loads(json_path.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            return None
        ini_path = (snap_dir / f"parms_{clean_id}.ini").resolve()
        if ini_path.parent == snap_dir and ini_path.is_file():
            try:
                loaded["redacted_ini_text"] = ini_path.read_text(encoding="utf-8")
            except Exception:
                pass
        with _PARMS_SNAPSHOT_LOCK:
            _ACTIVE_PARMS_SNAPSHOT_MEMO[clean_id] = dict(loaded)
        return loaded
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_LOAD_ERROR id=%s detail=%s", clean_id, exc)
        return None


def _list_parms_snapshots(limit: int = 50):
    """Return metadata for persisted redacted parms.ini snapshots in logs/parms_snapshots/."""
    items = []
    try:
        snap_dir = _get_parms_snapshots_dir()
        if not snap_dir.is_dir():
            return items
        files = sorted(
            snap_dir.glob("parms_*.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[: max(1, int(limit))]
        for p in files:
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    continue
                sid = str(data.get("snapshot_id") or "").strip().lower()
                if not sid:
                    continue
                items.append({
                    "snapshot_id": sid,
                    "app_version": data.get("app_version"),
                    "created_at_utc": data.get("created_at_utc"),
                    "section_count": int(data.get("section_count") or len(data.get("sections") or {})),
                    "redacted_key_count": int(data.get("redacted_key_count") or 0),
                    "json_file": f"logs/parms_snapshots/parms_{sid}.json",
                    "ini_file": f"logs/parms_snapshots/parms_{sid}.ini",
                })
            except Exception:
                continue
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_LIST_ERROR detail=%s", exc)
    return items


def _capture_active_trade_parms_snapshot():
    """Ensure the full redacted parms.ini snapshot is persisted in logs/parms_snapshots/
    and return a compact trade-level reference + active trading parms dict."""
    snap_id = _ACTIVE_PARMS_SNAPSHOT_ID
    if not snap_id:
        snap_id, _ = _persist_full_parms_snapshot()
    return {
        "parms_snapshot_id": snap_id,
        "parms_snapshot_file": f"logs/parms_snapshots/parms_{snap_id}.json" if snap_id else None,
        "app_version": str(APP_VERSION),
        "captured_at_utc": datetime.now(UTC).isoformat(),
        "profit_target_enabled": bool(OPTION_SELL_PROFIT_TARGET_ENABLED),
        "profit_target_pct": round(float(OPTION_SELL_PROFIT_TARGET_PCT), 2),
        "rsi_high": round(float(OPTION_CHAIN_RSI_HIGH), 2),
        "take_profit_require_profit": bool(OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT),
        "take_profit_min_pnl_pct": round(float(OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT), 2),
        "trailing_stop_enabled": bool(OPTION_SELL_TRAILING_STOP_ENABLED),
        "trailing_activation_pct": round(float(OPTION_SELL_TRAILING_ACTIVATION_PCT), 2),
        "trailing_drawdown_pct": round(float(OPTION_SELL_TRAILING_DRAWDOWN_PCT), 2),
        "trailing_require_negative_velocity": bool(OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY),
        "stop_loss_enabled": bool(OPTION_SELL_STOP_LOSS_ENABLED),
        "stop_loss_pct": round(float(OPTION_SELL_STOP_LOSS_PCT), 2),
        "stop_loss_consecutive_minutes": int(OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES),
        "stop_loss_require_kinematics": bool(OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS),
        "stop_loss_hard_pct": round(float(OPTION_SELL_STOP_LOSS_HARD_PCT), 2),
        "min_hold_minutes": int(OPTION_SELL_MIN_HOLD_MINUTES),
        "buy_max_spread_pct": round(float(OPTION_BUY_MAX_SPREAD_PCT), 2),
        "open_position_capture_mode": str(OPTION_SELL_OPEN_POSITION_CAPTURE_MODE),
        "dynamic_rules_mode": str(OPTION_SELL_DYNAMIC_RULES_MODE),
        "dynamic_ratchet_tiers": str(OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW),
        "dynamic_breakeven_activation_pct": round(float(OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT), 2),
        "dynamic_vol_adapt_enabled": bool(OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED),
        "dynamic_min_samples": int(OPTION_SELL_DYNAMIC_MIN_SAMPLES),
        "eod_flatten_enabled": bool(OPTION_SELL_EOD_FLATTEN_ENABLED),
        "eod_flatten_time_et": str(OPTION_SELL_EOD_FLATTEN_TIME_ET),
        "eod_flatten_force_market": bool(OPTION_SELL_EOD_FLATTEN_FORCE_MARKET),
        "eod_flatten_min_profit_hold_pct": round(float(OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT), 2),
        "stale_limit_cancel_replace_enabled": bool(OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED),
        "stale_limit_ttl_seconds": int(OPTION_SELL_STALE_LIMIT_TTL_SECONDS),
        "stale_limit_max_replaces": int(OPTION_SELL_STALE_LIMIT_MAX_REPLACES),
        "stale_limit_fallback_market": bool(OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET),
        "stagnant_exit_enabled": bool(OPTION_SELL_STAGNANT_EXIT_ENABLED),
        "stagnant_exit_minutes": int(OPTION_SELL_STAGNANT_EXIT_MINUTES),
        "stagnant_exit_min_pnl_pct": round(float(OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT), 2),
        "stagnant_exit_max_pnl_pct": round(float(OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT), 2),
        "stagnant_exit_require_nonpositive_velocity": bool(OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY),
        "nasdaq_must_be_positive": bool(NASDAQ_MUST_BE_POSITIVE),
        "rsi_30d_enabled": bool(RSI_30D_ENABLED),
        "rsi_30d_min": round(float(RSI_30D_MIN), 2),
        "smooth_method": str(KINEMATICS_SMOOTH_METHOD),
        "smooth_period": int(KINEMATICS_SMOOTH_PERIOD),
    }


# ---------------------------------------------------------------------------
# INI Parsing, Sanitization, Priority, Feature Overrides & Settings Loader
# ---------------------------------------------------------------------------

def load_tradier_token(config, credentials):
    value = os.getenv("TRADIER_TOKEN", "")
    source = "environment:TRADIER_TOKEN"

    if not isinstance(value, str) or not value.strip():
        try:
            value = config.get("tradier", "tradier_token")
        except Exception:
            value = ""

        source = "configuration:tradier.tradier_token"

    if not isinstance(value, str) or not value.strip():
        value = credentials.get("tradier_token", "")
        source = "configuration:CREDENTIALS.tradier_token"

    if not isinstance(value, str) or not value.strip():
        raise ValueError("No Tradier token configured")

    token = value.strip()

    if token.lower().startswith("bearer "):
        token = token[7:].strip()

    if token.startswith(("'", '"')) or token.endswith(("'", '"')):
        raise ValueError(
            "Tradier token contains surrounding quotes. " "Remove literal quotes."
        )

    if not token or any(character.isspace() for character in token):
        raise ValueError("Tradier token is empty or contains whitespace")

    logging.info(
        "Tradier credential loaded source=%s token_present=true",
        source,
    )

    return token


_INI_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*(?:[;#].*)?$")
_INI_FEATURE_SECTIONS = frozenset(
    {
        "general",
        "market_signal_providers",
        "kinematics",
        "option_history",  # legacy fallback section (consolidated into [option_trading] in v0.1.30)
        "option_trading",
        "option_buyer",
        "option_seller",
        "chart_capture",
        "dashboard",
        "webhook",
        "tastytrade_api",
    }
)


def _strip_inline_ini_comment(value):
    """Strip inline ';' or '#' comments outside single/double quotes."""
    if not isinstance(value, str):
        return value
    in_quote = None
    escaped = False
    for idx, ch in enumerate(value):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_quote == '"':
            escaped = True
            continue
        if ch in {"'", '"'}:
            if in_quote is None:
                in_quote = ch
            elif in_quote == ch:
                in_quote = None
            continue
        if in_quote is None and ch in {";", "#"}:
            return value[:idx].strip()
    return value.strip()


def _strip_trailing_json_comment(raw_val):
    """Strip inline INI comments following a complete single-line JSON literal."""
    stripped = raw_val.strip()
    if not stripped:
        return raw_val
    try:
        _, end_idx = json.JSONDecoder().raw_decode(stripped)
    except Exception:
        return raw_val
    trailing = stripped[end_idx:].lstrip()
    if not trailing:
        return stripped
    if trailing[0] in {";", "#"}:
        return stripped[:end_idx]
    return raw_val


_INI_DECORATIVE_BANNER_RE = re.compile(r"^[=\-*~]{4,}$")


def _sanitize_ini_orphan_lines(raw_text, source_label="parms.ini", log_warnings=True):
    """Comment out stray non-comment preamble lines before the first [section] header
    and uncommented decorative divider lines (e.g. '======' or '------') inside sections,
    preserving 1:1 line numbering.

    If the file contains no [section] headers at all, returns raw_text unchanged so
    configparser still raises MissingSectionHeaderError for genuinely invalid files.
    """
    lines = raw_text.splitlines(keepends=True)
    if not any(_INI_SECTION_RE.match(l.rstrip("\r\n")) for l in lines):
        return raw_text

    out_lines = []
    seen_section = False
    orphan_preamble = []
    orphan_banners = []

    for line_no, line in enumerate(lines, start=1):
        newline = "\n" if line.endswith("\n") else ""
        body = line[:-1] if newline else line
        if body.endswith("\r"):
            body = body[:-1]
            newline = "\r\n" if newline else "\r"
        stripped = body.strip()

        if _INI_SECTION_RE.match(body):
            seen_section = True
            out_lines.append(line)
            continue

        if not stripped or stripped[0] in {";", "#"}:
            out_lines.append(line)
            continue

        if not seen_section:
            orphan_preamble.append((line_no, stripped[:80]))
            out_lines.append(f"; {body}{newline}")
            continue

        if _INI_DECORATIVE_BANNER_RE.match(stripped):
            orphan_banners.append((line_no, stripped[:80]))
            out_lines.append(f"; {body}{newline}")
            continue

        out_lines.append(line)

    if log_warnings:
        if orphan_preamble:
            logging.warning(
                "CONFIG_INI_ORPHAN_PREAMBLE_IGNORED source=%s count=%d first_line=%d preview=%r",
                source_label,
                len(orphan_preamble),
                orphan_preamble[0][0],
                orphan_preamble[0][1],
            )
        if orphan_banners:
            logging.warning(
                "CONFIG_INI_DECORATIVE_BANNER_IGNORED source=%s count=%d first_line=%d preview=%r",
                source_label,
                len(orphan_banners),
                orphan_banners[0][0],
                orphan_banners[0][1],
            )

    return "".join(out_lines)


def _sanitize_parms_for_json_ini(raw_text):
    """Prepare parms.ini text for JsonIniParser without altering line numbers.

    Sections read directly via configparser ([market_signal_providers], [kinematics],
    [option_buyer], [option_seller]) support standard INI inline comments and
    unquoted strings, which would otherwise raise JSONDecodeError inside
    lib.utils.JsonIniParser. Replacing option lines in those sections with
    comment lines and stripping trailing INI comments after JSON literals lets
    JsonIniParser load [symbols], CREDENTIALS, [tradier], and [twelvedata_api]
    while preserving 1:1 line numbering.
    """
    raw_text = _sanitize_ini_orphan_lines(raw_text, log_warnings=False)
    out_lines = []
    current_section = ""
    in_feature_section = False
    for line in raw_text.splitlines(keepends=True):
        newline = "\n" if line.endswith("\n") else ""
        body = line[:-1] if newline else line
        if body.endswith("\r"):
            body = body[:-1]
            newline = "\r\n" if newline else "\r"
        stripped = body.strip()
        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            current_section = sec_match.group(1).strip().lower()
            in_feature_section = current_section in _INI_FEATURE_SECTIONS
            out_lines.append(f"[{sec_match.group(1).strip()}]{newline}")
            continue
        if not stripped or stripped[0] in {";", "#"}:
            out_lines.append(line)
            continue
        if in_feature_section:
            out_lines.append(f"; ini-feature-option{newline}")
            continue
        if "=" in body:
            key_part, val_part = body.split("=", 1)
            if (
                current_section in {"alpaca_api", "alpaca"}
                and key_part.strip().lower() == "feed"
            ):
                out_lines.append(f"; ini-feature-option{newline}")
                continue
            cleaned_val = _strip_trailing_json_comment(val_part)
            out_lines.append(f"{key_part.rstrip()} = {cleaned_val}{newline}")
            continue
        out_lines.append(line)
    return "".join(out_lines)


_CLI_INI_PATH = None


def _is_compiled_binary():
    """Return True when executing as a Nuitka/frozen standalone or onefile binary."""
    return ("__compiled__" in globals()) or bool(getattr(sys, "frozen", False))


def _extract_cli_ini_arg(argv=None):
    """Extract ``--ini <path>`` or ``--ini=<path>`` from CLI arguments safely."""
    args = list(sys.argv[1:] if argv is None else argv)
    for idx, arg in enumerate(args):
        if arg == "--ini" and idx + 1 < len(args):
            val = str(args[idx + 1]).strip()
            if val:
                return val
        elif arg.startswith("--ini="):
            val = arg.split("=", 1)[1].strip()
            if val:
                return val
    return None


def resolve_parms_ini_path(ini_path=None):
    """Resolve the active parms.ini path for both source and Nuitka --onefile runs.

    Precedence:
      1. Explicit ``ini_path`` parameter (if provided)
      2. CLI ``--ini`` argument (captured via handle_cli_command or sys.argv)
      3. ``INI_PATH`` environment variable
      4. Uncompiled source fallback: ``Path(__file__).resolve().parent / "lib" / "parms.ini"``
      5. Compiled binary fallback: existing ``parms.ini`` / ``lib/parms.ini`` in CWD or
         executable directory (never falling back to Nuitka's /tmp/onefile_* unpack dir)
    """
    for candidate in (
        ini_path,
        _CLI_INI_PATH,
        _extract_cli_ini_arg(),
        os.getenv("INI_PATH"),
    ):
        if candidate is not None:
            cleaned = str(candidate).strip()
            if cleaned:
                return Path(cleaned).expanduser()

    if not _is_compiled_binary():
        return _APP_ROOT / "lib" / "parms.ini"

    compiled_candidates = []
    try:
        cwd = Path.cwd()
        compiled_candidates.extend([cwd / "parms.ini", cwd / "lib" / "parms.ini"])
    except Exception:
        pass
    try:
        exe_dir = Path(sys.executable).resolve().parent
        compiled_candidates.extend(
            [exe_dir / "parms.ini", exe_dir / "lib" / "parms.ini"]
        )
    except Exception:
        pass

    for path_cand in compiled_candidates:
        if path_cand.is_file():
            return path_cand

    return compiled_candidates[0] if compiled_candidates else Path("parms.ini")


def get_default_parms_ini_path():
    return resolve_parms_ini_path()


def _parse_ini_text_tolerant(raw_text, source_label="parms.ini"):
    """Parse INI text with standard semantics; comment out orphan preamble or
    uncommented decorative banner lines and on duplicate keys/sections log a
    warning and re-parse with strict=False so the last definition wins instead
    of crashing startup."""
    cleaned_text = _sanitize_ini_orphan_lines(
        raw_text, source_label=source_label, log_warnings=True
    )
    cfg = configparser.ConfigParser(interpolation=None, strict=True)
    try:
        cfg.read_string(cleaned_text)
        return cfg
    except (configparser.DuplicateOptionError, configparser.DuplicateSectionError) as exc:
        logging.warning(
            "CONFIG_INI_DUPLICATE_IGNORED source=%s detail=%s action=using_last_value",
            source_label,
            exc,
        )
        cfg_relaxed = configparser.ConfigParser(interpolation=None, strict=False)
        cfg_relaxed.read_string(cleaned_text)
        return cfg_relaxed


def _read_chart_capture_ini_enabled(ini_path=None):
    """Read [chart_capture] enabled from lib/parms.ini without raising on missing file."""
    cfg_path = Path(ini_path) if ini_path else get_default_parms_ini_path()
    if not cfg_path.is_file():
        return None
    try:
        raw_text = cfg_path.read_text(encoding="utf-8-sig")
        cfg = _parse_ini_text_tolerant(raw_text, source_label=str(cfg_path))
        if cfg.has_option("chart_capture", "enabled"):
            raw = (
                str(_strip_ini_value(cfg.get("chart_capture", "enabled", fallback="")))
                .strip()
                .lower()
            )
            if raw in {"1", "true", "yes"}:
                return True
            if raw in {"0", "false", "no"}:
                return False
    except Exception:
        return None
    return None


def update_chart_capture_ini(enabled, ini_path=None):
    """Atomically persist [chart_capture] enabled = true/false in lib/parms.ini.

    Preserves all comments, blank lines, line endings, and JSON-formatted sections.
    """
    global CHART_CAPTURE_ENABLED

    target_bool = bool(enabled)
    target_val = "true" if target_bool else "false"
    CHART_CAPTURE_ENABLED = target_bool
    sync_config_mirrors()

    cfg_path = Path(ini_path) if ini_path else get_default_parms_ini_path()
    if not cfg_path.is_file():
        if ini_path is None:
            logging.warning(
                "CHART_CAPTURE_INI_SKIPPED reason=missing_file path=%s", cfg_path
            )
            return False
        cfg_path.parent.mkdir(parents=True, exist_ok=True)
        cfg_path.write_text(
            f"[chart_capture]\nenabled = {target_val}\n", encoding="utf-8"
        )
        return True

    raw_bytes = cfg_path.read_bytes()
    has_bom = raw_bytes.startswith(b"\xef\xbb\xbf")
    raw_text = raw_bytes.decode("utf-8-sig")
    default_nl = "\r\n" if "\r\n" in raw_text else "\n"

    lines = raw_text.splitlines(keepends=True)
    out_lines = []
    in_chart_capture = False
    found_section = False
    updated_option = False

    for line in lines:
        nl = "\r\n" if line.endswith("\r\n") else ("\n" if line.endswith("\n") else "")
        body = line[: -len(nl)] if nl else line
        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            sec_name = sec_match.group(1).strip().lower()
            if in_chart_capture and not updated_option:
                out_lines.append(f"enabled = {target_val}{nl or default_nl}")
                updated_option = True
            in_chart_capture = sec_name == "chart_capture"
            if in_chart_capture:
                found_section = True
            out_lines.append(line)
            continue

        if (
            in_chart_capture
            and "=" in body
            and not body.lstrip().startswith((";", "#"))
        ):
            key_part = body.split("=", 1)[0]
            if key_part.strip().lower() == "enabled":
                if not updated_option:
                    indent = key_part[: len(key_part) - len(key_part.lstrip())]
                    out_lines.append(
                        f"{indent}enabled = {target_val}{nl or default_nl}"
                    )
                    updated_option = True
                continue

        out_lines.append(line)

    if in_chart_capture and not updated_option:
        if out_lines and not out_lines[-1].endswith(("\n", "\r")):
            out_lines[-1] = out_lines[-1] + default_nl
        out_lines.append(f"enabled = {target_val}{default_nl}")
        updated_option = True

    if not found_section:
        if out_lines and not out_lines[-1].endswith(("\n", "\r")):
            out_lines[-1] = out_lines[-1] + default_nl
        if out_lines and out_lines[-1].strip():
            out_lines.append(default_nl)
        out_lines.append(f"[chart_capture]{default_nl}")
        out_lines.append(f"enabled = {target_val}{default_nl}")

    new_text = "".join(out_lines)
    new_bytes = (b"\xef\xbb\xbf" if has_bom else b"") + new_text.encode("utf-8")
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=".parms_cc_",
            suffix=".ini",
            dir=str(cfg_path.parent),
            delete=False,
        ) as tmp_file:
            tmp_file.write(new_bytes)
            tmp_path = Path(tmp_file.name)
        os.replace(tmp_path, cfg_path)
    finally:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass

    logging.info("CHART_CAPTURE_INI_UPDATED path=%s enabled=%s", cfg_path, target_val)
    return True


def parse_provider_enabled(value, provider):
    """Only explicit true enables a provider; quoted true/false are supported."""
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if not isinstance(value, str):
        raise ValueError(f"[market_signal_providers] {provider}.enabled must be True or False")
    flag = _strip_inline_ini_comment(value)
    if len(flag) >= 2 and flag[0] == flag[-1] and flag[0] in {"'", '"'}:
        flag = flag[1:-1].strip()
    flag = flag.casefold()
    if flag == "true":
        return True
    if flag == "false":
        return False
    raise ValueError(
        f"[market_signal_providers] {provider}.enabled must be True or False; got {value!r}"
    )


def _strip_ini_value(value):
    if not isinstance(value, str):
        return value
    cleaned = _strip_inline_ini_comment(value)
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
        cleaned = cleaned[1:-1].strip()
    return cleaned


def _ini_str(cfg, section, option, env_name, default):
    if cfg.has_option(section, option):
        raw = _strip_ini_value(cfg.get(section, option, fallback=""))
        if raw != "":
            return str(raw)
    return os.getenv(env_name, default)


def _ini_bool(cfg, section, option, env_name, default):
    if cfg.has_option(section, option):
        raw = (
            str(_strip_ini_value(cfg.get(section, option, fallback=""))).strip().lower()
        )
        if raw != "":
            if raw in {"1", "true", "yes"}:
                return True
            if raw in {"0", "false", "no"}:
                return False
            raise ValueError(f"[{section}] {option} must be true/false; got {raw!r}")
    env_raw = os.getenv(env_name, "")
    env_clean = str(env_raw).strip().lower() if env_raw is not None else ""
    if env_clean == "":
        return bool(default)
    return env_clean in {"1", "true", "yes"}


def _ini_int(cfg, section, option, env_name, default, minimum=None):
    if cfg.has_option(section, option):
        raw = _strip_ini_value(cfg.get(section, option, fallback=""))
        val = int(raw)
    else:
        val = int(os.getenv(env_name, str(default)))
    return max(minimum, val) if minimum is not None else val


def _ini_float(cfg, section, option, env_name, default, minimum=None):
    if cfg.has_option(section, option):
        raw = _strip_ini_value(cfg.get(section, option, fallback=""))
        val = float(raw)
    else:
        val = float(os.getenv(env_name, str(default)))
    return max(minimum, val) if minimum is not None else val


_KNOWN_PROVIDERS = frozenset(DEFAULT_PROVIDER_PRIORITY)


def _parse_provider_priority(raw_value):
    """Parse comma-separated [market_signal_providers] priority list and append unspecified known providers."""
    if not raw_value or not str(raw_value).strip():
        return DEFAULT_PROVIDER_PRIORITY
    ordered = []
    seen = set()
    for part in str(raw_value).split(","):
        name = part.strip().upper()
        if not name:
            continue
        if name not in _KNOWN_PROVIDERS:
            raise ValueError(
                f"Unknown provider in [market_signal_providers] priority: {name!r}; "
                f"expected one of {sorted(_KNOWN_PROVIDERS)}"
            )
        if name not in seen:
            ordered.append(name)
            seen.add(name)
    for fallback in DEFAULT_PROVIDER_PRIORITY:
        if fallback not in seen:
            ordered.append(fallback)
            seen.add(fallback)
    return tuple(ordered)


def _provider_priority_order():
    """Return active provider preference order (highest priority first)."""
    prio = globals().get("PROVIDER_PRIORITY")
    if isinstance(prio, (tuple, list)) and prio:
        return tuple(prio)
    return DEFAULT_PROVIDER_PRIORITY


def _provider_priority_score(provider):
    """Return descending integer preference score for provider (higher = preferred)."""
    p = str(provider or "").strip().upper()
    order = _provider_priority_order()
    try:
        return len(order) - order.index(p)
    except ValueError:
        return 0


def _apply_ini_feature_settings(cfg):
    """Load [general], [market_signal_providers], [kinematics], [option_trading], [option_buyer], [option_seller], [chart_capture], [dashboard], [webhook], and [tastytrade_api] overrides from lib/parms.ini."""
    global DISPLAY_TIMEZONE_SETTING, DISPLAY_TZ, DISPLAY_TZ_IANA, INSTANCE_OWNER
    global NASDAQ_MUST_BE_POSITIVE, NASDAQ_SYMBOL
    global RSI_30D_ENABLED, RSI_30D_MIN, OPTIONS_ONLY
    global PROVIDER_PRIORITY
    global OPTION_CHAIN_PROVIDER, OPTION_TRANSACTION_PROVIDER
    global OPTION_CHAIN_RSI_COOLDOWN_SECONDS, OPTION_CHAIN_PACING_SECONDS
    global OPTION_CHAIN_429_BACKOFF_SECONDS, OPTION_CHAIN_INCLUDE_GREEKS
    global TASTYTRADE_TRANSACTION_ENV, TASTYTRADE_ACCOUNT_NUMBER
    global TASTYTRADE_PROD_ACCOUNT_NUMBER, TASTYTRADE_SANDBOX_ACCOUNT_NUMBER
    global KINEMATICS_SMOOTH_METHOD, KINEMATICS_SMOOTH_PERIOD
    global KINEMATICS_RSI_OVERBOUGHT, KINEMATICS_RSI_OVERSOLD
    global HISTORY_MAX_BARS, KINEMATICS_HISTORY_MAX_BARS
    global OPTION_HISTORY_MAX_BARS, OPTION_HISTORY_PRE_ENTRY_MINUTES
    global OPTION_POSITION_POLL_SECONDS
    global RSI_WARMUP_SESSIONS, RSI_SESSION_MODE, FEED
    global SUMMARY_DELAY_SECONDS, EARLY_FINALIZE_ON_COMPLETE, EARLY_FINALIZE_MIN_DELAY_SECONDS
    global OPTION_CHAIN_RSI_LOW, OPTION_CHAIN_RSI_HIGH
    global ALPACA_PAPER, OPTION_BUY_ENABLED, OPTION_BUY_DRY_RUN
    global OPTION_BUY_QTY, OPTION_BUY_ORDER_TYPE, OPTION_BUY_COOLDOWN_MINUTES
    global OPTION_BUY_MAX_OPEN_CONTRACTS, OPTION_BUY_MAX_AGE_SECONDS
    global OPTION_BUY_FETCH_IF_MISSING, OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING
    global OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT, OPTION_BUY_REQUIRE_RIGHT_MATCH
    global OPTION_BUY_ALLOWED_FORECASTS, OPTION_BUY_REQUIRE_POSITIVE_VELOCITY
    global OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES, OPTION_BUY_BOUNCE_RSI_MAX
    global OPTION_BUY_MAX_SPREAD_PCT, OPTION_BUY_LIMIT_AGGRESSION, OPTION_BUY_MAX_BUYS_PER_MINUTE
    global OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS, OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT
    global OPTION_BUY_CONTRACT_SELECTION_MODE, OPTION_BUY_CONTRACT_TARGET_DELTA
    global OPTION_BUY_CONTRACT_DELTA_MIN, OPTION_BUY_CONTRACT_DELTA_MAX
    global OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST, OPTION_BUY_CONTRACT_MIN_VOLUME
    global OPTION_BUY_CONTRACT_BUDGET_STEPDOWN, OPTION_BUY_ENTRY_MODE
    global OPTION_BUY_ENTRY_WINDOW_START_ET, OPTION_BUY_ENTRY_WINDOW_END_ET
    global OPTION_SELL_ENABLED, OPTION_SELL_DRY_RUN, OPTION_SELL_PAPER
    global OPTION_SELL_QTY, OPTION_SELL_CLOSE_FULL_POSITION
    global OPTION_SELL_ORDER_TYPE, OPTION_SELL_COOLDOWN_MINUTES
    global OPTION_SELL_OPTIONS_ONLY, OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT
    global OPTION_SELL_ALLOWED_FORECASTS
    global OPTION_SELL_LIMIT_DISCOUNT_PCT, OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT
    global OPTION_SELL_STOP_LOSS_FORCE_MARKET
    global OPTION_SELL_PROFIT_TARGET_ENABLED, OPTION_SELL_PROFIT_TARGET_PCT
    global OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT, OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT
    global OPTION_SELL_TRAILING_STOP_ENABLED, OPTION_SELL_TRAILING_ACTIVATION_PCT
    global OPTION_SELL_TRAILING_DRAWDOWN_PCT, OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY
    global OPTION_SELL_STOP_LOSS_ENABLED, OPTION_SELL_STOP_LOSS_PCT
    global OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES, OPTION_SELL_MIN_HOLD_MINUTES
    global OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS, OPTION_SELL_STOP_LOSS_HARD_PCT
    global OPTION_SELL_OPEN_POSITION_CAPTURE_MODE
    global OPTION_SELL_DYNAMIC_RULES_MODE, OPTION_SELL_DYNAMIC_RATCHET_TIERS
    global OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW, OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT
    global OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED, OPTION_SELL_DYNAMIC_MIN_SAMPLES
    global OPTION_SELL_EOD_FLATTEN_ENABLED, OPTION_SELL_EOD_FLATTEN_TIME_ET
    global OPTION_SELL_EOD_FLATTEN_FORCE_MARKET, OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT
    global OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED, OPTION_SELL_STALE_LIMIT_TTL_SECONDS
    global OPTION_SELL_STALE_LIMIT_MAX_REPLACES, OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET
    global OPTION_SELL_STAGNANT_EXIT_ENABLED, OPTION_SELL_STAGNANT_EXIT_MINUTES
    global OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT, OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT
    global OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY
    global CHART_CAPTURE_ENABLED, CHART_CAPTURE_DIR, CHART_CAPTURE_HISTORY_BARS
    global CHART_CAPTURE_WIDTH, CHART_CAPTURE_HEIGHT
    global CHART_CAPTURE_ONLY_UPDATED, CHART_CAPTURE_WRITE_LATEST, CHART_CAPTURE_STALE_AFTER_SECONDS
    global DASHBOARD_HOST, DASHBOARD_PORT
    global WEBHOOK_HOST, WEBHOOK_PORT, WEBHOOK_TOKEN
    global DASHBOARD_SSL_ENABLED, DASHBOARD_SSL_MODE, DASHBOARD_SSL_CERT
    global DASHBOARD_SSL_KEY, DASHBOARD_SSL_AUTO_SELF_SIGNED
    global DASHBOARD_AUTH_ENABLED, DASHBOARD_PASSWORD, DASHBOARD_SESSION_TTL_HOURS
    global DASHBOARD_INACTIVITY_TIMEOUT_MINUTES, STRIKE_ANALYZER_ENABLED, FINDBEST_ENABLED, ANALYZE_DAY_ENABLED

    tz_setting = (
        _ini_str(cfg, "general", "timezone", "DISPLAY_TIMEZONE", "PST").strip() or "PST"
    )
    DISPLAY_TIMEZONE_SETTING = tz_setting
    DISPLAY_TZ, DISPLAY_TZ_IANA = set_display_timezone(tz_setting)
    _reconfigure_logging_timezone()
    INSTANCE_OWNER = _ini_str(cfg, "general", "owner", "INSTANCE_OWNER", "").strip()
    NASDAQ_MUST_BE_POSITIVE = _ini_bool(
        cfg, "general", "nasdaq_must_be_positive", "NASDAQ_MUST_BE_POSITIVE", False
    )
    NASDAQ_SYMBOL = (
        _ini_str(cfg, "general", "nasdaq_symbol", "NASDAQ_SYMBOL", "QQQ")
        .strip()
        .upper()
        or "QQQ"
    )
    RSI_30D_ENABLED = _ini_bool(
        cfg, "general", "rsi_30d_enabled", "RSI_30D_ENABLED", False
    )
    RSI_30D_MIN = _ini_float(
        cfg, "general", "rsi_30d_min", "RSI_30D_MIN", 30.0
    )
    if cfg.has_option("general", "options_only"):
        OPTIONS_ONLY = _ini_bool(
            cfg, "general", "options_only", "OPTIONS_ONLY", True
        )
    elif cfg.has_option("option_seller", "options_only"):
        OPTIONS_ONLY = _ini_bool(
            cfg, "option_seller", "options_only", "OPTIONS_ONLY", True
        )
        logging.info(
            "CONFIG_COMPAT [option_seller] options_only=%s loaded as fallback; move options_only under [general]",
            OPTIONS_ONLY,
        )
    else:
        _env_opts = os.getenv("OPTIONS_ONLY", os.getenv("OPTION_SELL_OPTIONS_ONLY", ""))
        OPTIONS_ONLY = (
            _env_opts.strip().lower() in {"1", "true", "yes"}
            if _env_opts.strip() != ""
            else True
        )
    OPTION_SELL_OPTIONS_ONLY = OPTIONS_ONLY

    if cfg.has_option("general", "history_max_bars"):
        HISTORY_MAX_BARS = _ini_int(
            cfg, "general", "history_max_bars", "HISTORY_MAX_BARS", 2400, minimum=60
        )
    elif cfg.has_option("kinematics", "history_max_bars"):
        HISTORY_MAX_BARS = _ini_int(
            cfg,
            "kinematics",
            "history_max_bars",
            "KINEMATICS_HISTORY_MAX_BARS",
            2400,
            minimum=60,
        )
        logging.warning(
            "CONFIG_COMPAT [kinematics] history_max_bars is deprecated; move to [general] history_max_bars"
        )
    elif cfg.has_option("option_trading", "history_max_bars"):
        HISTORY_MAX_BARS = _ini_int(
            cfg,
            "option_trading",
            "history_max_bars",
            "OPTION_HISTORY_MAX_BARS",
            2400,
            minimum=60,
        )
        logging.warning(
            "CONFIG_COMPAT [option_trading] history_max_bars is deprecated; move to [general] history_max_bars"
        )
    elif cfg.has_option("option_history", "history_max_bars"):
        HISTORY_MAX_BARS = _ini_int(
            cfg,
            "option_history",
            "history_max_bars",
            "OPTION_HISTORY_MAX_BARS",
            2400,
            minimum=60,
        )
        logging.warning(
            "CONFIG_COMPAT [option_history] history_max_bars is deprecated; move to [general] history_max_bars"
        )
    else:
        _env_hmb = (
            os.getenv("HISTORY_MAX_BARS")
            or os.getenv("KINEMATICS_HISTORY_MAX_BARS")
            or os.getenv("OPTION_HISTORY_MAX_BARS")
            or "2400"
        )
        try:
            HISTORY_MAX_BARS = max(60, int(str(_env_hmb).strip()))
        except (TypeError, ValueError):
            HISTORY_MAX_BARS = 2400
    KINEMATICS_HISTORY_MAX_BARS = HISTORY_MAX_BARS
    OPTION_HISTORY_MAX_BARS = HISTORY_MAX_BARS

    raw_prio = _ini_str(cfg, "market_signal_providers", "priority", "PROVIDER_PRIORITY", "")
    PROVIDER_PRIORITY = _parse_provider_priority(raw_prio)
    logging.info("PROVIDER_PRIORITY order=%s", list(PROVIDER_PRIORITY))

    # When neither [option_trading] nor env explicitly pins a provider, align default
    # option chain & transaction provider with single-broker [market_signal_providers] configuration
    # (e.g. TASTYTRADE.enabled=true with ALPACA.enabled=false -> default "tastytrade").
    _inferred_broker_default = "alpaca"
    try:
        if cfg.has_section("market_signal_providers"):
            _tt_on = parse_provider_enabled(
                cfg.get("market_signal_providers", "TASTYTRADE.enabled", fallback=None), "TASTYTRADE"
            )
            _alp_on = parse_provider_enabled(
                cfg.get("market_signal_providers", "ALPACA.enabled", fallback=None), "ALPACA"
            )
            if _tt_on and not _alp_on:
                _inferred_broker_default = "tastytrade"
    except Exception:
        _inferred_broker_default = "alpaca"

    chain_prov = (
        _ini_str(
            cfg,
            "option_trading",
            "optionchainprovider",
            "OPTION_CHAIN_PROVIDER",
            _inferred_broker_default,
        )
        .strip()
        .lower()
    )
    if chain_prov not in {"alpaca", "tastytrade"}:
        raise ValueError(
            f"[option_trading] optionchainprovider must be alpaca or tastytrade; got {chain_prov!r}"
        )
    OPTION_CHAIN_PROVIDER = chain_prov

    tx_prov = (
        _ini_str(
            cfg,
            "option_trading",
            "transactionprovider",
            "OPTION_TRANSACTION_PROVIDER",
            _inferred_broker_default,
        )
        .strip()
        .lower()
    )
    if tx_prov not in {"alpaca", "tastytrade"}:
        raise ValueError(
            f"[option_trading] transactionprovider must be alpaca or tastytrade; got {tx_prov!r}"
        )
    OPTION_TRANSACTION_PROVIDER = tx_prov

    OPTION_CHAIN_RSI_COOLDOWN_SECONDS = _ini_int(
        cfg,
        "option_trading",
        "chain_cooldown_seconds",
        "OPTION_CHAIN_RSI_COOLDOWN_SECONDS",
        0,
        minimum=0,
    )
    OPTION_CHAIN_PACING_SECONDS = max(
        0.0,
        _ini_float(
            cfg,
            "option_trading",
            "chain_pacing_seconds",
            "OPTION_CHAIN_PACING_SECONDS",
            0.20,
        ),
    )
    OPTION_CHAIN_429_BACKOFF_SECONDS = max(
        5.0,
        _ini_float(
            cfg,
            "option_trading",
            "chain_429_backoff_seconds",
            "OPTION_CHAIN_429_BACKOFF_SECONDS",
            20.0,
        ),
    )
    OPTION_CHAIN_INCLUDE_GREEKS = _ini_bool(
        cfg,
        "option_trading",
        "chain_include_greeks",
        "OPTION_CHAIN_INCLUDE_GREEKS",
        True,
    )

    tt_env = (
        _ini_str(
            cfg,
            "tastytrade_api",
            "transaction_env",
            "TASTYTRADE_TRANSACTION_ENV",
            "sandbox",
        )
        .strip()
        .lower()
    )
    if tt_env == "live":
        tt_env = "prod"
    if tt_env not in {"sandbox", "prod"}:
        raise ValueError(
            f"[tastytrade_api] transaction_env must be sandbox, live, or prod; got {tt_env!r}"
        )
    TASTYTRADE_TRANSACTION_ENV = tt_env
    TASTYTRADE_ACCOUNT_NUMBER = _ini_str(
        cfg, "tastytrade_api", "account_number", "TASTYTRADE_ACCOUNT_NUMBER", ""
    ).strip()
    TASTYTRADE_PROD_ACCOUNT_NUMBER = _ini_str(
        cfg,
        "tastytrade_api",
        "prod_account_number",
        "TASTYTRADE_PROD_ACCOUNT_NUMBER",
        "",
    ).strip()
    TASTYTRADE_SANDBOX_ACCOUNT_NUMBER = _ini_str(
        cfg,
        "tastytrade_api",
        "sandbox_account_number",
        "TASTYTRADE_SANDBOX_ACCOUNT_NUMBER",
        "",
    ).strip()

    smooth_method = (
        _ini_str(cfg, "kinematics", "smooth_method", "KINEMATICS_SMOOTH_METHOD", "hma")
        .strip()
        .lower()
    )
    if smooth_method not in {"hma", "ema", "none"}:
        raise ValueError(
            f"[kinematics] smooth_method must be hma, ema, or none; got {smooth_method!r}"
        )
    KINEMATICS_SMOOTH_METHOD = smooth_method
    KINEMATICS_SMOOTH_PERIOD = _ini_int(
        cfg,
        "kinematics",
        "smooth_period",
        "KINEMATICS_SMOOTH_PERIOD",
        RSI_PERIOD,
        minimum=2,
    )
    KINEMATICS_RSI_OVERBOUGHT = _ini_float(
        cfg, "kinematics", "rsi_overbought", "KINEMATICS_RSI_OVERBOUGHT", 70.0
    )
    KINEMATICS_RSI_OVERSOLD = _ini_float(
        cfg, "kinematics", "rsi_oversold", "KINEMATICS_RSI_OVERSOLD", 30.0
    )
    configure_indicator_defaults(
        smooth_method=KINEMATICS_SMOOTH_METHOD,
        smooth_period=KINEMATICS_SMOOTH_PERIOD,
        rsi_overbought=KINEMATICS_RSI_OVERBOUGHT,
        rsi_oversold=KINEMATICS_RSI_OVERSOLD,
    )
    if (
        cfg.has_option("general", "history_max_bars")
        and (
            cfg.has_option("kinematics", "history_max_bars")
            or cfg.has_option("option_trading", "history_max_bars")
            or cfg.has_option("option_history", "history_max_bars")
        )
    ):
        logging.warning(
            "CONFIG_COMPAT ignoring legacy section-level history_max_bars; using [general] history_max_bars=%d",
            HISTORY_MAX_BARS,
        )

    if cfg.has_option("option_trading", "pre_entry_lookback_minutes"):
        OPTION_HISTORY_PRE_ENTRY_MINUTES = _ini_int(
            cfg,
            "option_trading",
            "pre_entry_lookback_minutes",
            "OPTION_HISTORY_PRE_ENTRY_MINUTES",
            390,
            minimum=0,
        )
    elif cfg.has_option("option_history", "pre_entry_lookback_minutes"):
        OPTION_HISTORY_PRE_ENTRY_MINUTES = _ini_int(
            cfg,
            "option_history",
            "pre_entry_lookback_minutes",
            "OPTION_HISTORY_PRE_ENTRY_MINUTES",
            390,
            minimum=0,
        )
        logging.warning(
            "CONFIG_COMPAT [option_history] pre_entry_lookback_minutes is deprecated; move to [option_trading] pre_entry_lookback_minutes"
        )
    else:
        OPTION_HISTORY_PRE_ENTRY_MINUTES = _ini_int(
            cfg,
            "option_trading",
            "pre_entry_lookback_minutes",
            "OPTION_HISTORY_PRE_ENTRY_MINUTES",
            390,
            minimum=0,
        )

    if cfg.has_option("option_trading", "position_poll_seconds"):
        OPTION_POSITION_POLL_SECONDS = min(
            60,
            _ini_int(
                cfg,
                "option_trading",
                "position_poll_seconds",
                "OPTION_POSITION_POLL_SECONDS",
                15,
                minimum=5,
            ),
        )
    elif cfg.has_option("option_history", "position_poll_seconds"):
        OPTION_POSITION_POLL_SECONDS = min(
            60,
            _ini_int(
                cfg,
                "option_history",
                "position_poll_seconds",
                "OPTION_POSITION_POLL_SECONDS",
                15,
                minimum=5,
            ),
        )
        logging.warning(
            "CONFIG_COMPAT [option_history] position_poll_seconds is deprecated; move to [option_trading] position_poll_seconds"
        )
    else:
        OPTION_POSITION_POLL_SECONDS = min(
            60,
            _ini_int(
                cfg,
                "option_trading",
                "position_poll_seconds",
                "OPTION_POSITION_POLL_SECONDS",
                15,
                minimum=5,
            ),
        )
    RSI_WARMUP_SESSIONS = _ini_int(
        cfg, "kinematics", "rsi_warmup_sessions", "RSI_WARMUP_SESSIONS", 5, minimum=0
    )
    rsi_sess = (
        _ini_str(cfg, "kinematics", "rsi_session", "RSI_SESSION_MODE", "extended")
        .strip()
        .lower()
    )
    if rsi_sess in {"eth", "ext", "all"}:
        rsi_sess = "extended"
    elif rsi_sess in {"rth", "reg"}:
        rsi_sess = "regular"
    if rsi_sess not in {"extended", "regular"}:
        raise ValueError(
            f"[kinematics] rsi_session must be extended or regular; got {rsi_sess!r}"
        )
    RSI_SESSION_MODE = set_rsi_session_mode(rsi_sess)

    if cfg.has_option("kinematics", "summary_delay_seconds"):
        summary_delay = _ini_float(
            cfg, "kinematics", "summary_delay_seconds", "SUMMARY_DELAY_SECONDS", 45.0
        )
    elif cfg.has_option("general", "summary_delay_seconds"):
        summary_delay = _ini_float(
            cfg, "general", "summary_delay_seconds", "SUMMARY_DELAY_SECONDS", 45.0
        )
    else:
        summary_delay = _ini_float(
            cfg, "kinematics", "summary_delay_seconds", "SUMMARY_DELAY_SECONDS", 45.0
        )
    if not math.isfinite(summary_delay) or not 0.0 <= summary_delay <= 3600.0:
        raise ValueError(
            f"[kinematics] summary_delay_seconds must be between 0 and 3600; got {summary_delay!r}"
        )
    SUMMARY_DELAY_SECONDS = float(summary_delay)

    if cfg.has_option("kinematics", "early_finalize_on_complete"):
        early_fin = _ini_bool(
            cfg,
            "kinematics",
            "early_finalize_on_complete",
            "EARLY_FINALIZE_ON_COMPLETE",
            False,
        )
    elif cfg.has_option("general", "early_finalize_on_complete"):
        early_fin = _ini_bool(
            cfg,
            "general",
            "early_finalize_on_complete",
            "EARLY_FINALIZE_ON_COMPLETE",
            False,
        )
    else:
        early_fin = _ini_bool(
            cfg,
            "kinematics",
            "early_finalize_on_complete",
            "EARLY_FINALIZE_ON_COMPLETE",
            False,
        )
    EARLY_FINALIZE_ON_COMPLETE = bool(early_fin)

    if cfg.has_option("kinematics", "early_finalize_min_delay_seconds"):
        early_min = _ini_float(
            cfg,
            "kinematics",
            "early_finalize_min_delay_seconds",
            "EARLY_FINALIZE_MIN_DELAY_SECONDS",
            2.0,
        )
    elif cfg.has_option("general", "early_finalize_min_delay_seconds"):
        early_min = _ini_float(
            cfg,
            "general",
            "early_finalize_min_delay_seconds",
            "EARLY_FINALIZE_MIN_DELAY_SECONDS",
            2.0,
        )
    else:
        early_min = _ini_float(
            cfg,
            "kinematics",
            "early_finalize_min_delay_seconds",
            "EARLY_FINALIZE_MIN_DELAY_SECONDS",
            2.0,
        )
    if not math.isfinite(early_min) or early_min < 0.0:
        raise ValueError(
            f"[kinematics] early_finalize_min_delay_seconds must be >= 0; got {early_min!r}"
        )
    EARLY_FINALIZE_MIN_DELAY_SECONDS = min(float(early_min), SUMMARY_DELAY_SECONDS)

    if cfg.has_option("alpaca_api", "feed"):
        alpaca_feed_raw = (
            _ini_str(cfg, "alpaca_api", "feed", "ALPACA_FEED", "iex").strip().lower()
        )
    elif cfg.has_option("alpaca", "feed"):
        alpaca_feed_raw = (
            _ini_str(cfg, "alpaca", "feed", "ALPACA_FEED", "iex").strip().lower()
        )
    else:
        alpaca_feed_raw = os.getenv("ALPACA_FEED", "iex").strip().lower() or "iex"
    if alpaca_feed_raw not in {"iex", "sip"}:
        raise ValueError(
            f"[alpaca_api] feed must be iex or sip; got {alpaca_feed_raw!r}"
        )
    FEED = DataFeed.SIP if alpaca_feed_raw == "sip" else DataFeed.IEX

    OPTION_CHAIN_RSI_LOW = _ini_float(
        cfg, "option_buyer", "rsi_low", "OPTION_CHAIN_RSI_LOW", 35.0
    )
    OPTION_CHAIN_RSI_HIGH = _ini_float(
        cfg, "option_buyer", "rsi_high", "OPTION_CHAIN_RSI_HIGH", 65.0
    )
    if cfg.has_section("option_seller") and cfg.has_option("option_seller", "rsi_high"):
        OPTION_CHAIN_RSI_HIGH = _ini_float(
            cfg,
            "option_seller",
            "rsi_high",
            "OPTION_CHAIN_RSI_HIGH",
            OPTION_CHAIN_RSI_HIGH,
        )
    configure_indicator_defaults(
        rsi_low=OPTION_CHAIN_RSI_LOW,
        rsi_high=OPTION_CHAIN_RSI_HIGH,
    )
    ALPACA_PAPER = _ini_bool(cfg, "option_buyer", "paper", "ALPACA_PAPER", True)
    OPTION_BUY_ENABLED = _ini_bool(
        cfg, "option_buyer", "enabled", "OPTION_BUY_ENABLED", True
    )
    OPTION_BUY_DRY_RUN = _ini_bool(
        cfg, "option_buyer", "dry_run", "OPTION_BUY_DRY_RUN", True
    )
    OPTION_BUY_QTY = _ini_int(
        cfg, "option_buyer", "qty", "OPTION_BUY_QTY", 1, minimum=1
    )
    OPTION_BUY_ORDER_TYPE = (
        _ini_str(cfg, "option_buyer", "order_type", "OPTION_BUY_ORDER_TYPE", "limit")
        .strip()
        .lower()
    )
    OPTION_BUY_COOLDOWN_MINUTES = _ini_int(
        cfg,
        "option_buyer",
        "cooldown_minutes",
        "OPTION_BUY_COOLDOWN_MINUTES",
        15,
        minimum=0,
    )
    OPTION_BUY_MAX_OPEN_CONTRACTS = _ini_int(
        cfg,
        "option_buyer",
        "max_open_contracts",
        "OPTION_BUY_MAX_OPEN_CONTRACTS",
        5,
        minimum=1,
    )
    OPTION_BUY_MAX_AGE_SECONDS = _ini_int(
        cfg,
        "option_buyer",
        "max_contract_age_seconds",
        "OPTION_BUY_MAX_AGE_SECONDS",
        180,
        minimum=30,
    )
    OPTION_BUY_FETCH_IF_MISSING = _ini_bool(
        cfg, "option_buyer", "fetch_if_missing", "OPTION_BUY_FETCH_IF_MISSING", True
    )
    OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING = _ini_bool(
        cfg,
        "option_buyer",
        "allow_duplicate_underlying",
        "OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING",
        False,
    )
    OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT = _ini_bool(
        cfg,
        "option_buyer",
        "require_projection_alignment",
        "OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT",
        True,
    )
    OPTION_BUY_REQUIRE_RIGHT_MATCH = _ini_bool(
        cfg,
        "option_buyer",
        "require_right_match",
        "OPTION_BUY_REQUIRE_RIGHT_MATCH",
        True,
    )
    OPTION_BUY_REQUIRE_POSITIVE_VELOCITY = _ini_bool(
        cfg,
        "option_buyer",
        "require_positive_velocity",
        "OPTION_BUY_REQUIRE_POSITIVE_VELOCITY",
        True,
    )
    OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES = _ini_int(
        cfg,
        "option_buyer",
        "oversold_lookback_minutes",
        "OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES",
        3,
        minimum=0,
    )
    OPTION_BUY_BOUNCE_RSI_MAX = max(
        OPTION_CHAIN_RSI_LOW,
        _ini_float(
            cfg,
            "option_buyer",
            "bounce_rsi_max",
            "OPTION_BUY_BOUNCE_RSI_MAX",
            45.0,
        ),
    )
    OPTION_BUY_MAX_SPREAD_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_buyer",
                "max_spread_pct",
                "OPTION_BUY_MAX_SPREAD_PCT",
                5.0,
            )
        ),
    )
    OPTION_BUY_LIMIT_AGGRESSION = min(
        1.0,
        max(
            0.0,
            _ini_float(
                cfg,
                "option_buyer",
                "limit_aggression",
                "OPTION_BUY_LIMIT_AGGRESSION",
                0.25,
            ),
        ),
    )
    OPTION_BUY_MAX_BUYS_PER_MINUTE = _ini_int(
        cfg,
        "option_buyer",
        "max_buys_per_minute",
        "OPTION_BUY_MAX_BUYS_PER_MINUTE",
        1,
        minimum=0,
    )
    OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS = max(
        0.0,
        _ini_float(
            cfg,
            "option_buyer",
            "max_single_trade_dollars",
            "OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS",
            8000.0,
        ),
    )
    OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT = min(
        100.0,
        max(
            0.0,
            _ini_float(
                cfg,
                "option_buyer",
                "invest_buffer_withhold_pct",
                "OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT",
                10.0,
            ),
        ),
    )
    raw_forecasts = _ini_str(
        cfg,
        "option_buyer",
        "allowed_forecasts",
        "OPTION_BUY_ALLOWED_FORECASTS",
        "bullish_reversal,bullish_continuation,bullish_momentum",
    )
    OPTION_BUY_ALLOWED_FORECASTS = {
        s.strip().lower() for s in raw_forecasts.split(",") if s.strip()
    }
    raw_sel_mode = (
        _ini_str(
            cfg,
            "option_buyer",
            "contract_selection_mode",
            "OPTION_BUY_CONTRACT_SELECTION_MODE",
            "plus2_otm",
        )
        .strip()
        .lower()
    )
    if raw_sel_mode not in VALID_OPTION_BUY_CONTRACT_SELECTION_MODES:
        logging.warning(
            "INVALID_OPTION_BUY_CONTRACT_SELECTION_MODE value=%r valid=%s; falling back to plus2_otm",
            raw_sel_mode,
            sorted(VALID_OPTION_BUY_CONTRACT_SELECTION_MODES),
        )
        raw_sel_mode = "plus2_otm"
    OPTION_BUY_CONTRACT_SELECTION_MODE = raw_sel_mode
    OPTION_BUY_CONTRACT_TARGET_DELTA = min(
        0.95,
        max(
            0.05,
            abs(
                _ini_float(
                    cfg,
                    "option_buyer",
                    "contract_target_delta",
                    "OPTION_BUY_CONTRACT_TARGET_DELTA",
                    0.55,
                )
            ),
        ),
    )
    OPTION_BUY_CONTRACT_DELTA_MIN = min(
        1.0,
        max(
            0.0,
            abs(
                _ini_float(
                    cfg,
                    "option_buyer",
                    "contract_delta_min",
                    "OPTION_BUY_CONTRACT_DELTA_MIN",
                    0.45,
                )
            ),
        ),
    )
    OPTION_BUY_CONTRACT_DELTA_MAX = min(
        1.0,
        max(
            OPTION_BUY_CONTRACT_DELTA_MIN,
            abs(
                _ini_float(
                    cfg,
                    "option_buyer",
                    "contract_delta_max",
                    "OPTION_BUY_CONTRACT_DELTA_MAX",
                    0.70,
                )
            ),
        ),
    )
    OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST = _ini_int(
        cfg,
        "option_buyer",
        "contract_min_open_interest",
        "OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST",
        0,
        minimum=0,
    )
    OPTION_BUY_CONTRACT_MIN_VOLUME = _ini_int(
        cfg,
        "option_buyer",
        "contract_min_volume",
        "OPTION_BUY_CONTRACT_MIN_VOLUME",
        0,
        minimum=0,
    )
    OPTION_BUY_CONTRACT_BUDGET_STEPDOWN = _ini_bool(
        cfg,
        "option_buyer",
        "contract_budget_stepdown",
        "OPTION_BUY_CONTRACT_BUDGET_STEPDOWN",
        True,
    )
    raw_entry_mode = (
        _ini_str(
            cfg,
            "option_buyer",
            "entry_mode",
            "OPTION_BUY_ENTRY_MODE",
            "kinematics_forecast",
        )
        .strip()
        .lower()
    )
    if raw_entry_mode not in VALID_OPTION_BUY_ENTRY_MODES:
        logging.warning(
            "INVALID_OPTION_BUY_ENTRY_MODE value=%r valid=%s; falling back to kinematics_forecast",
            raw_entry_mode,
            sorted(VALID_OPTION_BUY_ENTRY_MODES),
        )
        raw_entry_mode = "kinematics_forecast"
    OPTION_BUY_ENTRY_MODE = raw_entry_mode
    raw_win_start = _ini_str(
        cfg,
        "option_buyer",
        "entry_window_start_et",
        "OPTION_BUY_ENTRY_WINDOW_START_ET",
        "",
    ).strip()
    if raw_win_start and _parse_et_clock_minutes(raw_win_start) is None:
        logging.warning(
            "INVALID_OPTION_BUY_ENTRY_WINDOW_START_ET value=%r (expected HH:MM); ignoring",
            raw_win_start,
        )
        raw_win_start = ""
    OPTION_BUY_ENTRY_WINDOW_START_ET = raw_win_start
    raw_win_end = _ini_str(
        cfg,
        "option_buyer",
        "entry_window_end_et",
        "OPTION_BUY_ENTRY_WINDOW_END_ET",
        "",
    ).strip()
    if raw_win_end and _parse_et_clock_minutes(raw_win_end) is None:
        logging.warning(
            "INVALID_OPTION_BUY_ENTRY_WINDOW_END_ET value=%r (expected HH:MM); ignoring",
            raw_win_end,
        )
        raw_win_end = ""
    OPTION_BUY_ENTRY_WINDOW_END_ET = raw_win_end

    OPTION_SELL_PAPER = _ini_bool(
        cfg, "option_seller", "paper", "OPTION_SELL_PAPER", ALPACA_PAPER
    )
    OPTION_SELL_ENABLED = _ini_bool(
        cfg, "option_seller", "enabled", "OPTION_SELL_ENABLED", True
    )
    OPTION_SELL_DRY_RUN = _ini_bool(
        cfg, "option_seller", "dry_run", "OPTION_SELL_DRY_RUN", True
    )
    OPTION_SELL_QTY = _ini_int(
        cfg, "option_seller", "qty", "OPTION_SELL_QTY", 1, minimum=1
    )
    OPTION_SELL_CLOSE_FULL_POSITION = _ini_bool(
        cfg,
        "option_seller",
        "close_full_position",
        "OPTION_SELL_CLOSE_FULL_POSITION",
        True,
    )
    OPTION_SELL_ORDER_TYPE = (
        _ini_str(cfg, "option_seller", "order_type", "OPTION_SELL_ORDER_TYPE", "limit")
        .strip()
        .lower()
    )
    OPTION_SELL_COOLDOWN_MINUTES = _ini_int(
        cfg,
        "option_seller",
        "cooldown_minutes",
        "OPTION_SELL_COOLDOWN_MINUTES",
        15,
        minimum=0,
    )
    OPTION_SELL_MIN_HOLD_MINUTES = _ini_int(
        cfg,
        "option_seller",
        "min_hold_minutes",
        "OPTION_SELL_MIN_HOLD_MINUTES",
        5,
        minimum=0,
    )
    OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT = _ini_bool(
        cfg,
        "option_seller",
        "require_projection_alignment",
        "OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT",
        True,
    )
    raw_sell_forecasts = _ini_str(
        cfg,
        "option_seller",
        "allowed_forecasts",
        "OPTION_SELL_ALLOWED_FORECASTS",
        "bearish_reversal,bearish_continuation,bearish_momentum",
    )
    OPTION_SELL_ALLOWED_FORECASTS = {
        s.strip().lower() for s in raw_sell_forecasts.split(",") if s.strip()
    }
    OPTION_SELL_LIMIT_DISCOUNT_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "limit_discount_pct",
                "OPTION_SELL_LIMIT_DISCOUNT_PCT",
                0.5,
            )
        ),
    )
    OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "stop_loss_limit_discount_pct",
                "OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT",
                3.0,
            )
        ),
    )
    OPTION_SELL_STOP_LOSS_FORCE_MARKET = _ini_bool(
        cfg,
        "option_seller",
        "stop_loss_force_market",
        "OPTION_SELL_STOP_LOSS_FORCE_MARKET",
        False,
    )
    OPTION_SELL_PROFIT_TARGET_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "profit_target_enabled",
        "OPTION_SELL_PROFIT_TARGET_ENABLED",
        True,
    )
    OPTION_SELL_PROFIT_TARGET_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "profit_target_pct",
                "OPTION_SELL_PROFIT_TARGET_PCT",
                25.0,
            )
        ),
    )
    OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT = _ini_bool(
        cfg,
        "option_seller",
        "take_profit_require_profit",
        "OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT",
        True,
    )
    OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "take_profit_min_pnl_pct",
                "OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT",
                0.0,
            )
        ),
    )
    OPTION_SELL_TRAILING_STOP_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "trailing_stop_enabled",
        "OPTION_SELL_TRAILING_STOP_ENABLED",
        True,
    )
    OPTION_SELL_TRAILING_ACTIVATION_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "trailing_activation_pct",
                "OPTION_SELL_TRAILING_ACTIVATION_PCT",
                10.0,
            )
        ),
    )
    OPTION_SELL_TRAILING_DRAWDOWN_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "trailing_drawdown_pct",
                "OPTION_SELL_TRAILING_DRAWDOWN_PCT",
                5.0,
            )
        ),
    )
    OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY = _ini_bool(
        cfg,
        "option_seller",
        "trailing_require_negative_velocity",
        "OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY",
        True,
    )
    OPTION_SELL_STOP_LOSS_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "stop_loss_enabled",
        "OPTION_SELL_STOP_LOSS_ENABLED",
        True,
    )
    OPTION_SELL_STOP_LOSS_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "stop_loss_pct",
                "OPTION_SELL_STOP_LOSS_PCT",
                10.0,
            )
        ),
    )
    OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES = _ini_int(
        cfg,
        "option_seller",
        "stop_loss_consecutive_minutes",
        "OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES",
        5,
        minimum=1,
    )
    OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS = _ini_bool(
        cfg,
        "option_seller",
        "stop_loss_require_kinematics",
        "OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS",
        True,
    )
    OPTION_SELL_STOP_LOSS_HARD_PCT = max(
        0.0,
        abs(
            _ini_float(
                cfg,
                "option_seller",
                "stop_loss_hard_pct",
                "OPTION_SELL_STOP_LOSS_HARD_PCT",
                25.0,
            )
        ),
    )
    raw_open_cap = _ini_str(
        cfg,
        "option_seller",
        "open_position_capture_mode",
        "OPTION_SELL_OPEN_POSITION_CAPTURE_MODE",
        "none",
    )
    norm_open_cap = _normalize_open_position_capture_mode(raw_open_cap)
    if norm_open_cap is None:
        logging.warning(
            "INVALID_OPTION_SELL_OPEN_POSITION_CAPTURE_MODE value=%r valid=%s; falling back to none",
            raw_open_cap,
            sorted(VALID_OPTION_SELL_OPEN_POSITION_CAPTURE_MODES),
        )
        norm_open_cap = "none"
    OPTION_SELL_OPEN_POSITION_CAPTURE_MODE = norm_open_cap
    raw_dyn_mode = _ini_str(
        cfg,
        "option_seller",
        "dynamic_rules_mode",
        "OPTION_SELL_DYNAMIC_RULES_MODE",
        "off",
    )
    norm_dyn_mode = _normalize_dynamic_rules_mode(raw_dyn_mode)
    if norm_dyn_mode is None:
        logging.warning(
            "INVALID_OPTION_SELL_DYNAMIC_RULES_MODE value=%r valid=%s; falling back to off",
            raw_dyn_mode,
            sorted(VALID_OPTION_SELL_DYNAMIC_RULES_MODES),
        )
        norm_dyn_mode = "off"
    OPTION_SELL_DYNAMIC_RULES_MODE = norm_dyn_mode
    raw_ratchet = _ini_str(
        cfg,
        "option_seller",
        "dynamic_ratchet_tiers",
        "OPTION_SELL_DYNAMIC_RATCHET_TIERS",
        "5:4.0,10:3.0,20:2.0",
    ).strip()
    OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW = raw_ratchet or "5:4.0,10:3.0,20:2.0"
    OPTION_SELL_DYNAMIC_RATCHET_TIERS = _parse_dynamic_ratchet_tiers(
        OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW
    )
    OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT = max(
        0.0,
        _ini_float(
            cfg,
            "option_seller",
            "dynamic_breakeven_activation_pct",
            "OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT",
            8.0,
        ),
    )
    OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "dynamic_vol_adapt_enabled",
        "OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED",
        True,
    )
    OPTION_SELL_DYNAMIC_MIN_SAMPLES = _ini_int(
        cfg,
        "option_seller",
        "dynamic_min_samples",
        "OPTION_SELL_DYNAMIC_MIN_SAMPLES",
        3,
        minimum=2,
    )
    OPTION_SELL_EOD_FLATTEN_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "eod_flatten_enabled",
        "OPTION_SELL_EOD_FLATTEN_ENABLED",
        False,
    )
    raw_eod_time = _ini_str(
        cfg,
        "option_seller",
        "eod_flatten_time_et",
        "OPTION_SELL_EOD_FLATTEN_TIME_ET",
        "15:45",
    ).strip()
    if not raw_eod_time or _parse_et_clock_minutes(raw_eod_time) is None:
        logging.warning(
            "INVALID_OPTION_SELL_EOD_FLATTEN_TIME_ET value=%r (expected HH:MM); falling back to 15:45",
            raw_eod_time,
        )
        raw_eod_time = "15:45"
    OPTION_SELL_EOD_FLATTEN_TIME_ET = raw_eod_time
    OPTION_SELL_EOD_FLATTEN_FORCE_MARKET = _ini_bool(
        cfg,
        "option_seller",
        "eod_flatten_force_market",
        "OPTION_SELL_EOD_FLATTEN_FORCE_MARKET",
        True,
    )
    OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT = max(
        0.0,
        _ini_float(
            cfg,
            "option_seller",
            "eod_flatten_min_profit_hold_pct",
            "OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT",
            0.0,
        ),
    )
    OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "stale_limit_cancel_replace_enabled",
        "OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED",
        False,
    )
    OPTION_SELL_STALE_LIMIT_TTL_SECONDS = _ini_int(
        cfg,
        "option_seller",
        "stale_limit_ttl_seconds",
        "OPTION_SELL_STALE_LIMIT_TTL_SECONDS",
        30,
        minimum=5,
    )
    OPTION_SELL_STALE_LIMIT_MAX_REPLACES = min(
        10,
        _ini_int(
            cfg,
            "option_seller",
            "stale_limit_max_replaces",
            "OPTION_SELL_STALE_LIMIT_MAX_REPLACES",
            2,
            minimum=0,
        ),
    )
    OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET = _ini_bool(
        cfg,
        "option_seller",
        "stale_limit_fallback_market",
        "OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET",
        True,
    )
    OPTION_SELL_STAGNANT_EXIT_ENABLED = _ini_bool(
        cfg,
        "option_seller",
        "stagnant_exit_enabled",
        "OPTION_SELL_STAGNANT_EXIT_ENABLED",
        False,
    )
    OPTION_SELL_STAGNANT_EXIT_MINUTES = _ini_int(
        cfg,
        "option_seller",
        "stagnant_exit_minutes",
        "OPTION_SELL_STAGNANT_EXIT_MINUTES",
        60,
        minimum=5,
    )
    OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT = _ini_float(
        cfg,
        "option_seller",
        "stagnant_exit_min_pnl_pct",
        "OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT",
        -3.0,
    )
    OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT = _ini_float(
        cfg,
        "option_seller",
        "stagnant_exit_max_pnl_pct",
        "OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT",
        3.0,
    )
    OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY = _ini_bool(
        cfg,
        "option_seller",
        "stagnant_exit_require_nonpositive_velocity",
        "OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY",
        True,
    )
    CHART_CAPTURE_ENABLED = _ini_bool(
        cfg, "chart_capture", "enabled", "CHART_CAPTURE_ENABLED", True
    )
    CHART_CAPTURE_DIR = _ini_str(
        cfg, "chart_capture", "output_dir", "CHART_CAPTURE_DIR", "logs/charts"
    ).strip()
    CHART_CAPTURE_HISTORY_BARS = min(
        120,
        _ini_int(
            cfg,
            "chart_capture",
            "history_bars",
            "CHART_CAPTURE_HISTORY_BARS",
            20,
            minimum=5,
        ),
    )
    CHART_CAPTURE_WIDTH = min(
        2560,
        _ini_int(
            cfg, "chart_capture", "width", "CHART_CAPTURE_WIDTH", 1440, minimum=960
        ),
    )
    CHART_CAPTURE_HEIGHT = min(
        1600,
        _ini_int(
            cfg, "chart_capture", "height", "CHART_CAPTURE_HEIGHT", 860, minimum=620
        ),
    )
    CHART_CAPTURE_ONLY_UPDATED = _ini_bool(
        cfg, "chart_capture", "only_updated", "CHART_CAPTURE_ONLY_UPDATED", True
    )
    CHART_CAPTURE_WRITE_LATEST = _ini_bool(
        cfg, "chart_capture", "write_latest", "CHART_CAPTURE_WRITE_LATEST", True
    )
    CHART_CAPTURE_STALE_AFTER_SECONDS = _ini_int(
        cfg,
        "chart_capture",
        "stale_after_seconds",
        "CHART_CAPTURE_STALE_AFTER_SECONDS",
        180,
        minimum=0,
    )

    _env_dash_host = (
        os.getenv("DASHBOARD_HOST", os.getenv("ADMIN_HOST", "0.0.0.0")).strip()
        or "0.0.0.0"
    )
    DASHBOARD_HOST = (
        _ini_str(cfg, "dashboard", "host", "DASHBOARD_HOST", _env_dash_host).strip()
        or _env_dash_host
    )
    try:
        _env_dash_port = int(
            os.getenv("DASHBOARD_PORT", os.getenv("ADMIN_PORT", "5001"))
        )
    except ValueError:
        _env_dash_port = 5001
    DASHBOARD_PORT = _ini_int(
        cfg, "dashboard", "port", "DASHBOARD_PORT", _env_dash_port, minimum=1
    )
    if DASHBOARD_PORT > 65535:
        raise ValueError(
            f"[dashboard] port must be between 1 and 65535; got {DASHBOARD_PORT}"
        )

    WEBHOOK_HOST = (
        _ini_str(cfg, "webhook", "host", "WEBHOOK_HOST", "127.0.0.1").strip()
        or "127.0.0.1"
    )
    WEBHOOK_PORT = _ini_int(cfg, "webhook", "port", "WEBHOOK_PORT", 5000, minimum=1)
    if WEBHOOK_PORT > 65535:
        raise ValueError(
            f"[webhook] port must be between 1 and 65535; got {WEBHOOK_PORT}"
        )
    WEBHOOK_TOKEN = _ini_str(cfg, "webhook", "token", "WEBHOOK_TOKEN", "").strip()

    DASHBOARD_SSL_ENABLED = _ini_bool(
        cfg, "dashboard", "ssl_enabled", "DASHBOARD_SSL_ENABLED", True
    )
    ssl_mode = (
        _ini_str(cfg, "dashboard", "ssl_mode", "DASHBOARD_SSL_MODE", "auto")
        .strip()
        .lower()
    )
    if ssl_mode not in {"auto", "https", "http"}:
        raise ValueError(
            f"[dashboard] ssl_mode must be auto, https, or http; got {ssl_mode!r}"
        )
    DASHBOARD_SSL_MODE = ssl_mode
    DASHBOARD_SSL_CERT = _ini_str(
        cfg, "dashboard", "ssl_cert", "DASHBOARD_SSL_CERT", "certs/dashboard.crt"
    ).strip()
    DASHBOARD_SSL_KEY = _ini_str(
        cfg, "dashboard", "ssl_key", "DASHBOARD_SSL_KEY", "certs/dashboard.key"
    ).strip()
    DASHBOARD_SSL_AUTO_SELF_SIGNED = _ini_bool(
        cfg, "dashboard", "ssl_auto_self_signed", "DASHBOARD_SSL_AUTO_SELF_SIGNED", True
    )
    DASHBOARD_AUTH_ENABLED = _ini_bool(
        cfg, "dashboard", "auth_enabled", "DASHBOARD_AUTH_ENABLED", True
    )
    DASHBOARD_PASSWORD = _ini_str(
        cfg, "dashboard", "password", "DASHBOARD_PASSWORD", ""
    )
    DASHBOARD_SESSION_TTL_HOURS = _ini_int(
        cfg,
        "dashboard",
        "session_ttl_hours",
        "DASHBOARD_SESSION_TTL_HOURS",
        24,
        minimum=1,
    )
    if cfg.has_option("dashboard", "inactivity_timeout_minutes"):
        DASHBOARD_INACTIVITY_TIMEOUT_MINUTES = _ini_int(
            cfg,
            "dashboard",
            "inactivity_timeout_minutes",
            "DASHBOARD_INACTIVITY_TIMEOUT_MINUTES",
            15,
            minimum=0,
        )
    elif cfg.has_option("dashboard", "session_inactivity_minutes"):
        DASHBOARD_INACTIVITY_TIMEOUT_MINUTES = _ini_int(
            cfg,
            "dashboard",
            "session_inactivity_minutes",
            "DASHBOARD_INACTIVITY_TIMEOUT_MINUTES",
            15,
            minimum=0,
        )
    else:
        DASHBOARD_INACTIVITY_TIMEOUT_MINUTES = _ini_int(
            cfg,
            "dashboard",
            "inactivity_timeout_minutes",
            "DASHBOARD_INACTIVITY_TIMEOUT_MINUTES",
            15,
            minimum=0,
        )
    if (
        cfg.has_option("dashboard", "auth_enabled")
        and DASHBOARD_AUTH_ENABLED
        and not DASHBOARD_PASSWORD
    ):
        logging.warning(
            "DASHBOARD_AUTH_ENABLED_NO_PASSWORD: [dashboard] auth_enabled=true "
            "but [dashboard] password is empty; UI authentication stays inactive "
            "until a non-empty password is set."
        )

    STRIKE_ANALYZER_ENABLED = _ini_bool(
        cfg, "dashboard", "strike_analyzer_enabled", "STRIKE_ANALYZER_ENABLED", False
    )
    _raw_findbest = (
        _strip_ini_value(cfg.get("dashboard", "findbest", fallback="")).strip()
        if cfg.has_option("dashboard", "findbest")
        else ""
    )
    if _raw_findbest != "":
        FINDBEST_ENABLED = _ini_bool(
            cfg, "dashboard", "findbest", "FINDBEST_ENABLED", False
        )
    elif cfg.has_option("dashboard", "findbest_enabled"):
        FINDBEST_ENABLED = _ini_bool(
            cfg, "dashboard", "findbest_enabled", "FINDBEST_ENABLED", False
        )
    else:
        FINDBEST_ENABLED = _ini_bool(
            cfg, "dashboard", "findbest", "FINDBEST_ENABLED", False
        )
    _raw_analyze_day = (
        _strip_ini_value(cfg.get("dashboard", "analyze_day", fallback="")).strip()
        if cfg.has_option("dashboard", "analyze_day")
        else ""
    )
    if _raw_analyze_day != "":
        ANALYZE_DAY_ENABLED = _ini_bool(
            cfg, "dashboard", "analyze_day", "ANALYZE_DAY_ENABLED", False
        )
    elif cfg.has_option("dashboard", "analyze_day_enabled"):
        ANALYZE_DAY_ENABLED = _ini_bool(
            cfg, "dashboard", "analyze_day_enabled", "ANALYZE_DAY_ENABLED", False
        )
    else:
        ANALYZE_DAY_ENABLED = _ini_bool(
            cfg, "dashboard", "analyze_day", "ANALYZE_DAY_ENABLED", False
        )

    logging.info(
        "FEATURE_CONFIG owner=%s tz=%s(%s) options_only=%s nasdaq_pos=%s(%s) rsi_30d=%s(min>%.1f) rsi_session=%s warmup_sessions=%d alpaca_feed=%s "
        "opt_chain=%s opt_tx=%s tt_tx_env=%s chain_cd=%ds chain_pace=%.2fs chain_greeks=%s "
        "dashboard=%s:%d webhook=%s:%d "
        "smooth=%s(%d) rsi_ob=%.1f rsi_os=%.1f history_max_bars=%d summary_delay=%.1fs early_finalize=%s(min=%.1fs) opt_hist_bars=%d opt_pre_min=%d opt_poll_s=%ds "
        "buy_enabled=%s buy_dry_run=%s sell_enabled=%s sell_dry_run=%s "
        "paper=%s sell_paper=%s rsi_low=%.1f rsi_high=%.1f buy_lookback=%dm bounce_rsi<=%.1f buy_qty=%d "
        "max_single_trade=$%.2f invest_buf=%.1f%% buy_entry_mode=%s buy_sel_mode=%s buy_delta=%.2f[%.2f..%.2f] "
        "buy_min_oi=%d buy_min_vol=%d buy_stepdown=%s buy_win_et=%s..%s sell_full=%s "
        "limit_disc=%.2f%% sl_disc=%.2f%% pt_enabled=%s pt=%.1f%% tp_req_profit=%s tp_min_pnl=%.2f%% ts_enabled=%s ts=%.1f%%/%.1f%% "
        "sl_enabled=%s sl_pct=%.2f%% sl_mins=%d sl_hard=%.2f%% open_capture=%s dyn_rules=%s dyn_tiers=%s dyn_be=%.1f%% dyn_vol=%s "
        "eod_flatten=%s(%s,mkt=%s,hold>=%.1f%%) stale_lmt=%s(ttl=%ds,max=%d,mkt=%s) stagnant=%s(%dm,[%.1f%%..%.1f%%],vel<=0=%s) "
        "chart_capture=%s chart_dir=%s chart_bars=%d chart_size=%dx%d chart_stale=%ds "
        "ssl_enabled=%s ssl_mode=%s auth_active=%s auth_ttl=%dh idle_timeout=%dm strike_analyzer=%s findbest=%s analyze_day=%s",
        INSTANCE_OWNER or "unset",
        DISPLAY_TIMEZONE_SETTING,
        DISPLAY_TZ_IANA,
        OPTIONS_ONLY,
        NASDAQ_MUST_BE_POSITIVE,
        NASDAQ_SYMBOL,
        RSI_30D_ENABLED,
        RSI_30D_MIN,
        RSI_SESSION_MODE,
        RSI_WARMUP_SESSIONS,
        "sip" if FEED == DataFeed.SIP else "iex",
        OPTION_CHAIN_PROVIDER,
        OPTION_TRANSACTION_PROVIDER,
        TASTYTRADE_TRANSACTION_ENV,
        OPTION_CHAIN_RSI_COOLDOWN_SECONDS,
        OPTION_CHAIN_PACING_SECONDS,
        OPTION_CHAIN_INCLUDE_GREEKS,
        DASHBOARD_HOST,
        DASHBOARD_PORT,
        WEBHOOK_HOST,
        WEBHOOK_PORT,
        KINEMATICS_SMOOTH_METHOD,
        KINEMATICS_SMOOTH_PERIOD,
        KINEMATICS_RSI_OVERBOUGHT,
        KINEMATICS_RSI_OVERSOLD,
        KINEMATICS_HISTORY_MAX_BARS,
        SUMMARY_DELAY_SECONDS,
        EARLY_FINALIZE_ON_COMPLETE,
        EARLY_FINALIZE_MIN_DELAY_SECONDS,
        OPTION_HISTORY_MAX_BARS,
        OPTION_HISTORY_PRE_ENTRY_MINUTES,
        OPTION_POSITION_POLL_SECONDS,
        OPTION_BUY_ENABLED,
        OPTION_BUY_DRY_RUN,
        OPTION_SELL_ENABLED,
        OPTION_SELL_DRY_RUN,
        ALPACA_PAPER,
        OPTION_SELL_PAPER,
        OPTION_CHAIN_RSI_LOW,
        OPTION_CHAIN_RSI_HIGH,
        OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
        OPTION_BUY_BOUNCE_RSI_MAX,
        OPTION_BUY_QTY,
        OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
        OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
        OPTION_BUY_ENTRY_MODE,
        OPTION_BUY_CONTRACT_SELECTION_MODE,
        OPTION_BUY_CONTRACT_TARGET_DELTA,
        OPTION_BUY_CONTRACT_DELTA_MIN,
        OPTION_BUY_CONTRACT_DELTA_MAX,
        OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
        OPTION_BUY_CONTRACT_MIN_VOLUME,
        OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
        OPTION_BUY_ENTRY_WINDOW_START_ET or "*",
        OPTION_BUY_ENTRY_WINDOW_END_ET or "*",
        OPTION_SELL_CLOSE_FULL_POSITION,
        OPTION_SELL_LIMIT_DISCOUNT_PCT,
        OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT,
        OPTION_SELL_PROFIT_TARGET_ENABLED,
        OPTION_SELL_PROFIT_TARGET_PCT,
        OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT,
        OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT,
        OPTION_SELL_TRAILING_STOP_ENABLED,
        OPTION_SELL_TRAILING_ACTIVATION_PCT,
        OPTION_SELL_TRAILING_DRAWDOWN_PCT,
        OPTION_SELL_STOP_LOSS_ENABLED,
        OPTION_SELL_STOP_LOSS_PCT,
        OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
        OPTION_SELL_STOP_LOSS_HARD_PCT,
        OPTION_SELL_OPEN_POSITION_CAPTURE_MODE,
        OPTION_SELL_DYNAMIC_RULES_MODE,
        OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW,
        OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT,
        OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED,
        OPTION_SELL_EOD_FLATTEN_ENABLED,
        OPTION_SELL_EOD_FLATTEN_TIME_ET,
        OPTION_SELL_EOD_FLATTEN_FORCE_MARKET,
        OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT,
        OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED,
        OPTION_SELL_STALE_LIMIT_TTL_SECONDS,
        OPTION_SELL_STALE_LIMIT_MAX_REPLACES,
        OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET,
        OPTION_SELL_STAGNANT_EXIT_ENABLED,
        OPTION_SELL_STAGNANT_EXIT_MINUTES,
        OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT,
        OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT,
        OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY,
        CHART_CAPTURE_ENABLED,
        CHART_CAPTURE_DIR or "logs/charts",
        CHART_CAPTURE_HISTORY_BARS,
        CHART_CAPTURE_WIDTH,
        CHART_CAPTURE_HEIGHT,
        CHART_CAPTURE_STALE_AFTER_SECONDS,
        DASHBOARD_SSL_ENABLED,
        DASHBOARD_SSL_MODE,
        bool(DASHBOARD_AUTH_ENABLED and DASHBOARD_PASSWORD),
        DASHBOARD_SESSION_TTL_HOURS,
        DASHBOARD_INACTIVITY_TIMEOUT_MINUTES,
        STRIKE_ANALYZER_ENABLED,
        FINDBEST_ENABLED,
        ANALYZE_DAY_ENABLED,
    )
    sync_config_mirrors()
    _persist_full_parms_snapshot(cfg=cfg)
    sync_config_mirrors()


def load_settings(ini_path=None):
    """Load enabled providers, symbols and credentials from project configuration.

    selected contains ALL enabled providers, including TRADINGVIEW.
    required maps each provider to its required credential names.
    Missing flags are disabled; invalid flag values are configuration errors.
    """
    global selected, required

    # Reset on every call so repeated loads cannot retain an old selection.
    selected = []
    required = {
        "ALPACA": ["alpaca_key", "alpaca_secret"],
        "TRADIER": ["tradier_token"],
        "TWELVEDATA": ["twelvedata_key"],
        "TASTYTRADE": [
            "tastytrade_prod_client_secret",
            "tastytrade_prod_refresh_token",
        ],
        "YAHOOFINANCE": [],
        "TRADINGVIEW": [],
    }

    config_path = resolve_parms_ini_path(ini_path=ini_path)
    if not config_path.is_file():
        hint = (
            " (specify --ini /path/to/parms.ini or set INI_PATH)"
            if _is_compiled_binary()
            else ""
        )
        raise FileNotFoundError(f"Configuration file not found: {config_path}{hint}")
    logging.info(
        "CONFIG_PATH_RESOLVED path=%s compiled=%s",
        config_path,
        _is_compiled_binary(),
    )

    # Read provider and feature flags with standard INI semantics, independent of
    # how the project's JsonIniParser interprets dotted names, unquoted strings,
    # or inline ';'/'#' comments.
    raw_ini_text = config_path.read_text(encoding="utf-8-sig")
    provider_config = _parse_ini_text_tolerant(raw_ini_text, source_label=str(config_path))

    _apply_ini_feature_settings(provider_config)

    if not provider_config.has_section("market_signal_providers"):
        raise ValueError("Configuration is missing the [market_signal_providers] section")

    recognized = {f"{provider}.enabled".lower() for provider in required}
    for option in provider_config.options("market_signal_providers"):
        if option.lower().endswith(".enabled") and option.lower() not in recognized:
            raise ValueError(f"Unknown provider flag in [market_signal_providers]: {option}")

    for provider in required:
        option = f"{provider}.enabled"
        raw_flag = provider_config.get("market_signal_providers", option, fallback=None)
        enabled = parse_provider_enabled(raw_flag, provider)
        logging.info("PROVIDER_CONFIG provider=%s enabled=%s", provider, enabled)
        if enabled:
            selected.append(provider)

    if not selected:
        logging.warning(
            "NO_PROVIDERS_ENABLED: no collectors, webhook or summaries will start"
        )
        sync_config_mirrors()
        return [], {}

    # Feed a sanitized copy to JsonIniParser inside config_path.parent so
    # non-JSON INI feature sections and inline comments cannot trigger
    # JSONDecodeError while relative paths (e.g., jboa.log) resolve inside the
    # project directory rather than '/'.
    sanitized_ini = _sanitize_parms_for_json_ini(raw_ini_text)
    tmp_path = None
    try:
        try:
            tmp_file = tempfile.NamedTemporaryFile(
                mode="w",
                prefix=".parms_sanitized_",
                suffix=".ini",
                dir=str(config_path.parent),
                encoding="utf-8",
                delete=False,
            )
        except OSError:
            # Fallback to system temp dir when parms.ini is on a read-only mount (e.g. Podman :ro)
            tmp_file = tempfile.NamedTemporaryFile(
                mode="w",
                prefix=".parms_sanitized_",
                suffix=".ini",
                encoding="utf-8",
                delete=False,
            )
        with tmp_file:
            tmp_file.write(sanitized_ini)
            tmp_path = tmp_file.name

        config = JsonIniParser(tmp_path)
        config.load_globals()
        raw = config.get("symbols", "target_symbols")

        if isinstance(raw, str):
            symbols = [s.strip().upper() for s in raw.split(",") if s.strip()]
        elif isinstance(raw, (list, tuple)):
            if any(not isinstance(s, str) or not s.strip() for s in raw):
                raise ValueError("Symbols must be nonempty strings")
            symbols = [s.strip().upper() for s in raw]
        else:
            raise ValueError("target_symbols must be a string, list, or tuple")

        symbols = list(dict.fromkeys(symbols))
        if not symbols:
            raise ValueError("No symbols configured")

        credentials = {}
        # TRADINGVIEW and the position monitor both need the Alpaca credentials
        # even without the ALPACA stream, so always load CREDENTIALS when any
        # provider is enabled.
        if selected:
            credentials = getattr(config, "CREDENTIALS", {}) or {}
            if not isinstance(credentials, dict):
                raise ValueError("CREDENTIALS must be a dictionary")

        keys = {
            "alpaca_key": "",
            "alpaca_secret": "",
            "tradier_token": "",
            "twelvedata_key": "",
            "tastytrade_prod_client_id": "",
            "tastytrade_prod_client_secret": "",
            "tastytrade_prod_refresh_token": "",
            "tastytrade_sandbox_client_id": "",
            "tastytrade_sandbox_client_secret": "",
            "tastytrade_sandbox_refresh_token": "",
            "tastytrade_transaction_env": TASTYTRADE_TRANSACTION_ENV,
            "tastytrade_account_number": TASTYTRADE_ACCOUNT_NUMBER,
            "tastytrade_prod_account_number": TASTYTRADE_PROD_ACCOUNT_NUMBER,
            "tastytrade_sandbox_account_number": TASTYTRADE_SANDBOX_ACCOUNT_NUMBER,
        }

        if selected:
            keys["alpaca_key"] = credentials.get("api_key") or os.getenv(
                "ALPACA_API_KEY", ""
            )
            keys["alpaca_secret"] = credentials.get("secret_key") or os.getenv(
                "ALPACA_SECRET_KEY", ""
            )

        if "TRADIER" in selected:
            keys["tradier_token"] = load_tradier_token(config, credentials)

        if "TWELVEDATA" in selected:
            td_key = os.getenv("TWELVEDATA_API_KEY", "").strip()
            if not td_key:
                try:
                    td_key = config.get("twelvedata_api", "twelvedata_api_key")
                except Exception:
                    td_key = ""
            keys["twelvedata_key"] = td_key

        tt_ini_map = (
            (
                "tastytrade_prod_client_id",
                "prod_client_id",
                "TASTYTRADE_PROD_CLIENT_ID",
            ),
            (
                "tastytrade_prod_client_secret",
                "prod_client_secret",
                "TASTYTRADE_PROD_CLIENT_SECRET",
            ),
            (
                "tastytrade_prod_refresh_token",
                "prod_refresh_token",
                "TASTYTRADE_PROD_REFRESH_TOKEN",
            ),
            (
                "tastytrade_sandbox_client_id",
                "sandbox_client_id",
                "TASTYTRADE_SANDBOX_CLIENT_ID",
            ),
            (
                "tastytrade_sandbox_client_secret",
                "sandbox_client_secret",
                "TASTYTRADE_SANDBOX_CLIENT_SECRET",
            ),
            (
                "tastytrade_sandbox_refresh_token",
                "sandbox_refresh_token",
                "TASTYTRADE_SANDBOX_REFRESH_TOKEN",
            ),
        )
        for dest_key, ini_opt, env_opt in tt_ini_map:
            keys[dest_key] = _clean_credential_value(
                _ini_str(provider_config, "tastytrade_api", ini_opt, env_opt, "")
            )

        if (
            "TASTYTRADE" in selected
            or OPTION_CHAIN_PROVIDER == "tastytrade"
            or OPTION_TRANSACTION_PROVIDER == "tastytrade"
        ):
            prod_ready = bool(
                keys["tastytrade_prod_client_secret"].strip()
                and keys["tastytrade_prod_refresh_token"].strip()
            )
            sandbox_ready = bool(
                keys["tastytrade_sandbox_client_secret"].strip()
                and keys["tastytrade_sandbox_refresh_token"].strip()
            )
            logging.info(
                "Tastytrade credentials loaded source=tastytrade_api prod_ready=%s sandbox_ready=%s tx_env=%s",
                prod_ready,
                sandbox_ready,
                TASTYTRADE_TRANSACTION_ENV,
            )
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    keys = {
        key: value.strip() if isinstance(value, str) else ""
        for key, value in keys.items()
    }

    for provider in selected:
        missing = [key for key in required[provider] if not keys.get(key)]
        if missing:
            raise ValueError(
                f"Missing credentials for enabled provider {provider}: {', '.join(missing)}"
            )

    if OPTION_CHAIN_PROVIDER == "tastytrade":
        if not (
            keys.get("tastytrade_prod_client_secret")
            and keys.get("tastytrade_prod_refresh_token")
        ):
            raise ValueError(
                "Missing Tastytrade Prod credentials ([tastytrade_api] prod_client_secret / prod_refresh_token) "
                "required for [option_trading] optionchainprovider = tastytrade (no fallbacks)"
            )

    if OPTION_TRANSACTION_PROVIDER == "tastytrade":
        if TASTYTRADE_TRANSACTION_ENV == "sandbox":
            if not (
                keys.get("tastytrade_sandbox_client_secret")
                and keys.get("tastytrade_sandbox_refresh_token")
            ):
                raise ValueError(
                    "Missing Tastytrade Sandbox credentials ([tastytrade_api] sandbox_client_secret / sandbox_refresh_token) "
                    "required for [option_trading] transactionprovider = tastytrade with transaction_env = sandbox (no fallbacks)"
                )
            if not (
                keys.get("tastytrade_prod_client_secret")
                and keys.get("tastytrade_prod_refresh_token")
            ):
                raise ValueError(
                    "Missing Tastytrade Prod credentials ([tastytrade_api] prod_client_secret / prod_refresh_token) "
                    "required for Prod quote pricing when transactionprovider = tastytrade with transaction_env = sandbox (no fallbacks)"
                )
        else:
            if not (
                keys.get("tastytrade_prod_client_secret")
                and keys.get("tastytrade_prod_refresh_token")
            ):
                raise ValueError(
                    "Missing Tastytrade Prod credentials ([tastytrade_api] prod_client_secret / prod_refresh_token) "
                    "required for [option_trading] transactionprovider = tastytrade with transaction_env = prod (no fallbacks)"
                )

    logging.info("PROVIDERS_SELECTED providers=%s symbols=%s", selected, symbols)
    sync_config_mirrors()
    return symbols, keys


# ---------------------------------------------------------------------------
# CLI Dashboard INI Readers
# ---------------------------------------------------------------------------

def _read_dashboard_password_from_ini(ini_path=None):
    cfg_path = Path(ini_path) if ini_path else get_default_parms_ini_path()
    if cfg_path.is_file():
        try:
            raw_text = cfg_path.read_text(encoding="utf-8-sig")
            cfg = _parse_ini_text_tolerant(raw_text, source_label=str(cfg_path))
            auth_on = _ini_bool(
                cfg, "dashboard", "auth_enabled", "DASHBOARD_AUTH_ENABLED", True
            )
            if not auth_on:
                return ""
            return _ini_str(cfg, "dashboard", "password", "DASHBOARD_PASSWORD", "")
        except Exception:
            pass
    if not DASHBOARD_AUTH_ENABLED:
        return ""
    return os.getenv("DASHBOARD_PASSWORD", DASHBOARD_PASSWORD or "")


def _read_dashboard_port_from_ini(ini_path=None):
    cfg_path = Path(ini_path) if ini_path else get_default_parms_ini_path()
    if cfg_path.is_file():
        try:
            raw_text = cfg_path.read_text(encoding="utf-8-sig")
            cfg = _parse_ini_text_tolerant(raw_text, source_label=str(cfg_path))
            if cfg.has_option("dashboard", "port"):
                port_val = _ini_int(
                    cfg, "dashboard", "port", "DASHBOARD_PORT", DASHBOARD_PORT, minimum=1
                )
                if 1 <= port_val <= 65535:
                    return port_val
        except Exception:
            pass
    return int(DASHBOARD_PORT)


_SYNCED_CONFIG_NAMES: tuple[str, ...] = (
    "ALPACA_PAPER",
    "ANALYZE_DAY_ENABLED",
    "APP_VERSION",
    "CHART_CAPTURE_DIR",
    "CHART_CAPTURE_ENABLED",
    "CHART_CAPTURE_HEIGHT",
    "CHART_CAPTURE_HISTORY_BARS",
    "CHART_CAPTURE_ONLY_UPDATED",
    "CHART_CAPTURE_STALE_AFTER_SECONDS",
    "CHART_CAPTURE_WIDTH",
    "CHART_CAPTURE_WRITE_LATEST",
    "DASHBOARD_AUTH_ENABLED",
    "DASHBOARD_HOST",
    "DASHBOARD_INACTIVITY_TIMEOUT_MINUTES",
    "DASHBOARD_PASSWORD",
    "DASHBOARD_PORT",
    "DASHBOARD_SESSION_TTL_HOURS",
    "DASHBOARD_SSL_AUTO_SELF_SIGNED",
    "DASHBOARD_SSL_CERT",
    "DASHBOARD_SSL_ENABLED",
    "DASHBOARD_SSL_KEY",
    "DASHBOARD_SSL_MODE",
    "DISPLAY_TIMEZONE_SETTING",
    "DISPLAY_TZ",
    "DISPLAY_TZ_IANA",
    "EARLY_FINALIZE_MIN_DELAY_SECONDS",
    "EARLY_FINALIZE_ON_COMPLETE",
    "FEED",
    "FINDBEST_ENABLED",
    "HISTORY_MAX_BARS",
    "INSTANCE_OWNER",
    "KINEMATICS_HISTORY_MAX_BARS",
    "KINEMATICS_RSI_OVERBOUGHT",
    "KINEMATICS_RSI_OVERSOLD",
    "KINEMATICS_SMOOTH_METHOD",
    "KINEMATICS_SMOOTH_PERIOD",
    "LOG_ROOT",
    "NASDAQ_MUST_BE_POSITIVE",
    "NASDAQ_SYMBOL",
    "OPTIONS_ONLY",
    "OPTION_BUY_ALLOWED_FORECASTS",
    "OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING",
    "OPTION_BUY_BOUNCE_RSI_MAX",
    "OPTION_BUY_CONTRACT_BUDGET_STEPDOWN",
    "OPTION_BUY_CONTRACT_DELTA_MAX",
    "OPTION_BUY_CONTRACT_DELTA_MIN",
    "OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST",
    "OPTION_BUY_CONTRACT_MIN_VOLUME",
    "OPTION_BUY_CONTRACT_SELECTION_MODE",
    "OPTION_BUY_CONTRACT_TARGET_DELTA",
    "OPTION_BUY_COOLDOWN_MINUTES",
    "OPTION_BUY_DRY_RUN",
    "OPTION_BUY_ENABLED",
    "OPTION_BUY_ENTRY_MODE",
    "OPTION_BUY_ENTRY_WINDOW_END_ET",
    "OPTION_BUY_ENTRY_WINDOW_START_ET",
    "OPTION_BUY_FETCH_IF_MISSING",
    "OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT",
    "OPTION_BUY_LIMIT_AGGRESSION",
    "OPTION_BUY_MAX_AGE_SECONDS",
    "OPTION_BUY_MAX_BUYS_PER_MINUTE",
    "OPTION_BUY_MAX_OPEN_CONTRACTS",
    "OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS",
    "OPTION_BUY_MAX_SPREAD_PCT",
    "OPTION_BUY_ORDER_TYPE",
    "OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES",
    "OPTION_BUY_QTY",
    "OPTION_BUY_REQUIRE_POSITIVE_VELOCITY",
    "OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT",
    "OPTION_BUY_REQUIRE_RIGHT_MATCH",
    "OPTION_CHAIN_429_BACKOFF_SECONDS",
    "OPTION_CHAIN_INCLUDE_GREEKS",
    "OPTION_CHAIN_PACING_SECONDS",
    "OPTION_CHAIN_PROVIDER",
    "OPTION_CHAIN_RSI_COOLDOWN_SECONDS",
    "OPTION_CHAIN_RSI_HIGH",
    "OPTION_CHAIN_RSI_LOW",
    "OPTION_HISTORY_MAX_BARS",
    "OPTION_HISTORY_PRE_ENTRY_MINUTES",
    "OPTION_POSITION_POLL_SECONDS",
    "OPTION_SELL_ALLOWED_FORECASTS",
    "OPTION_SELL_CLOSE_FULL_POSITION",
    "OPTION_SELL_COOLDOWN_MINUTES",
    "OPTION_SELL_DRY_RUN",
    "OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT",
    "OPTION_SELL_DYNAMIC_MIN_SAMPLES",
    "OPTION_SELL_DYNAMIC_RATCHET_TIERS",
    "OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW",
    "OPTION_SELL_DYNAMIC_RULES_MODE",
    "OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED",
    "OPTION_SELL_ENABLED",
    "OPTION_SELL_EOD_FLATTEN_ENABLED",
    "OPTION_SELL_EOD_FLATTEN_FORCE_MARKET",
    "OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT",
    "OPTION_SELL_EOD_FLATTEN_TIME_ET",
    "OPTION_SELL_LIMIT_DISCOUNT_PCT",
    "OPTION_SELL_MIN_HOLD_MINUTES",
    "OPTION_SELL_OPEN_POSITION_CAPTURE_MODE",
    "OPTION_SELL_OPTIONS_ONLY",
    "OPTION_SELL_ORDER_TYPE",
    "OPTION_SELL_PAPER",
    "OPTION_SELL_PROFIT_TARGET_ENABLED",
    "OPTION_SELL_PROFIT_TARGET_PCT",
    "OPTION_SELL_QTY",
    "OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT",
    "OPTION_SELL_STAGNANT_EXIT_ENABLED",
    "OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT",
    "OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT",
    "OPTION_SELL_STAGNANT_EXIT_MINUTES",
    "OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY",
    "OPTION_SELL_STALE_LIMIT_CANCEL_REPLACE_ENABLED",
    "OPTION_SELL_STALE_LIMIT_FALLBACK_MARKET",
    "OPTION_SELL_STALE_LIMIT_MAX_REPLACES",
    "OPTION_SELL_STALE_LIMIT_TTL_SECONDS",
    "OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES",
    "OPTION_SELL_STOP_LOSS_ENABLED",
    "OPTION_SELL_STOP_LOSS_FORCE_MARKET",
    "OPTION_SELL_STOP_LOSS_HARD_PCT",
    "OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT",
    "OPTION_SELL_STOP_LOSS_PCT",
    "OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS",
    "OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT",
    "OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT",
    "OPTION_SELL_TRAILING_ACTIVATION_PCT",
    "OPTION_SELL_TRAILING_DRAWDOWN_PCT",
    "OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY",
    "OPTION_SELL_TRAILING_STOP_ENABLED",
    "OPTION_TRANSACTION_PROVIDER",
    "PROVIDER_PRIORITY",
    "RSI_30D_ENABLED",
    "RSI_30D_MIN",
    "RSI_SESSION_MODE",
    "RSI_WARMUP_SESSIONS",
    "STRIKE_ANALYZER_ENABLED",
    "SUMMARY_DELAY_SECONDS",
    "TASTYTRADE_ACCOUNT_NUMBER",
    "TASTYTRADE_PROD_ACCOUNT_NUMBER",
    "TASTYTRADE_SANDBOX_ACCOUNT_NUMBER",
    "TASTYTRADE_TRANSACTION_ENV",
    "WEBHOOK_HOST",
    "WEBHOOK_PORT",
    "WEBHOOK_TOKEN",
    "_ACTIVE_PARMS_SNAPSHOT_ID",
    "_CLI_INI_PATH",
    "required",
    "selected",
)
