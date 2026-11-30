#!/usr/bin/env python3
"""Historical Option Chain Collector (collect_historical_optionchains.py).

Uses the same configuration, timezone, logging, NYSE market-calendar, Wilder RSI,
and broker infrastructure as ``multiStreamRSI.py`` (``lib.multistream.*``) to
backfill historical option-chain snapshots for a list of symbols across a date
range and persist them in the exact ``logs/optionchains/*.json`` schema and
filename conventions consumed by ``multiStreamRSI.py``, the Strike Analyzer,
Find Best, and ``findthewinners.py``.

Provider & Rate-Limit Settings (loaded from ``lib/parms.ini`` ``[option_trading]``):
  - ``optionchainprovider``     : ``alpaca`` | ``tastytrade`` (strict zero-fallback)
  - ``chain_pacing_seconds``    : Inter-request pacing delay
  - ``chain_429_backoff_seconds``: Cooldown backoff on HTTP 429 rate limits
  - ``chain_include_greeks``    : Compute analytical Black-Scholes IV & Greeks
                                  (delta, gamma, theta, vega, iv) from historical
                                  spot, strike, TTE, and option bar price
  - ``chain_cooldown_seconds``  : Cooldown for RSI signal-triggered snapshots

Examples:
  python collect_historical_optionchains.py --symbols AAPL,NVDA --start 2026-11-16 --end 2026-11-20
  python collect_historical_optionchains.py --date 2026-11-20 --mode rsi
  python collect_historical_optionchains.py --symbols TSLA --start 2026-11-18 --interval-minutes 1 --right both
  python collect_historical_optionchains.py --ini /home/jboa/lib/parms.ini --start 2026-11-10 --end 2026-11-25
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, time as clock_time, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from lib.multistream import config as _cfg  # noqa: E402
from lib.multistream.brokers import (  # noqa: E402
    TastytradeClient,
    _build_tastytrade_quote_client,
)
from lib.multistream.config import (  # noqa: E402
    _apply_ini_feature_settings,
    _clean_credential_value,
    _ini_str,
    _is_compiled_binary,
    _parse_ini_text_tolerant,
    load_settings,
    register_config_mirror,
    resolve_parms_ini_path,
    set_app_root,
    set_cli_ini_path,
    sync_config_mirrors,
)
from lib.multistream.indicators import (  # noqa: E402
    Bar,
    SessionRSI,
    rsi_signal,
)
from lib.multistream.occ_utils import (  # noqa: E402
    _from_tastytrade_occ,
    _opt_safe_float,
    _parse_occ_contract,
    _three_fridays_away,
    _to_dxlink_option_symbol,
)
from lib.multistream.time_utils import (  # noqa: E402
    CLOSE_TIME,
    MARKET_TZ,
    MINUTE,
    UTC,
    TzFormatter,
    _opt_parse_utc,
    _reconfigure_logging_timezone,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    extended_bounds,
    format_display_ts,
    minute_utc,
    session_bounds,
)

RUN_ID = datetime.now().strftime("%Y%m%d-%H%M%S-%f") + "-" + uuid4().hex[:8]
if not _is_compiled_binary():
    set_app_root(_SCRIPT_DIR)
register_config_mirror(globals())

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
_reconfigure_logging_timezone()

ALPACA_DATA_BASE_URL = "https://data.alpaca.markets"
ALPACA_PAPER_TRADING_URL = "https://paper-api.alpaca.markets"
ALPACA_LIVE_TRADING_URL = "https://api.alpaca.markets"


# ---------------------------------------------------------------------------
# Logging Infrastructure (matching multiStreamRSI.py)
# ---------------------------------------------------------------------------


def make_run_logger(name: str = "HISTORICAL_OPTIONCHAINS") -> logging.Logger:
    """Create a dedicated timestamped run log under LOG_ROOT/historical_optionchains/."""
    logger = logging.getLogger(f"rsi.{RUN_ID}.{name}")
    logger.setLevel(logging.getLogger().level or logging.INFO)
    logger.propagate = True
    if logger.handlers:
        return logger
    directory = _cfg.LOG_ROOT / "historical_optionchains"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"historical_optionchains-{RUN_ID}.log"
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(TzFormatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    logging.info("HISTORICAL_OPTIONCHAINS_LOG file=%s", path)
    return logger


# ---------------------------------------------------------------------------
# Configuration Loading (reusing lib.multistream.config.load_settings)
# ---------------------------------------------------------------------------


def _load_fallback_ini_credentials(ini_path: Path) -> tuple[list[str], dict[str, str]]:
    """Fallback reader used only if load_settings() skips keys (e.g. all signal providers disabled)."""
    raw_text = ini_path.read_text(encoding="utf-8-sig")
    cfg = _parse_ini_text_tolerant(raw_text, source_label=str(ini_path))
    _apply_ini_feature_settings(cfg)

    symbols: list[str] = []
    if cfg.has_option("symbols", "target_symbols"):
        raw_syms = str(cfg.get("symbols", "target_symbols", fallback="") or "").strip()
        try:
            parsed = json.loads(raw_syms)
            if isinstance(parsed, list):
                symbols = [str(s).strip().upper() for s in parsed if str(s).strip()]
            elif isinstance(parsed, str):
                symbols = [s.strip().upper() for s in parsed.split(",") if s.strip()]
        except Exception:
            cleaned = raw_syms.strip("[]")
            symbols = [
                s.strip().strip("\"'").upper()
                for s in cleaned.split(",")
                if s.strip().strip("\"'")
            ]

    alpaca_key = os.getenv("ALPACA_API_KEY", "").strip()
    alpaca_secret = os.getenv("ALPACA_SECRET_KEY", "").strip()
    if cfg.has_option("alpaca_api", "credentials"):
        raw_creds = str(cfg.get("alpaca_api", "credentials", fallback="") or "").strip()
        try:
            cred_obj = json.loads(raw_creds)
            if isinstance(cred_obj, dict):
                alpaca_key = str(cred_obj.get("api_key") or alpaca_key).strip()
                alpaca_secret = str(cred_obj.get("secret_key") or alpaca_secret).strip()
        except Exception:
            pass

    keys = {
        "alpaca_key": alpaca_key,
        "alpaca_secret": alpaca_secret,
        "tastytrade_prod_client_id": _clean_credential_value(
            _ini_str(cfg, "tastytrade_api", "prod_client_id", "TASTYTRADE_PROD_CLIENT_ID", "")
        ),
        "tastytrade_prod_client_secret": _clean_credential_value(
            _ini_str(cfg, "tastytrade_api", "prod_client_secret", "TASTYTRADE_PROD_CLIENT_SECRET", "")
        ),
        "tastytrade_prod_refresh_token": _clean_credential_value(
            _ini_str(cfg, "tastytrade_api", "prod_refresh_token", "TASTYTRADE_PROD_REFRESH_TOKEN", "")
        ),
        "tastytrade_account_number": _cfg.TASTYTRADE_ACCOUNT_NUMBER,
        "tastytrade_prod_account_number": _cfg.TASTYTRADE_PROD_ACCOUNT_NUMBER,
        "tastytrade_sandbox_account_number": _cfg.TASTYTRADE_SANDBOX_ACCOUNT_NUMBER,
        "tastytrade_transaction_env": _cfg.TASTYTRADE_TRANSACTION_ENV,
    }
    sync_config_mirrors()
    return list(dict.fromkeys(symbols)), keys


def load_collector_settings(ini_path: str | None = None) -> tuple[list[str], dict[str, str]]:
    """Load settings via multiStreamRSI's load_settings() with resilient fallback for standalone runs."""
    if ini_path:
        set_cli_ini_path(ini_path)
    resolved_path = resolve_parms_ini_path(ini_path=ini_path)

    try:
        symbols, keys = load_settings(ini_path=ini_path)
        if keys:
            _reconfigure_logging_timezone()
            return symbols, keys
        logging.warning(
            "CONFIG_FALLBACK_READ reason=no_signal_providers_enabled ini=%s",
            resolved_path,
        )
    except ValueError as exc:
        # Allow standalone historical collection even if an unrelated signal provider
        # or transactionprovider credential is missing in parms.ini.
        err_msg = str(exc)
        if "optionchainprovider" in err_msg.lower():
            raise
        logging.warning(
            "CONFIG_LOAD_PARTIAL_FALLBACK detail=%s ini=%s",
            err_msg,
            resolved_path,
        )

    symbols, keys = _load_fallback_ini_credentials(resolved_path)
    _reconfigure_logging_timezone()
    return symbols, keys


# ---------------------------------------------------------------------------
# Date, NYSE Calendar & Expiration Utilities
# ---------------------------------------------------------------------------


def parse_iso_date(raw: str, label: str = "date") -> date:
    txt = str(raw or "").strip()
    try:
        return datetime.strptime(txt, "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(f"Invalid {label} {raw!r}; expected YYYY-MM-DD") from exc


def list_trading_days(start_day: date, end_day: date) -> list[tuple[date, datetime, datetime]]:
    """Return [(day, open_utc, close_utc), ...] for every NYSE trading day in [start_day, end_day]."""
    if end_day < start_day:
        raise ValueError(
            f"End date ({end_day.isoformat()}) must be on or after start date ({start_day.isoformat()})"
        )
    out: list[tuple[date, datetime, datetime]] = []
    cur = start_day
    while cur <= end_day:
        bounds = session_bounds(cur)
        if bounds is not None:
            out.append((cur, bounds[0], bounds[1]))
        cur += timedelta(days=1)
    return out


def find_prior_trading_days(before_day: date, count: int) -> list[tuple[date, datetime, datetime]]:
    """Return up to `count` NYSE trading days strictly prior to `before_day` in chronological order."""
    n = max(0, int(count or 0))
    if n <= 0:
        return []
    found: list[tuple[date, datetime, datetime]] = []
    cur = before_day - timedelta(days=1)
    lookback_limit = 0
    while len(found) < n and lookback_limit < max(30, n * 5):
        bounds = session_bounds(cur)
        if bounds is not None:
            found.append((cur, bounds[0], bounds[1]))
        cur -= timedelta(days=1)
        lookback_limit += 1
    found.reverse()
    return found


def nth_fridays_away(start_day: date, n_fridays: int = 3) -> date:
    """Return the Nth upcoming Friday strictly after start_day (default 3, matching multiStreamRSI)."""
    n = max(1, int(n_fridays or 3))
    if n == 3:
        return _three_fridays_away(start_day)
    days_until_fri = (4 - start_day.weekday()) % 7
    if days_until_fri == 0:
        days_until_fri = 7
    return start_day + timedelta(days=days_until_fri + 7 * (n - 1))


# ---------------------------------------------------------------------------
# Pure-Python Black-Scholes IV & Analytical Greeks
# ---------------------------------------------------------------------------


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _bs_price_and_vega(
    spot: float,
    strike: float,
    tte_years: float,
    rate: float,
    sigma: float,
    right: str,
) -> tuple[float, float]:
    sqrt_t = math.sqrt(tte_years)
    sig_sqrt_t = sigma * sqrt_t
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma * sigma) * tte_years) / sig_sqrt_t
    d2 = d1 - sig_sqrt_t
    disc = math.exp(-rate * tte_years)
    if right == "CALL":
        price = spot * _norm_cdf(d1) - strike * disc * _norm_cdf(d2)
    else:
        price = strike * disc * _norm_cdf(-d2) - spot * _norm_cdf(-d1)
    vega = spot * _norm_pdf(d1) * sqrt_t
    return price, vega


def compute_black_scholes_greeks(
    spot: float | None,
    strike: float | None,
    option_price: float | None,
    ts_utc: datetime,
    expiry_date_str: str,
    right: str = "CALL",
    risk_free_rate: float = 0.045,
) -> dict[str, float | None]:
    """Invert implied volatility and compute analytical Black-Scholes Greeks from historical bar price."""
    empty = {
        "delta": None,
        "gamma": None,
        "theta": None,
        "vega": None,
        "iv": None,
    }
    if (
        spot is None
        or strike is None
        or option_price is None
        or spot <= 0
        or strike <= 0
        or option_price <= 0
    ):
        return empty

    try:
        exp_day = datetime.strptime(str(expiry_date_str)[:10], "%Y-%m-%d").date()
        exp_dt_utc = datetime.combine(exp_day, CLOSE_TIME, tzinfo=MARKET_TZ).astimezone(UTC)
    except Exception:
        return empty

    tte_sec = (exp_dt_utc - as_utc(ts_utc)).total_seconds()
    if tte_sec <= 60.0:
        return empty
    tte = tte_sec / (365.25 * 86400.0)
    r = float(risk_free_rate)
    opt_right = "PUT" if str(right or "").strip().upper() == "PUT" else "CALL"

    lo, hi = 1e-4, 5.0
    p_lo, _ = _bs_price_and_vega(spot, strike, tte, r, lo, opt_right)
    p_hi, _ = _bs_price_and_vega(spot, strike, tte, r, hi, opt_right)
    if option_price <= p_lo or option_price >= p_hi:
        return empty

    sigma = 0.35
    for _ in range(50):
        px, vega = _bs_price_and_vega(spot, strike, tte, r, sigma, opt_right)
        diff = px - option_price
        if abs(diff) < 1e-6:
            break
        if diff > 0:
            hi = sigma
        else:
            lo = sigma
        if vega > 1e-8:
            cand = sigma - diff / vega
            if lo < cand < hi:
                sigma = cand
                continue
        sigma = 0.5 * (lo + hi)

    if not math.isfinite(sigma) or sigma <= 0:
        return empty

    sqrt_t = math.sqrt(tte)
    sig_sqrt_t = sigma * sqrt_t
    d1 = (math.log(spot / strike) + (r + 0.5 * sigma * sigma) * tte) / sig_sqrt_t
    d2 = d1 - sig_sqrt_t
    pdf_d1 = _norm_pdf(d1)
    disc = math.exp(-r * tte)

    if opt_right == "CALL":
        delta = _norm_cdf(d1)
        theta_annual = -(spot * pdf_d1 * sigma) / (2.0 * sqrt_t) - r * strike * disc * _norm_cdf(d2)
    else:
        delta = _norm_cdf(d1) - 1.0
        theta_annual = -(spot * pdf_d1 * sigma) / (2.0 * sqrt_t) + r * strike * disc * _norm_cdf(-d2)

    gamma = pdf_d1 / (spot * sig_sqrt_t)
    theta_day = theta_annual / 365.25
    vega_pct = (spot * pdf_d1 * sqrt_t) / 100.0

    def _safe_round(val: float) -> float | None:
        return round(float(val), 4) if math.isfinite(val) else None

    return {
        "delta": _safe_round(delta),
        "gamma": _safe_round(gamma),
        "theta": _safe_round(theta_day),
        "vega": _safe_round(vega_pct),
        "iv": _safe_round(sigma),
    }


# ---------------------------------------------------------------------------
# Alpaca Historical Provider Implementation
# ---------------------------------------------------------------------------


def _alpaca_request_json(
    url: str,
    api_key: str,
    api_secret: str,
    *,
    backoff_429_s: float,
    logger: logging.Logger,
    max_attempts: int = 4,
) -> dict[str, Any]:
    headers = {
        "APCA-API-KEY-ID": api_key,
        "APCA-API-SECRET-KEY": api_secret,
        "Accept": "application/json",
    }
    last_err: Exception | None = None
    for attempt in range(max(1, max_attempts)):
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=25.0) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")[:300]
            if exc.code == 429 and attempt < max_attempts - 1:
                retry_hdr = exc.headers.get("Retry-After") if exc.headers else None
                wait_s = None
                if retry_hdr:
                    try:
                        wait_s = max(1.0, float(str(retry_hdr).strip()))
                    except (TypeError, ValueError):
                        wait_s = None
                if wait_s is None:
                    wait_s = max(5.0, float(backoff_429_s or 20.0))
                logger.warning(
                    "ALPACA_HTTP_429_BACKOFF attempt=%d sleep_s=%.1f url=%s",
                    attempt + 1,
                    wait_s,
                    url.split("?")[0],
                )
                time.sleep(wait_s)
                continue
            if exc.code in {500, 502, 503, 504} and attempt < max_attempts - 1:
                sleep_s = min(10.0, 1.5 * (2**attempt))
                logger.warning(
                    "ALPACA_HTTP_TRANSIENT code=%d attempt=%d sleep_s=%.1f",
                    exc.code,
                    attempt + 1,
                    sleep_s,
                )
                time.sleep(sleep_s)
                continue
            last_err = RuntimeError(f"Alpaca HTTP {exc.code}: {err_body}")
            break
        except Exception as exc:
            last_err = exc
            if attempt < max_attempts - 1:
                time.sleep(min(5.0, 1.0 * (attempt + 1)))
                continue
            break
    raise RuntimeError(f"Alpaca request failed ({url.split('?')[0]}): {last_err}")


def fetch_equity_bars_alpaca(
    symbol: str,
    start_utc: datetime,
    end_utc: datetime,
    api_key: str,
    api_secret: str,
    *,
    feed: str,
    pacing_s: float,
    backoff_429_s: float,
    logger: logging.Logger,
) -> dict[datetime, dict[str, float]]:
    """Fetch 1-minute historical underlying bars from Alpaca Data API."""
    bars_map: dict[datetime, dict[str, float]] = {}
    base_url = f"{ALPACA_DATA_BASE_URL}/v2/stocks/bars"
    page_token: str | None = None

    while True:
        params: dict[str, Any] = {
            "symbols": symbol,
            "timeframe": "1Min",
            "start": as_utc(start_utc).isoformat().replace("+00:00", "Z"),
            "end": (as_utc(end_utc) + MINUTE).isoformat().replace("+00:00", "Z"),
            "feed": feed,
            "adjustment": "raw",
            "limit": "10000",
            "sort": "asc",
        }
        if page_token:
            params["page_token"] = page_token
        url = f"{base_url}?{urllib.parse.urlencode(params)}"
        data = _alpaca_request_json(
            url, api_key, api_secret, backoff_429_s=backoff_429_s, logger=logger
        )
        raw_bars = (data.get("bars") or {}).get(symbol) or []
        for b in raw_bars:
            if not isinstance(b, dict):
                continue
            ts = _opt_parse_utc(b.get("t") or b.get("timestamp"))
            c_val = _opt_safe_float(b.get("c") if b.get("c") is not None else b.get("close"), None)
            if ts is None or c_val is None or c_val <= 0:
                continue
            mk = minute_utc(ts)
            bars_map[mk] = {
                "o": _opt_safe_float(b.get("o"), c_val) or c_val,
                "h": _opt_safe_float(b.get("h"), c_val) or c_val,
                "l": _opt_safe_float(b.get("l"), c_val) or c_val,
                "c": float(c_val),
                "v": _opt_safe_float(b.get("v"), 0.0) or 0.0,
                "vw": _opt_safe_float(b.get("vw"), c_val) or c_val,
            }
        page_token = data.get("next_page_token")
        if not page_token:
            break
        if pacing_s > 0:
            time.sleep(pacing_s)

    return bars_map


def discover_contracts_alpaca(
    symbol: str,
    trade_day: date,
    target_expiry: date,
    right: str,
    day_min_spot: float,
    day_max_spot: float,
    max_strikes: int,
    api_key: str,
    api_secret: str,
    *,
    paper: bool,
    pacing_s: float,
    backoff_429_s: float,
    logger: logging.Logger,
) -> tuple[str | None, list[dict[str, Any]]]:
    """Discover historical active or expired option contracts from Alpaca /v2/options/contracts."""
    trading_base = ALPACA_PAPER_TRADING_URL if paper else ALPACA_LIVE_TRADING_URL
    url_base = f"{trading_base}/v2/options/contracts"
    right_lower = "put" if right.upper() == "PUT" else "call"
    today_et = datetime.now(MARKET_TZ).date()

    statuses = ["inactive", "active"] if target_expiry < today_et else ["active", "inactive"]
    exp_gte = (target_expiry - timedelta(days=2)).isoformat()
    exp_lte = (target_expiry + timedelta(days=3)).isoformat()

    def _query_contracts(status: str, use_strike_bounds: bool) -> list[dict[str, Any]]:
        collected: list[dict[str, Any]] = []
        page_token: str | None = None
        while True:
            params: dict[str, Any] = {
                "underlying_symbols": symbol,
                "status": status,
                "type": right_lower,
                "expiration_date_gte": exp_gte,
                "expiration_date_lte": exp_lte,
                "limit": "1000",
            }
            if use_strike_bounds and day_min_spot > 0 and day_max_spot > 0:
                params["strike_price_gte"] = f"{max(0.5, day_min_spot * 0.80):.2f}"
                params["strike_price_lte"] = f"{day_max_spot * 1.20:.2f}"
            if page_token:
                params["page_token"] = page_token
            url = f"{url_base}?{urllib.parse.urlencode(params)}"
            data = _alpaca_request_json(
                url, api_key, api_secret, backoff_429_s=backoff_429_s, logger=logger
            )
            items = data.get("option_contracts") or []
            if isinstance(items, list):
                collected.extend(items)
            page_token = data.get("next_page_token")
            if not page_token:
                break
            if pacing_s > 0:
                time.sleep(pacing_s)
        return collected

    raw_contracts: list[dict[str, Any]] = []
    for st in statuses:
        try:
            found = _query_contracts(st, use_strike_bounds=True)
            if found:
                raw_contracts.extend(found)
                break
        except Exception as exc:
            logger.debug(
                "ALPACA_CONTRACTS_QUERY_RETRY symbol=%s day=%s status=%s detail=%s",
                symbol,
                trade_day.isoformat(),
                st,
                exc,
            )

    if not raw_contracts:
        for st in statuses:
            try:
                found = _query_contracts(st, use_strike_bounds=False)
                if found:
                    raw_contracts.extend(found)
                    break
            except Exception as exc:
                logger.warning(
                    "ALPACA_CONTRACTS_QUERY_ERROR symbol=%s day=%s status=%s detail=%s",
                    symbol,
                    trade_day.isoformat(),
                    st,
                    exc,
                )

    if not raw_contracts:
        return None, []

    by_expiry: dict[str, list[dict[str, Any]]] = {}
    for item in raw_contracts:
        if not isinstance(item, dict):
            continue
        con_sym = str(item.get("symbol") or "").strip().upper()
        if not con_sym:
            continue
        strike_v = _opt_safe_float(item.get("strike_price"), None)
        exp_str = str(item.get("expiration_date") or "").strip()[:10]
        if strike_v is None or not exp_str:
            is_opt, _, _, p_strike, p_exp = _parse_occ_contract(con_sym)
            if not is_opt:
                continue
            strike_v = strike_v if strike_v is not None else p_strike
            exp_str = exp_str or (p_exp or "")
        if strike_v is None or not exp_str:
            continue
        oi_raw = _opt_safe_float(item.get("open_interest"), None)
        by_expiry.setdefault(exp_str, []).append(
            {
                "contract": con_sym,
                "strike": round(float(strike_v), 4),
                "open_interest": int(oi_raw) if oi_raw is not None and oi_raw >= 0 else None,
                "expiration_date": exp_str,
            }
        )

    if not by_expiry:
        return None, []

    target_iso = target_expiry.isoformat()
    if target_iso in by_expiry:
        chosen_exp = target_iso
    else:
        dated: list[tuple[date, str]] = []
        for exp_k in by_expiry:
            try:
                dated.append((datetime.strptime(exp_k, "%Y-%m-%d").date(), exp_k))
            except ValueError:
                continue
        if not dated:
            return None, []
        dated.sort(key=lambda pair: pair[0])
        future = [pair for pair in dated if pair[0] >= target_expiry]
        if future:
            chosen_exp = future[0][1]
        else:
            chosen_exp = min(dated, key=lambda pair: abs((pair[0] - target_expiry).days))[1]

    dedup: dict[str, dict[str, Any]] = {}
    for rec in by_expiry[chosen_exp]:
        dedup[rec["contract"]] = rec
    contracts = list(dedup.values())

    mid_spot = 0.5 * (day_min_spot + day_max_spot) if (day_min_spot > 0 and day_max_spot > 0) else 0.0
    if mid_spot > 0:
        contracts.sort(key=lambda r: (abs(r["strike"] - mid_spot), r["strike"]))
        contracts = contracts[: max(4, min(80, int(max_strikes)))]
    contracts.sort(key=lambda r: r["strike"])
    return chosen_exp, contracts


def fetch_option_bars_alpaca(
    contracts: list[str],
    session_open_utc: datetime,
    session_close_utc: datetime,
    api_key: str,
    api_secret: str,
    *,
    pacing_s: float,
    backoff_429_s: float,
    logger: logging.Logger,
    chunk_size: int = 15,
) -> dict[str, dict[datetime, dict[str, float]]]:
    """Fetch 1-minute historical option bars (OHLCV + VWAP) from Alpaca Data API."""
    out: dict[str, dict[datetime, dict[str, float]]] = {c: {} for c in contracts}
    if not contracts:
        return out

    base_url = f"{ALPACA_DATA_BASE_URL}/v1beta1/options/bars"
    start_iso = as_utc(session_open_utc).isoformat().replace("+00:00", "Z")
    end_iso = (as_utc(session_close_utc) + MINUTE).isoformat().replace("+00:00", "Z")
    eff_chunk = max(1, int(chunk_size or 15))

    for idx in range(0, len(contracts), eff_chunk):
        chunk = contracts[idx : idx + eff_chunk]
        page_token: str | None = None
        while True:
            params: dict[str, Any] = {
                "symbols": ",".join(chunk),
                "timeframe": "1Min",
                "start": start_iso,
                "end": end_iso,
                "limit": "10000",
                "sort": "asc",
            }
            if page_token:
                params["page_token"] = page_token
            url = f"{base_url}?{urllib.parse.urlencode(params)}"
            try:
                data = _alpaca_request_json(
                    url, api_key, api_secret, backoff_429_s=backoff_429_s, logger=logger
                )
            except Exception as exc:
                logger.warning(
                    "ALPACA_OPTION_BARS_CHUNK_ERROR contracts=%d detail=%s",
                    len(chunk),
                    exc,
                )
                break
            for raw_sym, b_list in (data.get("bars") or {}).items():
                sym_u = str(raw_sym or "").strip().upper()
                per_min = out.setdefault(sym_u, {})
                for b in b_list or []:
                    if not isinstance(b, dict):
                        continue
                    ts = _opt_parse_utc(b.get("t") or b.get("timestamp"))
                    c_val = _opt_safe_float(
                        b.get("c") if b.get("c") is not None else b.get("close"), None
                    )
                    if ts is None or c_val is None or c_val <= 0:
                        continue
                    mk = minute_utc(ts)
                    vw_val = _opt_safe_float(b.get("vw"), None)
                    per_min[mk] = {
                        "o": _opt_safe_float(b.get("o"), c_val) or c_val,
                        "h": _opt_safe_float(b.get("h"), c_val) or c_val,
                        "l": _opt_safe_float(b.get("l"), c_val) or c_val,
                        "c": float(c_val),
                        "v": _opt_safe_float(b.get("v"), 0.0) or 0.0,
                        "vw": float(vw_val) if (vw_val is not None and vw_val > 0) else float(c_val),
                    }
            page_token = data.get("next_page_token")
            if not page_token:
                break
            if pacing_s > 0:
                time.sleep(pacing_s)
        if pacing_s > 0 and idx + eff_chunk < len(contracts):
            time.sleep(pacing_s)

    return out


# ---------------------------------------------------------------------------
# Tastytrade Historical Provider Implementation (Prod REST + DXLink Candle)
# ---------------------------------------------------------------------------


def _parse_dxlink_ohlcv_candles(
    data: Any, field_order: list[str]
) -> list[tuple[str, Any, Any, Any, Any, Any, Any, Any, Any]]:
    order = list(
        field_order
        or ("eventSymbol", "time", "open", "high", "low", "close", "volume", "vwap", "eventFlags")
    )
    out_rows: list[tuple[str, Any, Any, Any, Any, Any, Any, Any, Any]] = []

    def _extract_dict(obj: Any):
        if not isinstance(obj, dict):
            return None
        ev_sym = obj.get("eventSymbol") or obj.get("symbol")
        raw_time = obj.get("time")
        if ev_sym is None or raw_time is None:
            return None
        return (
            str(ev_sym),
            raw_time,
            obj.get("open"),
            obj.get("high"),
            obj.get("low"),
            obj.get("close"),
            obj.get("volume"),
            obj.get("vwap"),
            obj.get("eventFlags", 0),
        )

    def _extract_row(vals: Any):
        if not isinstance(vals, (list, tuple)) or len(vals) < len(order):
            return None
        return _extract_dict({f: vals[i] for i, f in enumerate(order)})

    if not isinstance(data, list):
        return out_rows
    if data and all(isinstance(item, dict) for item in data):
        for item in data:
            if str(item.get("eventType") or "Candle") == "Candle":
                rec = _extract_dict(item)
                if rec:
                    out_rows.append(rec)
        return out_rows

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
                        rec = _extract_row(sub)
                        if rec:
                            out_rows.append(rec)
                elif isinstance(chunk[0], dict):
                    for sub in chunk:
                        rec = _extract_dict(sub)
                        if rec:
                            out_rows.append(rec)
                else:
                    step = len(order)
                    if step > 0:
                        for pos in range(0, len(chunk) - step + 1, step):
                            rec = _extract_row(chunk[pos : pos + step])
                            if rec:
                                out_rows.append(rec)
            continue
        elif isinstance(head, dict):
            if str(head.get("eventType") or "Candle") == "Candle":
                rec = _extract_dict(head)
                if rec:
                    out_rows.append(rec)
        idx += 1
    return out_rows


def fetch_dxlink_1m_bars_tastytrade(
    tt_client: TastytradeClient,
    symbol_items: list[tuple[str, str, datetime, datetime]],
    *,
    pacing_s: float,
    logger: logging.Logger,
    chunk_size: int = 15,
    idle_timeout: float = 1.8,
    overall_timeout: float = 20.0,
) -> dict[str, dict[datetime, dict[str, float]]]:
    """Fetch detailed 1-minute OHLCV+VWAP bars via Tastytrade Prod DXLink Candle{=1m}.

    Args:
        symbol_items: list of (canonical_symbol, dxlink_symbol, start_utc, end_utc).
    """
    import aiohttp  # type: ignore

    out: dict[str, dict[datetime, dict[str, float]]] = {sym: {} for sym, _, _, _ in symbol_items}
    if not symbol_items:
        return out

    dxlink_url, quote_token = tt_client._get_quote_token()
    eff_chunk = max(1, int(chunk_size or 15))
    chunks = [symbol_items[i : i + eff_chunk] for i in range(0, len(symbol_items), eff_chunk)]

    async def _run_all() -> None:
        timeout = aiohttp.ClientTimeout(total=max(10.0, overall_timeout + 5.0), connect=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            for c_idx, chunk in enumerate(chunks):
                dx_to_meta = {
                    dx.upper(): (sym_u, minute_utc(as_utc(s_dt)), minute_utc(as_utc(e_dt)))
                    for sym_u, dx, s_dt, e_dt in chunk
                }
                sub_adds = [
                    {
                        "type": "Candle",
                        "symbol": f"{dx}{{=1m}}",
                        "fromTime": int(minute_utc(as_utc(s_dt)).timestamp() * 1000),
                    }
                    for _, dx, s_dt, _ in chunk
                ]
                target_dx = set(dx_to_meta.keys())
                completed_dx: set[str] = set()
                field_order = [
                    "eventSymbol",
                    "time",
                    "open",
                    "high",
                    "low",
                    "close",
                    "volume",
                    "vwap",
                    "eventFlags",
                ]
                deadline = time.monotonic() + float(overall_timeout)
                last_activity = time.monotonic()
                try:
                    async with session.ws_connect(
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
                            wait_for = min(idle_timeout, max(0.05, deadline - time.monotonic()))
                            try:
                                msg = await ws.receive(timeout=wait_for)
                            except asyncio.TimeoutError:
                                if subscribed and (time.monotonic() - last_activity) >= idle_timeout:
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
                            for line in msg.data.splitlines():
                                if not line.strip():
                                    continue
                                try:
                                    frame = json.loads(line)
                                except json.JSONDecodeError:
                                    continue
                                if not isinstance(frame, dict):
                                    continue
                                ftype = str(frame.get("type") or "").upper()
                                if ftype == "AUTH_STATE":
                                    st = str(frame.get("state") or "").upper()
                                    if st == "UNAUTHORIZED":
                                        await ws.send_json(
                                            {"type": "AUTH", "channel": 0, "token": quote_token}
                                        )
                                    elif st == "AUTHORIZED" and not channel_opened:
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
                                            "acceptEventFields": {"Candle": field_order},
                                        }
                                    )
                                    await ws.send_json(
                                        {
                                            "type": "FEED_SUBSCRIPTION",
                                            "channel": 1,
                                            "add": sub_adds,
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
                                elif ftype == "FEED_DATA" and frame.get("channel") == 1:
                                    last_activity = time.monotonic()
                                    for (
                                        raw_sym,
                                        raw_time,
                                        raw_open,
                                        raw_high,
                                        raw_low,
                                        raw_close,
                                        raw_vol,
                                        raw_vwap,
                                        raw_flags,
                                    ) in _parse_dxlink_ohlcv_candles(
                                        frame.get("data"), field_order
                                    ):
                                        base_dx = (
                                            str(raw_sym or "").split("{", 1)[0].strip().upper()
                                        )
                                        meta = dx_to_meta.get(base_dx)
                                        if meta is None:
                                            continue
                                        sym_u, s_min, e_min = meta
                                        try:
                                            flags = (
                                                int(raw_flags or 0)
                                                if not isinstance(raw_flags, bool)
                                                else 0
                                            )
                                        except (TypeError, ValueError):
                                            flags = 0
                                        if not (flags & 0x02):
                                            c_p = _opt_safe_float(raw_close, None)
                                            epoch_ms = _opt_safe_float(raw_time, None)
                                            if (
                                                c_p is not None
                                                and c_p > 0
                                                and epoch_ms is not None
                                                and epoch_ms > 0
                                            ):
                                                try:
                                                    mk = minute_utc(
                                                        datetime.fromtimestamp(
                                                            epoch_ms / 1000.0, UTC
                                                        )
                                                    )
                                                    if s_min <= mk <= e_min:
                                                        vw_p = _opt_safe_float(raw_vwap, None)
                                                        out[sym_u][mk] = {
                                                            "o": _opt_safe_float(raw_open, c_p) or c_p,
                                                            "h": _opt_safe_float(raw_high, c_p) or c_p,
                                                            "l": _opt_safe_float(raw_low, c_p) or c_p,
                                                            "c": float(c_p),
                                                            "v": _opt_safe_float(raw_vol, 0.0) or 0.0,
                                                            "vw": (
                                                                float(vw_p)
                                                                if (vw_p is not None and vw_p > 0)
                                                                else float(c_p)
                                                            ),
                                                        }
                                                except (ValueError, OverflowError, OSError):
                                                    pass
                                        if flags & 0x18:
                                            completed_dx.add(base_dx)
                                    if completed_dx >= target_dx:
                                        break
                except Exception as exc:
                    logger.warning(
                        "TASTYTRADE_DXLINK_CHUNK_ERROR chunk=%d/%d detail=%s",
                        c_idx + 1,
                        len(chunks),
                        exc,
                    )
                if pacing_s > 0 and c_idx < len(chunks) - 1:
                    await asyncio.sleep(pacing_s)

    asyncio.run(_run_all())
    return out


def _infer_strike_step_from_nested(nested: dict[str, Any], spot_ref: float) -> float:
    """Infer typical adjacent strike increment near spot_ref from Tastytrade's active nested chain."""
    expirations = (nested or {}).get("expirations") or []
    diffs: list[float] = []
    for exp_item in expirations[:6]:
        strikes = sorted(
            {
                s
                for st in (exp_item.get("strikes") or [])
                if isinstance(st, dict)
                and (s := _opt_safe_float(st.get("strike-price"), None)) is not None
                and s > 0
            }
        )
        near = [s for s in strikes if spot_ref <= 0 or (0.85 * spot_ref <= s <= 1.15 * spot_ref)]
        src = near if len(near) >= 4 else strikes
        for a, b in zip(src, src[1:]):
            d = round(b - a, 4)
            if d > 0:
                diffs.append(d)
    if diffs:
        diffs.sort()
        return diffs[len(diffs) // 2]
    if spot_ref < 25:
        return 0.5
    if spot_ref < 100:
        return 1.0
    if spot_ref < 250:
        return 2.5
    return 5.0


def _build_occ_symbol(underlying: str, expiry: date, right: str, strike: float) -> str:
    yy_mm_dd = expiry.strftime("%y%m%d")
    cp = "P" if right.upper() == "PUT" else "C"
    strike_int = int(round(float(strike) * 1000.0))
    return f"{underlying.upper()}{yy_mm_dd}{cp}{strike_int:08d}"


def discover_contracts_tastytrade(
    tt_client: TastytradeClient,
    symbol: str,
    trade_day: date,
    target_expiry: date,
    right: str,
    day_min_spot: float,
    day_max_spot: float,
    max_strikes: int,
    logger: logging.Logger,
) -> tuple[str | None, list[dict[str, Any]], str]:
    """Discover contracts via Tastytrade nested chain, expired instruments REST, or strike-grid fallback."""
    target_right = "PUT" if right.upper() == "PUT" else "CALL"
    sym_key = "call" if target_right == "CALL" else "put"
    stream_key = "call-streamer-symbol" if target_right == "CALL" else "put-streamer-symbol"
    mid_spot = 0.5 * (day_min_spot + day_max_spot) if (day_min_spot > 0 and day_max_spot > 0) else 0.0

    nested: dict[str, Any] = {}
    try:
        nested = tt_client.get_option_chain_nested(symbol) or {}
    except Exception as exc:
        logger.warning(
            "TASTYTRADE_NESTED_CHAIN_ERROR symbol=%s detail=%s",
            symbol,
            exc,
        )

    expirations = nested.get("expirations") or []
    matched_exp_item = None
    matched_exp_str = None
    exp_lo = target_expiry - timedelta(days=2)
    exp_hi = target_expiry + timedelta(days=3)

    dated_exps: list[tuple[date, str, dict[str, Any]]] = []
    for exp_item in expirations:
        if not isinstance(exp_item, dict):
            continue
        ed_str = str(exp_item.get("expiration-date") or "").strip()[:10]
        try:
            ed = datetime.strptime(ed_str, "%Y-%m-%d").date()
        except ValueError:
            continue
        if exp_lo <= ed <= exp_hi:
            dated_exps.append((ed, ed_str, exp_item))

    if dated_exps:
        exact = [t for t in dated_exps if t[0] == target_expiry]
        if exact:
            _, matched_exp_str, matched_exp_item = exact[0]
        else:
            future = sorted([t for t in dated_exps if t[0] >= target_expiry], key=lambda x: x[0])
            if future:
                _, matched_exp_str, matched_exp_item = future[0]
            else:
                _, matched_exp_str, matched_exp_item = min(
                    dated_exps, key=lambda x: abs((x[0] - target_expiry).days)
                )

    if matched_exp_item is not None and matched_exp_str:
        rows: list[dict[str, Any]] = []
        for st in matched_exp_item.get("strikes") or []:
            if not isinstance(st, dict):
                continue
            sp = _opt_safe_float(st.get("strike-price"), None)
            raw_sym = st.get(sym_key)
            if sp is None or not raw_sym:
                continue
            compact = _from_tastytrade_occ(raw_sym).upper()
            raw_stream = str(st.get(stream_key) or "").strip() or _to_dxlink_option_symbol(compact)
            rows.append(
                {
                    "contract": compact,
                    "strike": round(float(sp), 4),
                    "streamer_symbol": raw_stream,
                    "open_interest": None,
                    "expiration_date": matched_exp_str,
                }
            )
        if rows:
            if mid_spot > 0:
                rows.sort(key=lambda r: (abs(r["strike"] - mid_spot), r["strike"]))
                rows = rows[: max(4, min(80, int(max_strikes)))]
            rows.sort(key=lambda r: r["strike"])
            return matched_exp_str, rows, "nested_chain"

    # Path 2: Expired option instruments via Tastytrade REST /instruments/equity-options
    try:
        resp = tt_client._request_json(
            "GET",
            "/instruments/equity-options",
            env="prod",
            query={
                "underlying-symbol": symbol,
                "expiration-date": target_expiry.isoformat(),
                "option-type": "P" if target_right == "PUT" else "C",
                "active": "false",
            },
        )
        items = tt_client._extract_items(resp)
        rows = []
        for item in items:
            if not isinstance(item, dict):
                continue
            raw_sym = item.get("symbol")
            sp = _opt_safe_float(item.get("strike-price"), None)
            if not raw_sym or sp is None:
                continue
            compact = _from_tastytrade_occ(raw_sym).upper()
            raw_stream = str(item.get("streamer-symbol") or "").strip() or _to_dxlink_option_symbol(compact)
            rows.append(
                {
                    "contract": compact,
                    "strike": round(float(sp), 4),
                    "streamer_symbol": raw_stream,
                    "open_interest": None,
                    "expiration_date": target_expiry.isoformat(),
                }
            )
        if rows:
            if mid_spot > 0:
                rows.sort(key=lambda r: (abs(r["strike"] - mid_spot), r["strike"]))
                rows = rows[: max(4, min(80, int(max_strikes)))]
            rows.sort(key=lambda r: r["strike"])
            return target_expiry.isoformat(), rows, "instruments_rest"
    except Exception as exc:
        logger.debug(
            "TASTYTRADE_EXPIRED_INSTRUMENTS_FALLBACK symbol=%s exp=%s detail=%s",
            symbol,
            target_expiry.isoformat(),
            exc,
        )

    # Path 3: Synthesize standard strike grid around spot for DXLink historical candle lookup
    if mid_spot <= 0:
        return None, [], "no_spot"
    step = _infer_strike_step_from_nested(nested, mid_spot)
    center = round(mid_spot / step) * step
    half_n = max(4, min(40, int(max_strikes) // 2))
    strikes = sorted(
        {
            round(center + k * step, 4)
            for k in range(-half_n, half_n + 1)
            if center + k * step > 0
        }
    )
    rows = []
    for sp in strikes[: max(4, min(80, int(max_strikes)))]:
        compact = _build_occ_symbol(symbol, target_expiry, target_right, sp)
        rows.append(
            {
                "contract": compact,
                "strike": sp,
                "streamer_symbol": _to_dxlink_option_symbol(compact),
                "open_interest": None,
                "expiration_date": target_expiry.isoformat(),
            }
        )
    logger.info(
        "TASTYTRADE_SYNTHETIC_GRID symbol=%s day=%s exp=%s step=%.2f strikes=%d",
        symbol,
        trade_day.isoformat(),
        target_expiry.isoformat(),
        step,
        len(rows),
    )
    return target_expiry.isoformat(), rows, "dxlink_strike_grid"


# ---------------------------------------------------------------------------
# Snapshot Builder & Disk Writer (100% compatible with multiStreamRSI.py)
# ---------------------------------------------------------------------------


def build_snapshot_filename(
    chain_provider: str,
    symbol: str,
    signal_tag: str,
    rsi_val: float | None,
    ts_utc: datetime,
    right: str,
    expiry_str: str,
) -> str:
    """Build filename matching lib.multistream.chain_utils regex parsers."""
    safe_sym = "".join(c if c.isalnum() or c in "-_." else "_" for c in str(symbol).upper())
    prov_tag = f"HIST_{str(chain_provider or 'UNKNOWN').strip().upper()}"
    ts_disp = as_display_tz(ts_utc)
    tz_lbl = "".join(c for c in display_tz_abbr(ts_disp) if c.isalnum()) or "TZ"
    stamp = f"{ts_disp.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
    rsi_tag = f"{float(rsi_val):.2f}" if rsi_val is not None else "na"
    sig_u = str(signal_tag or "HOLD_1M").strip().upper()
    digest_key = f"{prov_tag}|{safe_sym}|{right.upper()}|{expiry_str}|{sig_u}|{as_utc(ts_utc).isoformat()}"
    hex6 = hashlib.sha1(digest_key.encode("utf-8")).hexdigest()[:6]
    return f"optionchain-{prov_tag}-{safe_sym}-{sig_u}-rsi{rsi_tag}-{stamp}-{hex6}.json"


def build_chain_snapshot_payload(
    *,
    symbol: str,
    chain_provider: str,
    expiry_str: str,
    right: str,
    ts_utc: datetime,
    spot_price: float,
    contracts: list[dict[str, Any]],
    option_bars_by_contract: dict[str, dict[datetime, dict[str, float]]],
    carry_forward: bool,
    include_greeks: bool,
    risk_free_rate: float,
) -> dict[str, Any]:
    """Assemble an option-chain JSON payload matching get_pruned_option_chain_tastytrade()."""
    right_u = "PUT" if right.upper() == "PUT" else "CALL"
    ts_min = minute_utc(as_utc(ts_utc))
    rows: list[dict[str, Any]] = []

    for rec in contracts:
        con_sym = rec["contract"]
        strike_v = float(rec["strike"])
        con_bars = option_bars_by_contract.get(con_sym) or {}

        bar = con_bars.get(ts_min)
        if bar is None and carry_forward and con_bars:
            prior_mins = [mk for mk in con_bars if mk <= ts_min]
            if prior_mins:
                bar = con_bars[max(prior_mins)]

        if bar is None:
            continue

        last_val = round(float(bar["c"]), 4)
        vw_raw = bar.get("vw")
        mid_val = round(float(vw_raw), 4) if (vw_raw is not None and vw_raw > 0) else last_val
        cum_vol = int(
            round(sum(float(b.get("v") or 0.0) for mk, b in con_bars.items() if mk <= ts_min))
        )

        if include_greeks:
            greeks = compute_black_scholes_greeks(
                spot=spot_price,
                strike=strike_v,
                option_price=mid_val,
                ts_utc=ts_min,
                expiry_date_str=expiry_str,
                right=right_u,
                risk_free_rate=risk_free_rate,
            )
        else:
            greeks = {
                "delta": None,
                "gamma": None,
                "theta": None,
                "vega": None,
                "iv": None,
            }

        rows.append(
            {
                "contract": con_sym,
                "strike": strike_v,
                "bid": None,
                "ask": None,
                "mid": mid_val,
                "spread_pct": None,
                "last_price": last_val,
                "delta": greeks["delta"],
                "gamma": greeks["gamma"],
                "theta": greeks["theta"],
                "vega": greeks["vega"],
                "iv": greeks["iv"],
                "volume": cum_vol,
                "open_interest": rec.get("open_interest"),
                "distance_from_spot": round(abs(strike_v - spot_price), 4),
            }
        )

    rows.sort(key=lambda r: r["strike"])

    return {
        "underlying": symbol.upper(),
        "provider": chain_provider.lower(),
        "expiration_date": expiry_str,
        "option_type": right_u.lower(),
        "timestamp": format_display_ts(ts_min, "%Y-%m-%d %H:%M:%S %Z"),
        "utc_timestamp": ts_min.isoformat(),
        "spot_ask_price": round(float(spot_price), 4),
        "historical": True,
        "chain_snapshot": rows,
    }


# ---------------------------------------------------------------------------
# RSI Replay & Snapshot Timestamp Selection
# ---------------------------------------------------------------------------


def compute_rsi_timeline(
    symbol: str,
    provider_label: str,
    equity_bars: dict[datetime, dict[str, float]],
    target_start_day: date,
) -> dict[datetime, dict[str, Any]]:
    """Replay historical 1m bars through multiStreamRSI's SessionRSI with cross-session warmup."""
    null_logger = logging.getLogger(f"rsi.hist.{provider_label}.{symbol}")
    null_logger.setLevel(logging.WARNING)
    rsi_calc = SessionRSI(
        symbol=symbol,
        provider=provider_label,
        cross_session=True,
        logger=null_logger,
    )
    timeline: dict[datetime, dict[str, Any]] = {}
    for mk in sorted(equity_bars.keys()):
        bar_data = equity_bars[mk]
        close_px = float(bar_data["c"])
        day_et = mk.astimezone(MARKET_TZ).date()
        is_warmup = day_et < target_start_day
        try:
            obs = rsi_calc.process_bar(
                Bar(timestamp=mk, close=close_px),
                source="HIST_BACKFILL",
                warmup=is_warmup,
            )
        except Exception:
            continue
        if not is_warmup:
            metrics = rsi_calc._last_metrics or {}
            rsi_val = (
                obs.get("rsi")
                if isinstance(obs, dict) and obs.get("rsi") is not None
                else metrics.get("rsi")
            )
            timeline[mk] = {
                "close": close_px,
                "rsi": float(rsi_val) if rsi_val is not None else None,
            }
    return timeline


def select_snapshot_minutes(
    session_open_utc: datetime,
    session_close_utc: datetime,
    rsi_timeline: dict[datetime, dict[str, Any]],
    *,
    mode: str,
    interval_minutes: int,
    cooldown_seconds: float,
) -> list[tuple[datetime, str, float | None, float]]:
    """Select [(ts_utc, signal_tag, rsi_val, spot_price), ...] to emit for one trading session."""
    selected_pts: list[tuple[datetime, str, float | None, float]] = []
    open_min = minute_utc(as_utc(session_open_utc))
    close_min = minute_utc(as_utc(session_close_utc))
    interval = max(1, int(interval_minutes or 5))
    last_rsi_emit: dict[str, datetime] = {}

    session_mins = sorted(
        mk for mk in rsi_timeline.keys() if open_min <= mk < close_min
    )
    for mk in session_mins:
        info = rsi_timeline[mk]
        spot = float(info["close"])
        rsi_val = info.get("rsi")
        sig = rsi_signal(rsi_val) if rsi_val is not None else None
        mins_since_open = int((mk - open_min).total_seconds() // 60)
        on_interval = (mins_since_open % interval) == 0

        if mode == "rsi":
            if sig is None:
                continue
            prev_ts = last_rsi_emit.get(sig)
            if prev_ts is not None and (mk - prev_ts).total_seconds() < cooldown_seconds:
                continue
            last_rsi_emit[sig] = mk
            selected_pts.append((mk, sig.upper(), rsi_val, spot))
        elif mode == "interval":
            if not on_interval:
                continue
            tag = sig.upper() if sig is not None else "HOLD_1M"
            selected_pts.append((mk, tag, rsi_val, spot))
        else:
            # hybrid: emit on every interval boundary AND on RSI trigger minutes (with cooldown)
            emit_rsi_trigger = False
            if sig is not None:
                prev_ts = last_rsi_emit.get(sig)
                if prev_ts is None or (mk - prev_ts).total_seconds() >= cooldown_seconds:
                    emit_rsi_trigger = True
                    last_rsi_emit[sig] = mk
            if emit_rsi_trigger:
                selected_pts.append((mk, sig.upper(), rsi_val, spot))
            elif on_interval:
                tag = sig.upper() if sig is not None else "HOLD_1M"
                selected_pts.append((mk, tag, rsi_val, spot))

    return selected_pts


# ---------------------------------------------------------------------------
# Main Collection Orchestrator
# ---------------------------------------------------------------------------


def collect_historical_optionchains(
    *,
    symbols: list[str],
    start_day: date,
    end_day: date,
    keys: dict[str, str],
    output_dir: Path,
    mode: str,
    interval_minutes: int,
    cooldown_seconds: float,
    rights: list[str],
    max_strikes: int,
    dte_fridays: int,
    fixed_expiration: date | None,
    include_greeks: bool,
    risk_free_rate: float,
    carry_forward: bool,
    overwrite: bool,
    dry_run: bool,
    logger: logging.Logger,
) -> dict[str, int]:
    chain_provider = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
    if chain_provider not in {"alpaca", "tastytrade"}:
        raise ValueError(
            f"Unsupported [option_trading] optionchainprovider={chain_provider!r} (expected alpaca or tastytrade)"
        )

    pacing_s = float(_cfg.OPTION_CHAIN_PACING_SECONDS)
    backoff_429_s = float(_cfg.OPTION_CHAIN_429_BACKOFF_SECONDS)
    feed_str = "sip" if str(_cfg.FEED).lower().endswith("sip") else "iex"

    trading_days = list_trading_days(start_day, end_day)
    if not trading_days:
        logger.warning(
            "NO_TRADING_DAYS_IN_RANGE start=%s end=%s",
            start_day.isoformat(),
            end_day.isoformat(),
        )
        return {"written": 0, "skipped_existing": 0, "empty_chains": 0, "errors": 0}

    warmup_days = find_prior_trading_days(start_day, _cfg.RSI_WARMUP_SESSIONS)
    first_fetch_day = warmup_days[0][0] if warmup_days else trading_days[0][0]
    if str(_cfg.RSI_SESSION_MODE or "regular").strip().lower() == "extended":
        ext_b = extended_bounds(first_fetch_day)
        fetch_start_utc = ext_b[0] if ext_b is not None else (
            warmup_days[0][1] if warmup_days else trading_days[0][1]
        )
    else:
        fetch_start_utc = warmup_days[0][1] if warmup_days else trading_days[0][1]
    fetch_end_utc = trading_days[-1][2]

    logger.info(
        "HISTORICAL_COLLECTION_PLAN provider=%s symbols=%s trading_days=%d range=%s..%s "
        "warmup_days=%d mode=%s interval_m=%d rights=%s max_strikes=%d include_greeks=%s "
        "pacing_s=%.2f backoff_429_s=%.1f output_dir=%s dry_run=%s",
        chain_provider,
        symbols,
        len(trading_days),
        trading_days[0][0].isoformat(),
        trading_days[-1][0].isoformat(),
        len(warmup_days),
        mode,
        interval_minutes,
        rights,
        max_strikes,
        include_greeks,
        pacing_s,
        backoff_429_s,
        output_dir,
        dry_run,
    )

    if dry_run:
        return {"written": 0, "skipped_existing": 0, "empty_chains": 0, "errors": 0}

    tt_client: TastytradeClient | None = None
    if chain_provider == "tastytrade":
        tt_client = _build_tastytrade_quote_client(keys)
        if tt_client is None:
            raise ValueError(
                "Missing Tastytrade Prod credentials ([tastytrade_api] prod_client_secret / prod_refresh_token) "
                "required for [option_trading] optionchainprovider = tastytrade"
            )
    else:
        if not keys.get("alpaca_key") or not keys.get("alpaca_secret"):
            raise ValueError(
                "Missing Alpaca credentials ([alpaca_api] credentials or ALPACA_API_KEY/ALPACA_SECRET_KEY) "
                "required for [option_trading] optionchainprovider = alpaca"
            )

    output_dir.mkdir(parents=True, exist_ok=True)
    stats = {"written": 0, "skipped_existing": 0, "empty_chains": 0, "errors": 0}

    for symbol in symbols:
        logger.info(
            "SYMBOL_START provider=%s symbol=%s fetch_window=%s..%s",
            chain_provider,
            symbol,
            fetch_start_utc.isoformat(),
            fetch_end_utc.isoformat(),
        )
        try:
            if chain_provider == "alpaca":
                equity_bars = fetch_equity_bars_alpaca(
                    symbol,
                    fetch_start_utc,
                    fetch_end_utc,
                    keys["alpaca_key"],
                    keys["alpaca_secret"],
                    feed=feed_str,
                    pacing_s=pacing_s,
                    backoff_429_s=backoff_429_s,
                    logger=logger,
                )
            else:
                assert tt_client is not None
                eq_map = fetch_dxlink_1m_bars_tastytrade(
                    tt_client,
                    [(symbol, symbol, fetch_start_utc, fetch_end_utc)],
                    pacing_s=pacing_s,
                    logger=logger,
                )
                equity_bars = eq_map.get(symbol, {})
        except Exception as exc:
            stats["errors"] += 1
            logger.error(
                "EQUITY_BARS_FETCH_FAILED provider=%s symbol=%s error_type=%s detail=%s",
                chain_provider,
                symbol,
                type(exc).__name__,
                exc,
            )
            continue

        if not equity_bars:
            logger.warning(
                "EQUITY_BARS_EMPTY provider=%s symbol=%s range=%s..%s",
                chain_provider,
                symbol,
                start_day.isoformat(),
                end_day.isoformat(),
            )
            continue

        rsi_timeline = compute_rsi_timeline(
            symbol=symbol,
            provider_label=f"HIST_{chain_provider.upper()}",
            equity_bars=equity_bars,
            target_start_day=start_day,
        )
        logger.info(
            "EQUITY_BARS_LOADED provider=%s symbol=%s total_bars=%d target_bars=%d",
            chain_provider,
            symbol,
            len(equity_bars),
            len(rsi_timeline),
        )

        for trade_day, sess_open_utc, sess_close_utc in trading_days:
            day_pts = select_snapshot_minutes(
                sess_open_utc,
                sess_close_utc,
                rsi_timeline,
                mode=mode,
                interval_minutes=interval_minutes,
                cooldown_seconds=cooldown_seconds,
            )
            if not day_pts:
                logger.info(
                    "SESSION_NO_SNAPSHOT_POINTS symbol=%s day=%s mode=%s",
                    symbol,
                    trade_day.isoformat(),
                    mode,
                )
                continue

            day_spots = [pt[3] for pt in day_pts if pt[3] > 0]
            day_min_spot = min(day_spots)
            day_max_spot = max(day_spots)
            target_exp = fixed_expiration or nth_fridays_away(trade_day, dte_fridays)

            for right in rights:
                try:
                    if chain_provider == "alpaca":
                        chosen_exp, contracts = discover_contracts_alpaca(
                            symbol=symbol,
                            trade_day=trade_day,
                            target_expiry=target_exp,
                            right=right,
                            day_min_spot=day_min_spot,
                            day_max_spot=day_max_spot,
                            max_strikes=max_strikes,
                            api_key=keys["alpaca_key"],
                            api_secret=keys["alpaca_secret"],
                            paper=bool(_cfg.ALPACA_PAPER),
                            pacing_s=pacing_s,
                            backoff_429_s=backoff_429_s,
                            logger=logger,
                        )
                        discovery_src = "alpaca_contracts"
                    else:
                        assert tt_client is not None
                        chosen_exp, contracts, discovery_src = discover_contracts_tastytrade(
                            tt_client=tt_client,
                            symbol=symbol,
                            trade_day=trade_day,
                            target_expiry=target_exp,
                            right=right,
                            day_min_spot=day_min_spot,
                            day_max_spot=day_max_spot,
                            max_strikes=max_strikes,
                            logger=logger,
                        )
                except Exception as exc:
                    stats["errors"] += 1
                    logger.error(
                        "CONTRACT_DISCOVERY_FAILED provider=%s symbol=%s day=%s right=%s error_type=%s detail=%s",
                        chain_provider,
                        symbol,
                        trade_day.isoformat(),
                        right,
                        type(exc).__name__,
                        exc,
                    )
                    continue

                if not chosen_exp or not contracts:
                    logger.warning(
                        "NO_CONTRACTS_FOUND provider=%s symbol=%s day=%s right=%s target_exp=%s",
                        chain_provider,
                        symbol,
                        trade_day.isoformat(),
                        right,
                        target_exp.isoformat(),
                    )
                    continue

                # Check if all target files already exist when overwrite=False
                if not overwrite:
                    pending = [
                        pt
                        for pt in day_pts
                        if not (
                            output_dir
                            / build_snapshot_filename(
                                chain_provider,
                                symbol,
                                pt[1],
                                pt[2],
                                pt[0],
                                right,
                                chosen_exp,
                            )
                        ).exists()
                    ]
                    if not pending:
                        stats["skipped_existing"] += len(day_pts)
                        logger.info(
                            "SESSION_SKIPPED_EXISTING symbol=%s day=%s right=%s exp=%s files=%d",
                            symbol,
                            trade_day.isoformat(),
                            right,
                            chosen_exp,
                            len(day_pts),
                        )
                        continue

                try:
                    if chain_provider == "alpaca":
                        opt_bars = fetch_option_bars_alpaca(
                            contracts=[c["contract"] for c in contracts],
                            session_open_utc=sess_open_utc,
                            session_close_utc=sess_close_utc,
                            api_key=keys["alpaca_key"],
                            api_secret=keys["alpaca_secret"],
                            pacing_s=pacing_s,
                            backoff_429_s=backoff_429_s,
                            logger=logger,
                        )
                    else:
                        assert tt_client is not None
                        dx_items = [
                            (
                                c["contract"],
                                c.get("streamer_symbol") or _to_dxlink_option_symbol(c["contract"]),
                                sess_open_utc,
                                sess_close_utc,
                            )
                            for c in contracts
                        ]
                        opt_bars = fetch_dxlink_1m_bars_tastytrade(
                            tt_client,
                            dx_items,
                            pacing_s=pacing_s,
                            logger=logger,
                        )
                except Exception as exc:
                    stats["errors"] += 1
                    logger.error(
                        "OPTION_BARS_FETCH_FAILED provider=%s symbol=%s day=%s right=%s exp=%s error_type=%s detail=%s",
                        chain_provider,
                        symbol,
                        trade_day.isoformat(),
                        right,
                        chosen_exp,
                        type(exc).__name__,
                        exc,
                    )
                    continue

                contracts_with_bars = sum(1 for v in opt_bars.values() if v)
                day_written = 0
                day_skipped = 0
                day_empty = 0

                for ts_utc, sig_tag, rsi_val, spot_px in day_pts:
                    filename = build_snapshot_filename(
                        chain_provider,
                        symbol,
                        sig_tag,
                        rsi_val,
                        ts_utc,
                        right,
                        chosen_exp,
                    )
                    out_path = output_dir / filename
                    if out_path.exists() and not overwrite:
                        day_skipped += 1
                        stats["skipped_existing"] += 1
                        continue

                    payload = build_chain_snapshot_payload(
                        symbol=symbol,
                        chain_provider=chain_provider,
                        expiry_str=chosen_exp,
                        right=right,
                        ts_utc=ts_utc,
                        spot_price=spot_px,
                        contracts=contracts,
                        option_bars_by_contract=opt_bars,
                        carry_forward=carry_forward,
                        include_greeks=include_greeks,
                        risk_free_rate=risk_free_rate,
                    )
                    if not payload["chain_snapshot"]:
                        day_empty += 1
                        stats["empty_chains"] += 1
                        continue

                    try:
                        out_path.write_text(
                            json.dumps(payload, indent=2, default=str),
                            encoding="utf-8",
                        )
                        day_written += 1
                        stats["written"] += 1
                    except Exception as exc:
                        stats["errors"] += 1
                        logger.error(
                            "OPTION_CHAIN_WRITE_FAILED file=%s error_type=%s detail=%s",
                            out_path,
                            type(exc).__name__,
                            exc,
                        )

                logger.info(
                    "SESSION_COMPLETE provider=%s symbol=%s day=%s right=%s exp=%s discovery=%s "
                    "contracts=%d contracts_with_bars=%d written=%d skipped=%d empty=%d",
                    chain_provider,
                    symbol,
                    trade_day.isoformat(),
                    right,
                    chosen_exp,
                    discovery_src,
                    len(contracts),
                    contracts_with_bars,
                    day_written,
                    day_skipped,
                    day_empty,
                )

    return stats


# ---------------------------------------------------------------------------
# CLI Argument Parsing & Entrypoint
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="collect_historical_optionchains.py",
        description=(
            "Collect historical option-chain snapshots using multiStreamRSI.py's "
            "lib/parms.ini [option_trading] configuration and logging infrastructure."
        ),
    )
    parser.add_argument(
        "-s",
        "--symbols",
        nargs="+",
        default=None,
        help=(
            "Symbol(s) to collect (comma- or space-separated, e.g. --symbols AAPL,NVDA "
            "or --symbols AAPL NVDA). Defaults to [symbols] target_symbols in parms.ini."
        ),
    )
    parser.add_argument(
        "--date",
        default=None,
        help="Single trading date YYYY-MM-DD (shorthand for --start DATE --end DATE).",
    )
    parser.add_argument(
        "--start",
        "--start-date",
        dest="start_date",
        default=None,
        help="Start date YYYY-MM-DD (inclusive, US/Eastern NYSE trading calendar).",
    )
    parser.add_argument(
        "--end",
        "--end-date",
        dest="end_date",
        default=None,
        help="End date YYYY-MM-DD (inclusive; defaults to --start).",
    )
    parser.add_argument(
        "--ini",
        default=None,
        help="Path to parms.ini (defaults to multiStreamRSI.py standard resolution).",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default=None,
        help="Directory to write optionchain JSON files (default: <LOG_ROOT>/optionchains).",
    )
    parser.add_argument(
        "--mode",
        choices=("hybrid", "interval", "rsi"),
        default="hybrid",
        help=(
            "Snapshot schedule: 'hybrid' (every --interval-minutes PLUS RSI BUY/SELL signals), "
            "'interval' (strictly every --interval-minutes), or 'rsi' (only RSI BUY/SELL signals "
            "matching RsiOptionChainCollector). Default: hybrid."
        ),
    )
    parser.add_argument(
        "--interval-minutes",
        type=int,
        default=5,
        help="Interval in minutes for hybrid/interval modes (default: 5; use 1 for every minute).",
    )
    parser.add_argument(
        "--cooldown-seconds",
        type=float,
        default=None,
        help="Override RSI trigger cooldown seconds (default: from parms.ini [option_trading]/[option_buyer]).",
    )
    parser.add_argument(
        "--right",
        choices=("call", "put", "both"),
        default="call",
        help="Option right to collect (default: call, matching multiStreamRSI.py).",
    )
    parser.add_argument(
        "--max-strikes",
        type=int,
        default=24,
        help="Maximum strikes centered around daily spot range (4–80, default: 24).",
    )
    parser.add_argument(
        "--dte-fridays",
        type=int,
        default=3,
        help="Target expiration N Fridays away from each trade date (default: 3, matching multiStreamRSI.py).",
    )
    parser.add_argument(
        "--expiration",
        default=None,
        help="Optional fixed expiration date YYYY-MM-DD override (instead of rolling N Fridays away).",
    )
    parser.add_argument(
        "--no-greeks",
        action="store_true",
        help="Skip analytical Black-Scholes IV/Greeks even if [option_trading] chain_include_greeks = true.",
    )
    parser.add_argument(
        "--risk-free-rate",
        type=float,
        default=0.045,
        help="Annualized risk-free rate for Black-Scholes Greeks (default: 0.045).",
    )
    parser.add_argument(
        "--no-carry-forward",
        action="store_true",
        help="Only include contracts with an exact-minute trade bar (disable same-session carry-forward).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing historical optionchain JSON files instead of skipping them.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate configuration, symbols, and trading days without calling broker APIs or writing files.",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=None,
        help="Optional log level override.",
    )
    return parser.parse_args(argv)


def _normalize_cli_symbols(raw_list: list[str] | None, fallback_symbols: list[str]) -> list[str]:
    if not raw_list:
        return list(dict.fromkeys(s.strip().upper() for s in fallback_symbols if str(s).strip()))
    parsed: list[str] = []
    for token in raw_list:
        for part in str(token).split(","):
            clean = part.strip().upper()
            if clean:
                parsed.append(clean)
    return list(dict.fromkeys(parsed))


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.date:
        start_str = args.date
        end_str = args.end_date or args.date
    else:
        if not args.start_date:
            print(
                "ERROR: Specify --start YYYY-MM-DD (with optional --end YYYY-MM-DD) or --date YYYY-MM-DD.",
                file=sys.stderr,
            )
            return 2
        start_str = args.start_date
        end_str = args.end_date or args.start_date

    try:
        start_day = parse_iso_date(start_str, "start date")
        end_day = parse_iso_date(end_str, "end date")
        fixed_exp = (
            parse_iso_date(args.expiration, "expiration") if args.expiration else None
        )
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if end_day < start_day:
        print(
            f"ERROR: end date ({end_day.isoformat()}) precedes start date ({start_day.isoformat()}).",
            file=sys.stderr,
        )
        return 2

    try:
        ini_symbols, keys = load_collector_settings(ini_path=args.ini)
    except Exception as exc:
        logging.error("CONFIG_LOAD_FAILED error_type=%s detail=%s", type(exc).__name__, exc)
        return 1

    if args.log_level:
        logging.getLogger().setLevel(getattr(logging, args.log_level))

    logger = make_run_logger()
    symbols = _normalize_cli_symbols(args.symbols, ini_symbols)
    if not symbols:
        logger.error("NO_SYMBOLS_SPECIFIED pass --symbols or populate [symbols] target_symbols")
        return 2

    output_dir = (
        Path(args.output_dir).expanduser().resolve()
        if args.output_dir
        else (_cfg.LOG_ROOT / "optionchains")
    )
    if args.cooldown_seconds is not None:
        cooldown_sec = max(0.0, float(args.cooldown_seconds))
    elif _cfg.OPTION_CHAIN_RSI_COOLDOWN_SECONDS > 0:
        cooldown_sec = float(_cfg.OPTION_CHAIN_RSI_COOLDOWN_SECONDS)
    else:
        cooldown_sec = float(max(60, int(_cfg.OPTION_BUY_MAX_AGE_SECONDS)))

    rights = ["CALL", "PUT"] if args.right == "both" else [args.right.upper()]
    include_greeks = bool(_cfg.OPTION_CHAIN_INCLUDE_GREEKS) and not bool(args.no_greeks)

    try:
        stats = collect_historical_optionchains(
            symbols=symbols,
            start_day=start_day,
            end_day=end_day,
            keys=keys,
            output_dir=output_dir,
            mode=args.mode,
            interval_minutes=max(1, int(args.interval_minutes)),
            cooldown_seconds=cooldown_sec,
            rights=rights,
            max_strikes=max(4, min(80, int(args.max_strikes))),
            dte_fridays=max(1, int(args.dte_fridays)),
            fixed_expiration=fixed_exp,
            include_greeks=include_greeks,
            risk_free_rate=float(args.risk_free_rate),
            carry_forward=not bool(args.no_carry_forward),
            overwrite=bool(args.overwrite),
            dry_run=bool(args.dry_run),
            logger=logger,
        )
    except KeyboardInterrupt:
        logger.info("HISTORICAL_COLLECTION_INTERRUPTED")
        return 130
    except Exception as exc:
        logger.exception("HISTORICAL_COLLECTION_FAILED detail=%s", exc)
        return 1

    logger.info(
        "HISTORICAL_COLLECTION_DONE written=%d skipped_existing=%d empty_chains=%d errors=%d output_dir=%s",
        stats["written"],
        stats["skipped_existing"],
        stats["empty_chains"],
        stats["errors"],
        output_dir,
    )
    return 0 if stats["errors"] == 0 else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    finally:
        logging.shutdown()
