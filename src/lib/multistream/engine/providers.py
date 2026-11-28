"""Market-data provider routers and TradingView webhook receiver.

Extracted from ``multiStreamRSI.py`` (Refactor Step 7) with zero changes to
provider streaming, warmup, DXLink framing, or webhook authentication/validation.
Reads live settings dynamically from ``lib.multistream.config`` and ``time_utils``.
"""

import asyncio
import hmac
import json
import logging
import math
import queue
import time
from datetime import datetime, timedelta
from uuid import uuid4

import aiohttp
import pandas as pd
import yfinance as yf
from alpaca.common.enums import Sort
from alpaca.data.enums import Adjustment, DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.live import StockDataStream
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame
from lib.getOptionsContracts import get_pruned_option_chain

from lib.multistream import config as _cfg
from lib.multistream import time_utils as _tu
from lib.multistream.brokers import (
    TastytradeClient,
    _extract_option_chain_error_message,
    _unpack_pruned_option_chain_result,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.config import (
    TASTYTRADE_PROD_BASE_URL,
    TASTYTRADE_SANDBOX_BASE_URL,
    TASTYTRADE_USER_AGENT,
)
from lib.multistream.indicators import Bar, rsi_signal
from lib.multistream.occ_utils import positive_price
from lib.multistream.time_utils import (
    MARKET_TZ,
    MINUTE,
    UTC,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    extended_bounds,
    minute_utc,
    normalized_time,
    parse_local,
    regular_session,
    session_allowed,
    session_bounds,
)

__all__ = [
    "FatalProviderError",
    "ProviderRouter",
    "TradingviewProvider",
    "_normalize_tv_timeframe",
    "_parse_tv_bar_start",
    "_validate_tradingview_item",
    "request_json",
    "sanitize_provider_event",
    "set_providers_runtime",
    "validate_tradingview_payload",
]

_PROVIDER_LOGGER_FACTORY = None
_CONTRACT_DETAILS_EXTRACTOR = None


def set_providers_runtime(*, logger_factory=None, contract_details_extractor=None) -> None:
    """Register logger factory and contract details extractor callbacks."""
    global _PROVIDER_LOGGER_FACTORY, _CONTRACT_DETAILS_EXTRACTOR
    if logger_factory is not None:
        _PROVIDER_LOGGER_FACTORY = logger_factory
    if contract_details_extractor is not None:
        _CONTRACT_DETAILS_EXTRACTOR = contract_details_extractor


def _create_provider_logger(provider: str, symbol: str):
    if callable(_PROVIDER_LOGGER_FACTORY):
        return _PROVIDER_LOGGER_FACTORY(provider, symbol)
    return logging.getLogger(f"{provider}.{symbol}")


def _extract_contract_details_cb(contract, clean_payload=None, desired_right=None):
    if callable(_CONTRACT_DETAILS_EXTRACTOR):
        return _CONTRACT_DETAILS_EXTRACTOR(contract, clean_payload, desired_right)
    if isinstance(contract, str) and contract.strip():
        return contract.strip().upper(), None, None
    return None, None, None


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


class ProviderRouter:
    def __init__(self, provider, symbols, credentials, coordinator):
        self.provider = provider
        self.symbols = tuple(symbols)
        self.credentials = credentials
        self.coordinator = coordinator
        self.trackers = {s: coordinator.trackers[(provider, s)] for s in self.symbols}
        self.logger = _create_provider_logger(provider, "_STREAM")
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
                credentials["alpaca_key"], credentials["alpaca_secret"], feed=_cfg.FEED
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
            if needs_warmup and _cfg.RSI_WARMUP_SESSIONS > 0:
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
            feed=_cfg.FEED,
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
            prepost=(_tu.RSI_SESSION_MODE == "extended"),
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
        watermark = datetime.now(MARKET_TZ) - timedelta(seconds=_cfg.FINALIZE_GRACE_SECONDS)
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
                        "all" if _tu.RSI_SESSION_MODE == "extended" else "open"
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
        if _cfg.RSI_WARMUP_SESSIONS <= 0:
            return []
        sessions = []
        day = datetime.now(MARKET_TZ).date() - timedelta(days=1)
        # A generous scan window handles holidays and weekends.
        for _ in range(_cfg.RSI_WARMUP_SESSIONS * 5 + 10):
            if len(sessions) >= _cfg.RSI_WARMUP_SESSIONS:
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
        if _tu.RSI_SESSION_MODE == "extended":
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
                        _tu.RSI_SESSION_MODE,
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
                    f" feed={'sip' if _cfg.FEED == DataFeed.SIP else 'iex'}"
                    if self.provider == "ALPACA"
                    else ""
                )
                self.logger.info(
                    "RSI_WARMUP_DONE provider=%s%s symbol=%s mode=%s sessions=%d bars_applied=%d last_bar=%s",
                    self.provider,
                    feed_tag,
                    symbol,
                    _tu.RSI_SESSION_MODE,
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
        if _tu.RSI_SESSION_MODE == "extended":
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
            await asyncio.sleep(_cfg.YAHOO_POLL_SECONDS)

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

        eff_host = _cfg.WEBHOOK_HOST if host is None else host
        eff_port = int(_cfg.WEBHOOK_PORT if port is None else port)
        if not _cfg.WEBHOOK_TOKEN and eff_host not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("Set WEBHOOK_TOKEN before binding a non-loopback host")
        self.provider = "TRADINGVIEW"
        self.symbols = set(symbols)
        self.coordinator = coordinator
        self.host, self.port = eff_host, eff_port
        self.credentials = dict(credentials or {})
        self.option_client = option_client
        self.option_chain_lock = asyncio.Lock()
        self.option_chain_scheduled = set()
        self.queue = queue.Queue(maxsize=_cfg.WEBHOOK_QUEUE_LIMIT)
        self.stop = threading.Event()
        self.server = None
        self.thread = None
        self.thread_error = None
        self.logger = _create_provider_logger(self.provider, "_STREAM")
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
        app.config["MAX_CONTENT_LENGTH"] = _cfg.WEBHOOK_MAX_BYTES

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
            dashboard_url = f"{scheme}://{host_ip}:{_cfg.DASHBOARD_PORT}/"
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
            Redirecting to the <strong>RSI & Price Kinematics Dashboard</strong> on port {_cfg.DASHBOARD_PORT}...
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

            if _cfg.WEBHOOK_TOKEN:
                supplied = request.headers.get("X-Webhook-Token")
                if supplied is None and isinstance(payload, dict):
                    supplied = payload.get("webhook_token", "")
                if not isinstance(supplied, str) or not hmac.compare_digest(
                    supplied.encode("utf-8"), _cfg.WEBHOOK_TOKEN.encode("utf-8")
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
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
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
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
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
            parsed_sym, _, _ = _extract_contract_details_cb(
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
        directory = _cfg.LOG_ROOT / "optionchains"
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
            "token" if _cfg.WEBHOOK_TOKEN else "none-loopback-only",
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

