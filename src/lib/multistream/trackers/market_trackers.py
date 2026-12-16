"""Market-wide trackers: 30-day daily RSI tracker and NASDAQ (QQQ) direction gate.

Extracted from ``multiStreamRSI.py`` (Refactor Step 6) with zero gate-logic or
data-source precedence changes. Reads live runtime settings via module
attributes on ``lib.multistream.config``.
"""

import asyncio
import logging
import math
import os
import threading
from datetime import datetime, time as clock_time, timedelta

from alpaca.data.enums import DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame

from lib.multistream import config as _cfg
from lib.multistream.config import _provider_priority_order
from lib.multistream.time_utils import (
    MARKET_TZ,
    UTC,
    as_utc,
    format_display_iso,
    minute_utc,
    regular_session,
    session_bounds,
)

__all__ = [
    "DailyRsi30Tracker",
    "NasdaqMarketTracker",
    "set_market_tracker_logger_factory",
]

_MARKET_LOGGER_FACTORY = None


def set_market_tracker_logger_factory(factory) -> None:
    """Register the per-symbol file logger factory (e.g., multiStreamRSI.make_logger)."""
    global _MARKET_LOGGER_FACTORY
    _MARKET_LOGGER_FACTORY = factory


def _create_market_logger(provider: str, symbol: str):
    if callable(_MARKET_LOGGER_FACTORY):
        return _MARKET_LOGGER_FACTORY(provider, symbol)
    return logging.getLogger(f"{provider}.{symbol}")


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
            feed_candidates = [_cfg.FEED] if _cfg.FEED == DataFeed.IEX else [_cfg.FEED, DataFeed.IEX]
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

    def _fetch_daily_bars_batch_sync(self, symbols, today_ny):
        """Batch-fetch completed daily closes strictly before today_ny (Alpaca batch primary, single/yfinance fallback)."""
        target_syms = list(
            dict.fromkeys(str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip())
        )
        results = {}
        remaining = list(target_syms)
        client = self._get_alpaca_stock_client()
        if client is not None and remaining:
            feed_candidates = (
                [_cfg.FEED] if _cfg.FEED == DataFeed.IEX else [_cfg.FEED, DataFeed.IEX]
            )
            now_utc = datetime.now(UTC)
            start_dt = now_utc - timedelta(days=450)
            for feed_cand in feed_candidates:
                if not remaining:
                    break
                for idx in range(0, len(remaining), 50):
                    chunk = remaining[idx : idx + 50]
                    try:
                        req = StockBarsRequest(
                            symbol_or_symbols=chunk,
                            timeframe=TimeFrame.Day,
                            start=start_dt,
                            end=now_utc,
                            feed=feed_cand,
                        )
                        bars_resp = client.get_stock_bars(req)
                        data_map = getattr(bars_resp, "data", None)
                        for sym in chunk:
                            bar_list = []
                            if isinstance(data_map, dict):
                                bar_list = list(data_map.get(sym) or [])
                            elif isinstance(bars_resp, dict):
                                bar_list = list(bars_resp.get(sym) or [])
                            else:
                                try:
                                    bar_list = list(bars_resp[sym] or [])
                                except Exception:
                                    bar_list = []
                            closes = []
                            last_prior_date = None
                            for b in sorted(
                                bar_list, key=lambda x: getattr(x, "timestamp", now_utc)
                            ):
                                ts = getattr(b, "timestamp", None)
                                c_val = getattr(b, "close", None)
                                if ts is None or c_val is None:
                                    continue
                                b_date = as_utc(ts).astimezone(MARKET_TZ).date()
                                if b_date < today_ny:
                                    closes.append(float(c_val))
                                    last_prior_date = b_date
                            if len(closes) >= self.PERIOD + 1:
                                results[sym] = (closes, last_prior_date, "alpaca_1d")
                    except Exception as exc:
                        logging.warning(
                            "RSI_30D_ALPACA_BATCH_FAILED symbols=%s feed=%s error_type=%s detail=%s",
                            ",".join(chunk),
                            getattr(feed_cand, "value", feed_cand),
                            type(exc).__name__,
                            exc,
                        )
                remaining = [s for s in remaining if s not in results]

        for sym in remaining:
            try:
                results[sym] = self._fetch_daily_bars_sync(sym, today_ny)
            except Exception as exc:
                logging.warning(
                    "RSI_30D_SEED_ERROR symbol=%s error_type=%s detail=%s",
                    sym,
                    type(exc).__name__,
                    exc,
                )
                results[sym] = ([], None, "unavailable")
        return results

    def _store_seed_baseline(self, sym, today_ny, closes, last_prior_date, source):
        """Compute Wilder(30) baseline from closes and persist thread-safe state."""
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

    def seed_symbol_sync(self, symbol, ref_dt=None):
        """Seed or refresh prior-day Wilder(30) baseline for one symbol."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            return None
        today_ny = as_utc(ref_dt or datetime.now(UTC)).astimezone(MARKET_TZ).date()
        closes, last_prior_date, source = self._fetch_daily_bars_sync(sym, today_ny)
        return self._store_seed_baseline(sym, today_ny, closes, last_prior_date, source)

    async def seed_all(self, symbols):
        """Always pre-seed 30-day daily Wilder baselines for all configured symbols."""
        unique_syms = list(dict.fromkeys(str(s or "").strip().upper() for s in (symbols or []) if s))
        if not unique_syms:
            return
        logging.info(
            "RSI_30D_PRE_SEED_START symbols=%d gate_enabled=%s min_gate=%.1f",
            len(unique_syms),
            bool(_cfg.RSI_30D_ENABLED),
            _cfg.RSI_30D_MIN,
        )

        def _seed_batch():
            today_ny = datetime.now(UTC).astimezone(MARKET_TZ).date()
            batch_data = self._fetch_daily_bars_batch_sync(unique_syms, today_ny)
            ok = 0
            for sym in unique_syms:
                try:
                    closes, last_prior_date, source = batch_data.get(
                        sym, ([], None, "unavailable")
                    )
                    if (
                        self._store_seed_baseline(
                            sym, today_ny, closes, last_prior_date, source
                        )
                        is not None
                    ):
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
            "enabled": bool(_cfg.RSI_30D_ENABLED),
            "gate_enabled": bool(_cfg.RSI_30D_ENABLED),
            "always_collected": True,
            "min_threshold": float(_cfg.RSI_30D_MIN),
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
    When [general] nasdaq_must_be_above_open = true, OptionBuyer also consults
    evaluate_above_open_gate() so buys are only permitted when (current - today_rth_open) > 0.
    """

    def __init__(self, symbol=None, credentials=None, coordinator=None):
        self.symbol = (str(symbol or _cfg.NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ")
        self.credentials = dict(credentials or {})
        self.coordinator = coordinator
        self.provider = "NASDAQ_TRACKER"
        self.logger = _create_market_logger("nasdaq", self.symbol)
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
        return [_cfg.FEED] if _cfg.FEED == DataFeed.IEX else [_cfg.FEED, DataFeed.IEX]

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
                o_val = h.get("open")
                m_dt = h.get("minute")
                if c_val is None or not isinstance(m_dt, datetime):
                    continue
                m_u = as_utc(m_dt)
                if opening_utc <= m_u < closing_utc:
                    o_px = None
                    if o_val is not None:
                        try:
                            o_f = float(o_val)
                            if math.isfinite(o_f) and o_f > 0.0:
                                o_px = o_f
                        except (TypeError, ValueError):
                            o_px = None
                    rth_points.append((m_u, float(c_val), prov, o_px))
            if rth_points:
                candidates.append(rth_points)
                break
        if not candidates:
            return None, None, None
        pts = candidates[0]
        if want_open:
            first_m, first_c, prov, first_o = pts[0]
            if first_m <= opening_utc + timedelta(minutes=2):
                open_px = first_o if first_o is not None else first_c
                return open_px, first_m.isoformat(), f"coordinator_{prov.lower()}_rth_open"
            return None, None, None
        if target_min_utc is not None:
            for m_u, c_val, prov, _ in reversed(pts):
                if abs((m_u - target_min_utc).total_seconds()) <= 90.0:
                    return c_val, m_u.isoformat(), f"coordinator_{prov.lower()}"
        last_m, last_c, prov, _ = pts[-1]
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
        if _cfg.FEED == DataFeed.IEX:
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

    def _fetch_today_rth_open_yfinance(self, day, opening_utc):
        """Fetch today's official 09:30 ET RTH open price via yfinance (1m first bar -> 1d bar -> fast_info)."""
        try:
            import yfinance as yf

            ticker = yf.Ticker(self.symbol)
            try:
                hist_1m = ticker.history(
                    period="5d", interval="1m", auto_adjust=False, prepost=False, timeout=15
                )
                if hist_1m is not None and not hist_1m.empty:
                    for idx_ts, row in hist_1m.iterrows():
                        try:
                            ts_dt = idx_ts.to_pydatetime() if hasattr(idx_ts, "to_pydatetime") else idx_ts
                            ts_u = (
                                as_utc(ts_dt)
                                if ts_dt.tzinfo is not None
                                else ts_dt.replace(tzinfo=MARKET_TZ).astimezone(UTC)
                            )
                            if ts_u < opening_utc or ts_u > opening_utc + timedelta(minutes=10):
                                continue
                            raw_o = row["Open"] if "Open" in row else row.get("Close")
                            px = float(raw_o)
                            if math.isfinite(px) and px > 0.0:
                                return px, ts_u.isoformat(), "yfinance_1m_open"
                        except Exception:
                            continue
            except Exception:
                pass

            try:
                hist_1d = ticker.history(
                    period="5d", interval="1d", auto_adjust=False, prepost=False, timeout=15
                )
                if hist_1d is not None and not hist_1d.empty and "Open" in hist_1d.columns:
                    for idx_ts, row in hist_1d.iterrows():
                        try:
                            if self._daily_bar_date(idx_ts) != day:
                                continue
                            px = float(row["Open"])
                            if math.isfinite(px) and px > 0.0:
                                return px, opening_utc.isoformat(), "yfinance_1d_open"
                        except Exception:
                            continue
            except Exception:
                pass

            if datetime.now(MARKET_TZ).date() == day and datetime.now(UTC) >= opening_utc:
                try:
                    fi = getattr(ticker, "fast_info", None)
                    fi_open = None
                    if fi is not None:
                        fi_open = fi.get("open") if hasattr(fi, "get") else getattr(fi, "open", None)
                    if fi_open is not None:
                        px = float(fi_open)
                        if math.isfinite(px) and px > 0.0:
                            return px, opening_utc.isoformat(), "yfinance_fast_info_open"
                except Exception:
                    pass
        except Exception as exc:
            logging.warning(
                "NASDAQ_OPEN_YFINANCE_FAILED symbol=%s error_type=%s detail=%s",
                self.symbol,
                type(exc).__name__,
                exc,
            )
        return None, None, None

    def _fetch_today_rth_open_alpaca(self, day, opening_utc):
        """Fetch today's 09:30 ET RTH open price via Alpaca 1m bars or StockSnapshot.daily_bar."""
        client = self._get_alpaca_stock_client()
        if client is None:
            return None, None, None

        for feed_cand in self._alpaca_feed_candidates():
            try:
                req = StockBarsRequest(
                    symbol_or_symbols=[self.symbol],
                    timeframe=TimeFrame.Minute,
                    start=opening_utc,
                    end=opening_utc + timedelta(minutes=10),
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
                for b in sorted(bars, key=lambda x: getattr(x, "timestamp", opening_utc)):
                    b_ts = getattr(b, "timestamp", None)
                    if b_ts is None:
                        continue
                    b_u = as_utc(b_ts)
                    if b_u < opening_utc or b_u > opening_utc + timedelta(minutes=5):
                        continue
                    o_val = getattr(b, "open", None)
                    if o_val is None:
                        o_val = getattr(b, "close", None)
                    if o_val is not None:
                        px = float(o_val)
                        if math.isfinite(px) and px > 0.0:
                            feed_lbl = str(getattr(feed_cand, "value", feed_cand) or "").lower()
                            return px, b_u.isoformat(), f"alpaca_1m_open_{feed_lbl}"
            except Exception:
                continue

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
                    dbar = getattr(snap_obj, "daily_bar", None)
                    d_ts = getattr(dbar, "timestamp", None) if dbar is not None else None
                    o_val = getattr(dbar, "open", None) if dbar is not None else None
                    if o_val is not None and self._daily_bar_date(d_ts) == day:
                        px = float(o_val)
                        if math.isfinite(px) and px > 0.0:
                            feed_lbl = str(getattr(feed_cand, "value", feed_cand) or "").lower()
                            return px, opening_utc.isoformat(), f"alpaca_snapshot_open_{feed_lbl}"
                except Exception:
                    continue
        except Exception:
            pass
        return None, None, None

    def _fetch_today_rth_open_sync(self, day, opening_utc):
        """Fetch today's 09:30 ET RTH open price for self.symbol.

        Reuses coordinator 09:30 bar if nasdaq_symbol is in target_symbols; otherwise
        prefers yfinance consolidated 09:30 open on IEX (to avoid thin IEX prints) or
        Alpaca 09:30 bar/daily_bar on SIP, with Tastytrade fallback.
        """
        c_px, c_ts, c_src = self._lookup_coordinator_price(day, want_open=True)
        if c_px is not None:
            return c_px, c_ts, c_src

        if _cfg.FEED == DataFeed.IEX:
            providers = (self._fetch_today_rth_open_yfinance, self._fetch_today_rth_open_alpaca)
        else:
            providers = (self._fetch_today_rth_open_alpaca, self._fetch_today_rth_open_yfinance)

        for fetcher in providers:
            px, ts_s, src = fetcher(day, opening_utc)
            if px is not None:
                return px, ts_s, src

        if datetime.now(MARKET_TZ).date() == day and datetime.now(UTC) >= opening_utc:
            tt_client = self._get_tastytrade_client()
            if tt_client is not None:
                try:
                    q = tt_client.get_quote(self.symbol, is_option=False)
                    if q is not None:
                        for fld in ("open_price", "open", "day_open"):
                            raw_p = q.get(fld) if isinstance(q, dict) else getattr(q, fld, None)
                            if raw_p is not None:
                                px = float(raw_p)
                                if math.isfinite(px) and px > 0.0:
                                    return px, opening_utc.isoformat(), f"tastytrade_{fld}"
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
            if (
                not force
                and self.last_refreshed_minute_key == min_key
                and self.current_price is not None
                and self.prev_close is not None
                and self.open_price is not None
            ):
                return self._build_status_locked()
            need_prev_close = self.prev_close is None
            need_open_price = self.open_price is None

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

        open_px = None
        open_ts = None
        open_src = None
        if need_open_price:
            open_px, open_ts, open_src = self._fetch_today_rth_open_sync(day, opening_utc)

        cur_px, cur_ts, cur_src = self._fetch_minute_price_sync(day, ref_dt)

        logged_new_prev_close = False
        logged_new_open_price = False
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
            if self.open_price is None and open_px is not None:
                self.open_price = round(float(open_px), 4)
                self.open_minute_utc = open_ts or opening_utc.isoformat()
                self.open_source = open_src
                logged_new_open_price = True
                self.logger.info(
                    "NASDAQ_OPEN_PRICE symbol=%s date=%s open_price=%.4f open_minute=%s source=%s",
                    self.symbol,
                    day,
                    self.open_price,
                    self.open_minute_utc,
                    self.open_source,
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
        if logged_new_open_price:
            logging.info(
                "NASDAQ_OPEN_PRICE symbol=%s date=%s open_price=%.4f open_minute=%s source=%s",
                self.symbol,
                day,
                snap["open_price"],
                snap["open_minute_utc"],
                snap["open_source"],
            )

        if cur_px is not None and snap["prev_close"] is not None:
            open_px_s = f"{snap['open_price']:.4f}" if snap.get("open_price") is not None else "None"
            open_diff_s = f"{snap['open_diff']:+.4f}" if snap.get("open_diff") is not None else "None"
            open_pct_s = f"{snap['open_diff_pct']:+.3f}%" if snap.get("open_diff_pct") is not None else "None"
            self.logger.info(
                "NASDAQ_MINUTE symbol=%s date=%s minute=%s prev_close=%.4f current=%.4f "
                "diff=%+.4f diff_pct=%+.3f%% positive=%s gate_enabled=%s "
                "open_price=%s open_diff=%s open_diff_pct=%s above_open=%s open_gate_enabled=%s source=%s",
                self.symbol,
                day,
                format_display_iso(ref_dt),
                snap["prev_close"],
                snap["current_price"],
                snap["diff"],
                snap["diff_pct"],
                snap["is_positive"],
                bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
                open_px_s,
                open_diff_s,
                open_pct_s,
                snap.get("is_above_open"),
                bool(_cfg.NASDAQ_MUST_BE_ABOVE_OPEN),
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

        open_diff = None
        open_diff_pct = None
        is_above_open = None
        open_px = self.open_price
        if open_px is not None and self.current_price is not None:
            open_diff = round(self.current_price - open_px, 4)
            if open_px > 0:
                open_diff_pct = round((open_diff / open_px) * 100.0, 4)
            is_above_open = open_diff > 0.0

        return {
            "symbol": self.symbol,
            "gate_enabled": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
            "open_gate_enabled": bool(_cfg.NASDAQ_MUST_BE_ABOVE_OPEN),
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
            "open_diff": open_diff,
            "open_diff_pct": open_diff_pct,
            "is_above_open": is_above_open,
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
        if not _cfg.NASDAQ_MUST_BE_POSITIVE:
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

    def evaluate_negative_buy_gate(self):
        """Return (allowed: bool, reason: str, status: dict) requiring strictly negative diff vs prev_close.

        Used unconditionally by SqqqBuyer regardless of [general] nasdaq_must_be_positive
        and ignoring [general] nasdaq_must_be_above_open.
        """
        snap = self.get_status()
        ref_px = snap.get("prev_close")
        c_px = snap.get("current_price")
        diff = snap.get("diff")
        diff_pct = snap.get("diff_pct")
        if ref_px is None or c_px is None or diff is None:
            return (
                False,
                f"sqqq_tracking_not_negative({self.symbol}_price_unavailable:prev_close={ref_px},cur={c_px})",
                snap,
            )
        pct_s = f"/{diff_pct:+.2f}%" if diff_pct is not None else ""
        if diff < 0.0:
            return (
                True,
                f"sqqq_tracking_negative({self.symbol}:{c_px:.2f}-prev_close:{ref_px:.2f}={diff:+.2f}{pct_s}<0)",
                snap,
            )
        return (
            False,
            f"sqqq_tracking_not_negative({self.symbol}:{c_px:.2f}-prev_close:{ref_px:.2f}={diff:+.2f}{pct_s}>=0)",
            snap,
        )

    def evaluate_above_open_gate(self):
        """Return (allowed: bool, reason: str, status: dict) for OptionBuyer intraday open / gap-fade gate."""
        snap = self.get_status()
        if not _cfg.NASDAQ_MUST_BE_ABOVE_OPEN:
            return True, "nasdaq_open_gate_disabled", snap
        open_px = snap.get("open_price")
        c_px = snap.get("current_price")
        open_diff = snap.get("open_diff")
        open_diff_pct = snap.get("open_diff_pct")
        if open_px is None or c_px is None or open_diff is None:
            return (
                False,
                f"nasdaq_below_open({self.symbol}_open_unavailable:open={open_px},cur={c_px})",
                snap,
            )
        pct_s = f"/{open_diff_pct:+.2f}%" if open_diff_pct is not None else ""
        if open_diff > 0.0:
            return (
                True,
                f"nasdaq_above_open({self.symbol}:{c_px:.2f}-open:{open_px:.2f}={open_diff:+.2f}{pct_s})",
                snap,
            )
        return (
            False,
            f"nasdaq_below_open({self.symbol}:{c_px:.2f}-open:{open_px:.2f}={open_diff:+.2f}{pct_s}<=0)",
            snap,
        )

    async def run(self):
        """Background 1-minute collector synced to MinuteCoordinator finalization.

        Always collects prev_close, today 09:30 RTH open, and 1-minute prices during RTH
        regardless of whether nasdaq_must_be_positive / nasdaq_must_be_above_open are true or false.
        """
        self.logger.info(
            "NASDAQ_TRACKER_START symbol=%s gate_enabled=%s open_gate_enabled=%s",
            self.symbol,
            bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
            bool(_cfg.NASDAQ_MUST_BE_ABOVE_OPEN),
        )
        logging.info(
            "NASDAQ_TRACKER_START symbol=%s gate_enabled=%s open_gate_enabled=%s log=%s",
            self.symbol,
            bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
            bool(_cfg.NASDAQ_MUST_BE_ABOVE_OPEN),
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

