"""Single event-loop owner for minute bar aggregation, RSI/kinematics, and summaries.

Extracted from ``multiStreamRSI.py`` (Refactor Step 7) with zero changes to
bar finalization, Wilder RSI convergence, or kinematic forecast math. Reads
live settings dynamically from ``lib.multistream.config``, ``time_utils``, and
``indicators``.
"""

import asyncio
import json
import logging
import math
import threading
import time
from datetime import datetime, timedelta

from lib.multistream import config as _cfg
from lib.multistream import indicators as _ind
from lib.multistream import time_utils as _tu
from lib.multistream.config import _capture_active_trade_parms_snapshot
from lib.multistream.indicators import (
    Bar,
    MinuteCandidate,
    SessionRSI,
    classify_kinematic_regime,
    compute_kinematic_forecast,
    compute_smoothed_series,
    rsi_signal,
)
from lib.multistream.occ_utils import positive_price
from lib.multistream.time_utils import (
    MARKET_TZ,
    MINUTE,
    UTC,
    as_utc,
    minute_utc,
    next_session_minute,
    normalized_time,
    regular_session,
    session_allowed,
    session_bounds,
)
from lib.multistream.trackers import (
    DailyRsi30Tracker,
    NasdaqMarketTracker,
    OptionContractHistoryTracker,
)

__all__ = [
    "MinuteCoordinator",
    "set_coordinator_runtime",
]

_RUN_ID = "unknown"
_SUMMARY_LOGGER_FACTORY = None


def set_coordinator_runtime(*, run_id=None, summary_logger_factory=None) -> None:
    """Register RUN_ID and summary logger factory from multiStreamRSI.py."""
    global _RUN_ID, _SUMMARY_LOGGER_FACTORY
    if run_id is not None:
        _RUN_ID = str(run_id)
    if summary_logger_factory is not None:
        _SUMMARY_LOGGER_FACTORY = summary_logger_factory


def _get_run_id() -> str:
    return _RUN_ID


def _create_summary_logger():
    if callable(_SUMMARY_LOGGER_FACTORY):
        return _SUMMARY_LOGGER_FACTORY()
    return logging.getLogger(f"rsi.{_RUN_ID}.minute_summary")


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
        early_finalize_quorum_pct=None,
        early_finalize_primary_only=None,
    ):
        delay_val = _cfg.SUMMARY_DELAY_SECONDS if delay is None else float(delay)
        if not math.isfinite(delay_val) or not 0 <= delay_val <= 3600:
            raise ValueError("SUMMARY_DELAY_SECONDS must be between 0 and 3600")
        early_flag = (
            _cfg.EARLY_FINALIZE_ON_COMPLETE
            if early_finalize_on_complete is None
            else bool(early_finalize_on_complete)
        )
        early_min_val = (
            _cfg.EARLY_FINALIZE_MIN_DELAY_SECONDS
            if early_finalize_min_delay is None
            else float(early_finalize_min_delay)
        )
        if not math.isfinite(early_min_val) or early_min_val < 0:
            early_min_val = 0.0
        early_min_val = min(early_min_val, delay_val)
        quorum_val = (
            _cfg.EARLY_FINALIZE_QUORUM_PCT
            if early_finalize_quorum_pct is None
            else float(early_finalize_quorum_pct)
        )
        if not math.isfinite(quorum_val):
            quorum_val = 80.0
        quorum_val = max(1.0, min(100.0, quorum_val))
        primary_only_flag = (
            _cfg.EARLY_FINALIZE_PRIMARY_ONLY
            if early_finalize_primary_only is None
            else bool(early_finalize_primary_only)
        )
        self.providers = tuple(dict.fromkeys(providers))
        self.symbols = tuple(dict.fromkeys(symbols))
        if not self.providers or not self.symbols:
            raise ValueError("Coordinator requires providers and symbols")
        self.delay = timedelta(seconds=delay_val)
        self.early_finalize_on_complete = bool(early_flag)
        self.early_finalize_min_delay = timedelta(seconds=early_min_val)
        self.early_finalize_quorum_pct = float(quorum_val)
        self.early_finalize_primary_only = bool(primary_only_flag)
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
        self._last_live_by_provider_symbol = {}
        self.kinematics_history = {}
        self._live_quotes_lock = threading.Lock()
        self.live_quotes = {}
        self.option_chain_cache = {}
        self.option_buy_events = {}
        self.option_sell_events = {}
        self.option_cancel_events = {}
        self._inflight_chain_fetches = {}
        self._shared_positions_thread_lock = threading.Lock()
        self._shared_positions_cache = None
        self._shared_positions_async_lock = None
        self.option_history = OptionContractHistoryTracker()
        self.option_history.attach_coordinator(self)
        self.daily_rsi30_tracker = DailyRsi30Tracker()
        self.nasdaq_tracker = NasdaqMarketTracker(
            symbol=_cfg.NASDAQ_SYMBOL, coordinator=self
        )
        self.event_loop = None
        self.minute_finalized_event = None
        self._finalize_wake_event = None
        self.minute_finalized_listeners = []
        self._custom_emit = emit is not None
        self._emit_lock = threading.Lock()
        logger = None if emit is not None else _create_summary_logger()
        self.emit = emit or (
            lambda record: logger.info(
                "%s", json.dumps(record, separators=(",", ":"), allow_nan=False)
            )
        )

    def has_recent_live_data(self, symbol=None, now=None, max_age_seconds=None):
        """Return True iff live submit() data arrived within max_age_seconds."""
        ref_now = as_utc(now or datetime.now(UTC))
        max_age = float(
            _cfg.CHART_CAPTURE_STALE_AFTER_SECONDS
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

    def record_live_quote(
        self,
        provider,
        symbol,
        timestamp,
        *,
        price=None,
        bid=None,
        ask=None,
        event_type="Quote",
        received_at=None,
    ):
        """Record latest sub-minute DXLink Trade or tight-spread Quote for 5s UI preview without mutating 1m bars."""
        sym = str(symbol or "").strip().upper()
        if provider not in self.providers or sym not in self.symbols:
            return False
        ref_recv = as_utc(received_at or datetime.now(UTC))
        event_time = as_utc(timestamp)
        if event_time > ref_recv + timedelta(seconds=30):
            return False
        minute = minute_utc(event_time)
        if provider == "TRADINGVIEW":
            if not regular_session(minute):
                return False
        elif not session_allowed(minute):
            return False

        ev_kind = str(event_type or "Quote").strip().lower()
        eff_bid = None
        eff_ask = None
        if ev_kind == "trade":
            try:
                eff_price = positive_price(price)
            except ValueError:
                return False
            source_kind = "trade"
        else:
            source_kind = "quote"
            if bid is not None and ask is not None:
                try:
                    eff_bid = positive_price(bid)
                    eff_ask = positive_price(ask)
                except ValueError:
                    return False
                if eff_ask < eff_bid:
                    return False
                mid = (eff_bid + eff_ask) / 2.0
                if mid <= 0 or ((eff_ask - eff_bid) / mid) > 0.02:
                    return False
                eff_price = round(mid, 4)
            else:
                try:
                    eff_price = positive_price(price)
                except ValueError:
                    return False

        key = (provider, sym)
        with self._live_quotes_lock:
            existing = self.live_quotes.get(key)
            if existing is not None:
                prev_ev_time = existing["event_time"]
                if event_time < prev_ev_time:
                    return False
                if (
                    source_kind == "quote"
                    and existing.get("source_kind") == "trade"
                    and (event_time - prev_ev_time).total_seconds() < 4.0
                ):
                    return False
            self.live_quotes[key] = {
                "provider": provider,
                "symbol": sym,
                "price": eff_price,
                "bid": eff_bid,
                "ask": eff_ask,
                "source_kind": source_kind,
                "event_time": event_time,
                "minute_utc": minute,
                "received_at": ref_recv,
            }
        return True

    def get_live_quote(self, provider, symbol, max_age_seconds=90.0, now=None):
        """Return latest live sub-minute preview quote/trade if still fresh."""
        sym = str(symbol or "").strip().upper()
        ref_now = as_utc(now or datetime.now(UTC))
        max_age = max(0.0, float(max_age_seconds or 0.0))
        with self._live_quotes_lock:
            entry = self.live_quotes.get((provider, sym))
            if entry is None:
                return None
            age = (ref_now - entry["received_at"]).total_seconds()
            if age > max_age:
                return None
            return dict(entry)

    def get_all_live_quotes(self, symbol=None, max_age_seconds=90.0, now=None):
        """Return shallow copy dict of fresh live sub-minute entries keyed by (provider, symbol)."""
        target_sym = str(symbol).strip().upper() if symbol is not None else None
        ref_now = as_utc(now or datetime.now(UTC))
        max_age = max(0.0, float(max_age_seconds or 0.0))
        out = {}
        with self._live_quotes_lock:
            for (prov, sym), entry in self.live_quotes.items():
                if target_sym is not None and sym != target_sym:
                    continue
                if (ref_now - entry["received_at"]).total_seconds() <= max_age:
                    out[(prov, sym)] = dict(entry)
        return out

    def attach_event_loop(self, loop):
        self.event_loop = loop
        if self.minute_finalized_event is None:
            self.minute_finalized_event = asyncio.Event()
        if self._finalize_wake_event is None:
            self._finalize_wake_event = asyncio.Event()

    def _wake_finalizer(self):
        evt = self._finalize_wake_event
        if evt is None:
            return
        try:
            running = asyncio.get_running_loop()
            if running is self.event_loop:
                evt.set()
                return
        except RuntimeError:
            pass
        if self.event_loop is not None and not self.event_loop.is_closed():
            self.event_loop.call_soon_threadsafe(evt.set)

    def update_shared_positions(self, positions, fetched_mono=None):
        """Store a fresh broker positions snapshot shared across PositionMonitor, Buyer, and Seller."""
        mono = time.monotonic() if fetched_mono is None else float(fetched_mono)
        snap = list(positions or [])
        with self._shared_positions_thread_lock:
            self._shared_positions_cache = (mono, snap)

    def invalidate_shared_positions(self):
        """Invalidate the shared positions cache immediately after any order submission."""
        with self._shared_positions_thread_lock:
            self._shared_positions_cache = None

    async def get_shared_positions(self, client, max_age_seconds=1.5):
        """Return a fresh cached positions list or coalesce a single get_all_positions() call."""
        max_age = max(0.0, float(max_age_seconds or 0.0))
        if max_age > 0.0:
            with self._shared_positions_thread_lock:
                cached = self._shared_positions_cache
            if cached is not None and (time.monotonic() - cached[0]) <= max_age:
                return list(cached[1])
        if self._shared_positions_async_lock is None:
            self._shared_positions_async_lock = asyncio.Lock()
        async with self._shared_positions_async_lock:
            if max_age > 0.0:
                with self._shared_positions_thread_lock:
                    cached = self._shared_positions_cache
                if cached is not None and (time.monotonic() - cached[0]) <= max_age:
                    return list(cached[1])
            positions = list(await asyncio.to_thread(client.get_all_positions) or [])
            self.update_shared_positions(positions)
            return list(positions)

    async def coalesce_option_chain_fetch(self, symbol, right, fetch_coro_factory):
        """Coalesce concurrent in-flight option chain fetches for the same (symbol, right)."""
        key = (
            str(symbol or "").strip().upper(),
            str(right or "CALL").strip().upper(),
        )
        existing = self._inflight_chain_fetches.get(key)
        if existing is not None and not existing.done():
            return await asyncio.shield(existing)
        task = asyncio.create_task(fetch_coro_factory())
        self._inflight_chain_fetches[key] = task
        try:
            return await asyncio.shield(task)
        finally:
            if self._inflight_chain_fetches.get(key) is task:
                self._inflight_chain_fetches.pop(key, None)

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

    def record_option_cancel_event(
        self,
        symbol,
        canceled_at,
        contract,
        side="buy",
        qty=1,
        filled_qty=0,
        order_id=None,
        trigger_minute=None,
        reason=None,
        status="canceled",
        dry_run=False,
        submitted_at=None,
    ):
        """Record a canceled/expired/rejected option order and remove unfilled entries from buy/sell events."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            return None
        if isinstance(canceled_at, str):
            try:
                cancel_dt = as_utc(
                    datetime.fromisoformat(canceled_at.strip().replace("Z", "+00:00"))
                )
            except ValueError:
                cancel_dt = datetime.now(UTC)
        else:
            cancel_dt = as_utc(canceled_at or datetime.now(UTC))
        min_dt = minute_utc(cancel_dt)

        sub_iso = None
        if isinstance(submitted_at, datetime):
            sub_iso = as_utc(submitted_at).isoformat()
        elif isinstance(submitted_at, str) and submitted_at.strip():
            try:
                sub_iso = as_utc(
                    datetime.fromisoformat(submitted_at.strip().replace("Z", "+00:00"))
                ).isoformat()
            except ValueError:
                sub_iso = None

        side_l = str(side or "buy").strip().lower()
        if side_l not in {"buy", "sell"}:
            side_l = "buy"
        con_u = str(contract).strip().upper() if contract is not None else None
        oid = str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        try:
            f_qty = float(filled_qty or 0.0)
        except (TypeError, ValueError):
            f_qty = 0.0
        is_partial = f_qty > 1e-9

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

        # Remove unfilled canceled order from option_buy_events / option_sell_events
        # (or update qty if partially filled before cancel) so downstream code & Seller hold-time
        # never treat an unfilled canceled order as a filled/open position.
        source_map = self.option_buy_events if side_l == "buy" else self.option_sell_events
        src_events = source_map.get(sym)
        if isinstance(src_events, list) and src_events:
            matched_idx = None
            if oid:
                for idx in range(len(src_events) - 1, -1, -1):
                    if str(src_events[idx].get("order_id") or "").strip() == oid:
                        matched_idx = idx
                        break
            elif con_u:
                for idx in range(len(src_events) - 1, -1, -1):
                    ev_c = str(src_events[idx].get("contract") or "").strip().upper()
                    if ev_c != con_u:
                        continue
                    raw_ts = src_events[idx].get("executed_at_utc") or src_events[idx].get("minute_utc")
                    try:
                        ev_dt = as_utc(datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00")))
                        if abs((cancel_dt - ev_dt).total_seconds()) <= 300.0:
                            matched_idx = idx
                            break
                    except Exception:
                        continue
            if matched_idx is not None:
                matched_ev = src_events[matched_idx]
                if not trig_iso and matched_ev.get("trigger_minute_utc"):
                    trig_iso = matched_ev.get("trigger_minute_utc")
                if not sub_iso:
                    cand_sub = (
                        matched_ev.get("submitted_at_utc")
                        or matched_ev.get("executed_at_utc")
                        or matched_ev.get("minute_utc")
                    )
                    if cand_sub:
                        sub_iso = str(cand_sub).strip()
                if not is_partial:
                    src_events.pop(matched_idx)
                else:
                    clean_fq = (
                        int(round(f_qty))
                        if abs(f_qty - round(f_qty)) < 1e-9
                        else round(f_qty, 4)
                    )
                    matched_ev["qty"] = clean_fq

        clean_qty = (
            int(round(qty))
            if isinstance(qty, (int, float)) and abs(qty - round(qty)) < 1e-9
            else (qty or 1)
        )
        clean_filled = (
            int(round(f_qty))
            if abs(f_qty - round(f_qty)) < 1e-9
            else round(f_qty, 4)
        )
        event = {
            "symbol": sym,
            "side": side_l,
            "minute_utc": min_dt.isoformat(),
            "submitted_at_utc": sub_iso or cancel_dt.isoformat(),
            "executed_at_utc": cancel_dt.isoformat(),
            "canceled_at_utc": cancel_dt.isoformat(),
            "trigger_minute_utc": trig_iso,
            "contract": con_u,
            "qty": clean_qty,
            "filled_qty": clean_filled,
            "partial_fill": bool(is_partial),
            "order_id": oid,
            "reason": reason or f"limit_{str(status or 'canceled').lower()}",
            "status": str(status or "canceled").strip().lower(),
            "dry_run": bool(dry_run),
        }
        events = self.option_cancel_events.setdefault(sym, [])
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
                and existing.get("side") == side_l
            ):
                events[idx] = event
                replaced = True
                break
        if not replaced:
            events.append(event)
            events.sort(
                key=lambda e: str(e.get("canceled_at_utc") or e.get("executed_at_utc") or e.get("minute_utc") or "")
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

    def invalidate_option_contract(self, symbol):
        """Remove any cached option-chain snapshot for symbol so retries fetch fresh quotes."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            return False
        return self.option_chain_cache.pop(sym, None) is not None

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
        self._last_live_by_provider_symbol[(provider, symbol)] = received_at
        if (
            self.early_finalize_on_complete
            and self._finalize_wake_event is not None
            and received_at >= self.next_minute + MINUTE + self.early_finalize_min_delay
            and self._can_finalize_early(self.next_minute, received_at)
        ):
            self._wake_finalizer()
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
            seed_slice = sorted_bars[-_cfg.KINEMATICS_HISTORY_MAX_BARS:]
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
            if len(history) > _cfg.KINEMATICS_HISTORY_MAX_BARS:
                del history[:-_cfg.KINEMATICS_HISTORY_MAX_BARS]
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
                    _tu.RSI_SESSION_MODE == "extended"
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
                    "rsi_session_mode": _tu.RSI_SESSION_MODE,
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
            if len(history) > _cfg.KINEMATICS_HISTORY_MAX_BARS:
                del history[:-_cfg.KINEMATICS_HISTORY_MAX_BARS]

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
                    "smooth_method": _ind.KINEMATICS_SMOOTH_METHOD,
                    "smooth_period": _ind.KINEMATICS_SMOOTH_PERIOD,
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
        provider applies to this minute, and connected providers have reached
        the configured ``early_finalize_quorum_pct`` of closed symbols.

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
        if len(required_providers) > 1:
            prio_order = tuple(_cfg.PROVIDER_PRIORITY or ())
            prio_rank = {str(p).upper(): idx for idx, p in enumerate(prio_order)}
            fallback_rank = len(prio_rank) + 10
            required_providers.sort(
                key=lambda p: (prio_rank.get(str(p).upper(), fallback_rank), self.providers.index(p))
            )
            if self.early_finalize_primary_only:
                required_providers = [required_providers[0]]
        next_min = minute + MINUTE
        quorum_pct = max(1.0, min(100.0, float(self.early_finalize_quorum_pct)))
        for provider in required_providers:
            if quorum_pct >= 100.0:
                for symbol in self.symbols:
                    cand = self.pending.get((provider, symbol, minute))
                    if cand is None:
                        return False
                    if cand.kind in {"bar", "webhook"}:
                        continue
                    if (provider, symbol, next_min) not in self.pending:
                        return False
                continue

            active_syms = []
            for symbol in self.symbols:
                last_seen = self._last_live_by_provider_symbol.get((provider, symbol))
                if (
                    (last_seen is not None and (now - last_seen).total_seconds() <= 600.0)
                    or (provider, symbol, minute) in self.pending
                    or (provider, symbol, next_min) in self.pending
                ):
                    active_syms.append(symbol)
            if not active_syms:
                active_syms = list(self.symbols)

            closed_count = 0
            for symbol in active_syms:
                cand = self.pending.get((provider, symbol, minute))
                if cand is None:
                    continue
                if cand.kind in {"bar", "webhook"} or (
                    provider,
                    symbol,
                    next_min,
                ) in self.pending:
                    closed_count += 1
            needed = max(1, math.ceil(len(active_syms) * (quorum_pct / 100.0)))
            if closed_count < needed:
                return False
        return True

    def _flush_emitted_records(self, records):
        with self._emit_lock:
            for rec in records:
                try:
                    self.emit(rec)
                except Exception as exc:
                    logging.warning(
                        "MINUTE_SUMMARY_EMIT_WARN error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )

    def finalize_due(self, now=None):
        now = as_utc(now or datetime.now(UTC))
        emitted = 0
        pending_records = []
        finalized_minutes = []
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
                    "run_id": _get_run_id(),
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
                    "rsi_30d_enabled": bool(_cfg.RSI_30D_ENABLED),
                    "symbols": symbols_data,
                    "kinematics_summary": kinematics_summary,
                }
                pending_records.append(record)
                self.late_counts[provider] = 0
                emitted += 1
            if due_by_early:
                self.early_finalized_count += 1
            self.last_finalize_latency_seconds = round(
                max(0.0, (now - (minute + MINUTE)).total_seconds()), 2
            )
            self.last_finalized = minute
            finalized_minutes.append(minute)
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
            # Wake OptionBuyer, OptionSeller, and RsiOptionChainCollector FIRST before disk JSONL writes
            self.notify_minute_finalized()
            if hasattr(self, "option_history") and self.option_history is not None:
                for fm in finalized_minutes:
                    self.option_history.refresh_stock_prices_for_minute(fm)
            if self._custom_emit:
                for rec in pending_records:
                    self.emit(rec)
            else:
                dispatched_async = False
                try:
                    loop = asyncio.get_running_loop()
                    loop.create_task(
                        asyncio.to_thread(self._flush_emitted_records, pending_records)
                    )
                    dispatched_async = True
                except RuntimeError:
                    pass
                if not dispatched_async:
                    self._flush_emitted_records(pending_records)
        return emitted

    async def run(self):
        self.attach_event_loop(asyncio.get_running_loop())
        while True:
            if self._finalize_wake_event is not None:
                self._finalize_wake_event.clear()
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
            now = datetime.now(UTC)
            minute = self.next_minute
            deadline = minute + MINUTE + self.delay
            early_at = minute + MINUTE + self.early_finalize_min_delay
            target = (
                early_at
                if (self.early_finalize_on_complete and now < early_at)
                else deadline
            )
            wait_s = max(0.02, min(0.5, (target - now).total_seconds()))
            if self._finalize_wake_event is not None:
                try:
                    await asyncio.wait_for(
                        self._finalize_wake_event.wait(), timeout=wait_s
                    )
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(wait_s)

