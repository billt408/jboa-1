"""Option contract open/closed history tracker and startup backfill engine.

Extracted from ``multiStreamRSI.py`` (Refactor Step 6) with zero logic or
persistence-schema changes. Reads live runtime settings via module attributes
on ``lib.multistream.config`` and ``lib.multistream.time_utils``.
"""

import json
import logging
import os
import re
import threading
import time
from datetime import date, datetime, time as clock_time, timedelta

import pandas as pd
import yfinance as yf
from alpaca.common.enums import Sort
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.timeframe import TimeFrame

from lib.multistream import config as _cfg
from lib.multistream import time_utils as _tu
from lib.multistream.brokers import TastytradeClient
from lib.multistream.config import (
    _capture_active_trade_parms_snapshot,
    _provider_priority_order,
    _resolve_parms_snapshot_for_timestamp,
)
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
    session_bounds,
)
from lib.multistream.trackers.history_backfill import (
    OptionHistoryBackfillMixin,
    _hist_minute_utc,
)

__all__ = [
    "OptionContractHistoryTracker",
    "OptionHistoryBackfillMixin",
    "_hist_minute_utc",
]


class OptionContractHistoryTracker(OptionHistoryBackfillMixin):
    """Thread-safe tracker & Alpaca backfill engine for open & closed option contracts.

    Tracks minute-by-minute contract price, position value, and P/L ($ and %)
    for open contracts (Option Buyer 1m Sync) and completed trades (Option Seller
    1m Sync), including startup historical reconstruction from Alpaca orders + 1m bars.
    """

    MAX_HISTORY_POINTS = 2400
    MAX_FAST_HISTORY_POINTS = 4800
    MAX_CLOSED_TRADES = 60

    def __init__(self):
        self._lock = threading.RLock()
        self._disk_lock = threading.Lock()
        self.open_contracts = {}
        self.closed_contracts = []
        self._closed_ids = set()
        self.filled_orders_history = []
        self.open_orders_history = []
        self.canceled_orders_history = []
        self._canceled_order_ids = set()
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
        self._pending_buy_lookups = set()
        self._pending_closed_enrich = set()
        self._scope = self._active_scope()
        self._account_number = None
        self._loaded_state_account_number = None
        self._account_mismatch_reset = False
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
                is_paper = bool(_cfg.ALPACA_PAPER)
            return ("alpaca", "paper" if bool(is_paper) else "live")

        provider = (
            str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca")
            .strip()
            .lower()
            or "alpaca"
        )
        if provider == "tastytrade":
            raw_env = (
                str(
                    (getattr(self, "_credentials", None) or {}).get("tastytrade_transaction_env")
                    or _cfg.TASTYTRADE_TRANSACTION_ENV
                    or "sandbox"
                )
                .strip()
                .lower()
            )
            env = "prod" if raw_env in {"prod", "live"} else "sandbox"
            return ("tastytrade", env)
        env = "paper" if bool(_cfg.ALPACA_PAPER) else "live"
        return ("alpaca", env)

    @staticmethod
    def _normalize_account_number(raw):
        txt = str(raw or "").strip().upper()
        if not txt or txt == "--":
            return None
        return txt

    def _account_slug(self):
        acct = self._normalize_account_number(getattr(self, "_account_number", None))
        if not acct:
            return ""
        return re.sub(r"[^a-z0-9]+", "_", acct.lower()).strip("_")

    def _scope_slug(self, include_account=True):
        provider, env = self._active_scope()
        safe_p = re.sub(r"[^a-z0-9]+", "_", provider.lower()).strip("_") or "alpaca"
        safe_e = re.sub(r"[^a-z0-9]+", "_", env.lower()).strip("_") or "default"
        acct_s = self._account_slug() if include_account else ""
        if acct_s:
            return f"{safe_p}_{safe_e}_{acct_s}"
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
            cfg_max = int(_cfg.OPTION_HISTORY_MAX_BARS or cls.MAX_HISTORY_POINTS)
        except (TypeError, ValueError):
            cfg_max = cls.MAX_HISTORY_POINTS
        return max(60, cfg_max)

    @classmethod
    def _pre_entry_cap(cls):
        try:
            pre_m = int(_cfg.OPTION_HISTORY_PRE_ENTRY_MINUTES or 0)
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
                self._account_number = None
                self._loaded_state_account_number = None
                self._account_mismatch_reset = False
                self.open_contracts = {}
                self.closed_contracts = []
                self._closed_ids = set()
                self.filled_orders_history = []
                self.open_orders_history = []
                self.canceled_orders_history = []
                self._canceled_order_ids = set()
                scope_changed = True
        if scope_changed:
            self._load_persisted_state()

    def _clear_in_memory_account_state(self):
        """Reset all in-memory option contract, order, and live event state for account switches."""
        self.open_contracts = {}
        self.closed_contracts = []
        self._closed_ids = set()
        self.filled_orders_history = []
        self.open_orders_history = []
        self.canceled_orders_history = []
        self._canceled_order_ids = set()
        self._pending_buy_lookups.clear()
        self._pending_closed_enrich.clear()
        self._loaded_state_account_number = None
        self._account_mismatch_reset = True
        coord = getattr(self, "_coordinator", None)
        if coord is not None:
            try:
                if hasattr(coord, "option_buy_events") and isinstance(coord.option_buy_events, dict):
                    coord.option_buy_events.clear()
                if hasattr(coord, "option_sell_events") and isinstance(coord.option_sell_events, dict):
                    coord.option_sell_events.clear()
                if hasattr(coord, "option_cancel_events") and isinstance(coord.option_cancel_events, dict):
                    coord.option_cancel_events.clear()
            except Exception:
                pass

    def sync_account_number(self, account_number):
        """Bind tracker persistence to the active broker account_number and clear stale cross-account state."""
        new_acct = self._normalize_account_number(account_number)
        if not new_acct:
            return False
        changed = False
        need_reload = False
        with self._lock:
            prev_acct = self._normalize_account_number(getattr(self, "_account_number", None))
            if prev_acct == new_acct:
                return False
            self._account_number = new_acct
            target_state_file = self._state_path()
            if prev_acct is not None:
                self._clear_in_memory_account_state()
                need_reload = target_state_file.exists()
                changed = True
            else:
                if target_state_file.exists():
                    self._clear_in_memory_account_state()
                    need_reload = True
                    changed = True
                elif (
                    self._loaded_state_account_number
                    and self._loaded_state_account_number != new_acct
                ):
                    self._clear_in_memory_account_state()
                    changed = True
        if need_reload:
            self._load_persisted_state()
        self._write_active_account_pointer()
        if changed:
            logging.info(
                "OPTION_HISTORY_ACCOUNT_SWITCHED prev=%s active=%s state_path=%s",
                prev_acct or "--",
                new_acct,
                self._state_path(),
            )
        return changed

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

    @classmethod
    def _upsert_fast_tick(cls, fast_history, point):
        """Append or update a sub-minute (e.g. 5s) tick without collapsing 1-minute buckets."""
        if not point:
            return
        ts_dt = _opt_parse_utc(point.get("timestamp") or point.get("minute_utc"))
        if ts_dt is None:
            return
        sec_epoch = int(ts_dt.timestamp())
        priority = {
            "order_fill": 4,
            "live_poll": 3,
            "position_log": 3,
            "option_bar": 2,
            "stock_bar": 2,
            "carry_forward": 1,
        }
        new_prio = priority.get(point.get("source"), 1)
        tick = dict(point)
        for idx in range(len(fast_history) - 1, -1, -1):
            existing = fast_history[idx]
            ex_dt = _opt_parse_utc(existing.get("timestamp") or existing.get("minute_utc"))
            if ex_dt is None:
                continue
            ex_sec = int(ex_dt.timestamp())
            if abs(ex_sec - sec_epoch) <= 1:
                old_prio = priority.get(existing.get("source"), 1)
                merged = dict(tick)
                if merged.get("stock_price") is None and existing.get("stock_price") is not None:
                    merged["stock_price"] = existing.get("stock_price")
                for qk in cls._QUOTE_ENRICH_FIELDS:
                    if merged.get(qk) is None and existing.get(qk) is not None:
                        merged[qk] = existing.get(qk)
                if new_prio >= old_prio:
                    fast_history[idx] = merged
                else:
                    if existing.get("stock_price") is None and tick.get("stock_price") is not None:
                        existing["stock_price"] = tick.get("stock_price")
                    for qk in cls._QUOTE_ENRICH_FIELDS:
                        if existing.get(qk) is None and tick.get(qk) is not None:
                            existing[qk] = tick.get(qk)
                return
            if ex_sec < sec_epoch - 1:
                break
        fast_history.append(tick)
        fast_history.sort(
            key=lambda pt: str(pt.get("timestamp") or pt.get("minute_utc") or "")
        )
        cap = int(cls.MAX_FAST_HISTORY_POINTS)
        if len(fast_history) > cap:
            del fast_history[:-cap]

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
            elif m_dt == end_min and end_price is not None and (end_price > 0 or (is_closed and end_price >= 0)):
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

        if end_price is not None and (end_price > 0 or (is_closed and end_price >= 0)):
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
                    self._upsert_fast_tick(existing.setdefault("fast_history", []), pt)
                res_entry = existing
            else:
                history = []
                fast_history = []
                if eff_price > 0:
                    buy_pt = self._build_point(
                        exec_dt,
                        eff_price,
                        eff_price,
                        eff_qty,
                        mult,
                        source="order_fill",
                        stock_price=stk_p,
                    )
                    history.append(buy_pt)
                    fast_history.append(dict(buy_pt))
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
                    "fast_history": fast_history,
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
            rebuilt_fast = []
            for pt in entry.get("fast_history") or []:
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
                rebuilt_fast.append(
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
            entry["fast_history"] = rebuilt_fast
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
                    known_buy_dt, known_buy_oid, _ = self._lookup_known_buy_info(
                        sym, before_dt=now_dt
                    )
                    eff_open_dt = (
                        known_buy_dt
                        if (known_buy_dt is not None and known_buy_dt <= now_dt)
                        else now_dt
                    )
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
                        "purchased_at_utc": eff_open_dt.isoformat(),
                        "purchased_minute_utc": minute_utc(eff_open_dt).isoformat(),
                        "order_id": known_buy_oid,
                        "buy_reason": (
                            "recovered_open_position"
                            if known_buy_dt is not None
                            else "detected_open_position"
                        ),
                        "dry_run": False,
                        "current_price": round(cur_price, 4),
                        "market_value": round(mkt_val, 2),
                        "pnl_dollars": round(upl, 2),
                        "pnl_pct": pnl_pct,
                        "last_updated_utc": now_dt.isoformat(),
                        "history_source": "live",
                        "pre_entry_history": [],
                        "history": [],
                        "fast_history": [],
                    }
                    self.open_contracts[sym] = existing
                    if known_buy_dt is None and self._trading_client is not None:
                        self._schedule_open_buy_time_lookup(sym)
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
                in_market = self._is_option_market_minute(now_dt)
                if eff_poll_price > 0 and avg_entry > 0 and (
                    in_market or not existing.get("history") or not existing.get("fast_history")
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
                    if in_market or not existing.get("history"):
                        self._upsert_point(existing["history"], pt)
                    if in_market or not existing.get("fast_history"):
                        self._upsert_fast_tick(existing.setdefault("fast_history", []), pt)

            for sym, entry in list(self.open_contracts.items()):
                if sym not in seen_symbols:
                    opened_dt = _opt_parse_utc(entry.get("purchased_at_utc"))
                    if (
                        opened_dt is None
                        or entry.get("buy_reason") == "detected_open_position"
                        or (now_dt - opened_dt).total_seconds() > 20.0
                    ):
                        missing_symbols.append(sym)

        if seen_symbols:
            self._persist_option_prices_cache(force=False)

        if missing_symbols and self._trading_client is not None:
            for sym in missing_symbols:
                self._reconcile_missing_open_contract(sym)

    def _active_account_pointer_path(self):
        return _cfg.LOG_ROOT / f"option_history_active_{self._scope_slug(include_account=False)}.json"

    def _read_active_account_pointer(self):
        provider, env = self._active_scope()
        ptr_file = self._active_account_pointer_path()
        if not ptr_file.exists():
            return None
        try:
            raw = json.loads(ptr_file.read_text(encoding="utf-8"))
        except Exception:
            return None
        if not isinstance(raw, dict):
            return None
        if str(raw.get("provider") or "").strip().lower() != provider:
            return None
        if str(raw.get("env") or "").strip().lower() != env:
            return None
        return self._normalize_account_number(raw.get("account_number"))

    def _write_active_account_pointer(self):
        acct = self._normalize_account_number(getattr(self, "_account_number", None))
        if not acct:
            return
        provider, env = self._active_scope()
        ptr_file = self._active_account_pointer_path()
        with self._disk_lock:
            try:
                ptr_file.parent.mkdir(parents=True, exist_ok=True)
                payload = {
                    "provider": provider,
                    "env": env,
                    "account_number": acct,
                    "updated_at_utc": datetime.now(UTC).isoformat(),
                }
                tmp_ptr = ptr_file.with_name(
                    f".{ptr_file.name}.{os.getpid()}.{threading.get_ident()}.tmp"
                )
                tmp_ptr.write_text(
                    json.dumps(payload, separators=(",", ":")), encoding="utf-8"
                )
                os.replace(tmp_ptr, ptr_file)
            except Exception as exc:
                logging.debug("OPTION_HISTORY_ACTIVE_PTR_WRITE_FAILED detail=%s", exc)

    def _cache_path(self):
        return _cfg.LOG_ROOT / f"option_history_prices_{self._scope_slug(include_account=True)}.json"

    def _state_path(self):
        return _cfg.LOG_ROOT / f"option_history_state_{self._scope_slug(include_account=True)}.json"

    @staticmethod
    def _legacy_cache_path():
        return _cfg.LOG_ROOT / "option_history_prices.json"

    @staticmethod
    def _legacy_state_path():
        return _cfg.LOG_ROOT / "option_history_state.json"

    def _load_persisted_state(self):
        """Immediately restore open & closed option histories for the active provider/env/account on startup."""
        provider, env = self._active_scope()
        if not self._normalize_account_number(getattr(self, "_account_number", None)):
            ptr_acct = self._read_active_account_pointer()
            if ptr_acct:
                self._account_number = ptr_acct
        active_acct = self._normalize_account_number(getattr(self, "_account_number", None))
        state_file = self._state_path()
        using_legacy = False
        if not state_file.exists():
            # Only migrate legacy unscoped state file for Alpaca when account isn't already isolated
            legacy_file = self._legacy_state_path()
            if provider == "alpaca" and not active_acct and legacy_file.exists():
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
        saved_acct = self._normalize_account_number(raw.get("account_number"))
        self._loaded_state_account_number = saved_acct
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
        if active_acct and saved_acct and saved_acct != active_acct:
            logging.info(
                "OPTION_HISTORY_STATE_SKIPPED reason=account_mismatch saved=%s active=%s path=%s",
                saved_acct,
                active_acct,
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
                    raw_fast = [
                        dict(pt)
                        for pt in (entry.get("fast_history") or [])
                        if isinstance(pt, dict) and (pt.get("timestamp") or pt.get("minute_utc"))
                    ]
                    if len(raw_fast) > self.MAX_FAST_HISTORY_POINTS:
                        raw_fast = raw_fast[-self.MAX_FAST_HISTORY_POINTS :]
                    restored = dict(entry)
                    restored["contract"] = s_u
                    restored["history"] = hist
                    restored["fast_history"] = raw_fast
                    restored["pre_entry_history"] = pre_hist
                    if not restored.get("parms_snapshot_id") and not restored.get("parms_snapshot"):
                        rec_snap = _resolve_parms_snapshot_for_timestamp(restored.get("purchased_at_utc"))
                        if isinstance(rec_snap, dict):
                            restored["parms_snapshot_id"] = rec_snap.get("parms_snapshot_id")
                            restored["parms_snapshot"] = rec_snap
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
                    raw_fast = [
                        dict(pt)
                        for pt in (rec.get("fast_history") or [])
                        if isinstance(pt, dict) and (pt.get("timestamp") or pt.get("minute_utc"))
                    ]
                    if len(raw_fast) > self.MAX_FAST_HISTORY_POINTS:
                        raw_fast = raw_fast[-self.MAX_FAST_HISTORY_POINTS :]
                    restored_rec = dict(rec)
                    restored_rec["history"] = hist
                    restored_rec["fast_history"] = raw_fast
                    restored_rec["pre_entry_history"] = pre_hist
                    if not restored_rec.get("parms_snapshot_id") and not restored_rec.get("parms_snapshot"):
                        rec_sell_snap = _resolve_parms_snapshot_for_timestamp(
                            restored_rec.get("sold_at_utc") or restored_rec.get("purchased_at_utc")
                        )
                        if isinstance(rec_sell_snap, dict):
                            restored_rec["parms_snapshot_id"] = rec_sell_snap.get("parms_snapshot_id")
                            restored_rec["parms_snapshot"] = rec_sell_snap
                    if not restored_rec.get("parms_snapshot_buy_id") and not restored_rec.get("parms_snapshot_buy"):
                        rec_buy_snap = _resolve_parms_snapshot_for_timestamp(
                            restored_rec.get("purchased_at_utc")
                        )
                        if isinstance(rec_buy_snap, dict):
                            restored_rec["parms_snapshot_buy_id"] = rec_buy_snap.get("parms_snapshot_id")
                            restored_rec["parms_snapshot_buy"] = rec_buy_snap
                    self._closed_ids.add(tid)
                    self.closed_contracts.append(restored_rec)
                    restored_closed += 1

            raw_orders = raw.get("filled_orders_history")
            if isinstance(raw_orders, list) and not self.filled_orders_history:
                self.filled_orders_history = [
                    dict(o) for o in raw_orders[:500] if isinstance(o, dict)
                ]

            raw_open_orders = raw.get("open_orders_history")
            if isinstance(raw_open_orders, list) and not self.open_orders_history:
                self.open_orders_history = [
                    dict(o) for o in raw_open_orders[:500] if isinstance(o, dict)
                ]

            raw_cancels = raw.get("canceled_orders_history")
            if isinstance(raw_cancels, list) and not self.canceled_orders_history:
                restored_cancels = []
                for co in raw_cancels[:500]:
                    if not isinstance(co, dict):
                        continue
                    co_copy = dict(co)
                    restored_cancels.append(co_copy)
                    co_oid = str(co_copy.get("order_id") or "").strip()
                    if co_oid and not co_copy.get("partial_fill") and float(co_copy.get("filled_qty") or 0) <= 1e-9:
                        self._canceled_order_ids.add(co_oid)
                self.canceled_orders_history = restored_cancels

        if restored_open or restored_closed or self.canceled_orders_history or self.open_orders_history:
            logging.info(
                "OPTION_HISTORY_STATE_RESTORED open=%d closed=%d open_orders=%d cancels=%d path=%s",
                restored_open,
                restored_closed,
                len(self.open_orders_history),
                len(self.canceled_orders_history),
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
                fast_hist = list(entry.get("fast_history") or [])
                open_state[sym] = {
                    **entry,
                    "history": hist[-cap:],
                    "fast_history": fast_hist[-self.MAX_FAST_HISTORY_POINTS :],
                    "pre_entry_history": pre_hist[-pre_cap:] if pre_cap > 0 else [],
                }
            for entry in self.closed_contracts[: self.MAX_CLOSED_TRADES]:
                sym = entry.get("contract")
                hist = list(entry.get("history") or [])
                pre_hist = list(entry.get("pre_entry_history") or [])
                fast_hist = list(entry.get("fast_history") or [])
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
                        "fast_history": fast_hist[-self.MAX_FAST_HISTORY_POINTS :],
                        "pre_entry_history": pre_hist[-pre_cap:] if pre_cap > 0 else [],
                    }
                )
            orders_state = list(self.filled_orders_history[-500:])
            open_orders_state = list(self.open_orders_history[-500:])
            cancels_state = list(self.canceled_orders_history[-500:])
            provider, env = self._active_scope()
        if not force and not snap and not open_state and not closed_state and not orders_state and not open_orders_state and not cancels_state:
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
                active_acct = self._normalize_account_number(getattr(self, "_account_number", None))
                state_payload = {
                    "version": 2,
                    "provider": provider,
                    "env": env,
                    "account_number": active_acct,
                    "saved_at_utc": datetime.now(UTC).isoformat(),
                    "open_contracts": open_state,
                    "closed_contracts": closed_state,
                    "filled_orders_history": orders_state,
                    "open_orders_history": open_orders_state,
                    "canceled_orders_history": cancels_state,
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
        if self._normalize_account_number(getattr(self, "_account_number", None)):
            self._write_active_account_pointer()

    def _load_persisted_option_prices_map(self, symbol_ranges):
        """Load UTC minute marks from provider/account-scoped option_history_prices JSON filtered by symbol_ranges."""
        result = {}
        if not symbol_ranges:
            return result
        provider, _ = self._active_scope()
        active_acct = self._normalize_account_number(getattr(self, "_account_number", None))
        cache_file = self._cache_path()
        if not cache_file.exists():
            legacy_cache = self._legacy_cache_path()
            if provider == "alpaca" and not active_acct and legacy_cache.exists():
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
        pos_dir = _cfg.LOG_ROOT / "positions"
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
                            ).replace(tzinfo=_tu.DISPLAY_TZ)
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
        seller_dir = _cfg.LOG_ROOT / "option_seller"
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

    @staticmethod
    def _order_attr(obj, attr, default=None):
        return obj.get(attr, default) if isinstance(obj, dict) else getattr(obj, attr, default)

    def _lookup_known_buy_info(self, sym, before_dt=None):
        """Return (buy_dt, buy_order_id, buy_price) from in-memory orders/events for sym."""
        sym_u = str(sym or "").strip().upper()
        if not sym_u:
            return None, None, None
        cutoff = as_utc(before_dt) if before_dt is not None else None
        best = None  # (dt, oid, price)

        def _consider(raw_ts, raw_oid, raw_price):
            nonlocal best
            dt = _opt_parse_utc(raw_ts)
            if dt is None:
                return
            if cutoff is not None and dt > cutoff + timedelta(seconds=5):
                return
            if best is None or dt > best[0]:
                oid_s = str(raw_oid).strip() if raw_oid else None
                pr = _opt_safe_float(raw_price, None)
                best = (dt, oid_s, pr if (pr is not None and pr > 0) else None)

        try:
            for fo in self.filled_orders_history or []:
                if not isinstance(fo, dict) or fo.get("dry_run"):
                    continue
                if str(fo.get("contract") or "").strip().upper() != sym_u:
                    continue
                if str(fo.get("side") or "").strip().lower() != "buy":
                    continue
                _consider(
                    fo.get("executed_at_utc") or fo.get("minute_utc"),
                    fo.get("order_id"),
                    fo.get("price"),
                )
            coord = getattr(self, "_coordinator", None)
            if coord is not None:
                for ev_list in (getattr(coord, "option_buy_events", None) or {}).values():
                    for ev in ev_list or ():
                        if not isinstance(ev, dict) or ev.get("dry_run"):
                            continue
                        if str(ev.get("contract") or "").strip().upper() != sym_u:
                            continue
                        _consider(
                            ev.get("executed_at_utc") or ev.get("executed_at") or ev.get("minute_utc"),
                            ev.get("order_id"),
                            ev.get("price") or ev.get("entry_price"),
                        )
        except Exception:
            pass
        return best if best is not None else (None, None, None)

    def _fetch_broker_orders_for_symbol(self, sym, limit=20):
        """Fetch recent closed orders for a single contract from the active broker."""
        if self._trading_client is None or not sym:
            return []
        try:
            if isinstance(self._trading_client, TastytradeClient):
                return list(
                    self._trading_client.get_orders(
                        status="closed", symbols=[sym], limit=limit
                    )
                    or []
                )
            from alpaca.trading.requests import GetOrdersRequest
            from alpaca.trading.enums import QueryOrderStatus

            try:
                req = GetOrdersRequest(
                    status=QueryOrderStatus.CLOSED,
                    symbols=[sym],
                    limit=limit,
                    direction=Sort.DESC,
                )
            except Exception:
                req = GetOrdersRequest(
                    status=QueryOrderStatus.CLOSED, symbols=[sym], limit=limit
                )
            return list(self._trading_client.get_orders(filter=req) or [])
        except Exception as exc:
            logging.warning(
                "OPTION_HISTORY_SYMBOL_ORDERS_FAILED contract=%s error_type=%s detail=%s",
                sym,
                type(exc).__name__,
                exc,
            )
            return []

    def _extract_symbol_filled_orders(self, orders):
        """Split broker order objects into sorted (filled_buys, filled_sells, raw_orders) lists."""
        buys = []
        sells = []
        for ord_obj in orders or []:
            raw_side = self._order_attr(ord_obj, "side", "")
            side_val = str(getattr(raw_side, "value", raw_side) or "").strip().lower()
            raw_st = self._order_attr(ord_obj, "status", "")
            st_val = str(getattr(raw_st, "value", raw_st) or "").strip().lower()
            f_qty = _opt_safe_float(self._order_attr(ord_obj, "filled_qty", None), 0.0) or 0.0
            f_price = _opt_safe_float(self._order_attr(ord_obj, "filled_avg_price", None), 0.0) or 0.0
            if side_val not in {"buy", "sell"}:
                continue
            if not (("fill" in st_val or f_qty > 0) and f_price > 0):
                continue
            f_at = (
                _opt_parse_utc(self._order_attr(ord_obj, "filled_at", None))
                or _opt_parse_utc(self._order_attr(ord_obj, "updated_at", None))
                or _opt_parse_utc(self._order_attr(ord_obj, "submitted_at", None))
                or _opt_parse_utc(self._order_attr(ord_obj, "created_at", None))
            )
            if f_at is None:
                continue
            item = {
                "order": ord_obj,
                "order_id": str(self._order_attr(ord_obj, "id", "") or "").strip() or None,
                "side": side_val,
                "qty": f_qty,
                "price": f_price,
                "filled_at": f_at,
            }
            if side_val == "buy":
                buys.append(item)
            else:
                sells.append(item)
        buys.sort(key=lambda x: x["filled_at"], reverse=True)
        sells.sort(key=lambda x: x["filled_at"], reverse=True)
        return buys, sells

    def _schedule_open_buy_time_lookup(self, sym):
        """Resolve real buy fill time & missing 1m bars for a newly detected open position in background."""
        sym_u = str(sym or "").strip().upper()
        if not sym_u or self._trading_client is None:
            return
        with self._lock:
            if sym_u in self._pending_buy_lookups:
                return
            self._pending_buy_lookups.add(sym_u)

        def _worker():
            try:
                orders = self._fetch_broker_orders_for_symbol(sym_u, limit=20)
                buys, _ = self._extract_symbol_filled_orders(orders)
                if not buys:
                    return
                latest_buy = buys[0]
                buy_dt = latest_buy["filled_at"]
                buy_oid = latest_buy["order_id"]
                buy_price = latest_buy["price"]

                with self._lock:
                    entry = self.open_contracts.get(sym_u)
                    if not isinstance(entry, dict):
                        return
                    und = entry.get("underlying")
                    now_dt = _opt_parse_utc(entry.get("last_updated_utc")) or datetime.now(UTC)
                    ep = _opt_safe_float(entry.get("entry_price"), buy_price) or buy_price
                    cp = _opt_safe_float(entry.get("current_price"), ep) or ep
                    q = float(_opt_safe_float(entry.get("qty"), 1.0) or 1.0)
                    mult = float(entry.get("multiplier") or 100.0)
                    existing_hist = list(entry.get("history") or [])

                opt_bars = self._fetch_option_bars_map({sym_u: (buy_dt, now_dt)}).get(sym_u, {})
                marks_map = self._load_live_marks_map(
                    {sym_u: (buy_dt, now_dt)}, entry_prices_by_sym={sym_u: ep}
                ).get(sym_u, {})
                stk_bars = (
                    self._fetch_stock_bars_map({und: (buy_dt, now_dt)}).get(und, {})
                    if und
                    else {}
                )
                rebuilt = self._fill_minute_gaps(
                    existing_hist,
                    buy_dt,
                    now_dt,
                    ep,
                    cp,
                    q,
                    mult,
                    bar_prices_by_min=opt_bars,
                    stock_prices_by_min=stk_bars,
                    is_closed=False,
                    live_marks_by_min=marks_map,
                )
                with self._lock:
                    cur_entry = self.open_contracts.get(sym_u)
                    if not isinstance(cur_entry, dict):
                        return
                    cur_pdt = _opt_parse_utc(cur_entry.get("purchased_at_utc"))
                    if cur_pdt is None or buy_dt < cur_pdt or cur_entry.get("buy_reason") == "detected_open_position":
                        cur_entry["purchased_at_utc"] = buy_dt.isoformat()
                        cur_entry["purchased_minute_utc"] = minute_utc(buy_dt).isoformat()
                        if buy_oid and not cur_entry.get("order_id"):
                            cur_entry["order_id"] = buy_oid
                        if cur_entry.get("buy_reason") == "detected_open_position":
                            cur_entry["buy_reason"] = "reconciled_open_position"
                        if not cur_entry.get("parms_snapshot_id") and not cur_entry.get("parms_snapshot"):
                            rec_snap = _resolve_parms_snapshot_for_timestamp(buy_dt)
                            if isinstance(rec_snap, dict):
                                cur_entry["parms_snapshot_id"] = rec_snap.get("parms_snapshot_id")
                                cur_entry["parms_snapshot"] = rec_snap
                        cur_entry["history"] = rebuilt
                self._persist_option_prices_cache(force=True)
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_OPEN_BUY_LOOKUP_FAILED contract=%s error_type=%s detail=%s",
                    sym_u,
                    type(exc).__name__,
                    exc,
                )
            finally:
                with self._lock:
                    self._pending_buy_lookups.discard(sym_u)

        threading.Thread(
            target=_worker, name=f"OPT-BUYTIME-{sym_u[-8:]}", daemon=True
        ).start()

    def _schedule_closed_trade_enrichment(self, trade_id):
        """Enrich a newly closed trade in background with exact broker buy/sell times & 1m option/stock bars."""
        tid = str(trade_id or "").strip()
        if not tid or self._trading_client is None:
            return
        with self._lock:
            if tid in self._pending_closed_enrich:
                return
            self._pending_closed_enrich.add(tid)

        def _worker():
            try:
                with self._lock:
                    rec = next(
                        (c for c in self.closed_contracts if str(c.get("trade_id") or "") == tid),
                        None,
                    )
                    if not isinstance(rec, dict):
                        return
                    sym = str(rec.get("contract") or "").strip().upper()
                    und = str(rec.get("underlying") or "").strip().upper()
                    p_dt = _opt_parse_utc(rec.get("purchased_at_utc"))
                    s_dt = _opt_parse_utc(rec.get("sold_at_utc"))
                    ep = _opt_safe_float(rec.get("entry_price"), 0.0) or 0.0
                    xp_raw = _opt_safe_float(rec.get("exit_price"), None)
                    xp = 0.0 if xp_raw is None else float(xp_raw)
                    q = float(_opt_safe_float(rec.get("qty"), 1.0) or 1.0)
                    mult = float(rec.get("multiplier") or 100.0)
                    buy_oid = rec.get("buy_order_id")
                    sell_oid = rec.get("sell_order_id")
                    is_expired_rec = bool(
                        rec.get("is_expired")
                        or rec.get("reason") == "option_expired_worthless"
                    )
                    hold_m = float(_opt_safe_float(rec.get("hold_minutes"), 0.0) or 0.0)
                    existing_hist = list(rec.get("history") or [])
                    existing_pre = list(rec.get("pre_entry_history") or [])

                if not sym or s_dt is None:
                    return

                # Verify exact broker buy/sell timestamps when hold is suspiciously short or buy_order_id is missing
                if p_dt is None or hold_m < 0.5 or not buy_oid or p_dt >= s_dt:
                    orders = self._fetch_broker_orders_for_symbol(sym, limit=20)
                    buys, sells = self._extract_symbol_filled_orders(orders)
                    matched_sell = None
                    if not is_expired_rec:
                        if sell_oid:
                            matched_sell = next(
                                (s for s in sells if s["order_id"] == str(sell_oid)),
                                None,
                            )
                        if matched_sell is None and sells:
                            matched_sell = min(
                                sells,
                                key=lambda s: abs((s["filled_at"] - s_dt).total_seconds()),
                            )
                            if abs((matched_sell["filled_at"] - s_dt).total_seconds()) > 600.0:
                                matched_sell = None
                        if matched_sell is not None:
                            s_dt = matched_sell["filled_at"]
                            if matched_sell["price"] > 0:
                                xp = matched_sell["price"]
                            if matched_sell["order_id"]:
                                sell_oid = matched_sell["order_id"]
                    matched_buy = next(
                        (b for b in buys if b["filled_at"] <= s_dt + timedelta(seconds=2)),
                        None,
                    )
                    if matched_buy is not None:
                        p_dt = matched_buy["filled_at"]
                        if matched_buy["order_id"]:
                            buy_oid = matched_buy["order_id"]
                        if ep <= 0 and matched_buy["price"] > 0:
                            ep = matched_buy["price"]

                if p_dt is None:
                    p_dt = s_dt

                pre_cap = self._pre_entry_cap()
                pre_buf = (
                    timedelta(days=max(2, int(pre_cap // 240) + 2))
                    if pre_cap > 0
                    else timedelta(0)
                )
                fetch_s = p_dt - pre_buf
                opt_bars = self._fetch_option_bars_map({sym: (fetch_s, s_dt)}).get(sym, {})
                marks_map = self._load_live_marks_map(
                    {sym: (p_dt, s_dt)}, entry_prices_by_sym={sym: ep}
                ).get(sym, {})
                stk_bars = (
                    self._fetch_stock_bars_map({und: (fetch_s, s_dt)}).get(und, {})
                    if und
                    else {}
                )
                rebuilt = self._fill_minute_gaps(
                    existing_hist,
                    p_dt,
                    s_dt,
                    ep,
                    xp,
                    q,
                    mult,
                    bar_prices_by_min=opt_bars,
                    stock_prices_by_min=stk_bars,
                    is_closed=True,
                    live_marks_by_min=marks_map,
                )
                pre_hist = self._build_pre_entry_history(
                    p_dt,
                    ep,
                    q,
                    mult,
                    opt_bars_by_min=opt_bars,
                    stk_bars_by_min=stk_bars,
                ) or existing_pre
                new_hold = round(max(0.0, (s_dt - p_dt).total_seconds() / 60.0), 2)
                cost_b = round(ep * q * mult, 2)
                proceeds = round(xp * q * mult, 2)
                pnl_d = round(proceeds - cost_b, 2)
                pnl_p = round((pnl_d / cost_b) * 100.0, 2) if cost_b > 0 else 0.0

                with self._lock:
                    target = next(
                        (c for c in self.closed_contracts if str(c.get("trade_id") or "") == tid),
                        None,
                    )
                    if not isinstance(target, dict):
                        return
                    target["purchased_at_utc"] = p_dt.isoformat()
                    target["sold_at_utc"] = s_dt.isoformat()
                    target["hold_minutes"] = new_hold
                    target["entry_price"] = round(ep, 4)
                    target["exit_price"] = round(xp, 4)
                    target["cost_basis"] = cost_b
                    target["proceeds"] = proceeds
                    target["total_pnl_dollars"] = pnl_d
                    target["total_pnl_pct"] = pnl_p
                    if buy_oid:
                        target["buy_order_id"] = str(buy_oid)
                    if sell_oid:
                        target["sell_order_id"] = str(sell_oid)
                    target["history"] = rebuilt
                    target["pre_entry_history"] = pre_hist
                    if opt_bars or marks_map:
                        target["history_source"] = "backfilled+sell"
                    if not target.get("parms_snapshot_buy_id") and not target.get("parms_snapshot_buy"):
                        rec_buy_snap = _resolve_parms_snapshot_for_timestamp(p_dt)
                        if isinstance(rec_buy_snap, dict):
                            target["parms_snapshot_buy_id"] = rec_buy_snap.get("parms_snapshot_id")
                            target["parms_snapshot_buy"] = rec_buy_snap
                self._persist_option_prices_cache(force=True)
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_CLOSED_ENRICH_FAILED trade_id=%s error_type=%s detail=%s",
                    tid,
                    type(exc).__name__,
                    exc,
                )
            finally:
                with self._lock:
                    self._pending_closed_enrich.discard(tid)

        threading.Thread(
            target=_worker, name=f"OPT-ENRICH-{tid[:8]}", daemon=True
        ).start()

    def _reconcile_missing_open_contract(self, sym):
        if self._trading_client is None:
            return

        tracked_oid = None
        open_snap = None
        with self._lock:
            existing_open = self.open_contracts.get(sym)
            if isinstance(existing_open, dict):
                open_snap = dict(existing_open)
                if existing_open.get("order_id"):
                    tracked_oid = str(existing_open.get("order_id")).strip()

        orders = self._fetch_broker_orders_for_symbol(sym, limit=20)
        filled_buys, filled_sells = self._extract_symbol_filled_orders(orders or [])
        sell_item = filled_sells[0] if filled_sells else None

        canceled_buy_order = None
        if sell_item is None:
            for ord_obj in orders or []:
                raw_side = self._order_attr(ord_obj, "side", "")
                side_val = str(getattr(raw_side, "value", raw_side) or "").strip().lower()
                raw_st = self._order_attr(ord_obj, "status", "")
                st_val = str(getattr(raw_st, "value", raw_st) or "").strip().lower()
                f_qty = _opt_safe_float(self._order_attr(ord_obj, "filled_qty", None), 0.0) or 0.0
                if (
                    side_val == "buy"
                    and st_val in {"canceled", "cancelled", "expired", "rejected"}
                    and f_qty <= 1e-9
                ):
                    ord_id_s = str(self._order_attr(ord_obj, "id", "") or "").strip()
                    if not tracked_oid or not ord_id_s or ord_id_s == tracked_oid:
                        canceled_buy_order = ord_obj
                        break

            if canceled_buy_order is not None:
                c_oid = self._order_attr(canceled_buy_order, "id", None)
                raw_cst = self._order_attr(canceled_buy_order, "status", "canceled")
                c_st = str(getattr(raw_cst, "value", raw_cst) or "canceled").lower()
                c_qty = _opt_safe_float(self._order_attr(canceled_buy_order, "qty", None), None)
                c_at = _opt_parse_utc(
                    self._order_attr(canceled_buy_order, "canceled_at", None)
                    or self._order_attr(canceled_buy_order, "expired_at", None)
                    or self._order_attr(canceled_buy_order, "failed_at", None)
                    or self._order_attr(canceled_buy_order, "updated_at", None)
                    or self._order_attr(canceled_buy_order, "submitted_at", None)
                ) or datetime.now(UTC)
                c_sub_at = (
                    self._order_attr(canceled_buy_order, "submitted_at", None)
                    or self._order_attr(canceled_buy_order, "created_at", None)
                    or c_at
                )
                self.record_order_canceled(
                    contract=sym,
                    side="buy",
                    order_id=c_oid,
                    canceled_at=c_at,
                    submitted_at=c_sub_at,
                    order_qty=c_qty,
                    filled_qty=0.0,
                    reason=f"reconciled_{c_st}",
                    status=c_st,
                    notify_coordinator=True,
                )
                return
            if tracked_oid and tracked_oid in self._canceled_order_ids:
                self.record_order_canceled(
                    contract=sym,
                    side="buy",
                    order_id=tracked_oid,
                    canceled_at=datetime.now(UTC),
                    filled_qty=0.0,
                    reason="reconciled_canceled",
                    status="canceled",
                    notify_coordinator=True,
                )
                return

            # No filled sell order and no canceled buy: check broker OPEXP expiration activity or expired OCC date
            matched_buy = None
            if tracked_oid and filled_buys:
                matched_buy = next(
                    (b for b in filled_buys if b.get("order_id") == tracked_oid),
                    None,
                )
            if matched_buy is None and filled_buys:
                matched_buy = filled_buys[0]

            p_dt = (
                matched_buy["filled_at"]
                if matched_buy
                else (_opt_parse_utc(open_snap.get("purchased_at_utc")) if open_snap else None)
            )
            eff_entry_p = (
                matched_buy["price"]
                if matched_buy
                else (_opt_safe_float(open_snap.get("entry_price"), None) if open_snap else None)
            )
            eff_buy_oid = (
                matched_buy["order_id"] if matched_buy else tracked_oid
            )

            opexp_acts = self._fetch_broker_opexp_activities(
                self._trading_client, symbols=[sym], limit=25
            )
            if opexp_acts and (open_snap is not None or matched_buy is not None):
                act = opexp_acts[0]
                exp_dt, exp_date_str = self._resolve_option_expiry_close_dt(
                    sym,
                    act_date_str=act.get("date"),
                    tx_time_raw=act.get("transaction_time"),
                    purchased_dt=p_dt,
                )
                exp_qty = (
                    _opt_safe_float(act.get("qty"), None)
                    or (_opt_safe_float(open_snap.get("qty"), None) if open_snap else None)
                    or (matched_buy["qty"] if matched_buy else 1.0)
                )
                net_amt = _opt_safe_float(act.get("net_amount"), 0.0) or 0.0
                eff_exit_px = (
                    round(max(0.0, net_amt / (exp_qty * 100.0)), 4)
                    if (net_amt > 0 and exp_qty > 0)
                    else 0.0
                )
                act_id = str(act.get("activity_id") or "").strip() or None
                tid = (
                    f"OPEXP:{act_id}"
                    if act_id
                    else f"OPEXP:{sym}:{exp_date_str}:{eff_buy_oid or int((p_dt or exp_dt).timestamp())}"
                )
                self.record_sell(
                    contract=sym,
                    underlying=(open_snap.get("underlying") if open_snap else None),
                    is_option=True,
                    qty=exp_qty,
                    exit_price=eff_exit_px,
                    sold_at=exp_dt,
                    order_id=None,
                    trade_id_override=tid,
                    reason="option_expired_worthless",
                    entry_price=eff_entry_p,
                    purchased_at=p_dt,
                    buy_order_id=eff_buy_oid,
                    is_expired=True,
                    expiry_activity_id=act_id,
                    dry_run=False,
                )
                return

            parsed_opt, parsed_und, _, _, occ_exp = _parse_occ_contract(sym)
            if parsed_opt and occ_exp and (open_snap is not None or matched_buy is not None):
                try:
                    exp_d = date.fromisoformat(occ_exp)
                except ValueError:
                    exp_d = None
                if exp_d is not None:
                    now_et = datetime.now(UTC).astimezone(MARKET_TZ)
                    past_exp = (
                        now_et.date() > exp_d
                        or (now_et.date() == exp_d and now_et.time() >= clock_time(17, 30))
                    )
                    bought_on_or_before = (
                        p_dt is None or p_dt.astimezone(MARKET_TZ).date() <= exp_d
                    )
                    if past_exp and bought_on_or_before:
                        exp_dt, exp_date_str = self._resolve_option_expiry_close_dt(
                            sym,
                            act_date_str=occ_exp,
                            purchased_dt=p_dt,
                        )
                        exp_qty = (
                            (_opt_safe_float(open_snap.get("qty"), None) if open_snap else None)
                            or (matched_buy["qty"] if matched_buy else 1.0)
                        )
                        tid = f"OPEXP:{sym}:{exp_date_str}:{eff_buy_oid or int((p_dt or exp_dt).timestamp())}"
                        self.record_sell(
                            contract=sym,
                            underlying=(open_snap.get("underlying") if open_snap else parsed_und),
                            is_option=True,
                            qty=exp_qty,
                            exit_price=0.0,
                            sold_at=exp_dt,
                            order_id=None,
                            trade_id_override=tid,
                            reason="option_expired_worthless",
                            entry_price=eff_entry_p,
                            purchased_at=p_dt,
                            buy_order_id=eff_buy_oid,
                            is_expired=True,
                            expiry_activity_id=None,
                            dry_run=False,
                        )
                        return
            return

        f_at = sell_item["filled_at"]
        # Match the latest filled buy order at or before this sell fill so hold time & bars are exact
        matched_buy = next(
            (b for b in filled_buys if b["filled_at"] <= f_at + timedelta(seconds=2)),
            None,
        )
        prov_tag = (
            "tastytrade"
            if isinstance(self._trading_client, TastytradeClient)
            else "alpaca"
        )
        self.record_sell(
            contract=sym,
            underlying=None,
            is_option=_is_option_contract_symbol(sym),
            qty=sell_item["qty"],
            exit_price=sell_item["price"],
            sold_at=f_at,
            order_id=sell_item["order_id"],
            reason=f"{prov_tag}_order_reconciled",
            entry_price=matched_buy["price"] if matched_buy else None,
            purchased_at=matched_buy["filled_at"] if matched_buy else None,
            buy_order_id=matched_buy["order_id"] if matched_buy else None,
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
        trade_id_override=None,
        is_expired=False,
        expiry_activity_id=None,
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

        needs_enrichment = False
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
            raw_exit = _opt_safe_float(exit_price, None)
            if raw_exit is None:
                raw_exit = _opt_safe_float(
                    open_entry.get("current_price") if open_entry else None,
                    None,
                )
            eff_exit = float(raw_exit) if raw_exit is not None else float(eff_entry or 0.0)
            if eff_entry is None or eff_entry <= 0:
                eff_entry = eff_exit

            base_history = list(open_entry.get("history") or []) if open_entry else []
            base_fast_history = list(open_entry.get("fast_history") or []) if open_entry else []
            pre_hist = list(open_entry.get("pre_entry_history") or []) if open_entry else []

            # Resolve true purchase timestamp without letting a post-restart first_seen_at
            # or detected_open_position clock clobber an earlier real buy fill timestamp.
            arg_pdt = _opt_parse_utc(purchased_at)
            open_pdt = (
                _opt_parse_utc(open_entry.get("purchased_at_utc"))
                if open_entry
                else None
            )
            known_buy_dt, known_buy_oid, _ = self._lookup_known_buy_info(
                sym, before_dt=sold_dt
            )
            earliest_hist_dt = None
            for pt in base_history:
                if not isinstance(pt, dict) or pt.get("pre_entry"):
                    continue
                pt_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc"))
                if pt_dt is not None and pt_dt <= sold_dt + timedelta(seconds=5):
                    if earliest_hist_dt is None or pt_dt < earliest_hist_dt:
                        earliest_hist_dt = pt_dt

            if buy_order_id and arg_pdt is not None and arg_pdt <= sold_dt + timedelta(seconds=5):
                # Authoritative broker buy order timestamp from reconciliation
                eff_purchased_dt = min(arg_pdt, sold_dt)
            else:
                candidates = [
                    dt
                    for dt in (arg_pdt, open_pdt, known_buy_dt, earliest_hist_dt)
                    if dt is not None and dt <= sold_dt + timedelta(seconds=5)
                ]
                eff_purchased_dt = min(candidates) if candidates else sold_dt
                if eff_purchased_dt > sold_dt:
                    eff_purchased_dt = sold_dt

            eff_buy_order_id = (
                buy_order_id
                or (open_entry.get("order_id") if open_entry else None)
                or known_buy_oid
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

            trade_id = (
                str(trade_id_override).strip()
                if trade_id_override
                else (str(order_id) if order_id else f"{sym}@{sold_dt.isoformat()}")
            )
            if not base_fast_history and self.closed_contracts:
                for prev_rec in self.closed_contracts:
                    if prev_rec.get("fast_history"):
                        same_tid = (
                            trade_id in self._closed_ids
                            and prev_rec.get("trade_id") == trade_id
                        )
                        same_close = False
                        if not same_tid and str(prev_rec.get("contract") or "").upper() == sym:
                            prev_sdt = _opt_parse_utc(prev_rec.get("sold_at_utc"))
                            if prev_sdt is not None and abs((prev_sdt - sold_dt).total_seconds()) <= 90.0:
                                same_close = True
                        if same_tid or same_close:
                            base_fast_history = list(prev_rec.get("fast_history") or [])
                            break

            live_stk = self._lookup_live_stock_price(eff_und, sold_dt)
            stk_by_min = {minute_utc(sold_dt): live_stk} if live_stk is not None else {}
            # Seed in-memory stock closes across [eff_purchased_dt, sold_dt] for accurate tooltip context
            coord = getattr(self, "_coordinator", None)
            if coord is not None and eff_und:
                kin_map = getattr(coord, "kinematics_history", None) or {}
                s_min_k = minute_utc(eff_purchased_dt)
                e_min_k = minute_utc(sold_dt)
                for prov in _provider_priority_order():
                    for h in kin_map.get((prov, eff_und), []) or []:
                        hm = _hist_minute_utc(h)
                        hc = _opt_safe_float(h.get("close"), None)
                        if hm is not None and hc is not None and hc > 0 and s_min_k <= hm <= e_min_k:
                            stk_by_min.setdefault(hm, float(hc))

            # Immediately hydrate from local live marks (positions/seller logs + persisted cache) if sparse
            local_marks = {}
            expected_mins = max(1, int(hold_minutes) + 1)
            if len(base_history) < expected_mins:
                try:
                    local_marks = self._load_live_marks_map(
                        {sym: (eff_purchased_dt, sold_dt)},
                        entry_prices_by_sym={sym: eff_entry},
                    ).get(sym, {})
                except Exception:
                    local_marks = {}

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
                live_marks_by_min=local_marks,
            )

            fast_hist = []
            if base_fast_history:
                fast_hist = [dict(pt) for pt in base_fast_history if isinstance(pt, dict)]
                if eff_exit >= 0:
                    sell_fast_pt = self._build_point(
                        sold_dt,
                        eff_exit,
                        eff_entry,
                        eff_qty,
                        mult,
                        source="order_fill",
                        stock_price=live_stk,
                    )
                    self._upsert_fast_tick(fast_hist, sell_fast_pt)

            carry_only_pts = sum(
                1 for pt in rebuilt_hist if pt.get("source") == "carry_forward"
            )
            needs_enrichment = bool(
                self._trading_client is not None
                and (
                    hold_minutes < 0.5
                    or not eff_buy_order_id
                    or carry_only_pts > 0
                    or len(rebuilt_hist) <= 2
                )
            )

            buy_snap = (
                dict(open_entry.get("parms_snapshot"))
                if (open_entry and isinstance(open_entry.get("parms_snapshot"), dict))
                else None
            )
            buy_snap_id = (
                (open_entry.get("parms_snapshot_id") if open_entry else None)
                or (buy_snap.get("parms_snapshot_id") if buy_snap else None)
            )
            if buy_snap is None and not buy_snap_id:
                rec_buy_snap = _resolve_parms_snapshot_for_timestamp(eff_purchased_dt)
                if isinstance(rec_buy_snap, dict):
                    buy_snap = rec_buy_snap
                    buy_snap_id = rec_buy_snap.get("parms_snapshot_id")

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
                "is_expired": bool(is_expired),
                "expiry_activity_id": (
                    str(expiry_activity_id).strip() if expiry_activity_id else None
                ),
                "dry_run": False,
                "history_source": (
                    f"{open_entry.get('history_source')}+{'expired' if is_expired else 'sell'}"
                    if open_entry and open_entry.get("history_source")
                    else ("live+expired" if is_expired else "live+sell")
                ),
                "parms_snapshot_buy_id": buy_snap_id,
                "parms_snapshot_buy": buy_snap,
                "parms_snapshot_id": None,
                "parms_snapshot": None,
                "pre_entry_history": pre_hist,
                "history": rebuilt_hist,
                "fast_history": fast_hist,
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
        if needs_enrichment:
            self._schedule_closed_trade_enrichment(trade_id)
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

    def record_order_canceled(
        self,
        contract,
        underlying=None,
        side="buy",
        order_id=None,
        canceled_at=None,
        order_qty=None,
        filled_qty=0.0,
        reason=None,
        status="canceled",
        dry_run=False,
        notify_coordinator=False,
        submitted_at=None,
    ):
        """Record a canceled/expired/rejected option order and ensure it is never treated as an open position."""
        if dry_run:
            return None
        sym = str(contract or "").strip().upper()
        if not sym:
            return None
        parsed_opt, parsed_und, right, strike, expiry = _parse_occ_contract(sym)
        eff_und = str(underlying or parsed_und or sym).strip().upper()
        side_l = str(side or "buy").strip().lower()
        if side_l not in {"buy", "sell"}:
            side_l = "buy"
        oid_str = str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        cancel_dt = _opt_parse_utc(canceled_at) or datetime.now(UTC)
        sub_dt = _opt_parse_utc(submitted_at) if submitted_at is not None else None
        f_qty = _opt_safe_float(filled_qty, 0.0) or 0.0
        o_qty = _opt_safe_float(order_qty, None)
        rem_qty = (
            max(1.0, o_qty - f_qty)
            if (o_qty is not None and o_qty > f_qty)
            else (o_qty if (o_qty is not None and o_qty > 0) else 1.0)
        )
        clean_rem = (
            int(round(rem_qty))
            if abs(rem_qty - round(rem_qty)) < 1e-6
            else round(rem_qty, 4)
        )
        clean_fq = (
            int(round(f_qty))
            if abs(f_qty - round(f_qty)) < 1e-6
            else round(f_qty, 4)
        )
        is_partial = f_qty > 1e-9
        st_clean = str(status or "canceled").strip().lower()

        state_changed = False
        with self._lock:
            if sub_dt is None and oid_str:
                for oo in self.open_orders_history:
                    if str(oo.get("order_id") or "").strip() == oid_str:
                        sub_dt = _opt_parse_utc(oo.get("submitted_at_utc") or oo.get("executed_at_utc"))
                        if sub_dt is not None:
                            break
            if sub_dt is None and side_l == "buy":
                oc_match = self.open_contracts.get(sym)
                if isinstance(oc_match, dict):
                    oc_oid = str(oc_match.get("order_id") or "").strip() or None
                    if (not oid_str) or (not oc_oid) or (oc_oid == oid_str):
                        sub_dt = _opt_parse_utc(oc_match.get("purchased_at_utc"))
            if sub_dt is None:
                for prev_co in self.canceled_orders_history:
                    if oid_str and prev_co.get("order_id") == oid_str and prev_co.get("submitted_at_utc"):
                        sub_dt = _opt_parse_utc(prev_co.get("submitted_at_utc"))
                        if sub_dt is not None:
                            break
            eff_sub_dt = sub_dt or cancel_dt

            if oid_str and self.open_orders_history:
                before_len = len(self.open_orders_history)
                self.open_orders_history = [
                    oo for oo in self.open_orders_history
                    if str(oo.get("order_id") or "").strip() != oid_str
                ]
                if len(self.open_orders_history) != before_len:
                    state_changed = True

            rec = {
                "order_id": oid_str,
                "symbol": eff_und,
                "contract": sym,
                "side": side_l,
                "qty": clean_rem,
                "filled_qty": clean_fq,
                "partial_fill": bool(is_partial),
                "submitted_at_utc": eff_sub_dt.isoformat(),
                "executed_at_utc": cancel_dt.isoformat(),
                "canceled_at_utc": cancel_dt.isoformat(),
                "minute_utc": minute_utc(cancel_dt).isoformat(),
                "reason": reason or f"limit_{st_clean}",
                "status": st_clean,
                "dry_run": False,
            }

            replaced = False
            for idx, existing in enumerate(self.canceled_orders_history):
                if oid_str and existing.get("order_id") == oid_str:
                    self.canceled_orders_history[idx] = rec
                    replaced = True
                    state_changed = True
                    break
                if (
                    not oid_str
                    and not existing.get("order_id")
                    and existing.get("contract") == sym
                    and existing.get("side") == side_l
                    and existing.get("minute_utc") == rec["minute_utc"]
                ):
                    self.canceled_orders_history[idx] = rec
                    replaced = True
                    state_changed = True
                    break
            if not replaced:
                self.canceled_orders_history.append(rec)
                self.canceled_orders_history.sort(
                    key=lambda item: str(item.get("canceled_at_utc") or item.get("executed_at_utc") or "")
                )
                if len(self.canceled_orders_history) > 500:
                    del self.canceled_orders_history[:-500]
                state_changed = True

            if not is_partial and oid_str:
                if oid_str not in self._canceled_order_ids:
                    self._canceled_order_ids.add(oid_str)
                    state_changed = True

            if side_l == "buy":
                existing_open = self.open_contracts.get(sym)
                if isinstance(existing_open, dict):
                    ex_oid = str(existing_open.get("order_id") or "").strip() or None
                    oid_matches = (not oid_str) or (not ex_oid) or (ex_oid == oid_str)
                    if oid_matches:
                        mult = float(existing_open.get("multiplier") or 100.0)
                        ex_qty = _opt_safe_float(existing_open.get("qty"), 0.0) or 0.0
                        if not is_partial:
                            if o_qty is not None and ex_qty > o_qty + 1e-6:
                                new_qty = ex_qty - o_qty
                                ep = _opt_safe_float(existing_open.get("entry_price"), 0.0) or 0.0
                                cp = _opt_safe_float(existing_open.get("current_price"), ep) or ep
                                existing_open["qty"] = (
                                    int(round(new_qty))
                                    if abs(new_qty - round(new_qty)) < 1e-6
                                    else round(new_qty, 4)
                                )
                                existing_open["cost_basis"] = round(ep * new_qty * mult, 2)
                                existing_open["market_value"] = round(cp * new_qty * mult, 2)
                                existing_open["pnl_dollars"] = round(
                                    existing_open["market_value"] - existing_open["cost_basis"], 2
                                )
                                existing_open["pnl_pct"] = round(
                                    (existing_open["pnl_dollars"] / existing_open["cost_basis"]) * 100.0
                                    if existing_open["cost_basis"] > 0
                                    else 0.0,
                                    2,
                                )
                                existing_open["last_updated_utc"] = cancel_dt.isoformat()
                                state_changed = True
                            else:
                                self.open_contracts.pop(sym, None)
                                state_changed = True
                        else:
                            # Partial fill before cancel: trim open position qty to filled portion
                            if o_qty is not None and ex_qty >= o_qty - 1e-6:
                                new_qty = max(f_qty, ex_qty - (o_qty - f_qty))
                            else:
                                new_qty = f_qty
                            ep = _opt_safe_float(existing_open.get("entry_price"), 0.0) or 0.0
                            cp = _opt_safe_float(existing_open.get("current_price"), ep) or ep
                            existing_open["qty"] = (
                                int(round(new_qty))
                                if abs(new_qty - round(new_qty)) < 1e-6
                                else round(new_qty, 4)
                            )
                            existing_open["cost_basis"] = round(ep * new_qty * mult, 2)
                            existing_open["market_value"] = round(cp * new_qty * mult, 2)
                            existing_open["pnl_dollars"] = round(
                                existing_open["market_value"] - existing_open["cost_basis"], 2
                            )
                            existing_open["pnl_pct"] = round(
                                (existing_open["pnl_dollars"] / existing_open["cost_basis"]) * 100.0
                                if existing_open["cost_basis"] > 0
                                else 0.0,
                                2,
                            )
                            existing_open["last_updated_utc"] = cancel_dt.isoformat()
                            state_changed = True
            elif side_l == "sell" and not is_partial:
                # If a LIMIT sell canceled unfilled after record_sell() prematurely closed it,
                # remove the bogus closed trade and restore the still-held open contract.
                removed_closed = None
                if oid_str:
                    for idx, item in enumerate(self.closed_contracts):
                        if (
                            item.get("sell_order_id") == oid_str
                            or item.get("trade_id") == oid_str
                        ):
                            removed_closed = self.closed_contracts.pop(idx)
                            self._closed_ids.discard(removed_closed.get("trade_id"))
                            state_changed = True
                            break
                if removed_closed is not None and sym not in self.open_contracts:
                    ep = _opt_safe_float(removed_closed.get("entry_price"), 0.0) or 0.0
                    cp = _opt_safe_float(removed_closed.get("exit_price"), ep) or ep
                    q_rest = _opt_safe_float(removed_closed.get("qty"), 1.0) or 1.0
                    mult = float(removed_closed.get("multiplier") or 100.0)
                    cb = round(ep * q_rest * mult, 2)
                    mv = round(cp * q_rest * mult, 2)
                    pnl_d = round(mv - cb, 2)
                    pnl_p = round((pnl_d / cb) * 100.0, 2) if cb > 0 else 0.0
                    p_dt = _opt_parse_utc(removed_closed.get("purchased_at_utc")) or cancel_dt
                    self.open_contracts[sym] = {
                        "contract": sym,
                        "underlying": removed_closed.get("underlying") or eff_und,
                        "is_option": bool(removed_closed.get("is_option", parsed_opt)),
                        "right": removed_closed.get("right") or right,
                        "strike": removed_closed.get("strike") if removed_closed.get("strike") is not None else strike,
                        "expiry": removed_closed.get("expiry") or expiry,
                        "qty": removed_closed.get("qty") or clean_rem,
                        "multiplier": mult,
                        "entry_price": round(ep, 4),
                        "cost_basis": cb,
                        "purchased_at_utc": p_dt.isoformat(),
                        "purchased_minute_utc": minute_utc(p_dt).isoformat(),
                        "order_id": removed_closed.get("buy_order_id"),
                        "buy_reason": "restored_after_sell_cancel",
                        "dry_run": False,
                        "current_price": round(cp, 4),
                        "market_value": mv,
                        "pnl_dollars": pnl_d,
                        "pnl_pct": pnl_p,
                        "last_updated_utc": cancel_dt.isoformat(),
                        "history_source": "live",
                        "parms_snapshot_id": removed_closed.get("parms_snapshot_buy_id"),
                        "parms_snapshot": removed_closed.get("parms_snapshot_buy"),
                        "pre_entry_history": list(removed_closed.get("pre_entry_history") or []),
                        "history": list(removed_closed.get("history") or []),
                        "fast_history": list(removed_closed.get("fast_history") or []),
                    }

        if state_changed:
            self._persist_option_prices_cache(force=True)

        if notify_coordinator:
            coord = getattr(self, "_coordinator", None)
            if coord is not None and hasattr(coord, "record_option_cancel_event"):
                try:
                    coord.record_option_cancel_event(
                        symbol=eff_und,
                        canceled_at=cancel_dt,
                        submitted_at=eff_sub_dt,
                        contract=sym,
                        side=side_l,
                        qty=clean_rem,
                        filled_qty=clean_fq,
                        order_id=oid_str,
                        reason=rec["reason"],
                        status=st_clean,
                        dry_run=False,
                    )
                except Exception:
                    pass
        return rec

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
                oq = _opt_safe_float(getattr(ord_obj, "qty", None), None)
                fat = getattr(ord_obj, "filled_at", None) or getattr(
                    ord_obj, "updated_at", None
                )
                cat = (
                    getattr(ord_obj, "canceled_at", None)
                    or getattr(ord_obj, "expired_at", None)
                    or getattr(ord_obj, "failed_at", None)
                    or getattr(ord_obj, "updated_at", None)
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
                    sub_at_ord = (
                        getattr(ord_obj, "submitted_at", None)
                        or getattr(ord_obj, "created_at", None)
                    )
                    self.record_order_canceled(
                        contract=sym,
                        side=side,
                        order_id=oid_str,
                        canceled_at=cat,
                        submitted_at=sub_at_ord,
                        order_qty=oq,
                        filled_qty=fq or 0.0,
                        reason=f"order_{st}",
                        status=st,
                        notify_coordinator=True,
                    )
                    return

        threading.Thread(
            target=_poll_fill, name=f"OPT-FILL-{oid_str[:8]}", daemon=True
        ).start()

    # Broker historical bar fetching & startup_backfill live in OptionHistoryBackfillMixin
    # (lib/multistream/trackers/history_backfill.py).

    def _run_start_dt(self):
        coord = getattr(self, "_coordinator", None)
        started = getattr(coord, "started_at", None) if coord is not None else None
        return as_utc(started or getattr(self, "_started_at", None) or datetime.now(UTC))

    @staticmethod
    def _extract_underlying(contract=None, underlying=None):
        und_u = str(underlying or "").strip().upper()
        if und_u:
            return und_u
        con_u = str(contract or "").strip().upper()
        if not con_u:
            return None
        parsed = _parse_occ_contract(con_u)
        if parsed and parsed[0]:
            return str(parsed[0]).strip().upper()
        m = re.match(r"^([A-Z]{1,6})\d{6}[CP]\d{8}$", con_u)
        return m.group(1) if m else None

    @classmethod
    def _matches_symbol_filter(
        cls,
        contract=None,
        underlying=None,
        include_symbols=None,
        exclude_symbols=None,
    ):
        if include_symbols is None and exclude_symbols is None:
            return True
        und = cls._extract_underlying(contract=contract, underlying=underlying)
        if include_symbols is not None:
            inc = {
                str(s or "").strip().upper()
                for s in include_symbols
                if str(s or "").strip()
            }
            if not und or und not in inc:
                return False
        if exclude_symbols is not None:
            exc = {
                str(s or "").strip().upper()
                for s in exclude_symbols
                if str(s or "").strip()
            }
            if und and und in exc:
                return False
        return True

    def _compute_order_counts(
        self, target_date_et=None, include_symbols=None, exclude_symbols=None
    ):
        """Return deduplicated executed buy/sell order counts (all-time or filtered to one US/Eastern date)."""
        buy_keys, buy_cm = set(), set()
        sell_keys, sell_cm = set(), set()

        def _add(keys, cm_set, oid, contract, ts_raw):
            oid_s = str(oid).strip() if oid else ""
            if oid_s and oid_s in self._canceled_order_ids:
                return
            con_s = str(contract or "").strip().upper()
            ts_dt = _opt_parse_utc(ts_raw)
            if target_date_et is not None:
                if ts_dt is None or ts_dt.astimezone(MARKET_TZ).date() != target_date_et:
                    return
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
            if not self._matches_symbol_filter(
                fo.get("contract"),
                fo.get("underlying") or fo.get("symbol"),
                include_symbols=include_symbols,
                exclude_symbols=exclude_symbols,
            ):
                continue
            side = str(fo.get("side") or "").lower()
            ts_raw = fo.get("minute_utc") or fo.get("executed_at_utc") or fo.get("filled_at_utc")
            if side == "buy":
                _add(buy_keys, buy_cm, fo.get("order_id"), fo.get("contract"), ts_raw)
            elif side == "sell":
                _add(sell_keys, sell_cm, fo.get("order_id"), fo.get("contract"), ts_raw)

        for c in self.open_contracts.values():
            if not isinstance(c, dict) or c.get("dry_run"):
                continue
            if not self._matches_symbol_filter(
                c.get("contract"),
                c.get("underlying"),
                include_symbols=include_symbols,
                exclude_symbols=exclude_symbols,
            ):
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
            if not self._matches_symbol_filter(
                c.get("contract"),
                c.get("underlying"),
                include_symbols=include_symbols,
                exclude_symbols=exclude_symbols,
            ):
                continue
            if c.get("buy_order_id") or c.get("purchased_at_utc"):
                _add(
                    buy_keys,
                    buy_cm,
                    c.get("buy_order_id"),
                    c.get("contract"),
                    c.get("purchased_at_utc"),
                )
            if not (c.get("is_expired") and not c.get("sell_order_id")):
                _add(
                    sell_keys,
                    sell_cm,
                    c.get("sell_order_id"),
                    c.get("contract"),
                    c.get("sold_at_utc"),
                )

        coord = getattr(self, "_coordinator", None)
        if coord is not None:
            for sym_k, ev_list in (getattr(coord, "option_buy_events", {}) or {}).items():
                for ev in ev_list or ():
                    if isinstance(ev, dict) and not ev.get("dry_run"):
                        if not self._matches_symbol_filter(
                            ev.get("contract"),
                            ev.get("underlying") or ev.get("symbol") or sym_k,
                            include_symbols=include_symbols,
                            exclude_symbols=exclude_symbols,
                        ):
                            continue
                        _add(
                            buy_keys,
                            buy_cm,
                            ev.get("order_id"),
                            ev.get("contract"),
                            ev.get("minute_utc") or ev.get("executed_at_utc"),
                        )
            for sym_k, ev_list in (getattr(coord, "option_sell_events", {}) or {}).items():
                for ev in ev_list or ():
                    if isinstance(ev, dict) and not ev.get("dry_run"):
                        if not self._matches_symbol_filter(
                            ev.get("contract"),
                            ev.get("underlying") or ev.get("symbol") or sym_k,
                            include_symbols=include_symbols,
                            exclude_symbols=exclude_symbols,
                        ):
                            continue
                        _add(
                            sell_keys,
                            sell_cm,
                            ev.get("order_id"),
                            ev.get("contract"),
                            ev.get("minute_utc") or ev.get("executed_at_utc"),
                        )

        return len(buy_keys), len(sell_keys)

    def _compute_overall_order_counts(self, include_symbols=None, exclude_symbols=None):
        """Return deduplicated total executed buy/sell order counts across history + live session."""
        return self._compute_order_counts(
            target_date_et=None,
            include_symbols=include_symbols,
            exclude_symbols=exclude_symbols,
        )

    def get_buyer_summary(self, include_symbols=None, exclude_symbols=None):
        with self._lock:
            items = [
                c
                for c in self.open_contracts.values()
                if isinstance(c, dict)
                and self._matches_symbol_filter(
                    c.get("contract"),
                    c.get("underlying"),
                    include_symbols=include_symbols,
                    exclude_symbols=exclude_symbols,
                )
            ]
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
            overall_buys, _ = self._compute_overall_order_counts(
                include_symbols=include_symbols,
                exclude_symbols=exclude_symbols,
            )
            et_today = datetime.now(MARKET_TZ).date()
            today_buys, _ = self._compute_order_counts(
                target_date_et=et_today,
                include_symbols=include_symbols,
                exclude_symbols=exclude_symbols,
            )
            run_start = self._run_start_dt()
            live_buy_contracts = set()
            today_buy_contracts = set()
            coord = getattr(self, "_coordinator", None)
            if coord is not None:
                for sym_k, ev_list in (getattr(coord, "option_buy_events", {}) or {}).items():
                    for ev in ev_list or ():
                        if isinstance(ev, dict) and not ev.get("dry_run") and ev.get("contract"):
                            if not self._matches_symbol_filter(
                                ev.get("contract"),
                                ev.get("underlying") or ev.get("symbol") or sym_k,
                                include_symbols=include_symbols,
                                exclude_symbols=exclude_symbols,
                            ):
                                continue
                            con_u = str(ev.get("contract")).strip().upper()
                            ev_dt = _opt_parse_utc(ev.get("executed_at_utc") or ev.get("minute_utc"))
                            if ev_dt is not None and ev_dt >= run_start:
                                live_buy_contracts.add(con_u)
                            if ev_dt is not None and ev_dt.astimezone(MARKET_TZ).date() == et_today:
                                today_buy_contracts.add(con_u)
            run_open = 0
            today_open_items = []
            for c in items:
                con_sym = str(c.get("contract") or "").strip().upper()
                p_dt = _opt_parse_utc(c.get("purchased_at_utc") or c.get("purchased_minute_utc"))
                if (p_dt is not None and p_dt >= run_start) or (con_sym and con_sym in live_buy_contracts):
                    run_open += 1
                if (p_dt is not None and p_dt.astimezone(MARKET_TZ).date() == et_today) or (
                    con_sym and con_sym in today_buy_contracts
                ):
                    today_open_items.append(c)
            today_open_cost = round(
                sum(_opt_safe_float(c.get("cost_basis"), 0.0) or 0.0 for c in today_open_items),
                2,
            )
            today_open_val = round(
                sum(_opt_safe_float(c.get("market_value"), 0.0) or 0.0 for c in today_open_items),
                2,
            )
            today_open_pnl = round(
                sum(_opt_safe_float(c.get("pnl_dollars"), 0.0) or 0.0 for c in today_open_items),
                2,
            )
            today_open_pct = (
                round((today_open_pnl / today_open_cost) * 100.0, 2)
                if today_open_cost > 0
                else 0.0
            )

            last_buy_contract = None
            last_buy_utc = None
            last_buy_reason = None
            best_buy_dt = None

            _SYNTHETIC_BUY_REASONS = {
                "detected_open_position",
                "recovered_open_position",
                "alpaca_open_position",
                "tastytrade_open_position",
                "tradier_open_position",
            }

            def _consider_buy(contract, ts_raw, reason):
                nonlocal last_buy_contract, last_buy_utc, last_buy_reason, best_buy_dt
                con_s = str(contract or "").strip().upper()
                if not con_s:
                    return
                dt_val = _opt_parse_utc(ts_raw) or datetime.min.replace(tzinfo=UTC)
                if best_buy_dt is None or dt_val > best_buy_dt:
                    best_buy_dt = dt_val
                    last_buy_contract = con_s
                    last_buy_utc = (
                        dt_val.isoformat()
                        if dt_val > datetime.min.replace(tzinfo=UTC)
                        else (str(ts_raw) if ts_raw else None)
                    )
                    last_buy_reason = reason
                elif dt_val == best_buy_dt and reason and (
                    not last_buy_reason or (
                        str(last_buy_reason) in _SYNTHETIC_BUY_REASONS
                        and str(reason) not in _SYNTHETIC_BUY_REASONS
                    )
                ):
                    last_buy_contract = con_s
                    last_buy_reason = reason

            for c in items:
                if isinstance(c, dict) and not c.get("dry_run"):
                    _consider_buy(
                        c.get("contract"),
                        c.get("purchased_at_utc") or c.get("purchased_minute_utc"),
                        c.get("buy_reason"),
                    )
            for c in self.closed_contracts:
                if isinstance(c, dict) and not c.get("dry_run"):
                    if not self._matches_symbol_filter(
                        c.get("contract"),
                        c.get("underlying"),
                        include_symbols=include_symbols,
                        exclude_symbols=exclude_symbols,
                    ):
                        continue
                    _consider_buy(
                        c.get("contract"),
                        c.get("purchased_at_utc"),
                        c.get("buy_reason"),
                    )
            for fo in self.filled_orders_history:
                if (
                    isinstance(fo, dict)
                    and not fo.get("dry_run")
                    and str(fo.get("side") or "").strip().lower() == "buy"
                    and fo.get("contract")
                ):
                    if not self._matches_symbol_filter(
                        fo.get("contract"),
                        fo.get("underlying") or fo.get("symbol"),
                        include_symbols=include_symbols,
                        exclude_symbols=exclude_symbols,
                    ):
                        continue
                    _consider_buy(
                        fo.get("contract"),
                        fo.get("executed_at_utc") or fo.get("filled_at_utc") or fo.get("minute_utc"),
                        fo.get("reason") or fo.get("buy_reason"),
                    )

            provider, env = self._active_scope()
            return {
                "provider": provider,
                "env": env,
                "account_number": self._account_number,
                "open_count": len(items),
                "run_open_count": run_open,
                "overall_buy_orders": max(len(items), overall_buys),
                "today_market_date": et_today.isoformat(),
                "today_open_count": len(today_open_items),
                "today_buy_orders": max(len(today_open_items), today_buys),
                "today_open_cost_basis": today_open_cost,
                "today_open_market_value": today_open_val,
                "today_open_pnl_dollars": today_open_pnl,
                "today_open_pnl_pct": today_open_pct,
                "total_cost_basis": total_cost,
                "total_market_value": total_val,
                "total_pnl_dollars": total_pnl,
                "total_pnl_pct": total_pct,
                "last_buy_contract": last_buy_contract,
                "last_buy_utc": last_buy_utc,
                "last_buy_reason": last_buy_reason,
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
            et_today = datetime.now(MARKET_TZ).date()
            _, today_sells = self._compute_order_counts(target_date_et=et_today)
            run_start = self._run_start_dt()
            run_closed = 0
            today_items = []
            for c in items:
                s_dt = _opt_parse_utc(c.get("sold_at_utc"))
                if s_dt is not None and s_dt >= run_start:
                    run_closed += 1
                if s_dt is not None and s_dt.astimezone(MARKET_TZ).date() == et_today:
                    today_items.append(c)
            today_non_expired_closed = sum(
                1
                for c in today_items
                if not (c.get("is_expired") and not c.get("sell_order_id"))
            )
            today_cost = round(
                sum(_opt_safe_float(c.get("cost_basis"), 0.0) or 0.0 for c in today_items),
                2,
            )
            today_proc = round(
                sum(_opt_safe_float(c.get("proceeds"), 0.0) or 0.0 for c in today_items),
                2,
            )
            today_pnl = round(
                sum(
                    _opt_safe_float(c.get("total_pnl_dollars"), 0.0) or 0.0
                    for c in today_items
                ),
                2,
            )
            today_pct = (
                round((today_pnl / today_cost) * 100.0, 2) if today_cost > 0 else 0.0
            )
            today_wins = sum(
                1
                for c in today_items
                if (_opt_safe_float(c.get("total_pnl_dollars"), 0.0) or 0.0) > 0
            )
            today_losses = sum(
                1
                for c in today_items
                if (_opt_safe_float(c.get("total_pnl_dollars"), 0.0) or 0.0) < 0
            )
            last_sell_contract = None
            last_sell_utc = None
            last_sell_reason = None
            last_sell_pnl_pct = None
            last_sell_pnl_dollars = None
            if items:
                latest_closed = max(
                    items,
                    key=lambda c: _opt_parse_utc(c.get("sold_at_utc"))
                    or datetime.min.replace(tzinfo=UTC),
                )
                last_sell_contract = latest_closed.get("contract")
                last_sell_utc = latest_closed.get("sold_at_utc")
                last_sell_reason = latest_closed.get("reason")
                last_sell_pnl_pct = latest_closed.get("total_pnl_pct")
                last_sell_pnl_dollars = latest_closed.get("total_pnl_dollars")
            elif self.filled_orders_history:
                sell_fills = [
                    fo
                    for fo in self.filled_orders_history
                    if isinstance(fo, dict)
                    and not fo.get("dry_run")
                    and str(fo.get("side") or "").strip().lower() == "sell"
                    and fo.get("contract")
                ]
                if sell_fills:
                    latest_fill = max(
                        sell_fills,
                        key=lambda fo: _opt_parse_utc(
                            fo.get("executed_at_utc") or fo.get("minute_utc")
                        )
                        or datetime.min.replace(tzinfo=UTC),
                    )
                    last_sell_contract = latest_fill.get("contract")
                    last_sell_utc = latest_fill.get("executed_at_utc") or latest_fill.get(
                        "minute_utc"
                    )
                    last_sell_reason = latest_fill.get("reason")

            non_expired_closed = sum(
                1
                for c in items
                if not (c.get("is_expired") and not c.get("sell_order_id"))
            )
            provider, env = self._active_scope()
            return {
                "provider": provider,
                "env": env,
                "account_number": self._account_number,
                "closed_count": len(items),
                "run_closed_count": run_closed,
                "overall_sell_orders": max(non_expired_closed, overall_sells),
                "today_market_date": et_today.isoformat(),
                "today_closed_count": len(today_items),
                "today_sell_orders": max(today_non_expired_closed, today_sells),
                "today_win_count": today_wins,
                "today_loss_count": today_losses,
                "today_cost_basis": today_cost,
                "today_proceeds": today_proc,
                "today_pnl_dollars": today_pnl,
                "today_pnl_pct": today_pct,
                "win_count": wins,
                "loss_count": losses,
                "total_cost_basis": total_cost,
                "total_proceeds": total_proc,
                "total_pnl_dollars": total_pnl,
                "total_pnl_pct": total_pct,
                "last_sell_contract": last_sell_contract,
                "last_sell_utc": last_sell_utc,
                "last_sell_reason": last_sell_reason,
                "last_sell_pnl_pct": last_sell_pnl_pct,
                "last_sell_pnl_dollars": last_sell_pnl_dollars,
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
                    "fast_history": list(c.get("fast_history") or []),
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
                    "fast_history": list(c.get("fast_history") or []),
                    "pre_entry_history": list(c.get("pre_entry_history") or []),
                }
                for c in self.closed_contracts
            ]
            return {
                "provider": provider,
                "env": env,
                "account_number": self._account_number,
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

