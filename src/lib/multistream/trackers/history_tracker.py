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
from datetime import datetime, timedelta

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
    MAX_CLOSED_TRADES = 60

    def __init__(self):
        self._lock = threading.RLock()
        self._disk_lock = threading.Lock()
        self.open_contracts = {}
        self.closed_contracts = []
        self._closed_ids = set()
        self.filled_orders_history = []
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
        return _cfg.LOG_ROOT / f"option_history_prices_{self._scope_slug()}.json"

    def _state_path(self):
        return _cfg.LOG_ROOT / f"option_history_state_{self._scope_slug()}.json"

    @staticmethod
    def _legacy_cache_path():
        return _cfg.LOG_ROOT / "option_history_prices.json"

    @staticmethod
    def _legacy_state_path():
        return _cfg.LOG_ROOT / "option_history_state.json"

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
        canceled_buy_order = None
        tracked_oid = None
        with self._lock:
            existing_open = self.open_contracts.get(sym)
            if isinstance(existing_open, dict) and existing_open.get("order_id"):
                tracked_oid = str(existing_open.get("order_id")).strip()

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
            if (
                canceled_buy_order is None
                and side_val == "buy"
                and st_val in {"canceled", "cancelled", "expired", "rejected"}
                and f_qty <= 1e-9
            ):
                ord_id_s = str(getattr(ord_obj, "id", "") or "").strip()
                if not tracked_oid or not ord_id_s or ord_id_s == tracked_oid:
                    canceled_buy_order = ord_obj

        if sell_order is None:
            if canceled_buy_order is not None:
                c_oid = getattr(canceled_buy_order, "id", None)
                c_st = str(
                    getattr(
                        getattr(canceled_buy_order, "status", None),
                        "value",
                        getattr(canceled_buy_order, "status", "canceled"),
                    )
                    or "canceled"
                ).lower()
                c_qty = _opt_safe_float(getattr(canceled_buy_order, "qty", None), None)
                c_at = _opt_parse_utc(
                    getattr(canceled_buy_order, "canceled_at", None)
                    or getattr(canceled_buy_order, "expired_at", None)
                    or getattr(canceled_buy_order, "failed_at", None)
                    or getattr(canceled_buy_order, "updated_at", None)
                    or getattr(canceled_buy_order, "submitted_at", None)
                ) or datetime.now(UTC)
                self.record_order_canceled(
                    contract=sym,
                    side="buy",
                    order_id=c_oid,
                    canceled_at=c_at,
                    order_qty=c_qty,
                    filled_qty=0.0,
                    reason=f"reconciled_{c_st}",
                    status=c_st,
                    notify_coordinator=True,
                )
            elif tracked_oid and tracked_oid in self._canceled_order_ids:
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
        rec = {
            "order_id": oid_str,
            "symbol": eff_und,
            "contract": sym,
            "side": side_l,
            "qty": clean_rem,
            "filled_qty": clean_fq,
            "partial_fill": bool(is_partial),
            "executed_at_utc": cancel_dt.isoformat(),
            "canceled_at_utc": cancel_dt.isoformat(),
            "minute_utc": minute_utc(cancel_dt).isoformat(),
            "reason": reason or f"limit_{st_clean}",
            "status": st_clean,
            "dry_run": False,
        }

        state_changed = False
        with self._lock:
            replaced = False
            for idx, existing in enumerate(self.canceled_orders_history):
                if oid_str and existing.get("order_id") == oid_str:
                    self.canceled_orders_history[idx] = rec
                    replaced = True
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
                    break
            if not replaced:
                self.canceled_orders_history.append(rec)
                self.canceled_orders_history.sort(
                    key=lambda item: str(item.get("canceled_at_utc") or item.get("executed_at_utc") or "")
                )
                if len(self.canceled_orders_history) > 500:
                    del self.canceled_orders_history[:-500]

            if not is_partial and oid_str:
                self._canceled_order_ids.add(oid_str)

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
                    self.record_order_canceled(
                        contract=sym,
                        side=side,
                        order_id=oid_str,
                        canceled_at=cat,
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

    def _compute_overall_order_counts(self):
        """Return deduplicated total executed buy/sell order counts across history + live session."""
        buy_keys, buy_cm = set(), set()
        sell_keys, sell_cm = set(), set()

        def _add(keys, cm_set, oid, contract, ts_raw):
            oid_s = str(oid).strip() if oid else ""
            if oid_s and oid_s in self._canceled_order_ids:
                return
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

