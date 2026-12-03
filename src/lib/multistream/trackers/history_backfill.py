"""Broker historical bar fetching and startup backfill mixin for OptionContractHistoryTracker.

Extracted from ``lib.multistream.trackers.history_tracker`` so broker startup
reconstruction (Alpaca / Tastytrade orders, 1m option/stock bars, yfinance fallback,
and pre-entry history synthesis) lives cleanly separate from the in-memory ledger
and disk cache.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pandas as pd
import yfinance as yf
from alpaca.common.enums import Sort
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.timeframe import TimeFrame

from lib.multistream import config as _cfg
from lib.multistream import time_utils as _tu
from lib.multistream.brokers import (
    TastytradeClient,
    _build_tastytrade_quote_client,
    diagnose_trading_client_config,
)
from lib.multistream.config import (
    _provider_priority_order,
    _resolve_parms_snapshot_for_timestamp,
)
from lib.multistream.occ_utils import (
    _is_option_contract_symbol,
    _opt_safe_float,
    _parse_occ_contract,
)
from lib.multistream.time_utils import (
    MINUTE,
    UTC,
    _opt_parse_utc,
    as_utc,
    minute_utc,
)

__all__ = [
    "OptionHistoryBackfillMixin",
    "_hist_minute_utc",
]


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


class OptionHistoryBackfillMixin:
    """Broker historical 1m bar fetching, pre-entry history synthesis, and startup backfill."""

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
                                feed=_cfg.FEED,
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
                    prepost=(_tu.RSI_SESSION_MODE == "extended"),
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
            canceled_orders = []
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
                raw_side = _ord_get(o, "side", "")
                side_val = str(
                    getattr(raw_side, "value", raw_side) or ""
                ).lower()
                if side_val not in {"buy", "sell"}:
                    continue
                raw_st = _ord_get(o, "status", "")
                st_val = str(
                    getattr(raw_st, "value", raw_st) or ""
                ).strip().lower()
                f_qty = _opt_safe_float(_ord_get(o, "filled_qty", None), 0.0) or 0.0
                f_price = (
                    _opt_safe_float(_ord_get(o, "filled_avg_price", None), 0.0) or 0.0
                )
                o_qty = _opt_safe_float(_ord_get(o, "qty", None), 0.0) or 0.0
                if st_val in {"canceled", "cancelled", "expired", "rejected"} and (
                    f_qty <= 1e-9 or (o_qty > f_qty + 1e-9)
                ):
                    c_at = (
                        _opt_parse_utc(_ord_get(o, "canceled_at", None))
                        or _opt_parse_utc(_ord_get(o, "expired_at", None))
                        or _opt_parse_utc(_ord_get(o, "failed_at", None))
                        or _opt_parse_utc(_ord_get(o, "updated_at", None))
                        or _opt_parse_utc(_ord_get(o, "submitted_at", None))
                        or _opt_parse_utc(_ord_get(o, "created_at", None))
                    )
                    if c_at is not None:
                        rem_q = max(1.0, o_qty - f_qty) if o_qty > f_qty else (o_qty or 1.0)
                        canceled_orders.append(
                            {
                                "order_id": oid or None,
                                "symbol": _parse_occ_contract(sym)[1] or sym,
                                "contract": sym,
                                "side": side_val,
                                "qty": (
                                    int(round(rem_q))
                                    if abs(rem_q - round(rem_q)) < 1e-6
                                    else round(rem_q, 4)
                                ),
                                "filled_qty": (
                                    int(round(f_qty))
                                    if abs(f_qty - round(f_qty)) < 1e-6
                                    else round(f_qty, 4)
                                ),
                                "partial_fill": bool(f_qty > 1e-9),
                                "executed_at_utc": c_at.isoformat(),
                                "canceled_at_utc": c_at.isoformat(),
                                "minute_utc": minute_utc(c_at).isoformat(),
                                "reason": f"broker_{st_val}",
                                "status": st_val,
                                "dry_run": False,
                            }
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
            canceled_orders.sort(key=lambda item: str(item.get("canceled_at_utc") or ""))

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
                merged_cancels = {}
                for prev_c in getattr(self, "canceled_orders_history", []) or []:
                    if not isinstance(prev_c, dict):
                        continue
                    ck = str(prev_c.get("order_id") or f"{prev_c.get('contract')}:{prev_c.get('side')}:{prev_c.get('minute_utc')}")
                    merged_cancels[ck] = prev_c
                for cur_c in canceled_orders:
                    ck = str(cur_c.get("order_id") or f"{cur_c.get('contract')}:{cur_c.get('side')}:{cur_c.get('minute_utc')}")
                    merged_cancels[ck] = cur_c
                    if cur_c.get("order_id") and not cur_c.get("partial_fill"):
                        self._canceled_order_ids.add(str(cur_c["order_id"]))
                self.canceled_orders_history = sorted(
                    merged_cancels.values(),
                    key=lambda item: str(item.get("canceled_at_utc") or item.get("executed_at_utc") or ""),
                )[-500:]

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
            # contracts show full pre-restart history even before broker bar requests finish.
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
                        prev_snap = (
                            dict(prev_entry.get("parms_snapshot"))
                            if (prev_entry and isinstance(prev_entry.get("parms_snapshot"), dict))
                            else None
                        )
                        prev_snap_id = (
                            (prev_entry.get("parms_snapshot_id") if prev_entry else None)
                            or (prev_snap.get("parms_snapshot_id") if prev_snap else None)
                        )
                        if prev_snap is None and not prev_snap_id:
                            rec_buy_snap = _resolve_parms_snapshot_for_timestamp(purchased_dt)
                            if isinstance(rec_buy_snap, dict):
                                prev_snap = rec_buy_snap
                                prev_snap_id = rec_buy_snap.get("parms_snapshot_id")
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
                            "parms_snapshot_id": prev_snap_id,
                            "parms_snapshot": prev_snap,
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

            # Phase 1: Fetch tight per-contract option bars + stock bars for open contracts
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
                    ex_sell_snap = (
                        dict(existing_closed.get("parms_snapshot"))
                        if (existing_closed and isinstance(existing_closed.get("parms_snapshot"), dict))
                        else None
                    )
                    ex_sell_snap_id = (
                        (existing_closed.get("parms_snapshot_id") if existing_closed else None)
                        or (ex_sell_snap.get("parms_snapshot_id") if ex_sell_snap else None)
                    )
                    ex_buy_snap = (
                        dict(existing_closed.get("parms_snapshot_buy"))
                        if (existing_closed and isinstance(existing_closed.get("parms_snapshot_buy"), dict))
                        else None
                    )
                    ex_buy_snap_id = (
                        (existing_closed.get("parms_snapshot_buy_id") if existing_closed else None)
                        or (ex_buy_snap.get("parms_snapshot_id") if ex_buy_snap else None)
                    )
                    if ex_sell_snap is None and not ex_sell_snap_id:
                        rec_sell_snap = _resolve_parms_snapshot_for_timestamp(s_dt)
                        if isinstance(rec_sell_snap, dict):
                            ex_sell_snap = rec_sell_snap
                            ex_sell_snap_id = rec_sell_snap.get("parms_snapshot_id")
                    if ex_buy_snap is None and not ex_buy_snap_id:
                        rec_buy_snap = _resolve_parms_snapshot_for_timestamp(p_dt)
                        if isinstance(rec_buy_snap, dict):
                            ex_buy_snap = rec_buy_snap
                            ex_buy_snap_id = rec_buy_snap.get("parms_snapshot_id")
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
                        "parms_snapshot_buy_id": ex_buy_snap_id,
                        "parms_snapshot_buy": ex_buy_snap,
                        "parms_snapshot_id": ex_sell_snap_id,
                        "parms_snapshot": ex_sell_snap,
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
