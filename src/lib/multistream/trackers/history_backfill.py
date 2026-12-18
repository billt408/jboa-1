"""Broker historical bar fetching and startup backfill mixin for OptionContractHistoryTracker.

Extracted from ``lib.multistream.trackers.history_tracker`` so broker startup
reconstruction (Alpaca / Tastytrade orders, 1m option/stock bars, yfinance fallback,
and pre-entry history synthesis) lives cleanly separate from the in-memory ledger
and disk cache.
"""

from __future__ import annotations

import json
import logging
import re
import urllib.parse
from datetime import date, datetime, time as clock_time, timedelta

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
from lib.multistream.http_pool import http_request_bytes
from lib.multistream.occ_utils import (
    _is_option_contract_symbol,
    _opt_safe_float,
    _parse_occ_contract,
)
from lib.multistream.time_utils import (
    CLOSE_TIME,
    MARKET_TZ,
    MINUTE,
    UTC,
    _opt_parse_utc,
    as_utc,
    minute_utc,
    session_bounds,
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

    @staticmethod
    def _resolve_option_expiry_close_dt(
        contract_sym: str,
        act_date_str: str = None,
        tx_time_raw=None,
        purchased_dt: datetime = None,
    ):
        """Return (expiry_close_utc, expiry_date_iso) anchored to session close on expiration day."""
        _, _, _, _, occ_expiry = _parse_occ_contract(str(contract_sym or "").strip().upper())
        exp_date_str = str(occ_expiry or act_date_str or "").strip()[:10]
        exp_d = None
        if exp_date_str:
            try:
                exp_d = date.fromisoformat(exp_date_str)
            except ValueError:
                exp_d = None
        if exp_d is None and act_date_str:
            try:
                exp_d = date.fromisoformat(str(act_date_str).strip()[:10])
                exp_date_str = exp_d.isoformat()
            except ValueError:
                exp_d = None
        tx_dt = _opt_parse_utc(tx_time_raw) if tx_time_raw is not None else None
        if exp_d is not None:
            bounds = None
            try:
                bounds = session_bounds(exp_d)
            except Exception:
                bounds = None
            if bounds is not None and bounds[1] is not None:
                close_utc = as_utc(bounds[1])
            else:
                close_utc = datetime.combine(exp_d, CLOSE_TIME, tzinfo=MARKET_TZ).astimezone(UTC)
            if tx_dt is not None and tx_dt.astimezone(MARKET_TZ).date() == exp_d:
                close_utc = max(close_utc, tx_dt)
        elif tx_dt is not None:
            close_utc = tx_dt
            exp_date_str = tx_dt.astimezone(MARKET_TZ).date().isoformat()
        else:
            close_utc = datetime.now(UTC)
            exp_date_str = close_utc.astimezone(MARKET_TZ).date().isoformat()

        if purchased_dt is not None and close_utc < purchased_dt:
            close_utc = purchased_dt
        return close_utc, exp_date_str

    def _alpaca_activities_get(self, client, path, params=None):
        """Fetch an Alpaca /v2/account/activities* payload via TradingClient.get or REST fallback."""
        c = client or self._trading_client
        if c is None:
            return None
        query = dict(params or {})

        def _unwrap_payload(obj):
            if isinstance(obj, list):
                return obj
            if isinstance(obj, dict):
                for k in ("activities", "items", "data"):
                    val = obj.get(k)
                    if isinstance(val, list):
                        return val
                if "message" in obj or "code" in obj:
                    logging.warning(
                        "OPTION_HISTORY_ALPACA_ACTIVITIES_API_ERR path=%s code=%s detail=%s",
                        path,
                        obj.get("code"),
                        obj.get("message"),
                    )
                    return None
            return None

        batch = None
        if hasattr(c, "get") and callable(c.get):
            try:
                raw_resp = c.get(path, query)
                batch = _unwrap_payload(raw_resp)
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_ALPACA_CLIENT_ACTIVITIES_FAILED path=%s error_type=%s detail=%s",
                    path,
                    type(exc).__name__,
                    exc,
                )
                batch = None

        if batch is None:
            try:
                api_key = (
                    getattr(c, "_api_key", None)
                    or (self._credentials or {}).get("alpaca_key")
                    or ""
                )
                api_secret = (
                    getattr(c, "_secret_key", None)
                    or (self._credentials or {}).get("alpaca_secret")
                    or ""
                )
                if api_key and api_secret:
                    is_paper = getattr(c, "_sandbox", None)
                    if is_paper is None:
                        is_paper = bool(_cfg.ALPACA_PAPER)
                    base_url = getattr(c, "_base_url", None) or (
                        "https://paper-api.alpaca.markets"
                        if is_paper
                        else "https://api.alpaca.markets"
                    )
                    base_url = str(base_url).rstrip("/")
                    if not base_url.endswith("/v2"):
                        base_url = f"{base_url}/v2"
                    clean_path = "/" + str(path or "").lstrip("/")
                    qs = urllib.parse.urlencode(query)
                    full_url = f"{base_url}{clean_path}?{qs}" if qs else f"{base_url}{clean_path}"
                    _, raw_bytes, _ = http_request_bytes(
                        "GET",
                        full_url,
                        headers={
                            "APCA-API-KEY-ID": api_key,
                            "APCA-API-SECRET-KEY": api_secret,
                            "Accept": "application/json",
                            "User-Agent": "JBOA-RSI/1.0",
                        },
                        timeout=10.0,
                    )
                    parsed = json.loads(raw_bytes.decode("utf-8", errors="replace"))
                    batch = _unwrap_payload(parsed)
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_ALPACA_REST_ACTIVITIES_FAILED path=%s error_type=%s detail=%s",
                    path,
                    type(exc).__name__,
                    exc,
                )
                batch = None
        return batch

    def _fetch_broker_opexp_activities(self, client=None, symbols=None, limit=200):
        """Fetch broker option expiration activities (Alpaca OPEXP / Tastytrade Expiration)."""
        c = client or self._trading_client
        if c is None:
            return []
        want_syms = {str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()}
        out = []

        if isinstance(c, TastytradeClient):
            try:
                acct = c.get_account_number()
                encoded_acct = urllib.parse.quote(acct, safe="")
                resp = c._request_json(
                    "GET",
                    f"/accounts/{encoded_acct}/transactions",
                    env=c.transaction_env,
                    query={"per-page": min(250, max(50, int(limit or 200)))},
                )
                items = c._extract_items(resp) if hasattr(c, "_extract_items") else []
                for item in items or []:
                    if not isinstance(item, dict):
                        continue
                    sub_type = str(item.get("transaction-sub-type") or item.get("transaction_sub_type") or "").strip().lower()
                    tx_type = str(item.get("transaction-type") or item.get("transaction_type") or "").strip().lower()
                    if "expir" not in sub_type and "expir" not in tx_type:
                        continue
                    raw_sym = str(item.get("symbol") or "").strip().upper()
                    if not raw_sym:
                        continue
                    try:
                        from lib.multistream.brokers.tastytrade import _from_tastytrade_occ
                        sym = _from_tastytrade_occ(raw_sym).upper()
                    except Exception:
                        sym = raw_sym
                    if not _is_option_contract_symbol(sym):
                        continue
                    if want_syms and sym not in want_syms:
                        continue
                    qty_raw = _opt_safe_float(item.get("quantity"), None)
                    if qty_raw is None or abs(qty_raw) <= 1e-9:
                        continue
                    act_str = str(item.get("action") or "").strip().lower()
                    # Only treat removals / long expirations
                    if qty_raw > 0 and "sell" not in act_str and "remov" not in act_str and "expir" not in sub_type:
                        continue
                    net_val = _opt_safe_float(item.get("net-value") if "net-value" in item else item.get("value"), 0.0) or 0.0
                    tx_time = item.get("executed-at") or item.get("transaction-date")
                    date_str = str(tx_time or "")[:10] if tx_time else None
                    out.append(
                        {
                            "activity_id": str(item.get("id") or "") or None,
                            "activity_type": "OPEXP",
                            "symbol": sym,
                            "qty": abs(float(qty_raw)),
                            "raw_qty": float(qty_raw),
                            "net_amount": float(net_val),
                            "date": date_str,
                            "transaction_time": tx_time,
                            "description": str(item.get("description") or sub_type or "Option Expiration"),
                        }
                    )
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_TASTYTRADE_OPEXP_FETCH_FAILED error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
            return out

        def _act_get(obj, attr, default=None):
            return obj.get(attr, default) if isinstance(obj, dict) else getattr(obj, attr, default)

        # Alpaca OPEXP activities: try /account/activities/OPEXP first, fallback to /account/activities?activity_types=OPEXP
        raw_items = []
        max_items = max(1, int(limit or 200))
        for endpoint, base_params in (
            ("/account/activities/OPEXP", {"direction": "desc"}),
            ("/account/activities", {"activity_types": "OPEXP", "direction": "desc"}),
        ):
            page_token = None
            endpoint_items = []
            for _page in range(3):
                page_sz = min(100, max_items - len(endpoint_items))
                if page_sz <= 0:
                    break
                params = {**base_params, "page_size": page_sz}
                if page_token:
                    params["page_token"] = page_token
                batch = self._alpaca_activities_get(c, endpoint, params)
                if not isinstance(batch, list) or not batch:
                    break
                endpoint_items.extend(batch)
                if len(batch) < page_sz:
                    break
                last_obj = batch[-1]
                last_id = _act_get(last_obj, "id", None)
                if not last_id or str(last_id) == str(page_token):
                    break
                page_token = str(last_id)
            if endpoint_items:
                raw_items = endpoint_items
                break

        for item in raw_items:
            act_type = str(_act_get(item, "activity_type", "OPEXP") or "OPEXP").strip().upper()
            if act_type != "OPEXP":
                continue
            desc = str(_act_get(item, "description", "") or "").strip()
            sym = str(_act_get(item, "symbol", "") or "").strip().upper()
            if not sym and desc:
                m_occ = re.search(r"\b([A-Z]{1,6}\d{6}[CP]\d{8})\b", desc.upper())
                if m_occ:
                    sym = m_occ.group(1)
            if not sym or not _is_option_contract_symbol(sym):
                continue
            if want_syms and sym not in want_syms:
                continue
            qty_raw = _opt_safe_float(_act_get(item, "qty", None), None)
            if qty_raw is None or abs(qty_raw) <= 1e-9:
                continue
            net_amt = _opt_safe_float(_act_get(item, "net_amount", None), 0.0) or 0.0
            act_id = str(_act_get(item, "id", "") or "").strip() or None
            date_str = str(_act_get(item, "date", "") or "").strip()[:10] or None
            tx_time = _act_get(item, "transaction_time", None)
            out.append(
                {
                    "activity_id": act_id,
                    "activity_type": "OPEXP",
                    "symbol": sym,
                    "qty": abs(float(qty_raw)),
                    "raw_qty": float(qty_raw),
                    "net_amount": float(net_amt),
                    "date": date_str,
                    "transaction_time": tx_time,
                    "description": desc or f"Option Expiry: {sym}",
                }
            )
        return out

    def _fetch_broker_fill_activities(self, client=None, symbols=None, limit=1500):
        """Fetch Alpaca option FILL activities to recover fills older than the 500-order window."""
        c = client or self._trading_client
        if c is None or isinstance(c, TastytradeClient):
            return [], False
        want_syms = {str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()}

        def _act_get(obj, attr, default=None):
            return obj.get(attr, default) if isinstance(obj, dict) else getattr(obj, attr, default)

        raw_items = []
        fetch_ok = False
        max_items = max(1, int(limit or 1500))
        for endpoint, base_params in (
            ("/account/activities/FILL", {"direction": "desc"}),
            ("/account/activities", {"activity_types": "FILL", "direction": "desc"}),
        ):
            page_token = None
            endpoint_items = []
            endpoint_ok = False
            for _page in range(20):
                page_sz = min(100, max_items - len(endpoint_items))
                if page_sz <= 0:
                    break
                params = {**base_params, "page_size": page_sz}
                if page_token:
                    params["page_token"] = page_token
                batch = self._alpaca_activities_get(c, endpoint, params)
                if not isinstance(batch, list):
                    break
                endpoint_ok = True
                if not batch:
                    break
                endpoint_items.extend(batch)
                if len(batch) < page_sz:
                    break
                last_obj = batch[-1]
                last_id = _act_get(last_obj, "id", None)
                if not last_id or str(last_id) == str(page_token):
                    break
                page_token = str(last_id)
            if endpoint_ok:
                raw_items = endpoint_items
                fetch_ok = True
                break

        out = []
        for item in raw_items:
            act_type = str(_act_get(item, "activity_type", "FILL") or "FILL").strip().upper()
            if act_type != "FILL":
                continue
            sym = str(_act_get(item, "symbol", "") or "").strip().upper()
            if not sym or not _is_option_contract_symbol(sym):
                continue
            if want_syms and sym not in want_syms:
                continue
            side_val = str(_act_get(item, "side", "") or "").strip().lower()
            if side_val not in {"buy", "sell"}:
                continue
            qty_val = _opt_safe_float(_act_get(item, "qty", None), None)
            px_val = _opt_safe_float(_act_get(item, "price", None), None)
            if qty_val is None or qty_val <= 0 or px_val is None or px_val <= 0:
                continue
            tx_dt = _opt_parse_utc(
                _act_get(item, "transaction_time", None) or _act_get(item, "date", None)
            )
            if tx_dt is None:
                continue
            oid = str(_act_get(item, "order_id", "") or "").strip() or None
            act_id = str(_act_get(item, "id", "") or "").strip() or None
            out.append(
                {
                    "activity_id": act_id,
                    "order_id": oid,
                    "symbol": sym,
                    "side": side_val,
                    "qty": float(qty_val),
                    "price": float(px_val),
                    "filled_at": tx_dt,
                }
            )
        return out, fetch_ok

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
        try:
            resolved_acct = None
            if isinstance(client, TastytradeClient):
                resolved_acct = client.get_account_number()
            elif hasattr(client, "get_account"):
                acct_obj = client.get_account()
                resolved_acct = (
                    (acct_obj.get("account_number") or acct_obj.get("id"))
                    if isinstance(acct_obj, dict)
                    else (
                        getattr(acct_obj, "account_number", None)
                        or getattr(acct_obj, "id", None)
                    )
                )
            if resolved_acct:
                self.sync_account_number(resolved_acct)
        except Exception as exc:
            logging.debug("OPTION_HISTORY_ACCOUNT_RESOLVE_WARN detail=%s", exc)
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

            def _ord_get(obj, attr, default=None):
                return obj.get(attr, default) if isinstance(obj, dict) else getattr(obj, attr, default)

            orders = []
            orders_fetch_ok = False
            try:
                if isinstance(client, TastytradeClient):
                    orders = list(client.get_orders(status="all", limit=200) or [])
                else:
                    from alpaca.trading.requests import GetOrdersRequest
                    from alpaca.trading.enums import QueryOrderStatus

                    seen_page_oids = set()
                    until_dt = None
                    for _ord_page in range(10):
                        req_kwargs = {
                            "status": QueryOrderStatus.ALL,
                            "limit": 500,
                        }
                        if until_dt is not None:
                            req_kwargs["until"] = until_dt
                        try:
                            req = GetOrdersRequest(direction=Sort.DESC, **req_kwargs)
                        except Exception:
                            req = GetOrdersRequest(**req_kwargs)
                        page_orders = list(client.get_orders(filter=req) or [])
                        if not page_orders:
                            break
                        added_on_page = 0
                        oldest_page_ts = None
                        for o in page_orders:
                            oid = str(_ord_get(o, "id", "") or "")
                            if oid and oid in seen_page_oids:
                                continue
                            if oid:
                                seen_page_oids.add(oid)
                            orders.append(o)
                            added_on_page += 1
                            ots = (
                                _opt_parse_utc(_ord_get(o, "submitted_at", None))
                                or _opt_parse_utc(_ord_get(o, "created_at", None))
                                or _opt_parse_utc(_ord_get(o, "updated_at", None))
                            )
                            if ots is not None and (oldest_page_ts is None or ots < oldest_page_ts):
                                oldest_page_ts = ots
                        if len(page_orders) < 450 or added_on_page == 0 or oldest_page_ts is None:
                            break
                        next_until = oldest_page_ts - timedelta(microseconds=1)
                        if until_dt is not None and next_until >= until_dt:
                            break
                        until_dt = next_until
                orders_fetch_ok = True
            except Exception as exc:
                logging.warning("OPTION_HISTORY_GET_ORDERS_FAILED detail=%s", exc)

            opexp_activities = []
            try:
                opexp_activities = self._fetch_broker_opexp_activities(client, limit=200) or []
            except Exception as exc:
                logging.warning(
                    "OPTION_HISTORY_OPEXP_FETCH_WARN error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )

            fill_activities = []
            fill_activities_ok = False
            if not isinstance(client, TastytradeClient):
                try:
                    fill_activities, fill_activities_ok = self._fetch_broker_fill_activities(
                        client, limit=1500
                    )
                except Exception as exc:
                    logging.warning(
                        "OPTION_HISTORY_FILL_ACTIVITIES_WARN error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )

            seen_filled_buy_syms = set()
            for o in orders:
                osym_u = str(_ord_get(o, "symbol", "") or "").strip().upper()
                if not osym_u:
                    continue
                oside_raw = _ord_get(o, "side", "")
                oside = str(getattr(oside_raw, "value", oside_raw) or "").strip().lower()
                ofq = _opt_safe_float(_ord_get(o, "filled_qty", None), 0.0) or 0.0
                ofp = _opt_safe_float(_ord_get(o, "filled_avg_price", None), 0.0) or 0.0
                if oside == "buy" and ofq > 0 and ofp > 0:
                    seen_filled_buy_syms.add(osym_u)
            fill_act_buy_syms = {
                fa["symbol"] for fa in fill_activities if fa.get("side") == "buy"
            }
            missing_open_syms = [
                s
                for s in open_pos_by_sym.keys()
                if s not in seen_filled_buy_syms and s not in fill_act_buy_syms
            ]
            opexp_missing_syms = [
                s
                for s in dict.fromkeys(
                    str(a.get("symbol") or "").strip().upper() for a in opexp_activities
                )
                if s
                and s not in seen_filled_buy_syms
                and s not in fill_act_buy_syms
                and s not in missing_open_syms
            ]
            per_symbol_lookup_syms = missing_open_syms + opexp_missing_syms
            if per_symbol_lookup_syms:
                try:
                    if isinstance(client, TastytradeClient):
                        for osym in per_symbol_lookup_syms:
                            try:
                                orders.extend(
                                    list(
                                        client.get_orders(
                                            status="closed", symbols=[osym], limit=50
                                        )
                                        or []
                                    )
                                )
                            except Exception as exc:
                                logging.debug(
                                    "OPTION_HISTORY_TASTYTRADE_SYM_ORDERS_FAILED sym=%s detail=%s",
                                    osym,
                                    exc,
                                )
                                continue
                    else:
                        from alpaca.trading.requests import GetOrdersRequest
                        from alpaca.trading.enums import QueryOrderStatus

                        for osym in per_symbol_lookup_syms:
                            try:
                                treq = GetOrdersRequest(
                                    status=QueryOrderStatus.ALL,
                                    symbols=[osym],
                                    limit=50,
                                )
                                orders.extend(
                                    list(client.get_orders(filter=treq) or [])
                                )
                            except Exception as exc:
                                logging.warning(
                                    "OPTION_HISTORY_PER_SYM_ORDERS_FAILED sym=%s error_type=%s detail=%s",
                                    osym,
                                    type(exc).__name__,
                                    exc,
                                )
                                continue
                except Exception as exc:
                    logging.warning(
                        "OPTION_HISTORY_PER_SYM_LOOKUP_FAILED error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )

            filled_orders = []
            canceled_orders = []
            open_orders = []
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
                sub_at = (
                    _opt_parse_utc(_ord_get(o, "submitted_at", None))
                    or _opt_parse_utc(_ord_get(o, "created_at", None))
                )
                if st_val in {"canceled", "cancelled", "expired", "rejected"} and (
                    f_qty <= 1e-9 or (o_qty > f_qty + 1e-9)
                ):
                    c_at = (
                        _opt_parse_utc(_ord_get(o, "canceled_at", None))
                        or _opt_parse_utc(_ord_get(o, "expired_at", None))
                        or _opt_parse_utc(_ord_get(o, "failed_at", None))
                        or _opt_parse_utc(_ord_get(o, "updated_at", None))
                        or sub_at
                    )
                    if c_at is not None:
                        eff_sub = sub_at or c_at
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
                                "submitted_at_utc": eff_sub.isoformat(),
                                "executed_at_utc": c_at.isoformat(),
                                "canceled_at_utc": c_at.isoformat(),
                                "minute_utc": minute_utc(c_at).isoformat(),
                                "reason": f"broker_{st_val}",
                                "status": st_val,
                                "dry_run": False,
                            }
                        )
                elif st_val in {
                    "new",
                    "accepted",
                    "pending_new",
                    "accepted_for_bidding",
                    "held",
                    "stopped",
                    "partially_filled",
                    "open",
                    "live",
                    "routed",
                } and (f_qty <= 1e-9 or (o_qty > f_qty + 1e-9)):
                    o_dt = sub_at or _opt_parse_utc(_ord_get(o, "updated_at", None))
                    if o_dt is not None:
                        eff_oq = o_qty if o_qty > 0 else max(1.0, f_qty)
                        open_orders.append(
                            {
                                "order_id": oid or None,
                                "symbol": _parse_occ_contract(sym)[1] or sym,
                                "contract": sym,
                                "side": side_val,
                                "qty": (
                                    int(round(eff_oq))
                                    if abs(eff_oq - round(eff_oq)) < 1e-6
                                    else round(eff_oq, 4)
                                ),
                                "filled_qty": (
                                    int(round(f_qty))
                                    if abs(f_qty - round(f_qty)) < 1e-6
                                    else round(f_qty, 4)
                                ),
                                "submitted_at_utc": o_dt.isoformat(),
                                "executed_at_utc": o_dt.isoformat(),
                                "minute_utc": minute_utc(o_dt).isoformat(),
                                "reason": f"open_order_{st_val}",
                                "status": st_val,
                                "submitted_only": True,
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

            # Supplement any missing broker fills from Alpaca /account/activities/FILL
            # (catches buy/sell fills older than order pagination or missing from /v2/orders).
            if fill_activities:
                filled_oid_set = {
                    str(fo["order_id"]) for fo in filled_orders if fo.get("order_id")
                }
                by_missing_oid = {}
                unkeyed_fills = []
                for fa in fill_activities:
                    oid = fa.get("order_id")
                    if oid and oid in filled_oid_set:
                        continue
                    if oid:
                        by_missing_oid.setdefault(oid, []).append(fa)
                    else:
                        unkeyed_fills.append(fa)

                def _has_matching_fill(sym_u, side_u, qty_f, dt_u):
                    for ex in filled_orders:
                        if ex["symbol"] != sym_u or ex["side"] != side_u:
                            continue
                        if abs(float(ex["qty"]) - float(qty_f)) > 1e-4:
                            continue
                        if abs((dt_u - ex["filled_at"]).total_seconds()) <= 2.0:
                            return True
                    return False

                for oid, parts in by_missing_oid.items():
                    sym_u = parts[0]["symbol"]
                    side_u = parts[0]["side"]
                    tot_q = sum(float(p["qty"]) for p in parts)
                    if tot_q <= 0:
                        continue
                    tot_cost = sum(float(p["qty"]) * float(p["price"]) for p in parts)
                    avg_p = tot_cost / tot_q
                    last_dt = max(p["filled_at"] for p in parts)
                    if _has_matching_fill(sym_u, side_u, tot_q, last_dt):
                        continue
                    filled_orders.append(
                        {
                            "order_id": oid,
                            "symbol": sym_u,
                            "side": side_u,
                            "qty": tot_q,
                            "price": avg_p,
                            "filled_at": last_dt,
                        }
                    )
                    filled_oid_set.add(oid)

                for fa in unkeyed_fills:
                    if _has_matching_fill(fa["symbol"], fa["side"], fa["qty"], fa["filled_at"]):
                        continue
                    filled_orders.append(
                        {
                            "order_id": fa.get("activity_id"),
                            "symbol": fa["symbol"],
                            "side": fa["side"],
                            "qty": fa["qty"],
                            "price": fa["price"],
                            "filled_at": fa["filled_at"],
                        }
                    )

            filled_orders.sort(key=lambda item: item["filled_at"])
            canceled_orders.sort(key=lambda item: str(item.get("canceled_at_utc") or ""))
            open_orders.sort(key=lambda item: str(item.get("submitted_at_utc") or ""))
            order_page_merge_min = 190 if isinstance(client, TastytradeClient) else 490

            with self._lock:
                if orders_fetch_ok:
                    self.open_orders_history = open_orders[-500:]
                if orders_fetch_ok or fill_activities_ok:
                    fetched_filled = [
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
                    if len(orders) >= order_page_merge_min and self.filled_orders_history:
                        merged_orders = {}
                        for prev_fo in self.filled_orders_history:
                            if not isinstance(prev_fo, dict):
                                continue
                            fk = str(
                                prev_fo.get("order_id")
                                or f"{prev_fo.get('contract')}:{prev_fo.get('side')}:{prev_fo.get('executed_at_utc')}"
                            )
                            merged_orders[fk] = prev_fo
                        for cur_fo in fetched_filled:
                            fk = str(
                                cur_fo.get("order_id")
                                or f"{cur_fo.get('contract')}:{cur_fo.get('side')}:{cur_fo.get('executed_at_utc')}"
                            )
                            merged_orders[fk] = cur_fo
                        self.filled_orders_history = sorted(
                            merged_orders.values(),
                            key=lambda item: str(
                                item.get("executed_at_utc") or item.get("minute_utc") or ""
                            ),
                        )[-500:]
                    else:
                        self.filled_orders_history = fetched_filled
                merged_cancels = {}
                for prev_c in getattr(self, "canceled_orders_history", []) or []:
                    if not isinstance(prev_c, dict):
                        continue
                    ck = str(prev_c.get("order_id") or f"{prev_c.get('contract')}:{prev_c.get('side')}:{prev_c.get('minute_utc')}")
                    merged_cancels[ck] = prev_c
                for cur_c in canceled_orders:
                    ck = str(cur_c.get("order_id") or f"{cur_c.get('contract')}:{cur_c.get('side')}:{cur_c.get('minute_utc')}")
                    prev_rec = merged_cancels.get(ck)
                    if isinstance(prev_rec, dict) and not cur_c.get("submitted_at_utc") and prev_rec.get("submitted_at_utc"):
                        cur_c["submitted_at_utc"] = prev_rec.get("submitted_at_utc")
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

            # Pair any broker OPEXP activities (worthless option expirations) against remaining long buy lots
            opexp_sorted = sorted(
                opexp_activities,
                key=lambda a: str(a.get("transaction_time") or a.get("date") or ""),
            )
            opexp_unmatched_syms = []
            for act in opexp_sorted:
                sym = str(act.get("symbol") or "").strip().upper()
                if not sym:
                    continue
                sym_lots = lots_by_sym.get(sym, [])
                if not sym_lots:
                    opexp_unmatched_syms.append(
                        f"{sym}({act.get('date') or 'na'}:{act.get('qty')})"
                    )
                    continue
                rem = float(act.get("qty") or 0.0)
                if rem <= 1e-6:
                    continue
                # Note: OPEXP removes long contracts (raw_qty < 0); only match if net lot remains
                act_exp_dt_cand, exp_date_str = self._resolve_option_expiry_close_dt(
                    sym,
                    act_date_str=act.get("date"),
                    tx_time_raw=act.get("transaction_time"),
                )
                matched_qty = 0.0
                matched_cost = 0.0
                earliest_buy_dt = None
                first_buy_oid = None
                while rem > 1e-6 and sym_lots:
                    lot = sym_lots[0]
                    # Only expire lots purchased on or before the expiration date/close
                    if lot["filled_at"] > act_exp_dt_cand + timedelta(hours=12):
                        break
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
                    net_amt = _opt_safe_float(act.get("net_amount"), 0.0) or 0.0
                    eff_exit_px = round(max(0.0, net_amt / (matched_qty * 100.0)), 4) if net_amt > 0 else 0.0
                    exp_dt, exp_date_str = self._resolve_option_expiry_close_dt(
                        sym,
                        act_date_str=act.get("date"),
                        tx_time_raw=act.get("transaction_time"),
                        purchased_dt=earliest_buy_dt,
                    )
                    act_id = str(act.get("activity_id") or "").strip() or None
                    tid = f"OPEXP:{act_id}" if act_id else f"OPEXP:{sym}:{exp_date_str}:{first_buy_oid or int(earliest_buy_dt.timestamp())}"
                    closed_matches.append(
                        {
                            "contract": sym,
                            "qty": matched_qty,
                            "entry_price": avg_entry,
                            "exit_price": eff_exit_px,
                            "purchased_at": earliest_buy_dt,
                            "sold_at": exp_dt,
                            "buy_order_id": first_buy_oid,
                            "sell_order_id": None,
                            "trade_id_override": tid,
                            "expiry_activity_id": act_id,
                            "reason": "option_expired_worthless",
                            "is_expired": True,
                        }
                    )

            # Fallback: any remaining unmatched long option lots NOT currently in open_pos_by_sym
            # whose OCC contract expiry date has already passed also expired worthless ($0 proceeds).
            now_et = now_dt.astimezone(MARKET_TZ)
            for sym, sym_lots in lots_by_sym.items():
                if not sym_lots or sym in open_pos_by_sym:
                    continue
                is_opt, _, _, _, occ_exp = _parse_occ_contract(sym)
                if not is_opt or not occ_exp:
                    continue
                try:
                    exp_d = date.fromisoformat(occ_exp)
                except ValueError:
                    continue
                if not (
                    now_et.date() > exp_d
                    or (now_et.date() == exp_d and now_et.time() >= clock_time(17, 30))
                ):
                    continue
                rem_lots = [l for l in sym_lots if l["qty"] > 1e-6]
                if not rem_lots:
                    continue
                matched_qty = sum(l["qty"] for l in rem_lots)
                matched_cost = sum(l["qty"] * l["price"] for l in rem_lots)
                earliest_buy_dt = rem_lots[0]["filled_at"]
                first_buy_oid = rem_lots[0]["order_id"]
                if matched_qty > 0:
                    avg_entry = matched_cost / matched_qty
                    exp_dt, exp_date_str = self._resolve_option_expiry_close_dt(
                        sym,
                        act_date_str=occ_exp,
                        purchased_dt=earliest_buy_dt,
                    )
                    tid = f"OPEXP:{sym}:{exp_date_str}:{first_buy_oid or int(earliest_buy_dt.timestamp())}"
                    closed_matches.append(
                        {
                            "contract": sym,
                            "qty": matched_qty,
                            "entry_price": avg_entry,
                            "exit_price": 0.0,
                            "purchased_at": earliest_buy_dt,
                            "sold_at": exp_dt,
                            "buy_order_id": first_buy_oid,
                            "sell_order_id": None,
                            "trade_id_override": tid,
                            "expiry_activity_id": None,
                            "reason": "option_expired_worthless",
                            "is_expired": True,
                        }
                    )
                    sym_lots.clear()

            if opexp_unmatched_syms:
                logging.warning(
                    "OPTION_HISTORY_OPEXP_UNMATCHED count=%d symbols=%s",
                    len(opexp_unmatched_syms),
                    ",".join(opexp_unmatched_syms[:12]),
                )

            expired_closed_count = sum(1 for cm in closed_matches if cm.get("is_expired"))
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
                        existing_fast = (
                            list(prev_entry.get("fast_history") or [])
                            if prev_entry
                            else []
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
                            "parms_snapshot_id": prev_snap_id,
                            "parms_snapshot": prev_snap,
                            "pre_entry_history": pre_hist,
                            "history": hist,
                            "fast_history": existing_fast,
                        }

                    for sym in list(self.open_contracts.keys()):
                        if sym not in open_pos_by_sym:
                            self.open_contracts.pop(sym, None)

            active_provider_name = self._active_scope()[0]

            def _publish_closed_contracts(opt_bars_map, marks_map_all, stk_bars_map, mark_completed=False):
                with self._lock:
                    existing_by_tid = {
                        str(x.get("trade_id") or ""): x
                        for x in self.closed_contracts
                        if x.get("trade_id")
                    }
                    rebuilt_closed = []
                    rebuilt_ids = set()
                    if (orders_fetch_ok or fill_activities_ok) and (
                        closed_matches or orders_fetch_ok
                    ):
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
                                str(cm["trade_id_override"])
                                if cm.get("trade_id_override")
                                else (
                                    str(cm["sell_order_id"])
                                    if cm["sell_order_id"]
                                    else f"{sym}@{s_dt.isoformat()}"
                                )
                            )
                            existing_closed = existing_by_tid.get(trade_id)
                            if existing_closed is None:
                                for cand_closed in self.closed_contracts:
                                    if str(cand_closed.get("contract") or "").upper() != sym:
                                        continue
                                    cand_sdt = _opt_parse_utc(cand_closed.get("sold_at_utc"))
                                    if cand_sdt is not None and abs((cand_sdt - s_dt).total_seconds()) <= 90.0:
                                        existing_closed = cand_closed
                                        break
                            existing_hist = (
                                existing_closed.get("history") if existing_closed else []
                            )
                            existing_fast = (
                                list(existing_closed.get("fast_history") or [])
                                if existing_closed
                                else []
                            )
                            opt_map = opt_bars_map.get(sym, {})
                            c_marks_map = marks_map_all.get(sym, {})
                            stk_map = stk_bars_map.get(und, {})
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
                                    cm.get("reason")
                                    if cm.get("is_expired")
                                    else (existing_closed.get("reason") if existing_closed else None)
                                )
                                or cm.get("reason")
                                or f"{active_provider_name}_closed_order",
                                "is_expired": bool(cm.get("is_expired")),
                                "expiry_activity_id": cm.get("expiry_activity_id"),
                                "dry_run": False,
                                "history_source": (
                                    existing_closed.get("history_source")
                                    if (existing_closed and not (opt_map or c_marks_map) and existing_closed.get("history_source"))
                                    else ("backfilled" if (opt_map or c_marks_map) else "order_fills")
                                ),
                                "parms_snapshot_buy_id": ex_buy_snap_id,
                                "parms_snapshot_buy": ex_buy_snap,
                                "parms_snapshot_id": ex_sell_snap_id,
                                "parms_snapshot": ex_sell_snap,
                                "pre_entry_history": pre_hist,
                                "history": hist,
                                "fast_history": existing_fast,
                            }
                            if trade_id not in rebuilt_ids:
                                rebuilt_ids.add(trade_id)
                                rebuilt_closed.append(rec)

                        # Preserve restored/live closed trades not present in the latest broker order page
                        run_start = self._run_start_dt()
                        preserve_older = len(orders) >= order_page_merge_min
                        for prev_closed in self.closed_contracts:
                            prev_tid = str(prev_closed.get("trade_id") or "")
                            if not prev_tid or prev_tid in rebuilt_ids:
                                continue
                            prev_sold_dt = _opt_parse_utc(prev_closed.get("sold_at_utc"))
                            if preserve_older or (prev_sold_dt is not None and prev_sold_dt >= run_start):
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
                    if mark_completed:
                        self.backfill_status = "completed"
                        self.backfill_last_utc = datetime.now(UTC).isoformat()
                        self._account_mismatch_reset = False
                    return len(self.open_contracts), len(self.closed_contracts)

            # Publish Phase 0 immediately using local state + position/seller logs + in-memory stock history
            # (both open contracts AND matched closed trades so counts/P&L are accurate within <1s of startup)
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
            _publish_closed_contracts({}, open_marks_by_sym, in_mem_stock, mark_completed=False)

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

            open_cnt, closed_cnt = _publish_closed_contracts(
                bars_by_sym, marks_by_sym, stock_bars_by_und, mark_completed=True
            )
            self._persist_option_prices_cache(force=True)
            logging.info(
                "OPTION_HISTORY_BACKFILL status=completed open_contracts=%d closed_contracts=%d "
                "orders=%d opexp_activities=%d fill_activities=%d expired_closed=%d "
                "bar_symbols=%d mark_symbols=%d stock_symbols=%d "
                "open_pos_files=%d open_pos_marks=%d open_seller_marks=%d open_cache_marks=%d",
                open_cnt,
                closed_cnt,
                len(orders),
                len(opexp_activities),
                len(fill_activities),
                expired_closed_count,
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
