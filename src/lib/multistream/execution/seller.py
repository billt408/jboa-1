"""Option seller and exit execution monitor.

Extracted from multiStreamRSI.py (Step 8 — Execution Layer).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``
so live configuration updates propagate automatically.
"""

import asyncio
import inspect
import json
import logging
import math
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from uuid import uuid4

from lib.getOptionsContracts import get_pruned_option_chain
from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    TastytradeClient,
    _build_tastytrade_quote_client,
    _unpack_pruned_option_chain_result,
    build_option_chain_client,
    build_trading_client,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.execution.buyer import (
    OptionBuyer,
    _compute_order_total,
    _extract_analysis_metrics,
    _extract_rsi_30d_metric,
    _fmt_log_price,
    _fmt_log_total,
    _get_provider_registry,
    _is_no_quote_market_rejection,
)
from lib.multistream.execution.position_monitor import (
    PositionMonitor,
    _evaluate_dynamic_contract_rules,
    _format_rsi_unavailable_reason,
    _select_best_kinematics_entry,
)
from lib.multistream.http_pool import http_request_bytes
from lib.multistream.occ_utils import (
    _is_option_contract_symbol,
    _opt_safe_float,
    _parse_occ_contract,
    _to_dxlink_option_symbol,
)
from lib.multistream.time_utils import (
    MARKET_TZ,
    MINUTE,
    UTC,
    _parse_et_clock_minutes,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    format_display_iso,
    minute_utc,
    session_bounds,
)

__all__ = [
    "AlpacaOptionSeller",
    "OptionSeller",
    "set_seller_runtime",
]

_LOGGER_FACTORY = None


def set_seller_runtime(*, logger_factory=None) -> None:
    """Register runtime logger factory injected from multiStreamRSI.py."""
    global _LOGGER_FACTORY
    if logger_factory is not None:
        _LOGGER_FACTORY = logger_factory


def _create_logger(name: str, suffix: str = ""):
    if callable(_LOGGER_FACTORY):
        return _LOGGER_FACTORY(name, suffix)
    return logging.getLogger(f"rsi.{name}{suffix}")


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
            str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = _create_logger("OPTION_SELLER", self.transaction_provider.upper())
        self.client = (
            client
            if client is not None
            else build_trading_client(self.credentials, paper=_cfg.OPTION_SELL_PAPER)
        )
        self.option_data_client = option_data_client
        self.stock_data_client = stock_data_client
        self.last_status = "uninitialized"
        if _cfg.OPTION_SELL_DRY_RUN:
            self.mode = "dry_run"
        elif self.transaction_provider == "tastytrade":
            self.mode = (
                self.client.transaction_env
                if isinstance(self.client, TastytradeClient)
                else _cfg.TASTYTRADE_TRANSACTION_ENV
            )
        else:
            self.mode = "paper" if _cfg.OPTION_SELL_PAPER else "live"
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
        self.eod_flatten_orders = 0
        self.stagnant_exit_orders = 0
        self.limit_order_cancels = 0
        self.last_sell_by_symbol = {}
        self.first_seen_at_by_symbol = {}
        self.peak_profit_state_by_symbol = {}
        self.stop_loss_state_by_symbol = {}
        self.dynamic_rules_state_by_symbol = {}
        self.dynamic_shadow_alerts = 0
        self.dynamic_action_orders = 0
        self.attempted_minutes = set()
        self._active_limit_monitors = {}
        self._exit_chain_client = None
        self._exit_chain_dry_captured = set()
        self._open_capture_lock = asyncio.Lock()
        self._open_capture_minutes = set()
        self.open_capture_count = 0
        self.open_capture_errors = 0
        self.last_open_capture_utc = None
        self.fast_pnl_exits = 0
        self.last_submitted_order_meta = None
        self._eval_lock = asyncio.Lock()
        self._fast_eval_running = False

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
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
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
                include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                return_dict=True,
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
            if "return_dict" in sig_params:
                kwargs["return_dict"] = True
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

        directory = _cfg.LOG_ROOT / "optionchains"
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

        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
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
                _cfg.OPTION_CHAIN_INCLUDE_GREEKS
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
            headers = {
                "APCA-API-KEY-ID": api_key,
                "APCA-API-SECRET-KEY": api_secret,
                "accept": "application/json",
            }
            try:
                _, raw_bytes, _ = http_request_bytes(
                    "GET", url, headers=headers, timeout=10.0
                )
                payload = json.loads(raw_bytes.decode("utf-8"))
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
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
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
                include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                return_dict=True,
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
            if "return_dict" in sig_params:
                kwargs["return_dict"] = True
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

        directory = _cfg.LOG_ROOT / "optionchains"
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

                    pace = max(0.0, float(_cfg.OPTION_CHAIN_PACING_SECONDS or 0.0))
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
        mode = str(_cfg.OPTION_SELL_OPEN_POSITION_CAPTURE_MODE or "none").strip().lower()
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

        if rsi < _cfg.OPTION_CHAIN_RSI_HIGH:
            return (
                False,
                f"rsi_below_sell_threshold(rsi={rsi:.2f}<{_cfg.OPTION_CHAIN_RSI_HIGH:.2f})",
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
                if forecast in _cfg.OPTION_SELL_ALLOWED_FORECASTS
                else "overbought_decel_top"
            )
            reason = f"rsi={rsi:.2f}>=high&{tag}(v={vel:+.4f},a={acc:+.4f})"
        elif crossover in {"leading_bearish", "confirmed_bearish"} and acc <= 0:
            reason = f"rsi={rsi:.2f}>=high&crossover={crossover}"
        elif forecast in _cfg.OPTION_SELL_ALLOWED_FORECASTS and acc < 0:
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
            if forecast not in _cfg.OPTION_SELL_ALLOWED_FORECASTS:
                details.append(f"forecast={forecast or 'none'}")

            why = ",".join(details) if details else "no_sell_trigger"
            return (
                False,
                f"kinematics_unfavorable[{why}](rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
            )

        if _cfg.OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT and proj_delta is not None:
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
                or forecast in _cfg.OPTION_SELL_ALLOWED_FORECASTS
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
        self, pos_sym, pnl_pct, minute_key, minute_dt, threshold_override=None, entry_at=None
    ):
        """Track consecutive 1-minute evaluations where position loss > threshold%."""
        st = self.stop_loss_state_by_symbol.setdefault(
            pos_sym,
            {
                "streak": 0,
                "last_minute_key": None,
                "last_minute_dt": None,
                "last_pnl_pct": None,
                "entry_at": entry_at,
            },
        )
        if entry_at is not None and st.get("entry_at") != entry_at:
            st["streak"] = 0
            st["last_minute_key"] = None
            st["last_minute_dt"] = None
            st["last_pnl_pct"] = None
            st["entry_at"] = entry_at
        if st["last_minute_key"] == minute_key:
            return st["streak"]

        threshold = (
            float(threshold_override)
            if (threshold_override is not None and threshold_override > 0)
            else _cfg.OPTION_SELL_STOP_LOSS_PCT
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

    @staticmethod
    def _evaluate_eod_flatten(now_dt, pnl_pct):
        """Evaluate optional End-of-Day flatten gate (US/Eastern, Fridays only, early-close aware).

        Returns (qualifies: bool, note: Optional[str]).
        Hard-coded to trigger strictly on Fridays (``et_dt.weekday() == 4`` in US/Eastern)
        during regular NYSE trading hours once now_et >= effective cutoff.
        On early-close Friday sessions (e.g. 13:00 ET), shifts the configured cutoff earlier
        by the same pre-close margin (16:00 - configured_cutoff).
        """
        if not _cfg.OPTION_SELL_EOD_FLATTEN_ENABLED:
            return False, None
        cutoff_mins = _parse_et_clock_minutes(_cfg.OPTION_SELL_EOD_FLATTEN_TIME_ET)
        if cutoff_mins is None:
            return False, None

        now_utc = as_utc(now_dt) if isinstance(now_dt, datetime) else datetime.now(UTC)
        et_dt = now_utc.astimezone(MARKET_TZ)
        if et_dt.weekday() != 4:  # Hard-coded: apply EOD flatten strictly on Fridays (US/Eastern)
            return False, None
        bounds = session_bounds(et_dt.date())
        if bounds is None:
            return False, None
        open_utc, close_utc = bounds
        if not (open_utc <= now_utc < close_utc):
            return False, None

        close_et = close_utc.astimezone(MARKET_TZ)
        close_mins = close_et.hour * 60 + close_et.minute
        regular_close_mins = 16 * 60
        margin_before_close = max(1, regular_close_mins - cutoff_mins)
        eff_cutoff_mins = min(cutoff_mins, max(open_utc.astimezone(MARKET_TZ).hour * 60, close_mins - margin_before_close))
        cur_et_mins = et_dt.hour * 60 + et_dt.minute
        et_label = et_dt.strftime("%H:%M")
        cutoff_label = f"{eff_cutoff_mins // 60:02d}:{eff_cutoff_mins % 60:02d}"

        if cur_et_mins < eff_cutoff_mins:
            return False, None

        min_hold_profit = max(0.0, float(_cfg.OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT or 0.0))
        if (
            min_hold_profit > 0.0
            and pnl_pct is not None
            and math.isfinite(pnl_pct)
            and pnl_pct >= min_hold_profit
        ):
            return (
                False,
                f"eod_hold_winner(et={et_label},pnl={pnl_pct:+.2f}%>={min_hold_profit:.1f}%)",
            )

        pnl_lbl = (
            f"{pnl_pct:+.2f}%"
            if (pnl_pct is not None and math.isfinite(pnl_pct))
            else "n/a"
        )
        return True, f"eod_flatten(et={et_label}>={cutoff_label},pnl={pnl_lbl})"

    @staticmethod
    def _evaluate_stagnant_exit(hold_minutes, pnl_pct, entry):
        """Evaluate optional Tier 5 theta / dead-money stagnant time-stop.

        Returns (qualifies: bool, note: Optional[str]).
        Triggers when held >= stagnant_exit_minutes, pnl_pct lies within
        [stagnant_exit_min_pnl_pct, stagnant_exit_max_pnl_pct], and (when required)
        underlying smoothed velocity v <= 0.
        """
        if not _cfg.OPTION_SELL_STAGNANT_EXIT_ENABLED:
            return False, None
        min_mins = max(5, int(_cfg.OPTION_SELL_STAGNANT_EXIT_MINUTES or 60))
        if float(hold_minutes or 0.0) < min_mins:
            return False, None
        if pnl_pct is None or not math.isfinite(pnl_pct):
            return False, "stagnant_pnl_unavailable"

        lo = float(_cfg.OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT)
        hi = float(_cfg.OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT)
        if lo > hi:
            lo, hi = hi, lo
        if not (lo <= pnl_pct <= hi):
            return False, None

        vel_tag = "vel_bypassed"
        if _cfg.OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY:
            if not isinstance(entry, dict):
                return False, "stagnant_hold(velocity_unavailable)"
            raw_vel = (
                entry.get("smoothed_velocity")
                if entry.get("smoothed_velocity") is not None
                else entry.get("price_velocity")
            )
            if raw_vel is None or isinstance(raw_vel, bool):
                return False, "stagnant_hold(velocity_unavailable)"
            try:
                vel = float(raw_vel)
            except (TypeError, ValueError):
                return False, "stagnant_hold(velocity_invalid)"
            if not math.isfinite(vel):
                return False, "stagnant_hold(velocity_nonfinite)"
            if vel > 0:
                return False, f"stagnant_hold(hold={hold_minutes:.0f}m,v={vel:+.4f}>0)"
            vel_tag = f"v={vel:+.4f}<=0"

        return (
            True,
            f"stagnant_exit(hold={hold_minutes:.0f}m>={min_mins}m,"
            f"pnl={pnl_pct:+.2f}%in[{lo:+.1f}%,{hi:+.1f}%])&{vel_tag}",
        )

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
            _cfg.OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT
            if trigger_kind in {"stop_loss", "eod_flatten"}
            else _cfg.OPTION_SELL_LIMIT_DISCOUNT_PCT
        )
        discounted = ref_price * (1.0 - (discount_pct / 100.0))
        limit_price = round(max(0.01, discounted), 2)
        if discount_pct > 0 and limit_price >= round(ref_price, 2) and ref_price > 0.01:
            limit_price = round(max(0.01, ref_price - 0.01), 2)
        return limit_price

    async def _resolve_sell_order_params(
        self, pos_sym, cur_price, is_option, trigger_kind, pos=None
    ):
        """Compute (order_type, live_bid, live_ask, limit_price) for SELL orders.

        MARKET exits (including stop_loss_force_market and eod_flatten_force_market)
        skip the blocking live-quote REST round-trip entirely so emergency exits
        reach the broker with minimal latency. LIMIT exits reuse live bid/ask already
        attached on ``pos`` (when available from Tastytrade get_all_positions) before
        falling back to ``_fetch_live_quote``.
        """
        pos_bid = (
            PositionMonitor._num(pos, "bid_price", None) if pos is not None else None
        )
        pos_ask = (
            PositionMonitor._num(pos, "ask_price", None) if pos is not None else None
        )
        if pos_bid is not None and (not math.isfinite(pos_bid) or pos_bid <= 0):
            pos_bid = None
        if pos_ask is not None and (not math.isfinite(pos_ask) or pos_ask <= 0):
            pos_ask = None

        force_market = (
            _cfg.OPTION_SELL_ORDER_TYPE != "limit"
            or trigger_kind == "panic_sell"
            or (
                trigger_kind == "stop_loss"
                and _cfg.OPTION_SELL_STOP_LOSS_FORCE_MARKET
            )
            or (
                trigger_kind == "eod_flatten"
                and _cfg.OPTION_SELL_EOD_FLATTEN_FORCE_MARKET
            )
        )
        if force_market:
            return "market", pos_bid, pos_ask, None

        if pos_bid is not None and pos_ask is not None and pos_ask >= pos_bid:
            live_bid, live_ask = pos_bid, pos_ask
        else:
            live_bid, live_ask = await asyncio.to_thread(
                self._fetch_live_quote, pos_sym, is_option
            )
            if live_bid is None:
                live_bid = pos_bid
            if live_ask is None:
                live_ask = pos_ask

        cur_val = (
            cur_price
            if (cur_price is not None and math.isfinite(cur_price) and cur_price > 0)
            else None
        )
        if (
            trigger_kind not in {"stop_loss", "eod_flatten"}
            and live_bid is not None
            and live_ask is not None
            and live_ask >= live_bid
        ):
            mid = (live_bid + live_ask) / 2.0
            raw_limit = mid * (1.0 - (_cfg.OPTION_SELL_LIMIT_DISCOUNT_PCT / 100.0))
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
        eff_type = (order_type or _cfg.OPTION_SELL_ORDER_TYPE).strip().lower()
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

    def _get_broker_order_sync(self, order_id):
        """Fetch order status from Alpaca or Tastytrade client safely (blocking)."""
        if self.client is None or order_id is None:
            return None
        if hasattr(self.client, "get_order_by_id"):
            return self.client.get_order_by_id(order_id)
        return None

    def _cancel_broker_order_sync(self, order_id):
        """Cancel an open order on Alpaca or Tastytrade client safely (blocking)."""
        if self.client is None or order_id is None:
            return None
        if hasattr(self.client, "cancel_order_by_id"):
            return self.client.cancel_order_by_id(order_id)
        if hasattr(self.client, "cancel_order"):
            return self.client.cancel_order(order_id)
        return None

    @staticmethod
    def _order_status_str(order_obj) -> str:
        raw = getattr(order_obj, "status", None)
        if raw is None and isinstance(order_obj, dict):
            raw = order_obj.get("status")
        val = getattr(raw, "value", raw)
        return str(val or "").strip().lower()

    @staticmethod
    def _order_remaining_qty(order_obj, default_qty):
        tot = PositionMonitor._num(order_obj, "qty", None)
        filled = PositionMonitor._num(order_obj, "filled_qty", 0.0) or 0.0
        base_qty = float(tot) if (tot is not None and tot > 0) else float(default_qty or 0.0)
        return max(0.0, base_qty - max(0.0, float(filled)))

    def _cancel_orphan_limit_orders_sync(self, pos_sym, underlying, now_dt):
        """Cancel orphaned open SELL limit orders older than limit_order_cancel_seconds
        that are locking qty_available on a held contract (blocking)."""
        ttl = int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS or 0)
        if ttl <= 0 or self.client is None or not hasattr(self.client, "get_orders"):
            return 0
        canceled = 0
        try:
            if isinstance(self.client, TastytradeClient):
                open_orders = self.client.get_orders(status="open", symbols=[pos_sym], limit=25) or []
            else:
                try:
                    from alpaca.trading.enums import QueryOrderStatus
                    from alpaca.trading.requests import GetOrdersRequest

                    req = GetOrdersRequest(
                        status=QueryOrderStatus.OPEN,
                        symbols=[pos_sym],
                        limit=25,
                    )
                    open_orders = self.client.get_orders(filter=req) or []
                except Exception:
                    open_orders = self.client.get_orders(status="open", symbols=[pos_sym], limit=25) or []
        except Exception as exc:
            self.logger.warning(
                "OPTION_SELL_ORPHAN_ORDER_SCAN_FAILED symbol=%s error_type=%s detail=%s",
                pos_sym,
                type(exc).__name__,
                exc,
            )
            return 0

        for ord_obj in open_orders:
            try:
                sym = str(getattr(ord_obj, "symbol", "") or "").strip().upper()
                if sym != pos_sym:
                    continue
                raw_side = getattr(ord_obj, "side", None)
                side_s = str(getattr(raw_side, "value", raw_side) or "").strip().lower()
                if "sell" not in side_s:
                    continue
                raw_type = getattr(ord_obj, "type", None) or getattr(ord_obj, "order_type", None)
                type_s = str(getattr(raw_type, "value", raw_type) or "").strip().lower()
                if type_s != "limit":
                    continue
                sub_raw = getattr(ord_obj, "submitted_at", None) or getattr(ord_obj, "created_at", None)
                sub_dt = None
                if isinstance(sub_raw, datetime) and sub_raw.tzinfo is not None:
                    sub_dt = as_utc(sub_raw)
                elif isinstance(sub_raw, str) and sub_raw.strip():
                    try:
                        pdt = datetime.fromisoformat(sub_raw.strip().replace("Z", "+00:00"))
                        if pdt.tzinfo is not None:
                            sub_dt = as_utc(pdt)
                    except ValueError:
                        sub_dt = None
                if sub_dt is None:
                    continue
                age_sec = (as_utc(now_dt) - sub_dt).total_seconds()
                if age_sec < ttl:
                    continue
                oid = getattr(ord_obj, "id", None)
                if oid is None:
                    continue
                self._cancel_broker_order_sync(oid)
                canceled += 1
                self.limit_order_cancels += 1
                filled_qty = PositionMonitor._num(ord_obj, "filled_qty", 0.0) or 0.0
                orig_qty = PositionMonitor._num(ord_obj, "qty", None)
                rem_qty = (
                    max(1, int(round(orig_qty - float(filled_qty))))
                    if (orig_qty is not None and orig_qty > float(filled_qty))
                    else max(1, int(round(orig_qty or 1)))
                )
                cancel_dt = datetime.now(UTC)
                if float(filled_qty) <= 1e-9:
                    self.last_sell_by_symbol.pop(pos_sym, None)
                if hasattr(self.coordinator, "invalidate_shared_positions"):
                    self.coordinator.invalidate_shared_positions()
                pm_router = (
                    (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get(
                        "router"
                    )
                )
                if pm_router is not None and hasattr(
                    pm_router, "notify_trade_activity"
                ):
                    pm_router.notify_trade_activity()
                if hasattr(self.coordinator, "record_option_cancel_event"):
                    self.coordinator.record_option_cancel_event(
                        symbol=underlying,
                        canceled_at=cancel_dt,
                        contract=pos_sym,
                        side="sell",
                        qty=rem_qty,
                        filled_qty=filled_qty,
                        order_id=oid,
                        reason=f"orphan_sell_limit_canceled(age={age_sec:.0f}s,ttl={ttl}s)",
                        status="canceled",
                        dry_run=False,
                    )
                if hasattr(self.coordinator, "option_history") and hasattr(
                    self.coordinator.option_history, "record_order_canceled"
                ):
                    self.coordinator.option_history.record_order_canceled(
                        contract=pos_sym,
                        underlying=underlying,
                        side="sell",
                        order_id=oid,
                        canceled_at=cancel_dt,
                        order_qty=orig_qty,
                        filled_qty=filled_qty,
                        reason=f"orphan_sell_limit_canceled(age={age_sec:.0f}s,ttl={ttl}s)",
                        status="canceled",
                        dry_run=False,
                    )
                self.logger.warning(
                    "OPTION_SELL_ORPHAN_LIMIT_CANCELED symbol=%s underlying=%s order_id=%s age_sec=%.1f ttl=%ds",
                    pos_sym,
                    underlying,
                    oid,
                    age_sec,
                    ttl,
                )
                logging.warning(
                    "OPTION_SELL_ORPHAN_LIMIT_CANCELED symbol=%s underlying=%s order_id=%s age_sec=%.1f ttl=%ds",
                    pos_sym,
                    underlying,
                    oid,
                    age_sec,
                    ttl,
                )
            except Exception as exc:
                self.logger.warning(
                    "OPTION_SELL_ORPHAN_LIMIT_CANCEL_FAILED symbol=%s error_type=%s detail=%s",
                    pos_sym,
                    type(exc).__name__,
                    exc,
                )
        return canceled

    async def _monitor_and_cancel_limit_order(
        self,
        *,
        order_id,
        pos_sym,
        underlying,
        order_qty,
        is_option,
        trigger_kind,
    ):
        """Wait limit_order_cancel_seconds and cancel the LIMIT sell order if still unfilled (pure cancel)."""
        terminal_statuses = {"filled", "canceled", "cancelled", "expired", "rejected", "replaced"}
        try:
            ttl = int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS or 0)
            if ttl <= 0 or _cfg.OPTION_SELL_DRY_RUN:
                return
            await asyncio.sleep(ttl)
            if int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS or 0) <= 0 or _cfg.OPTION_SELL_DRY_RUN:
                return

            try:
                ord_state = await asyncio.to_thread(self._get_broker_order_sync, order_id)
            except Exception as exc:
                self.logger.warning(
                    "OPTION_SELL_LIMIT_CANCEL_POLL_FAILED symbol=%s underlying=%s order_id=%s error_type=%s detail=%s",
                    pos_sym,
                    underlying,
                    order_id,
                    type(exc).__name__,
                    exc,
                )
                return

            if ord_state is None:
                return
            st_str = self._order_status_str(ord_state)
            if st_str in terminal_statuses:
                if st_str in {"canceled", "cancelled", "expired", "rejected"}:
                    ext_filled = PositionMonitor._num(ord_state, "filled_qty", 0.0) or 0.0
                    ext_rem = self._order_remaining_qty(ord_state, order_qty)
                    cancel_dt = datetime.now(UTC)
                    if float(ext_filled) <= 1e-9:
                        self.last_sell_by_symbol.pop(pos_sym, None)
                    if hasattr(self.coordinator, "invalidate_shared_positions"):
                        self.coordinator.invalidate_shared_positions()
                    if hasattr(self.coordinator, "record_option_cancel_event"):
                        self.coordinator.record_option_cancel_event(
                            symbol=underlying,
                            canceled_at=cancel_dt,
                            contract=pos_sym,
                            side="sell",
                            qty=max(1, int(round(ext_rem))) if (is_option and ext_rem > 0) else order_qty,
                            filled_qty=ext_filled,
                            order_id=order_id,
                            reason=f"sell_order_{st_str}({trigger_kind})",
                            status=st_str,
                            dry_run=False,
                        )
                    if hasattr(self.coordinator, "option_history") and hasattr(
                        self.coordinator.option_history, "record_order_canceled"
                    ):
                        self.coordinator.option_history.record_order_canceled(
                            contract=pos_sym,
                            underlying=underlying,
                            side="sell",
                            order_id=order_id,
                            canceled_at=cancel_dt,
                            order_qty=order_qty,
                            filled_qty=ext_filled,
                            reason=f"sell_order_{st_str}({trigger_kind})",
                            status=st_str,
                            dry_run=False,
                        )
                return
            rem_raw = self._order_remaining_qty(ord_state, order_qty)
            if rem_raw <= 1e-9:
                return

            try:
                await asyncio.to_thread(self._cancel_broker_order_sync, order_id)
            except Exception as cancel_exc:
                self.logger.warning(
                    "OPTION_SELL_LIMIT_CANCEL_FAILED symbol=%s underlying=%s order_id=%s error_type=%s detail=%s",
                    pos_sym,
                    underlying,
                    order_id,
                    type(cancel_exc).__name__,
                    cancel_exc,
                )
                return

            await asyncio.sleep(1.0)
            post_st = "canceled"
            post_rem = rem_raw
            post_filled = PositionMonitor._num(ord_state, "filled_qty", 0.0) or 0.0
            try:
                post_cancel = await asyncio.to_thread(self._get_broker_order_sync, order_id)
            except Exception:
                post_cancel = None
            if post_cancel is not None:
                post_st = self._order_status_str(post_cancel) or post_st
                post_rem = self._order_remaining_qty(post_cancel, rem_raw)
                post_filled = PositionMonitor._num(post_cancel, "filled_qty", 0.0) or 0.0
                if post_st == "filled" or post_rem <= 1e-9:
                    self.logger.info(
                        "OPTION_SELL_LIMIT_FILLED_BEFORE_CANCEL symbol=%s underlying=%s kind=%s order_id=%s status=%s",
                        pos_sym,
                        underlying,
                        trigger_kind,
                        order_id,
                        post_st,
                    )
                    return

            self.limit_order_cancels += 1
            cancel_dt = datetime.now(UTC)
            if float(post_filled) <= 1e-9:
                self.last_sell_by_symbol.pop(pos_sym, None)
            if hasattr(self.coordinator, "invalidate_shared_positions"):
                self.coordinator.invalidate_shared_positions()
            pm_router = (
                (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get(
                    "router"
                )
            )
            if pm_router is not None and hasattr(
                pm_router, "notify_trade_activity"
            ):
                pm_router.notify_trade_activity()
            rem_disp = max(1, int(round(post_rem))) if is_option else round(post_rem, 6)
            if hasattr(self.coordinator, "record_option_cancel_event"):
                self.coordinator.record_option_cancel_event(
                    symbol=underlying,
                    canceled_at=cancel_dt,
                    contract=pos_sym,
                    side="sell",
                    qty=rem_disp,
                    filled_qty=post_filled,
                    order_id=order_id,
                    reason=f"sell_limit_canceled({trigger_kind},ttl={ttl}s,status={post_st})",
                    status=post_st,
                    dry_run=False,
                )
            if hasattr(self.coordinator, "option_history") and hasattr(
                self.coordinator.option_history, "record_order_canceled"
            ):
                self.coordinator.option_history.record_order_canceled(
                    contract=pos_sym,
                    underlying=underlying,
                    side="sell",
                    order_id=order_id,
                    canceled_at=cancel_dt,
                    order_qty=order_qty,
                    filled_qty=post_filled,
                    reason=f"sell_limit_canceled({trigger_kind},ttl={ttl}s,status={post_st})",
                    status=post_st,
                    dry_run=False,
                )
            self.logger.info(
                "OPTION_SELL_LIMIT_CANCELED symbol=%s underlying=%s kind=%s order_id=%s ttl=%ds remaining_qty=%s status=%s",
                pos_sym,
                underlying,
                trigger_kind,
                order_id,
                ttl,
                rem_disp,
                post_st,
            )
            logging.info(
                "OPTION_SELL_LIMIT_CANCELED symbol=%s underlying=%s kind=%s order_id=%s ttl=%ds remaining_qty=%s status=%s",
                pos_sym,
                underlying,
                trigger_kind,
                order_id,
                ttl,
                rem_disp,
                post_st,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.logger.warning(
                "OPTION_SELL_LIMIT_CANCEL_MONITOR_ERROR symbol=%s underlying=%s order_id=%s error_type=%s detail=%s",
                pos_sym,
                underlying,
                order_id,
                type(exc).__name__,
                exc,
            )
        finally:
            cur_task = None
            try:
                cur_task = asyncio.current_task()
            except RuntimeError:
                pass
            if self._active_limit_monitors.get(pos_sym) is cur_task:
                self._active_limit_monitors.pop(pos_sym, None)

    def _schedule_limit_cancel_monitor(
        self,
        *,
        order_id,
        pos_sym,
        underlying,
        order_qty,
        is_option,
        trigger_kind,
    ):
        if int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS or 0) <= 0 or _cfg.OPTION_SELL_DRY_RUN:
            return
        if order_id is None or pos_sym in self._active_limit_monitors:
            return
        try:
            loop = asyncio.get_running_loop()
            task = loop.create_task(
                self._monitor_and_cancel_limit_order(
                    order_id=order_id,
                    pos_sym=pos_sym,
                    underlying=underlying,
                    order_qty=order_qty,
                    is_option=is_option,
                    trigger_kind=trigger_kind,
                )
            )
            self._active_limit_monitors[pos_sym] = task
        except RuntimeError:
            pass

    def _schedule_history_snapshot(self, positions, now_dt):
        """Persist option_history positions snapshot asynchronously after exit checks."""
        if not hasattr(self.coordinator, "option_history"):
            return
        pos_copy = list(positions or [])

        async def _bg_snap():
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(
                        self.coordinator.option_history.record_positions_snapshot,
                        pos_copy,
                        now_dt,
                    ),
                    timeout=20.0,
                )
            except Exception as exc:
                self.logger.warning(
                    "OPTION_SELL_HISTORY_SNAPSHOT_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )

        try:
            asyncio.get_running_loop().create_task(_bg_snap())
        except RuntimeError:
            pass

    def _ensure_first_seen_at(self, pos_sym, underlying, now_dt):
        """Resolve and cache position entry timestamp for min_hold_minutes checks."""
        if pos_sym not in self.first_seen_at_by_symbol:
            inferred_entry_dt = now_dt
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
        return self.first_seen_at_by_symbol[pos_sym]

    def _compute_dynamic_eval(
        self, pos_sym, underlying, pnl_pct, peak_pnl, drawdown_pct, hold_minutes, entry, now_dt, dyn_mode
    ):
        """Evaluate optional contract-adaptive dynamic exit rules."""
        if dyn_mode not in {"view_only", "view_and_act"}:
            return None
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
        dyn_eval["updated_utc"] = now_dt.isoformat()
        self.dynamic_rules_state_by_symbol[pos_sym] = dyn_eval
        return dyn_eval

    async def _execute_sell_order(
        self,
        *,
        pos,
        pos_sym,
        underlying,
        is_option,
        raw_qty,
        order_qty,
        trigger_kind,
        reason,
        pnl_pct,
        provider,
        entry,
        minute_key,
        now,
        is_fast_pnl=False,
    ):
        """Submit (or dry-run) a qualified SELL order and record all state/logs."""
        cur_price = PositionMonitor._num(pos, "current_price", 0.0)
        eff_order_type, live_bid, live_ask, limit_price = (
            await self._resolve_sell_order_params(
                pos_sym, cur_price, is_option, trigger_kind, pos=pos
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

        if _cfg.OPTION_SELL_DRY_RUN:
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
            if is_fast_pnl:
                self.fast_pnl_exits += 1
            if trigger_kind == "profit_target":
                self.profit_target_orders += 1
            elif trigger_kind == "trailing_stop":
                self.trailing_stop_orders += 1
            elif trigger_kind == "stop_loss":
                self.stop_loss_orders += 1
            elif trigger_kind == "eod_flatten":
                self.eod_flatten_orders += 1
            elif trigger_kind == "stagnant_exit":
                self.stagnant_exit_orders += 1
            self.stop_loss_state_by_symbol.pop(pos_sym, None)
            self.peak_profit_state_by_symbol.pop(pos_sym, None)
            self.dynamic_rules_state_by_symbol.pop(pos_sym, None)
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
            self.last_submitted_order_meta = {
                "contract": pos_sym,
                "order_id": None,
                "order_status": f"dry_run:{tt_dry_info}",
                "order_type": eff_order_type,
                "unit_price": round(float(est_sell_unit), 4)
                if (est_sell_unit is not None and math.isfinite(float(est_sell_unit)))
                else None,
                "total_sale": round(float(est_total_sale), 2)
                if (est_total_sale is not None and math.isfinite(float(est_total_sale)))
                else None,
                "qty": order_qty,
                "dry_run": True,
            }
            return True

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
            self.last_submitted_order_meta = {
                "contract": pos_sym,
                "order_id": str(order_id) if order_id is not None else None,
                "order_status": str(getattr(order_status, "value", order_status) or "submitted"),
                "order_type": eff_order_type,
                "unit_price": round(float(actual_sell_unit), 4)
                if (actual_sell_unit is not None and math.isfinite(float(actual_sell_unit)))
                else None,
                "total_sale": round(float(actual_total_sale), 2)
                if (actual_total_sale is not None and math.isfinite(float(actual_total_sale)))
                else None,
                "qty": order_qty,
                "dry_run": False,
            }
            if is_fast_pnl:
                self.fast_pnl_exits += 1
            if hasattr(self.coordinator, "invalidate_shared_positions"):
                self.coordinator.invalidate_shared_positions()
            self.last_error_detail = None
            if trigger_kind == "profit_target":
                self.profit_target_orders += 1
            elif trigger_kind == "trailing_stop":
                self.trailing_stop_orders += 1
            elif trigger_kind == "stop_loss":
                self.stop_loss_orders += 1
            elif trigger_kind == "eod_flatten":
                self.eod_flatten_orders += 1
            elif trigger_kind == "stagnant_exit":
                self.stagnant_exit_orders += 1
            self.stop_loss_state_by_symbol.pop(pos_sym, None)
            self.peak_profit_state_by_symbol.pop(pos_sym, None)
            self.dynamic_rules_state_by_symbol.pop(pos_sym, None)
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
            if (
                int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS or 0) > 0
                and eff_order_type == "limit"
                and order_id is not None
                and self._order_status_str(order)
                not in {"filled", "canceled", "cancelled", "expired", "rejected"}
            ):
                self._schedule_limit_cancel_monitor(
                    order_id=order_id,
                    pos_sym=pos_sym,
                    underlying=underlying,
                    order_qty=order_qty,
                    is_option=is_option,
                    trigger_kind=trigger_kind,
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
            return True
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
            return False

    def _cancel_all_open_sell_orders_sync(self, client, pos_sym, underlying):
        """Cancel any resting open SELL orders on pos_sym so panic MARKET sells never fail on locked qty."""
        if client is None or not hasattr(client, "get_orders"):
            return 0
        canceled = 0
        try:
            if isinstance(client, TastytradeClient):
                open_orders = client.get_orders(status="open", symbols=[pos_sym], limit=25) or []
            else:
                try:
                    from alpaca.trading.enums import QueryOrderStatus
                    from alpaca.trading.requests import GetOrdersRequest

                    req = GetOrdersRequest(
                        status=QueryOrderStatus.OPEN,
                        symbols=[pos_sym],
                        limit=25,
                    )
                    open_orders = client.get_orders(filter=req) or []
                except Exception:
                    open_orders = client.get_orders(status="open", symbols=[pos_sym], limit=25) or []
        except Exception as exc:
            self.logger.warning(
                "PANIC_SELL_OPEN_ORDER_SCAN_FAILED symbol=%s error_type=%s detail=%s",
                pos_sym,
                type(exc).__name__,
                exc,
            )
            return 0

        for ord_obj in open_orders:
            try:
                sym = str(getattr(ord_obj, "symbol", "") or "").strip().upper()
                if sym != pos_sym:
                    continue
                raw_side = getattr(ord_obj, "side", None)
                side_s = str(getattr(raw_side, "value", raw_side) or "").strip().lower()
                if "sell" not in side_s:
                    continue
                st_str = self._order_status_str(ord_obj)
                if st_str in {"filled", "canceled", "cancelled", "expired", "rejected", "replaced"}:
                    continue
                oid = getattr(ord_obj, "id", None)
                if oid is None:
                    continue
                if hasattr(client, "cancel_order_by_id"):
                    client.cancel_order_by_id(oid)
                elif hasattr(client, "cancel_order"):
                    client.cancel_order(oid)
                canceled += 1
                self.limit_order_cancels += 1
                filled_qty = PositionMonitor._num(ord_obj, "filled_qty", 0.0) or 0.0
                orig_qty = PositionMonitor._num(ord_obj, "qty", None)
                rem_qty = (
                    max(1, int(round(orig_qty - float(filled_qty))))
                    if (orig_qty is not None and orig_qty > float(filled_qty))
                    else max(1, int(round(orig_qty or 1)))
                )
                cancel_dt = datetime.now(UTC)
                if hasattr(self.coordinator, "record_option_cancel_event"):
                    self.coordinator.record_option_cancel_event(
                        symbol=underlying,
                        canceled_at=cancel_dt,
                        contract=pos_sym,
                        side="sell",
                        qty=rem_qty,
                        filled_qty=filled_qty,
                        order_id=oid,
                        reason="panic_sell_replaced_open_sell",
                        status="canceled",
                        dry_run=False,
                    )
                if hasattr(self.coordinator, "option_history") and hasattr(
                    self.coordinator.option_history, "record_order_canceled"
                ):
                    self.coordinator.option_history.record_order_canceled(
                        contract=pos_sym,
                        underlying=underlying,
                        side="sell",
                        order_id=oid,
                        canceled_at=cancel_dt,
                        order_qty=orig_qty,
                        filled_qty=filled_qty,
                        reason="panic_sell_replaced_open_sell",
                        status="canceled",
                        dry_run=False,
                    )
                self.logger.warning(
                    "PANIC_SELL_OPEN_SELL_CANCELED symbol=%s underlying=%s order_id=%s",
                    pos_sym,
                    underlying,
                    oid,
                )
            except Exception as exc:
                self.logger.warning(
                    "PANIC_SELL_OPEN_SELL_CANCEL_FAILED symbol=%s error_type=%s detail=%s",
                    pos_sym,
                    type(exc).__name__,
                    exc,
                )
        return canceled

    async def panic_sell_contract(self, contract_symbol):
        """Immediately submit (or dry-run) a full-position MARKET sell for contract_symbol."""
        pos_sym = str(contract_symbol or "").strip().upper()
        if not pos_sym or not re.match(r"^[A-Z0-9._-]{1,32}$", pos_sym):
            return False, 400, {"status": "error", "message": "Invalid contract symbol."}

        async with self._eval_lock:
            client = self.client
            if client is None:
                pm_router = (
                    (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get("router")
                )
                if pm_router is not None and getattr(pm_router, "client", None) is not None:
                    client = pm_router.client
                    self.client = client

            is_dry_run = bool(_cfg.OPTION_SELL_DRY_RUN)
            pos = None
            canceled_open_sells = 0

            if client is not None:
                try:
                    positions = await asyncio.to_thread(client.get_all_positions)
                except Exception as exc:
                    if not is_dry_run:
                        return False, 502, {
                            "status": "error",
                            "message": f"Failed to fetch broker positions: {str(exc)[:160]}",
                        }
                    positions = []
                for cand in list(positions or []):
                    csym = str(
                        (cand.get("symbol") if isinstance(cand, dict) else getattr(cand, "symbol", ""))
                        or ""
                    ).strip().upper()
                    if csym == pos_sym:
                        pos = cand
                        break
            elif not is_dry_run:
                return False, 503, {
                    "status": "error",
                    "message": "Broker trading client is not configured for live panic sell.",
                }

            # In dry-run mode, also support simulating from OptionContractHistoryTracker open_contracts
            if pos is None and is_dry_run and hasattr(self.coordinator, "option_history"):
                with self.coordinator.option_history._lock:
                    oh_rec = self.coordinator.option_history.open_contracts.get(pos_sym)
                    if isinstance(oh_rec, dict) and not oh_rec.get("dry_run"):
                        cur_px = PositionMonitor._num(oh_rec, "current_price", None) or PositionMonitor._num(oh_rec, "entry_price", 0.0) or 0.0
                        ent_px = PositionMonitor._num(oh_rec, "entry_price", 0.0) or 0.0
                        q_val = PositionMonitor._num(oh_rec, "qty", 1.0) or 1.0
                        pos = {
                            "symbol": pos_sym,
                            "qty": q_val,
                            "side": "long",
                            "current_price": cur_px,
                            "avg_entry_price": ent_px,
                            "cost_basis": PositionMonitor._num(oh_rec, "cost_basis", ent_px * q_val * 100.0),
                            "unrealized_plpc": (
                                ((cur_px - ent_px) / ent_px)
                                if (ent_px and ent_px > 0 and cur_px > 0)
                                else 0.0
                            ),
                        }

            if pos is None:
                return False, 404, {
                    "status": "error",
                    "message": f"Open position for {pos_sym} not found on broker.",
                }

            raw_side = pos.get("side") if isinstance(pos, dict) else getattr(pos, "side", None)
            pos_side = str(getattr(raw_side, "value", raw_side) or "long").strip().lower()
            raw_qty = PositionMonitor._num(pos, "qty", 0.0) or 0.0
            if pos_side == "short" or raw_qty <= 0:
                return False, 400, {
                    "status": "error",
                    "message": f"Position {pos_sym} is not an open long holding (side={pos_side}, qty={raw_qty}).",
                }

            is_option = PositionMonitor._is_option(pos)
            underlying = (
                OptionBuyer._infer_occ_underlying(pos_sym)
                if is_option
                else pos_sym
            )

            # Live panic sell: cancel any resting open SELL orders locking qty_available, then confirm still open
            if not is_dry_run and client is not None:
                canceled_open_sells = await asyncio.to_thread(
                    self._cancel_all_open_sell_orders_sync,
                    client,
                    pos_sym,
                    underlying,
                )
                if canceled_open_sells > 0:
                    await asyncio.sleep(0.35)
                    try:
                        refreshed = await asyncio.to_thread(client.get_all_positions)
                    except Exception:
                        refreshed = None
                    if refreshed is not None:
                        pos = None
                        for cand in list(refreshed or []):
                            csym = str(
                                (cand.get("symbol") if isinstance(cand, dict) else getattr(cand, "symbol", ""))
                                or ""
                            ).strip().upper()
                            if csym == pos_sym:
                                pos = cand
                                break
                        if pos is None or (PositionMonitor._num(pos, "qty", 0.0) or 0.0) <= 0:
                            if hasattr(self.coordinator, "invalidate_shared_positions"):
                                self.coordinator.invalidate_shared_positions()
                            pm_router = (
                                (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get("router")
                            )
                            if pm_router is not None and hasattr(pm_router, "notify_trade_activity"):
                                pm_router.notify_trade_activity()
                            return True, 200, {
                                "status": "ok",
                                "dry_run": False,
                                "already_closed": True,
                                "contract": pos_sym,
                                "underlying": underlying,
                                "canceled_open_sells": canceled_open_sells,
                                "message": f"{pos_sym} filled while canceling resting sell order (position is now closed).",
                            }
                        raw_qty = PositionMonitor._num(pos, "qty", 0.0) or 0.0

            order_qty = max(1, int(round(raw_qty))) if is_option else raw_qty
            pnl_pct = self._position_pnl_pct(pos)
            now = datetime.now(UTC)
            minute_key = now.replace(second=0, microsecond=0)
            entry = None
            provider = "MANUAL"
            with self.coordinator.state_lock:
                latest_by_sym = self.coordinator.latest_by_symbol.get(underlying)
                if isinstance(latest_by_sym, dict):
                    provider = str(latest_by_sym.get("provider") or "MANUAL")
                    entry = dict(latest_by_sym)

            self.last_submitted_order_meta = None
            ok = await self._execute_sell_order(
                pos=pos,
                pos_sym=pos_sym,
                underlying=underlying,
                is_option=is_option,
                raw_qty=raw_qty,
                order_qty=order_qty,
                trigger_kind="panic_sell",
                reason="manual_panic_sell_market",
                pnl_pct=pnl_pct if pnl_pct is not None else 0.0,
                provider=provider,
                entry=entry,
                minute_key=minute_key,
                now=now,
                is_fast_pnl=True,
            )

            pm_router = (
                (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get("router")
            )
            if pm_router is not None and hasattr(pm_router, "notify_trade_activity"):
                pm_router.notify_trade_activity()

            if not ok:
                err_msg = self.last_error_detail or f"Broker rejected MARKET sell order for {pos_sym}."
                return False, 400, {
                    "status": "error",
                    "dry_run": is_dry_run,
                    "contract": pos_sym,
                    "underlying": underlying,
                    "canceled_open_sells": canceled_open_sells,
                    "message": err_msg,
                }

            meta = dict(self.last_submitted_order_meta or {})
            oid = meta.get("order_id")
            otype = meta.get("order_type") or "market"
            uprice = meta.get("unit_price")
            tsale = meta.get("total_sale")
            if is_dry_run:
                msg = (
                    f"DRY RUN: Simulated {otype.upper()} sell for {order_qty} x {pos_sym} "
                    f"([option_seller] dry_run = true)."
                )
            else:
                oid_part = f" (Order ID {oid})" if oid else ""
                px_part = f" @ ~${uprice:.2f}" if isinstance(uprice, (int, float)) else ""
                msg = f"PANIC {otype.upper()} SELL submitted for {order_qty} x {pos_sym}{px_part}{oid_part}."
            return True, 200, {
                "status": "ok",
                "dry_run": is_dry_run,
                "contract": pos_sym,
                "underlying": underlying,
                "qty": order_qty,
                "order_type": otype,
                "order_id": oid,
                "order_status": meta.get("order_status"),
                "unit_price": uprice,
                "total_sale": tsale,
                "canceled_open_sells": canceled_open_sells,
                "message": msg,
            }

    @staticmethod
    def _extract_active_long_symbols(positions):
        active = set()
        for pos in positions or ():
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
                pos.get("side")
                if isinstance(pos, dict)
                else getattr(pos, "side", None)
            )
            side = str(getattr(raw_side, "value", raw_side) or "long").lower()
            if raw_qty <= 0 or side == "short":
                continue
            if _cfg.OPTIONS_ONLY and not PositionMonitor._is_option(pos):
                continue
            active.add(pos_sym)
        return active

    def _prune_stale_position_state(self, active_symbols):
        keep = set(active_symbols or ())
        for state_map in (
            self.stop_loss_state_by_symbol,
            self.peak_profit_state_by_symbol,
            self.first_seen_at_by_symbol,
            self.dynamic_rules_state_by_symbol,
        ):
            if not keep:
                state_map.clear()
            else:
                for stale_sym in list(state_map.keys()):
                    if stale_sym not in keep:
                        state_map.pop(stale_sym, None)

    def _has_stale_position_state(self, active_symbols):
        keep = set(active_symbols or ())
        for state_map in (
            self.stop_loss_state_by_symbol,
            self.peak_profit_state_by_symbol,
            self.first_seen_at_by_symbol,
            self.dynamic_rules_state_by_symbol,
        ):
            for sym in list(state_map.keys()):
                if sym not in keep:
                    return True
        return False

    async def prune_closed_positions(self, positions):
        """Remove per-symbol telemetry/state entries no longer open at the broker."""
        async with self._eval_lock:
            active_syms = self._extract_active_long_symbols(positions)
            self._prune_stale_position_state(active_syms)

    def schedule_fast_pnl_exits(self, positions, now_dt=None):
        """Thread-safe entrypoint invoked by PositionMonitor immediately after polling positions."""
        if not _cfg.OPTION_SELL_ENABLED or self.client is None:
            return
        loop = getattr(self.coordinator, "event_loop", None)
        if loop is None or loop.is_closed():
            return
        pos_copy = list(positions or ())
        active_syms = self._extract_active_long_symbols(pos_copy)
        if not active_syms or not _cfg.OPTION_SELL_FAST_PNL_EXIT_ENABLED:
            if self._has_stale_position_state(active_syms):
                def _dispatch_prune():
                    loop.create_task(self.prune_closed_positions(pos_copy))

                try:
                    running = asyncio.get_running_loop()
                    if running is loop:
                        _dispatch_prune()
                        return
                except RuntimeError:
                    pass
                loop.call_soon_threadsafe(_dispatch_prune)
            return
        if self._fast_eval_running:
            return
        ref_now = as_utc(now_dt or datetime.now(UTC))

        def _dispatch():
            if self._fast_eval_running:
                return
            loop.create_task(self.evaluate_fast_pnl_exits(pos_copy, ref_now))

        try:
            running = asyncio.get_running_loop()
            if running is loop:
                _dispatch()
                return
        except RuntimeError:
            pass
        loop.call_soon_threadsafe(_dispatch)

    async def evaluate_fast_pnl_exits(self, positions, now_dt=None):
        """Inter-minute fast P/L exit evaluator driven by PositionMonitor polls.

        Updates real-time high-water mark ``peak_pnl`` and evaluates ONLY
        price/P/L-driven exit tiers that do not require a finalized 1m candle:
          - Tier 0: EOD Flatten
          - Tier 1: Fixed Profit Target
          - Tier 3: Trailing Stop & Dynamic Breakeven
          - Tier 4a: Hard Emergency Stop-Loss (strictly respecting min_hold_minutes)

        RSI take-profit, soft consecutive-minute stop-loss streak, and stagnant exit
        remain exclusively on the finalized 1-minute ``evaluate_and_sell`` path.
        Serialized with ``self._eval_lock`` so fast and 1m paths never double-sell.
        """
        if not _cfg.OPTION_SELL_ENABLED or self.client is None:
            return 0
        if not _cfg.OPTION_SELL_FAST_PNL_EXIT_ENABLED or not positions:
            active_syms = self._extract_active_long_symbols(positions)
            if self._has_stale_position_state(active_syms):
                async with self._eval_lock:
                    self._prune_stale_position_state(active_syms)
            return 0
        self._fast_eval_running = True
        triggered = 0
        try:
            async with self._eval_lock:
                now = as_utc(now_dt or datetime.now(UTC))
                minute_key = format_display_iso(now.replace(second=0, microsecond=0))
                dyn_mode = _cfg.OPTION_SELL_DYNAMIC_RULES_MODE
                pending_fast_exits = []
                seen_fast_long_symbols = set()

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
                        pos.get("side")
                        if isinstance(pos, dict)
                        else getattr(pos, "side", None)
                    )
                    side = str(getattr(raw_side, "value", raw_side) or "long").lower()
                    if raw_qty <= 0 or side == "short":
                        continue

                    is_option = PositionMonitor._is_option(pos)
                    if _cfg.OPTIONS_ONLY and not is_option:
                        continue
                    seen_fast_long_symbols.add(pos_sym)
                    underlying = self._extract_underlying(pos, pos_sym, is_option)
                    first_seen = self._ensure_first_seen_at(pos_sym, underlying, now)
                    hold_minutes = max(
                        0.0, (now - first_seen).total_seconds() / 60.0
                    )
                    pnl_pct = self._position_pnl_pct(pos)
                    peak_pnl, drawdown_pct = self._update_peak_profit_state(
                        pos_sym, pnl_pct, now.isoformat()
                    )
                    qty_avail = PositionMonitor._num(pos, "qty_available", None)
                    if qty_avail is not None and qty_avail <= 0:
                        continue

                    provider, entry = self._select_kinematics_entry(underlying)
                    dyn_eval = None
                    if dyn_mode == "view_and_act":
                        try:
                            dyn_eval = self._compute_dynamic_eval(
                                pos_sym,
                                underlying,
                                pnl_pct,
                                peak_pnl,
                                drawdown_pct,
                                hold_minutes,
                                entry,
                                now,
                                dyn_mode,
                            )
                        except Exception:
                            dyn_eval = None

                    qualifies = False
                    reason = None
                    trigger_kind = None
                    peak_eligible = (not _cfg.OPTIONS_ONLY) or is_option

                    # Tier 0: EOD Flatten
                    if peak_eligible and _cfg.OPTION_SELL_EOD_FLATTEN_ENABLED:
                        eod_ok, eod_note = self._evaluate_eod_flatten(now, pnl_pct)
                        if eod_ok:
                            qualifies = True
                            trigger_kind = "eod_flatten"
                            reason = f"{eod_note}[fast_pnl]"

                    # Tier 1: Fixed Profit Target
                    if (
                        not qualifies
                        and peak_eligible
                        and _cfg.OPTION_SELL_PROFIT_TARGET_ENABLED
                        and _cfg.OPTION_SELL_PROFIT_TARGET_PCT > 0
                        and pnl_pct is not None
                        and math.isfinite(pnl_pct)
                        and pnl_pct >= _cfg.OPTION_SELL_PROFIT_TARGET_PCT
                    ):
                        qualifies = True
                        trigger_kind = "profit_target"
                        reason = (
                            f"profit_target(pnl={pnl_pct:+.2f}%>="
                            f"{_cfg.OPTION_SELL_PROFIT_TARGET_PCT:.2f}%)[fast_pnl]"
                        )

                    # Tier 3: Trailing Stop & Dynamic Breakeven
                    eff_ts_act_cfg = _cfg.OPTION_SELL_TRAILING_ACTIVATION_PCT
                    eff_ts_dd_cfg = _cfg.OPTION_SELL_TRAILING_DRAWDOWN_PCT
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
                        and _cfg.OPTION_SELL_TRAILING_STOP_ENABLED
                        and eff_ts_dd_cfg > 0
                        and peak_pnl is not None
                    ):
                        if (
                            peak_pnl >= eff_ts_act_cfg
                            and drawdown_pct > eff_ts_dd_cfg
                        ):
                            if _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY:
                                ts_vel_ok, _, ts_vel_reason = (
                                    self._evaluate_trailing_stop_velocity(entry)
                                )
                            else:
                                ts_vel_ok, _, ts_vel_reason = (
                                    True,
                                    None,
                                    "velocity_bypassed",
                                )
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
                                    f"{ts_vel_reason}[fast_pnl]"
                                )
                                if use_dynamic_t3:
                                    self.dynamic_action_orders += 1
                        elif (
                            use_dynamic_t3
                            and dyn_eval.get("breakeven_armed")
                            and pnl_pct is not None
                            and pnl_pct
                            <= float(dyn_eval.get("breakeven_floor_pct", 0.5))
                        ):
                            if _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY:
                                be_vel_ok, _, be_vel_reason = (
                                    self._evaluate_trailing_stop_velocity(entry)
                                )
                            else:
                                be_vel_ok, _, be_vel_reason = (
                                    True,
                                    None,
                                    "velocity_bypassed",
                                )
                            if be_vel_ok:
                                qualifies = True
                                trigger_kind = "trailing_stop"
                                reason = (
                                    f"dynamic_breakeven(peak={peak_pnl:+.2f}%>={dyn_eval['breakeven_activation_pct']:.1f}%,"
                                    f"pnl={pnl_pct:+.2f}%<=+{dyn_eval['breakeven_floor_pct']:.1f}%)&{be_vel_reason}[fast_pnl]"
                                )
                                self.dynamic_action_orders += 1

                    # Tier 4a: Hard Emergency Stop-Loss (strictly respects min_hold_minutes grace)
                    if not qualifies and _cfg.OPTION_SELL_STOP_LOSS_ENABLED:
                        in_hold_grace = (
                            _cfg.OPTION_SELL_MIN_HOLD_MINUTES > 0
                            and hold_minutes < _cfg.OPTION_SELL_MIN_HOLD_MINUTES
                        )
                        hard_pct = _cfg.OPTION_SELL_STOP_LOSS_HARD_PCT
                        if (
                            not in_hold_grace
                            and hard_pct > 0
                            and pnl_pct is not None
                            and math.isfinite(pnl_pct)
                            and pnl_pct < -hard_pct
                        ):
                            cur_streak = int(
                                (self.stop_loss_state_by_symbol.get(pos_sym) or {}).get(
                                    "streak", 0
                                )
                            )
                            qualifies = True
                            trigger_kind = "stop_loss"
                            reason = (
                                f"hard_stop_loss(pnl={pnl_pct:.2f}%<-{hard_pct:.2f}%,"
                                f"streak={cur_streak})[fast_pnl]"
                            )

                    if not qualifies or trigger_kind is None:
                        continue

                    last_sell = self.last_sell_by_symbol.get(pos_sym)
                    if (
                        trigger_kind != "eod_flatten"
                        and last_sell is not None
                        and _cfg.OPTION_SELL_COOLDOWN_MINUTES > 0
                        and (now - last_sell).total_seconds()
                        < _cfg.OPTION_SELL_COOLDOWN_MINUTES * 60
                    ):
                        continue

                    target_qty = (
                        raw_qty
                        if _cfg.OPTION_SELL_CLOSE_FULL_POSITION
                        else min(float(_cfg.OPTION_SELL_QTY), raw_qty)
                    )
                    if target_qty <= 0:
                        continue
                    if is_option or abs(target_qty - round(target_qty)) < 1e-9:
                        order_qty = max(1, int(round(target_qty)))
                    else:
                        order_qty = round(target_qty, 6)

                    pending_fast_exits.append(
                        dict(
                            pos=pos,
                            pos_sym=pos_sym,
                            underlying=underlying,
                            is_option=is_option,
                            raw_qty=raw_qty,
                            order_qty=order_qty,
                            trigger_kind=trigger_kind,
                            reason=reason,
                            pnl_pct=pnl_pct,
                            provider=provider,
                            entry=entry,
                            minute_key=minute_key,
                            now=now,
                            is_fast_pnl=True,
                        )
                    )

                if len(pending_fast_exits) == 1:
                    if await self._execute_sell_order(**pending_fast_exits[0]):
                        triggered += 1
                elif len(pending_fast_exits) > 1:
                    fast_results = await asyncio.gather(
                        *(self._execute_sell_order(**kw) for kw in pending_fast_exits),
                        return_exceptions=True,
                    )
                    for kw, res_ok in zip(pending_fast_exits, fast_results):
                        if isinstance(res_ok, Exception):
                            self.logger.warning(
                                "OPTION_SELL_FAST_PNL_DISPATCH_ERROR symbol=%s error_type=%s detail=%s",
                                kw.get("pos_sym"),
                                type(res_ok).__name__,
                                res_ok,
                            )
                        elif res_ok:
                            triggered += 1
                self._prune_stale_position_state(seen_fast_long_symbols)
        except Exception as exc:
            self.logger.warning(
                "OPTION_SELL_FAST_PNL_ERROR error_type=%s detail=%s",
                type(exc).__name__,
                exc,
            )
        finally:
            self._fast_eval_running = False
        return triggered

    async def evaluate_and_sell(self, target_minute=None):
        """Inspect all positions in the account and submit SELL orders when
        underlying RSI >= OPTION_CHAIN_RSI_HIGH + bearish kinematics OR when the
        stop-loss trigger fires (down > stop_loss_pct for consecutive minutes +
        downward kinematic price pressure)."""
        async with self._eval_lock:
            await self._evaluate_and_sell_locked(target_minute=target_minute)

    async def _evaluate_and_sell_locked(self, target_minute=None):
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
            if hasattr(self.coordinator, "get_shared_positions"):
                positions = list(
                    await self.coordinator.get_shared_positions(
                        self.client, max_age_seconds=1.5
                    )
                    or []
                )
            else:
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

        self.last_positions_checked = len(positions)
        if not positions:
            self._schedule_history_snapshot(positions, now)
            self._prune_stale_position_state(())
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
                "watching_dry_run" if _cfg.OPTION_SELL_DRY_RUN else "watching_live"
            )
            return

        seen_long_symbols = set()
        open_opt_capture_entries = []
        pending_minute_exits = []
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
            if _cfg.OPTIONS_ONLY and not is_option:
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
            if is_option and _cfg.OPTION_SELL_OPEN_POSITION_CAPTURE_MODE in {"contract_quote", "full_chain"}:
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
            dyn_mode = _cfg.OPTION_SELL_DYNAMIC_RULES_MODE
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
                else _cfg.OPTION_SELL_STOP_LOSS_PCT
            )
            loss_streak = 0
            entry_dt = self.first_seen_at_by_symbol.get(pos_sym)
            is_partial_entry_bar = (
                hold_minutes < 1.0
                or (
                    entry_dt is not None
                    and target_min_dt is not None
                    and target_min_dt < entry_dt
                )
            )
            if _cfg.OPTION_SELL_STOP_LOSS_ENABLED:
                if is_partial_entry_bar:
                    prev_st = self.stop_loss_state_by_symbol.get(pos_sym)
                    if isinstance(prev_st, dict) and prev_st.get("entry_at") == entry_dt:
                        loss_streak = int(prev_st.get("streak") or 0)
                    elif entry_dt is not None:
                        self.stop_loss_state_by_symbol.pop(pos_sym, None)
                        loss_streak = 0
                else:
                    loss_streak = self._update_stop_loss_streak(
                        pos_sym,
                        pnl_pct,
                        minute_key,
                        target_min_dt,
                        threshold_override=eff_sl_threshold,
                        entry_at=entry_dt,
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
            if (
                qty_avail is not None
                and (qty_avail <= 0 or qty_avail < raw_qty)
                and int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS or 0) > 0
                and not _cfg.OPTION_SELL_DRY_RUN
                and pos_sym not in self._active_limit_monitors
            ):
                try:
                    await asyncio.to_thread(
                        self._cancel_orphan_limit_orders_sync,
                        pos_sym,
                        underlying,
                        now,
                    )
                except Exception as orphan_exc:
                    self.logger.warning(
                        "OPTION_SELL_ORPHAN_CLEANUP_ERROR symbol=%s error_type=%s detail=%s",
                        pos_sym,
                        type(orphan_exc).__name__,
                        orphan_exc,
                    )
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
            peak_eligible = (not _cfg.OPTIONS_ONLY) or is_option
            rejection_notes = []

            # 0. Optional Fridays-Only End-of-Day Flatten (disabled by default; closes before Friday bell to avoid weekend risk)
            if peak_eligible and _cfg.OPTION_SELL_EOD_FLATTEN_ENABLED:
                eod_ok, eod_note = self._evaluate_eod_flatten(now, pnl_pct)
                if eod_ok:
                    qualifies = True
                    trigger_kind = "eod_flatten"
                    reason = eod_note
                elif eod_note:
                    rejection_notes.append(eod_note)

            # 1. Fixed Profit Target (lock in spikes before RSI >= OPTION_CHAIN_RSI_HIGH)
            if (
                not qualifies
                and peak_eligible
                and _cfg.OPTION_SELL_PROFIT_TARGET_ENABLED
                and _cfg.OPTION_SELL_PROFIT_TARGET_PCT > 0
            ):
                if (
                    pnl_pct is not None
                    and math.isfinite(pnl_pct)
                    and pnl_pct >= _cfg.OPTION_SELL_PROFIT_TARGET_PCT
                ):
                    qualifies = True
                    trigger_kind = "profit_target"
                    reason = (
                        f"profit_target(pnl={pnl_pct:+.2f}%>="
                        f"{_cfg.OPTION_SELL_PROFIT_TARGET_PCT:.2f}%)"
                    )
                else:
                    pt_cur = (
                        f"{pnl_pct:+.2f}%"
                        if (pnl_pct is not None and math.isfinite(pnl_pct))
                        else "n/a"
                    )
                    rejection_notes.append(
                        f"pt={pt_cur}<{_cfg.OPTION_SELL_PROFIT_TARGET_PCT:.2f}%"
                    )

            # 2. Overbought RSI + Bearish Kinematics
            if not qualifies:
                rsi_ok, rsi_reason = self._evaluate_sell_kinematics(entry)
                if rsi_ok:
                    if _cfg.OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT:
                        min_tp_pnl = max(
                            0.0, float(_cfg.OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT or 0.0)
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
            eff_ts_act_cfg = _cfg.OPTION_SELL_TRAILING_ACTIVATION_PCT
            eff_ts_dd_cfg = _cfg.OPTION_SELL_TRAILING_DRAWDOWN_PCT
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
                and _cfg.OPTION_SELL_TRAILING_STOP_ENABLED
                and eff_ts_dd_cfg > 0
                and peak_pnl is not None
            ):
                if (
                    peak_pnl >= eff_ts_act_cfg
                    and drawdown_pct > eff_ts_dd_cfg
                ):
                    if _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY:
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
                    if _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY:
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
            if not qualifies and _cfg.OPTION_SELL_STOP_LOSS_ENABLED:
                in_hold_grace = (
                    _cfg.OPTION_SELL_MIN_HOLD_MINUTES > 0
                    and hold_minutes < _cfg.OPTION_SELL_MIN_HOLD_MINUTES
                )
                hard_pct = _cfg.OPTION_SELL_STOP_LOSS_HARD_PCT
                if (
                    hard_pct > 0
                    and pnl_pct is not None
                    and math.isfinite(pnl_pct)
                    and pnl_pct < -hard_pct
                ):
                    if in_hold_grace:
                        rejection_notes.append(
                            f"hard_sl_hold_grace({hold_minutes:.2f}m<{_cfg.OPTION_SELL_MIN_HOLD_MINUTES}m)"
                        )
                        self.logger.info(
                            "OPTION_SELL_HOLD_GRACE_ACTIVE symbol=%s underlying=%s "
                            "pnl_pct=%.2f%% hold_min=%.2f<%d (suppressing hard_stop_loss)",
                            pos_sym,
                            underlying,
                            pnl_pct,
                            hold_minutes,
                            _cfg.OPTION_SELL_MIN_HOLD_MINUTES,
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
                    and loss_streak >= _cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES
                ):
                    if in_hold_grace:
                        rejection_notes.append(
                            f"sl_hold_grace({hold_minutes:.2f}m<{_cfg.OPTION_SELL_MIN_HOLD_MINUTES}m,streak={loss_streak})"
                        )
                        self.logger.info(
                            "OPTION_SELL_HOLD_GRACE_ACTIVE symbol=%s underlying=%s "
                            "pnl_pct=%.2f%% hold_min=%.2f<%d streak=%d (suppressing stop_loss)",
                            pos_sym,
                            underlying,
                            pnl_pct if pnl_pct is not None else 0.0,
                            hold_minutes,
                            _cfg.OPTION_SELL_MIN_HOLD_MINUTES,
                            loss_streak,
                        )
                    else:
                        if _cfg.OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS:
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
                                f"streak={loss_streak}/{_cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES})&"
                                f"{sl_kin_reason}"
                            )
                            if dyn_sl_tag:
                                self.dynamic_action_orders += 1
                        else:
                            rejection_notes.append(
                                f"sl_hold(streak={loss_streak}/{_cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES},{sl_kin_reason})"
                            )
                            self.logger.info(
                                "OPTION_SELL_STOP_LOSS_HOLD symbol=%s underlying=%s "
                                "pnl_pct=%.2f%% streak=%d/%d reason=%s",
                                pos_sym,
                                underlying,
                                pnl_pct if pnl_pct is not None else 0.0,
                                loss_streak,
                                _cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
                                sl_kin_reason,
                            )
                elif loss_streak > 0:
                    rejection_notes.append(
                        f"sl_watch(streak={loss_streak}/{_cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES})"
                    )
                    self.logger.info(
                        "OPTION_SELL_STOP_LOSS_WATCH symbol=%s underlying=%s "
                        "pnl_pct=%.2f%% threshold=-%.2f%% streak=%d/%d hold_min=%.2f",
                        pos_sym,
                        underlying,
                        pnl_pct if pnl_pct is not None else 0.0,
                        eff_sl_threshold,
                        loss_streak,
                        _cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
                        hold_minutes,
                    )

            # 5. Optional Stagnant / Theta "Dead Money" Time-Stop (disabled by default)
            if not qualifies and peak_eligible and _cfg.OPTION_SELL_STAGNANT_EXIT_ENABLED:
                stag_ok, stag_note = self._evaluate_stagnant_exit(
                    hold_minutes, pnl_pct, entry
                )
                if stag_ok:
                    qualifies = True
                    trigger_kind = "stagnant_exit"
                    reason = stag_note
                elif stag_note:
                    rejection_notes.append(stag_note)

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
                trigger_kind != "eod_flatten"
                and last_sell is not None
                and _cfg.OPTION_SELL_COOLDOWN_MINUTES > 0
                and (now - last_sell).total_seconds()
                < _cfg.OPTION_SELL_COOLDOWN_MINUTES * 60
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
                if _cfg.OPTION_SELL_CLOSE_FULL_POSITION
                else min(float(_cfg.OPTION_SELL_QTY), raw_qty)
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

            pending_minute_exits.append(
                dict(
                    pos=pos,
                    pos_sym=pos_sym,
                    underlying=underlying,
                    is_option=is_option,
                    raw_qty=raw_qty,
                    order_qty=order_qty,
                    trigger_kind=trigger_kind,
                    reason=reason,
                    pnl_pct=pnl_pct,
                    provider=provider,
                    entry=entry,
                    minute_key=minute_key,
                    now=now,
                    is_fast_pnl=False,
                )
            )

        if len(pending_minute_exits) == 1:
            await self._execute_sell_order(**pending_minute_exits[0])
        elif len(pending_minute_exits) > 1:
            exit_results = await asyncio.gather(
                *(self._execute_sell_order(**kw) for kw in pending_minute_exits),
                return_exceptions=True,
            )
            for kw, res_val in zip(pending_minute_exits, exit_results):
                if isinstance(res_val, Exception):
                    self.logger.warning(
                        "OPTION_SELL_DISPATCH_ERROR symbol=%s error_type=%s detail=%s",
                        kw.get("pos_sym"),
                        type(res_val).__name__,
                        res_val,
                    )

        # Defer option_history positions snapshot persistence until AFTER all exits are evaluated/submitted
        self._schedule_history_snapshot(positions, now)

        self._prune_stale_position_state(seen_long_symbols)

        if open_opt_capture_entries:
            self._schedule_open_position_capture(
                open_opt_capture_entries, target_min_dt, now
            )

        if not str(self.last_status).startswith(("order_error", "positions_error")):
            self.last_status = (
                "watching_dry_run" if _cfg.OPTION_SELL_DRY_RUN else "watching_live"
            )

    async def run(self):
        self.coordinator.attach_event_loop(asyncio.get_running_loop())
        if not _cfg.OPTION_SELL_ENABLED:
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
            "watching_dry_run" if _cfg.OPTION_SELL_DRY_RUN else "watching_live"
        )
        self.logger.info(
            "OPTION_SELLER_START mode=%s rsi_high>=%.2f qty=%d close_full=%s "
            "options_only=%s cooldown_min=%d min_hold=%dm order_type=%s limit_disc=%.2f%% sl_disc=%.2f%% "
            "pt_enabled=%s pt=%.1f%% tp_req_profit=%s tp_min_pnl=%.2f%% ts_enabled=%s ts_act=%.1f%% ts_dd=%.1f%% ts_vel=%s "
            "allowed=%s sl_enabled=%s sl_pct=%.2f%% sl_mins=%d sl_kin=%s sl_hard=%.2f%% open_capture=%s "
            "eod_flatten=%s(%s,mkt=%s,hold>=%.1f%%) limit_cancel=%ds fast_pnl=%s stagnant=%s(%dm,[%.1f%%..%.1f%%],vel<=0=%s)",
            self.mode,
            _cfg.OPTION_CHAIN_RSI_HIGH,
            _cfg.OPTION_SELL_QTY,
            _cfg.OPTION_SELL_CLOSE_FULL_POSITION,
            _cfg.OPTIONS_ONLY,
            _cfg.OPTION_SELL_COOLDOWN_MINUTES,
            _cfg.OPTION_SELL_MIN_HOLD_MINUTES,
            _cfg.OPTION_SELL_ORDER_TYPE,
            _cfg.OPTION_SELL_LIMIT_DISCOUNT_PCT,
            _cfg.OPTION_SELL_STOP_LOSS_LIMIT_DISCOUNT_PCT,
            _cfg.OPTION_SELL_PROFIT_TARGET_ENABLED,
            _cfg.OPTION_SELL_PROFIT_TARGET_PCT,
            _cfg.OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT,
            _cfg.OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT,
            _cfg.OPTION_SELL_TRAILING_STOP_ENABLED,
            _cfg.OPTION_SELL_TRAILING_ACTIVATION_PCT,
            _cfg.OPTION_SELL_TRAILING_DRAWDOWN_PCT,
            _cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY,
            sorted(_cfg.OPTION_SELL_ALLOWED_FORECASTS),
            _cfg.OPTION_SELL_STOP_LOSS_ENABLED,
            _cfg.OPTION_SELL_STOP_LOSS_PCT,
            _cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES,
            _cfg.OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS,
            _cfg.OPTION_SELL_STOP_LOSS_HARD_PCT,
            _cfg.OPTION_SELL_OPEN_POSITION_CAPTURE_MODE,
            _cfg.OPTION_SELL_EOD_FLATTEN_ENABLED,
            _cfg.OPTION_SELL_EOD_FLATTEN_TIME_ET,
            _cfg.OPTION_SELL_EOD_FLATTEN_FORCE_MARKET,
            _cfg.OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT,
            _cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS,
            _cfg.OPTION_SELL_FAST_PNL_EXIT_ENABLED,
            _cfg.OPTION_SELL_STAGNANT_EXIT_ENABLED,
            _cfg.OPTION_SELL_STAGNANT_EXIT_MINUTES,
            _cfg.OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT,
            _cfg.OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT,
            _cfg.OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY,
        )
        wake_event = self.coordinator.subscribe_minute_finalized()
        last_processed_minute = self.coordinator.last_finalized
        try:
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
        finally:
            for mon_task in list(self._active_limit_monitors.values()):
                if not mon_task.done():
                    mon_task.cancel()
            self._active_limit_monitors.clear()


# Backwards-compatible alias for external scripts importing legacy class name
AlpacaOptionSeller = OptionSeller
