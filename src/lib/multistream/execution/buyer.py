"""Option buyer and RSI option chain collector.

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
import threading
import time
from datetime import datetime, timedelta
from uuid import uuid4

from lib.getOptionsContracts import get_pruned_option_chain
from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    TastytradeClient,
    _build_tastytrade_quote_client,
    _extract_option_chain_error_message,
    _unpack_pruned_option_chain_result,
    build_option_chain_client,
    build_trading_client,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.config import _provider_priority_order
from lib.multistream.execution.contract_selector import _assign_chain_otm_ranks
from lib.multistream.execution.position_monitor import (
    PositionMonitor,
    _calculate_budget_scaled_qty,
    _compute_max_single_contract_budget,
    _format_rsi_unavailable_reason,
    _select_best_kinematics_entry,
    _select_ex_ante_option_contract,
    extract_account_snapshot,
)
from lib.multistream.indicators import rsi_signal
from lib.multistream.occ_utils import (
    _is_option_contract_symbol,
    _is_valid_occ_symbol,
    _opt_safe_float,
    _parse_occ_contract,
)
from lib.multistream.time_utils import (
    MINUTE,
    UTC,
    _is_within_entry_window_et,
    _opt_parse_utc,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    format_display_iso,
    minute_utc,
)
from lib.multistream.execution.chain_collector import (
    RsiOptionChainCollector,
    set_chain_collector_runtime,
)
from lib.multistream.trackers import _hist_minute_utc

__all__ = [
    "AlpacaOptionBuyer",
    "OptionBuyer",
    "RsiOptionChainCollector",
    "SqqqBuyer",
    "_compute_order_total",
    "_extract_analysis_metrics",
    "_extract_rsi_30d_metric",
    "_fmt_log_price",
    "_fmt_log_total",
    "_is_no_quote_market_rejection",
    "set_buyer_runtime",
]

_LOGGER_FACTORY = None
_PROVIDER_REGISTRY = {}

try:
    _ALPACA_CHAIN_SIG_PARAMS = frozenset(
        inspect.signature(get_pruned_option_chain).parameters.keys()
    )
except (TypeError, ValueError):
    _ALPACA_CHAIN_SIG_PARAMS = frozenset()


def set_buyer_runtime(*, logger_factory=None, provider_registry=None) -> None:
    """Register runtime logger factory and provider registry from multiStreamRSI.py."""
    global _LOGGER_FACTORY, _PROVIDER_REGISTRY
    if logger_factory is not None:
        _LOGGER_FACTORY = logger_factory
        set_chain_collector_runtime(logger_factory=logger_factory)
    if provider_registry is not None:
        _PROVIDER_REGISTRY = provider_registry


def _create_logger(name: str, suffix: str = ""):
    if callable(_LOGGER_FACTORY):
        return _LOGGER_FACTORY(name, suffix)
    return logging.getLogger(f"rsi.{name}{suffix}")


def _get_provider_registry() -> dict:
    return _PROVIDER_REGISTRY if isinstance(_PROVIDER_REGISTRY, dict) else {}


def _fmt_log_price(val):
    if val is None or isinstance(val, bool):
        return "n/a"
    try:
        f = float(val)
        return f"{f:.2f}" if math.isfinite(f) and f > 0 else "n/a"
    except (TypeError, ValueError):
        return "n/a"


def _compute_order_total(unit_price, qty, is_option=True):
    if (
        unit_price is None
        or qty is None
        or isinstance(unit_price, bool)
        or isinstance(qty, bool)
    ):
        return None
    try:
        p = float(unit_price)
        q = float(qty)
        if not (math.isfinite(p) and math.isfinite(q)) or p <= 0 or q <= 0:
            return None
        mult = 100.0 if is_option else 1.0
        return round(p * q * mult, 2)
    except (TypeError, ValueError):
        return None


def _fmt_log_total(val):
    if val is None or isinstance(val, bool):
        return "n/a"
    try:
        f = float(val)
        return f"${f:.2f}" if math.isfinite(f) and f >= 0 else "n/a"
    except (TypeError, ValueError):
        return "n/a"


def _is_no_quote_market_rejection(exc):
    """Return True when Alpaca rejects a Market order because no quote is available (code 40310000)."""
    msg = str(exc or "").lower()
    return (
        "40310000" in msg
        or "no available quote" in msg
        or "reenter with a limit" in msg
        or "market orders are not available" in msg
    )


def _extract_analysis_metrics(entry):
    """Return formatted (rsi, v, a, projected_delta) strings from a kinematics entry."""
    if not isinstance(entry, dict):
        return "n/a", "n/a", "n/a", "n/a"

    def _fmt(raw, fmt):
        if raw is None or isinstance(raw, bool):
            return "n/a"
        try:
            f = float(raw)
            return format(f, fmt) if math.isfinite(f) else "n/a"
        except (TypeError, ValueError):
            return "n/a"

    raw_v = (
        entry.get("smoothed_velocity")
        if entry.get("smoothed_velocity") is not None
        else entry.get("price_velocity")
    )
    raw_a = (
        entry.get("smoothed_acceleration")
        if entry.get("smoothed_acceleration") is not None
        else entry.get("price_acceleration")
    )
    return (
        _fmt(entry.get("rsi"), ".2f"),
        _fmt(raw_v, "+.4f"),
        _fmt(raw_a, "+.4f"),
        _fmt(entry.get("projected_delta"), "+.4f"),
    )


def _extract_rsi_30d_metric(entry):
    """Return formatted 30-day RSI string ('42.15' or 'n/a') from a kinematics entry."""
    if not isinstance(entry, dict):
        return "n/a"
    raw = entry.get("rsi_30d")
    if raw is None or isinstance(raw, bool):
        return "n/a"
    try:
        f = float(raw)
        return f"{f:.2f}" if math.isfinite(f) else "n/a"
    except (TypeError, ValueError):
        return "n/a"


class OptionBuyer:
    """Async task synced to 1-minute finalization that uses kinematics to buy
    an option contract returned in `contract` by collect_option_chain."""

    def __init__(
        self,
        keys,
        coordinator,
        client=None,
        option_chain_client=None,
        option_data_client=None,
        *,
        provider="OPTION_BUYER",
    ):
        self.provider = str(provider or "OPTION_BUYER").strip().upper() or "OPTION_BUYER"
        self.credentials = dict(keys or {})
        self.coordinator = coordinator
        self.transaction_provider = (
            str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.option_chain_provider = (
            str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = _create_logger(self.provider, self.transaction_provider.upper())
        self.client = (
            client if client is not None else build_trading_client(self.credentials)
        )
        # Strict zero-fallback between optionchainprovider and transactionprovider:
        self.option_chain_client = (
            option_chain_client
            if option_chain_client is not None
            else build_option_chain_client(self.credentials)
        )
        self.option_data_client = option_data_client
        self.last_status = "uninitialized"
        if _cfg.OPTION_BUY_DRY_RUN:
            self.mode = "dry_run"
        elif self.transaction_provider == "tastytrade":
            self.mode = (
                self.client.transaction_env
                if isinstance(self.client, TastytradeClient)
                else _cfg.TASTYTRADE_TRANSACTION_ENV
            )
        else:
            self.mode = "paper" if _cfg.ALPACA_PAPER else "live"
        self.last_eval_minute_utc = None
        self.last_eval_15s_utc = None
        self.last_order_utc = None
        self.last_order_contract = None
        self.last_order_symbol = None
        self.last_order_reason = None
        self.last_error_detail = None
        self.orders_submitted = 0
        self.dry_run_orders = 0
        self.limit_order_cancels = 0
        self.last_buy_by_symbol = {}
        self.latest_buy_decisions = {}
        self._latest_buy_decisions_lock = threading.Lock()
        self.attempted_minutes = set()
        self.attempted_15s_slots = set()
        self._15s_confirm_streak = {}
        self._last_1m_eval_mono = 0.0
        self._active_limit_monitors = {}
        self._orphan_scan_running = False
        self._manual_buy_lock = asyncio.Lock()
        self._eval_lock = asyncio.Lock()

    def _is_run_enabled(self) -> bool:
        return bool(_cfg.OPTION_BUY_ENABLED)

    def _get_eval_symbols(self) -> list[str]:
        raw = list(getattr(self.coordinator, "symbols", ()) or ())
        if getattr(_cfg, "SQQQ_BUY_ENABLED", False):
            sqqq_sym = (
                str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                .strip()
                .upper()
            )
            if sqqq_sym:
                return [s for s in raw if str(s or "").strip().upper() != sqqq_sym]
        return raw

    def _get_tracking_tracker(self):
        return getattr(self.coordinator, "nasdaq_tracker", None)

    def _get_tracking_symbol(self) -> str:
        return str(_cfg.NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ"

    def _should_refresh_tracking_sync(self) -> bool:
        return bool(_cfg.NASDAQ_MUST_BE_POSITIVE or _cfg.NASDAQ_MUST_BE_ABOVE_OPEN)

    def _evaluate_tracking_market_gates(self, nq_tracker):
        """Return (ok, gate_tag, reason, snap) using regular [general] NASDAQ rules."""
        trk_sym = self._get_tracking_symbol()
        if _cfg.NASDAQ_MUST_BE_POSITIVE:
            if nq_tracker is not None:
                nq_ok, nq_reason, nq_snap = nq_tracker.evaluate_buy_gate()
            else:
                nq_ok, nq_reason, nq_snap = (
                    False,
                    f"nasdaq_down({trk_sym}_tracker_unavailable)",
                    {"symbol": trk_sym},
                )
            if not nq_ok:
                return False, "nasdaq_down", nq_reason, nq_snap

        if _cfg.NASDAQ_MUST_BE_ABOVE_OPEN:
            if nq_tracker is not None:
                nq_open_ok, nq_open_reason, nq_open_snap = (
                    nq_tracker.evaluate_above_open_gate()
                )
            else:
                nq_open_ok, nq_open_reason, nq_open_snap = (
                    False,
                    f"nasdaq_below_open({trk_sym}_tracker_unavailable)",
                    {"symbol": trk_sym},
                )
            if not nq_open_ok:
                return False, "nasdaq_below_open", nq_open_reason, nq_open_snap

        return True, None, None, None

    def _owns_underlying_order(self, underlying: str) -> bool:
        und_u = str(underlying or "").strip().upper()
        if getattr(_cfg, "SQQQ_BUY_ENABLED", False):
            sqqq_sym = (
                str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                .strip()
                .upper()
            )
            if sqqq_sym and und_u == sqqq_sym:
                return False
        return True

    def _run_start_extra_fields(self) -> str:
        return ""

    @staticmethod
    def _infer_occ_right(contract_symbol):
        import re

        m = re.match(
            r"^[A-Z]{1,6}\d{6}([CP])\d{8}$", str(contract_symbol or "").strip().upper()
        )
        if not m:
            return None
        return "CALL" if m.group(1) == "C" else "PUT"

    @staticmethod
    def _infer_occ_underlying(contract_symbol):
        import re

        m = re.match(
            r"^([A-Z]{1,6})\d{6}[CP]\d{8}$", str(contract_symbol or "").strip().upper()
        )
        return m.group(1) if m else None

    @classmethod
    def _extract_contract_details(
        cls, contract, clean_payload=None, desired_right=None
    ):
        """Extract (contract_symbol, limit_price, inferred_right) strictly from the
        `contract` returned by get_pruned_option_chain / collect_option_chain."""
        if contract is None:
            return None, None, None
        desired_key = desired_right.lower() if desired_right else None
        candidates = [contract]
        if clean_payload is not None and clean_payload is not contract:
            candidates.append(clean_payload)

        best_fallback = None
        for cand in candidates:
            extracted = None
            if isinstance(cand, list):
                matched = []
                fallback = []
                for el in cand:
                    sym, lp, right = cls._extract_contract_details(
                        el, None, desired_right
                    )
                    if sym:
                        if desired_right and right == desired_right:
                            matched.append((sym, lp, right))
                        else:
                            fallback.append((sym, lp, right))
                if matched:
                    extracted = matched[0]
                elif fallback:
                    extracted = fallback[0]
            elif isinstance(cand, str) and cand.strip():
                sym = cand.strip().upper()
                if _is_valid_occ_symbol(sym):
                    extracted = (sym, None, cls._infer_occ_right(sym))
            elif isinstance(cand, dict):
                if desired_key and cand.get(desired_key) is not None:
                    nested = cand[desired_key]
                    sym, lp, right = cls._extract_contract_details(
                        nested, None, desired_right
                    )
                    if sym:
                        extracted = (sym, lp, right)
                if extracted is None and isinstance(cand.get("contracts"), list):
                    sym, lp, right = cls._extract_contract_details(
                        cand["contracts"], None, desired_right
                    )
                    if sym:
                        extracted = (sym, lp, right)
                if extracted is None:
                    for key in (
                        "symbol",
                        "contract_symbol",
                        "option_symbol",
                        "contract",
                    ):
                        raw_sym = cand.get(key)
                        if isinstance(raw_sym, str) and _is_valid_occ_symbol(raw_sym):
                            sym = raw_sym.strip().upper()
                            lp = None
                            for pk in (
                                "limit_price",
                                "ask_price",
                                "ask",
                                "close_price",
                                "last_price",
                            ):
                                try:
                                    pv = cand.get(pk)
                                    if pv is not None and not isinstance(pv, bool):
                                        f = float(pv)
                                        if math.isfinite(f) and f > 0:
                                            lp = round(f, 2)
                                            break
                                except (TypeError, ValueError):
                                    pass
                            extracted = (sym, lp, cls._infer_occ_right(sym))
                            break
            elif hasattr(cand, "symbol") and getattr(cand, "symbol", None):
                sym = str(getattr(cand, "symbol")).strip().upper()
                if _is_valid_occ_symbol(sym):
                    lp = None
                    for pk in ("limit_price", "ask_price", "close_price"):
                        try:
                            pv = getattr(cand, pk, None)
                            if pv is not None and not isinstance(pv, bool):
                                f = float(pv)
                                if math.isfinite(f) and f > 0:
                                    lp = round(f, 2)
                                    break
                        except (TypeError, ValueError):
                            pass
                    extracted = (sym, lp, cls._infer_occ_right(sym))

            if extracted and extracted[0]:
                if (not desired_right) or (extracted[2] == desired_right):
                    return extracted
                if best_fallback is None:
                    best_fallback = extracted
        return best_fallback if best_fallback is not None else (None, None, None)

    @staticmethod
    def _first_pos_float(obj, keys):
        if obj is None:
            return None
        for key in keys:
            raw = obj.get(key) if isinstance(obj, dict) else getattr(obj, key, None)
            if raw is None or isinstance(raw, bool):
                continue
            try:
                f = float(raw)
                if math.isfinite(f) and f > 0:
                    return round(f, 4)
            except (TypeError, ValueError):
                continue
        return None

    @classmethod
    def _extract_contract_quote(
        cls, contract, clean_payload=None, contract_symbol=None, desired_right=None
    ):
        """Extract best-effort (bid, ask) from contract or option-chain payload."""
        bid_keys = ("bid_price", "bid", "bp")
        ask_keys = ("ask_price", "ask", "ap")
        target_sym = str(contract_symbol or "").strip().upper()
        right_key = str(desired_right or "").strip().lower()

        bid = None
        ask = None

        def _scan_item(item):
            nonlocal bid, ask
            if item is None:
                return
            if (
                isinstance(item, dict)
                and right_key
                and isinstance(item.get(right_key), (dict, object))
            ):
                nested = item.get(right_key)
                if nested is not None and not isinstance(
                    nested, (str, int, float, bool)
                ):
                    _scan_item(nested)
            b = cls._first_pos_float(item, bid_keys)
            a = cls._first_pos_float(item, ask_keys)
            if bid is None and b is not None:
                bid = b
            if ask is None and a is not None:
                ask = a
            if isinstance(item, dict) and isinstance(
                item.get("latest_quote"), (dict, object)
            ):
                lq = item.get("latest_quote")
                if lq is not None and not isinstance(lq, (str, int, float, bool)):
                    _scan_item(lq)
            elif (
                hasattr(item, "latest_quote")
                and getattr(item, "latest_quote", None) is not None
            ):
                _scan_item(getattr(item, "latest_quote"))

        _scan_item(contract)

        def _walk_payload(node):
            nonlocal bid, ask
            if (bid is not None and ask is not None) or node is None:
                return
            if isinstance(node, list):
                for el in node:
                    _walk_payload(el)
                    if bid is not None and ask is not None:
                        return
            elif isinstance(node, dict):
                node_sym = ""
                for sk in ("symbol", "contract_symbol", "option_symbol", "contract"):
                    sv = node.get(sk)
                    if isinstance(sv, str) and sv.strip():
                        node_sym = sv.strip().upper()
                        break
                if not target_sym or node_sym == target_sym:
                    _scan_item(node)
                for val in node.values():
                    if isinstance(val, (dict, list)):
                        _walk_payload(val)
                        if bid is not None and ask is not None:
                            return

        if (bid is None or ask is None) and clean_payload is not None:
            _walk_payload(clean_payload)

        return bid, ask

    def _fetch_option_quote(self, contract_symbol):
        """Fetch live (bid, ask) for an OCC option contract via configured transaction provider (Prod quotes for Tastytrade)."""
        if self.transaction_provider == "tastytrade" or isinstance(
            self.client, TastytradeClient
        ):
            try:
                tt_client = (
                    self.client
                    if isinstance(self.client, TastytradeClient)
                    else (
                        self.option_data_client
                        if isinstance(self.option_data_client, TastytradeClient)
                        else _build_tastytrade_quote_client(self.credentials)
                    )
                )
                if tt_client is None:
                    return None, None
                q = tt_client.get_quote(contract_symbol, is_option=True)
                bid = self._first_pos_float(q, ("bid_price", "bid"))
                ask = self._first_pos_float(q, ("ask_price", "ask"))
                return bid, ask
            except Exception as exc:
                self.logger.warning(
                    "OPTION_BUY_QUOTE_FAILED provider=tastytrade contract=%s error_type=%s detail=%s",
                    contract_symbol,
                    type(exc).__name__,
                    exc,
                )
                return None, None

        key = self.credentials.get("alpaca_key")
        secret = self.credentials.get("alpaca_secret")
        try:
            if self.option_data_client is None:
                if not key or not secret:
                    return None, None
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                self.option_data_client = OptionHistoricalDataClient(key, secret)
            from alpaca.data.requests import OptionLatestQuoteRequest

            quotes = self.option_data_client.get_option_latest_quote(
                OptionLatestQuoteRequest(symbol_or_symbols=contract_symbol)
            )
        except Exception as exc:
            self.logger.warning(
                "OPTION_BUY_QUOTE_FAILED provider=alpaca contract=%s error_type=%s detail=%s",
                contract_symbol,
                type(exc).__name__,
                exc,
            )
            return None, None

        quote = quotes.get(contract_symbol) if isinstance(quotes, dict) else None
        if quote is None and isinstance(quotes, dict) and quotes:
            quote = next(iter(quotes.values()), None)
        if quote is None:
            return None, None
        bid = self._first_pos_float(quote, ("bid_price", "bid"))
        ask = self._first_pos_float(quote, ("ask_price", "ask"))
        return bid, ask

    @staticmethod
    def _find_recent_oversold_entry(entry, recent_history, lookback_minutes, rsi_low):
        """Return (prev_entry, prev_rsi, mins_ago) if a finalized bar within
        `lookback_minutes` prior to `entry` had finite RSI <= `rsi_low`."""
        if not recent_history or lookback_minutes <= 0:
            return None
        curr_min = _hist_minute_utc(entry)
        max_delta_sec = lookback_minutes * 60
        seen_prior = 0
        for prev in reversed(recent_history):
            if prev is entry or not isinstance(prev, dict):
                continue
            prev_min = _hist_minute_utc(prev)
            mins_ago = None
            if curr_min is not None and prev_min is not None:
                delta_sec = (curr_min - prev_min).total_seconds()
                if delta_sec <= 0:
                    continue
                if delta_sec > max_delta_sec:
                    break
                mins_ago = max(1, int(round(delta_sec / 60.0)))
            else:
                seen_prior += 1
                if seen_prior > lookback_minutes:
                    break
                mins_ago = seen_prior
            raw_prev_rsi = prev.get("rsi")
            if raw_prev_rsi is None or isinstance(raw_prev_rsi, bool):
                continue
            try:
                prev_rsi = float(raw_prev_rsi)
            except (TypeError, ValueError):
                continue
            if math.isfinite(prev_rsi) and prev_rsi <= rsi_low:
                return prev, prev_rsi, mins_ago
        return None

    @staticmethod
    def _evaluate_kinematics(entry, recent_history=None):
        """Determine whether a finalized 1m snapshot triggers an option BUY.

        Mandatory rule:
        1. RSI must be present and either:
           (a) strictly <= OPTION_CHAIN_RSI_LOW on the current bar, OR
           (b) within [OPTION_CHAIN_RSI_LOW, OPTION_BUY_BOUNCE_RSI_MAX] while
               a finalized bar within the last OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES
               had RSI <= OPTION_CHAIN_RSI_LOW (confirmed bounce lookback, which
               always requires positive upward velocity v > 0).
        2. Kinematic metrics must be favorable for buying (positive upward
           acceleration a > 0 with either an oversold decelerating bottom or
           upward velocity thrust, or a bullish zero-line crossover), and
           projected P_hat_{t+1} must align > 0 when enabled.

        Returns (qualifies: bool, desired_right: Optional[str], reason: str).
        """
        if not entry:
            return False, None, "no_entry"

        win_ok, win_reject = _is_within_entry_window_et(
            entry.get("timestamp"),
            _cfg.OPTION_BUY_ENTRY_WINDOW_START_ET,
            _cfg.OPTION_BUY_ENTRY_WINDOW_END_ET,
        )
        if not win_ok:
            return False, None, win_reject

        raw_rsi = entry.get("rsi")
        if raw_rsi is None or isinstance(raw_rsi, bool):
            return False, None, _format_rsi_unavailable_reason(entry)
        try:
            rsi = float(raw_rsi)
        except (TypeError, ValueError):
            return False, None, "rsi_invalid"
        if not math.isfinite(rsi):
            return False, None, "rsi_nonfinite"

        used_lookback = False
        lb_rsi = None
        lb_mins = None
        bounce_rsi_cap = max(_cfg.OPTION_CHAIN_RSI_LOW, _cfg.OPTION_BUY_BOUNCE_RSI_MAX)
        if rsi <= _cfg.OPTION_CHAIN_RSI_LOW:
            rsi_tag = f"rsi={rsi:.2f}<=low"
        elif _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES > 0 and rsi <= bounce_rsi_cap:
            lb_match = OptionBuyer._find_recent_oversold_entry(
                entry,
                recent_history,
                _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
                _cfg.OPTION_CHAIN_RSI_LOW,
            )
            if lb_match is None:
                return (
                    False,
                    None,
                    f"rsi_above_buy_threshold(rsi={rsi:.2f}>{_cfg.OPTION_CHAIN_RSI_LOW:.2f},"
                    f"no_oversold_in_{_cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES}m)",
                )
            _, lb_rsi, lb_mins = lb_match
            used_lookback = True
            rsi_tag = (
                f"rsi={rsi:.2f}<={bounce_rsi_cap:.2f}"
                f"(oversold_{lb_mins}m_ago={lb_rsi:.2f})"
            )
        else:
            return (
                False,
                None,
                f"rsi_above_buy_threshold(rsi={rsi:.2f}>{_cfg.OPTION_CHAIN_RSI_LOW:.2f})",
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

        # Opt-in forecast-independent entry mode (rsi_ex_ante):
        # Qualifies on RSI oversold / bounce lookback without requiring 1-minute Taylor
        # forecast_direction or projected_delta > 0, while still enforcing positive velocity
        # on bounces (or when require_positive_velocity=true) and blocking accelerating freefalls.
        if _cfg.OPTION_BUY_ENTRY_MODE == "rsi_ex_ante":
            vel = _opt_safe_float(raw_vel, None)
            acc = _opt_safe_float(raw_acc, None)
            if used_lookback:
                if vel is None:
                    return False, None, "kinematics_unavailable(v=n/a)"
                if vel <= 0:
                    return (
                        False,
                        None,
                        f"bounce_velocity_not_positive(rsi={rsi:.2f},prev_rsi={lb_rsi:.2f}@{lb_mins}m,"
                        f"v={vel:+.4f},a={f'{acc:+.4f}' if acc is not None else 'n/a'})",
                    )
            if _cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY:
                if vel is None:
                    return False, None, "kinematics_unavailable(v=n/a)"
                if vel <= 0:
                    return (
                        False,
                        None,
                        f"velocity_not_positive(rsi={rsi:.2f},v={vel:+.4f},a={f'{acc:+.4f}' if acc is not None else 'n/a'})",
                    )
            elif vel is not None and acc is not None and vel < 0 and acc <= 0:
                return (
                    False,
                    None,
                    f"kinematics_unfavorable[v={vel:+.4f}<0,a={acc:+.4f}<=0(accelerating_drop)]"
                    f"(rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
                )
            v_str = f"{vel:+.4f}" if vel is not None else "n/a"
            a_str = f"{acc:+.4f}" if acc is not None else "n/a"
            return True, "CALL", f"{rsi_tag}&rsi_ex_ante(v={v_str},a={a_str})"

        if raw_vel is None and raw_acc is None:
            return False, None, "kinematics_unavailable(no_v_or_a)"
        if raw_vel is not None and raw_acc is None:
            try:
                vf = float(raw_vel)
                if math.isfinite(vf):
                    return False, None, f"kinematics_warming(v={vf:+.4f},a=n/a)"
            except (TypeError, ValueError):
                pass
            return False, None, "kinematics_unavailable(a=n/a)"
        if raw_vel is None or raw_acc is None:
            return False, None, "kinematics_unavailable(v=n/a)"
        try:
            vel = float(raw_vel)
            acc = float(raw_acc)
        except (TypeError, ValueError):
            return False, None, "kinematics_invalid"
        if not (math.isfinite(vel) and math.isfinite(acc)):
            return False, None, "kinematics_nonfinite"

        forecast = str(entry.get("forecast_direction") or "").lower()
        crossover = str(entry.get("crossover_signal") or "none").lower()
        proj_delta = entry.get("projected_delta")

        if used_lookback and vel <= 0:
            return (
                False,
                None,
                f"bounce_velocity_not_positive(rsi={rsi:.2f},prev_rsi={lb_rsi:.2f}@{lb_mins}m,"
                f"v={vel:+.4f},a={acc:+.4f})",
            )

        if _cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY and vel <= 0:
            return (
                False,
                None,
                f"velocity_not_positive(rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
            )

        require_pos_vel = _cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY or used_lookback
        reason = None
        if vel > 0 and acc > 0:
            reason = f"{rsi_tag}&bullish_thrust(v={vel:+.4f},a={acc:+.4f})"
        elif not require_pos_vel and vel < 0 and acc > 0:
            tag = (
                forecast
                if forecast in _cfg.OPTION_BUY_ALLOWED_FORECASTS
                else "oversold_decel_bottom"
            )
            reason = f"{rsi_tag}&{tag}(v={vel:+.4f},a={acc:+.4f})"
        elif (
            crossover in {"leading_bullish", "confirmed_bullish"}
            and acc >= 0
            and (not require_pos_vel or vel > 0)
        ):
            reason = f"{rsi_tag}&crossover={crossover}"
        elif (
            forecast in _cfg.OPTION_BUY_ALLOWED_FORECASTS
            and acc > 0
            and (not require_pos_vel or vel > 0)
        ):
            reason = f"{rsi_tag}&forecast={forecast}"

        if reason is None:
            details = []
            if vel <= 0:
                details.append(f"v={vel:+.4f}<=0")
            if acc <= 0:
                details.append(f"a={acc:+.4f}<=0(no_upward_accel)")
            if crossover not in {"leading_bullish", "confirmed_bullish"}:
                details.append(f"cross={crossover}")
            if forecast not in _cfg.OPTION_BUY_ALLOWED_FORECASTS:
                details.append(f"forecast={forecast or 'none'}")

            why = ",".join(details) if details else "no_buy_trigger"
            return (
                False,
                None,
                f"kinematics_unfavorable[{why}](rsi={rsi:.2f},v={vel:+.4f},a={acc:+.4f})",
            )

        if _cfg.OPTION_BUY_REQUIRE_PROJECTION_ALIGNMENT and proj_delta is not None:
            try:
                pdelta = float(proj_delta)
                if pdelta <= 0:
                    return (
                        False,
                        None,
                        f"projection_misaligned(CALL,delta={pdelta:+.4f})",
                    )
            except (TypeError, ValueError):
                pass

        return True, "CALL", reason

    def _select_kinematics_entry(self, symbol):
        """Return (provider, latest_entry) for symbol, prioritizing complete kinematics and finite RSI."""
        return _select_best_kinematics_entry(self.coordinator, symbol)

    @staticmethod
    def _select_live_preview_kinematics_entry(coordinator, symbol, max_quote_age_seconds=90.0):
        """Return (provider, entry, recent_history, is_live_preview) using non-mutating live ticks."""
        from lib.multistream.analytics.kinematics_snapshot import (
            select_live_preview_kinematics_entry,
        )

        return select_live_preview_kinematics_entry(
            coordinator, symbol, max_quote_age_seconds=max_quote_age_seconds
        )

    @staticmethod
    def _is_in_rsi_buy_zone(entry, recent_history=None):
        """Fast pre-check: True iff entry RSI <= rsi_low or qualifies via oversold lookback."""
        if not entry or not isinstance(entry, dict):
            return False
        raw_rsi = entry.get("rsi")
        if raw_rsi is None or isinstance(raw_rsi, bool):
            return False
        try:
            rsi = float(raw_rsi)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(rsi):
            return False
        if rsi <= _cfg.OPTION_CHAIN_RSI_LOW:
            return True
        bounce_rsi_cap = max(_cfg.OPTION_CHAIN_RSI_LOW, _cfg.OPTION_BUY_BOUNCE_RSI_MAX)
        if _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES > 0 and rsi <= bounce_rsi_cap:
            lb_match = OptionBuyer._find_recent_oversold_entry(
                entry,
                recent_history,
                _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
                _cfg.OPTION_CHAIN_RSI_LOW,
            )
            return lb_match is not None
        return False

    @staticmethod
    def _next_15s_slot_utc(now_utc):
        """Return next aligned UTC 15s evaluation timestamp (:02, :17, :32, :47)."""
        base_min = now_utc.replace(second=0, microsecond=0)
        offset = 2
        while offset < 60:
            cand = base_min + timedelta(seconds=offset)
            if cand > now_utc + timedelta(milliseconds=250):
                return cand
            offset += 15
        return base_min + MINUTE + timedelta(seconds=2)

    @staticmethod
    def _format_15s_slot_key(slot_dt):
        """Align slot_dt to its :00/:15/:30/:45 intra-minute boundary in display TZ."""
        ref = as_utc(slot_dt or datetime.now(UTC)).replace(microsecond=0)
        snapped_sec = ((ref.second // 15) * 15) % 60
        return format_display_iso(ref.replace(second=snapped_sec, microsecond=0))

    def _log_buy_analysis(
        self,
        minute_key,
        symbol,
        provider,
        entry,
        decision,
        reason,
        contract_symbol=None,
        cadence=None,
    ):
        rsi_s, v_s, a_s, pdelta_s = _extract_analysis_metrics(entry)
        rsi_30d_s = _extract_rsi_30d_metric(entry)
        cad_val = str(cadence or "").strip().lower()
        reason_clean = re.sub(r"[\r\n\t]+", " ", str(reason if reason is not None else "")).strip() or "n/a"
        contract_clean = str(contract_symbol or "n/a").strip() or "n/a"
        if cad_val and cad_val != "1m":
            self.logger.info(
                "OPTION_BUY_ANALYSIS minute=%s symbol=%s provider=%s rsi=%s rsi_30d=%s v=%s a=%s "
                "projected_delta=%s pnl%%=n/a decision=%s reason=%s contract=%s cadence=%s",
                minute_key,
                symbol,
                provider or "none",
                rsi_s,
                rsi_30d_s,
                v_s,
                a_s,
                pdelta_s,
                decision,
                reason_clean,
                contract_clean,
                cad_val,
            )
        else:
            self.logger.info(
                "OPTION_BUY_ANALYSIS minute=%s symbol=%s provider=%s rsi=%s rsi_30d=%s v=%s a=%s "
                "projected_delta=%s pnl%%=n/a decision=%s reason=%s contract=%s",
                minute_key,
                symbol,
                provider or "none",
                rsi_s,
                rsi_30d_s,
                v_s,
                a_s,
                pdelta_s,
                decision,
                reason_clean,
                contract_clean,
            )

        sym_u = str(symbol or "").strip().upper()
        if sym_u and sym_u not in {"NONE", "N/A", "--"}:
            now_utc = datetime.now(UTC)
            now_disp = as_display_tz(now_utc)
            rec = {
                "timestamp": f"{now_disp.strftime('%Y-%m-%d %H:%M:%S')},{int(now_disp.microsecond // 1000):03d}",
                "timestamp_short": now_disp.strftime("%m-%d %H:%M:%S"),
                "timestamp_epoch_ms": int(round(now_utc.timestamp() * 1000.0)),
                "level": "INFO",
                "event": "OPTION_BUY_ANALYSIS",
                "stream": "BUY",
                "buyer_source": self.provider,
                "minute": str(minute_key) if minute_key is not None else None,
                "symbol": sym_u,
                "contract": contract_clean,
                "provider": str(provider or "none"),
                "rsi": rsi_s,
                "rsi_30d": rsi_30d_s,
                "v": v_s,
                "a": a_s,
                "projected_delta": pdelta_s,
                "pnl_pct": "n/a",
                "decision": str(decision or "INFO"),
                "reason": reason_clean,
                "cadence": cad_val if cad_val else "1m",
            }
            with self._latest_buy_decisions_lock:
                self.latest_buy_decisions[sym_u] = rec

    def get_latest_buy_decisions_snapshot(self, symbols=None, start_epoch=None):
        """Return shallow copies of latest in-memory BUY decision records filtered by symbols/start_epoch."""
        target_syms = None
        if symbols is not None:
            target_syms = {str(s or "").strip().upper() for s in symbols if str(s or "").strip()}
            if not target_syms:
                return {}
        cutoff_ms = None
        if start_epoch is not None:
            try:
                se = float(start_epoch)
                if math.isfinite(se) and se > 0.0:
                    cutoff_ms = int(round(se * 1000.0))
            except (TypeError, ValueError):
                cutoff_ms = None

        with self._latest_buy_decisions_lock:
            items = list(self.latest_buy_decisions.items())

        out = {}
        for sym, rec in items:
            if target_syms is not None and sym not in target_syms:
                continue
            ep_ms = rec.get("timestamp_epoch_ms")
            if cutoff_ms is not None and (not isinstance(ep_ms, (int, float)) or ep_ms < cutoff_ms):
                continue
            out[sym] = dict(rec)
        return out

    def _submit_option_order(
        self,
        contract_symbol,
        qty,
        limit_price=None,
        force_limit=False,
        force_market=False,
    ):
        """Place the option BUY order on configured TradingClient / TastytradeClient (blocking)."""
        use_limit = (not force_market) and (
            _cfg.OPTION_BUY_ORDER_TYPE == "limit" or force_limit
        ) and (limit_price is not None and limit_price > 0)
        if self.transaction_provider == "tastytrade" or isinstance(
            self.client, TastytradeClient
        ):
            return self.client.submit_order(
                symbol=contract_symbol,
                qty=qty,
                side="buy",
                order_type="limit" if use_limit else "market",
                limit_price=(
                    round(max(0.01, float(limit_price)), 2) if use_limit else None
                ),
                time_in_force="Day",
                is_option=True,
                underlying_symbol=self._infer_occ_underlying(contract_symbol),
            )

        from alpaca.trading.enums import OrderSide, TimeInForce
        from alpaca.trading.requests import LimitOrderRequest, MarketOrderRequest

        if use_limit:
            req = LimitOrderRequest(
                symbol=contract_symbol,
                qty=qty,
                side=OrderSide.BUY,
                time_in_force=TimeInForce.DAY,
                limit_price=round(max(0.01, float(limit_price)), 2),
            )
        else:
            req = MarketOrderRequest(
                symbol=contract_symbol,
                qty=qty,
                side=OrderSide.BUY,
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

    def _cancel_orphan_limit_buy_orders_sync(self, now_dt):
        """Cancel orphaned open BUY limit orders older than limit_order_cancel_seconds (blocking)."""
        ttl = int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0)
        if ttl <= 0 or self.client is None or not hasattr(self.client, "get_orders"):
            return 0
        canceled = 0
        try:
            if isinstance(self.client, TastytradeClient):
                open_orders = self.client.get_orders(status="open", limit=50) or []
            else:
                try:
                    from alpaca.trading.enums import QueryOrderStatus
                    from alpaca.trading.requests import GetOrdersRequest

                    req = GetOrdersRequest(
                        status=QueryOrderStatus.OPEN,
                        limit=50,
                    )
                    open_orders = self.client.get_orders(filter=req) or []
                except Exception:
                    open_orders = self.client.get_orders(status="open", limit=50) or []
        except Exception as exc:
            self.logger.warning(
                "OPTION_BUY_ORPHAN_ORDER_SCAN_FAILED error_type=%s detail=%s",
                type(exc).__name__,
                exc,
            )
            return 0

        for ord_obj in open_orders:
            try:
                raw_side = getattr(ord_obj, "side", None)
                side_s = str(getattr(raw_side, "value", raw_side) or "").strip().lower()
                if "buy" not in side_s:
                    continue
                raw_type = getattr(ord_obj, "type", None) or getattr(ord_obj, "order_type", None)
                type_s = str(getattr(raw_type, "value", raw_type) or "").strip().lower()
                if type_s != "limit":
                    continue
                sym = str(getattr(ord_obj, "symbol", "") or "").strip().upper()
                if not sym:
                    continue
                if _cfg.OPTIONS_ONLY and not _is_option_contract_symbol(sym):
                    continue
                und = self._infer_occ_underlying(sym) or sym
                if not self._owns_underlying_order(und):
                    continue
                oid = getattr(ord_obj, "id", None)
                if oid is None:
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
                if str(oid) in self._active_limit_monitors and age_sec < (ttl + 10):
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
                    self.last_buy_by_symbol.pop(und, None)
                    if hasattr(self.coordinator, "invalidate_option_contract"):
                        self.coordinator.invalidate_option_contract(und)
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
                        symbol=und,
                        canceled_at=cancel_dt,
                        contract=sym,
                        side="buy",
                        qty=rem_qty,
                        filled_qty=filled_qty,
                        order_id=oid,
                        reason=f"orphan_limit_canceled(age={age_sec:.0f}s,ttl={ttl}s)",
                        status="canceled",
                        dry_run=False,
                    )
                if hasattr(self.coordinator, "option_history") and hasattr(
                    self.coordinator.option_history, "record_order_canceled"
                ):
                    self.coordinator.option_history.record_order_canceled(
                        contract=sym,
                        underlying=und,
                        side="buy",
                        order_id=oid,
                        canceled_at=cancel_dt,
                        order_qty=orig_qty,
                        filled_qty=filled_qty,
                        reason=f"orphan_limit_canceled(age={age_sec:.0f}s,ttl={ttl}s)",
                        status="canceled",
                        dry_run=False,
                    )
                self.logger.warning(
                    "OPTION_BUY_ORPHAN_LIMIT_CANCELED symbol=%s contract=%s order_id=%s age_sec=%.1f ttl=%ds",
                    und,
                    sym,
                    oid,
                    age_sec,
                    ttl,
                )
                logging.warning(
                    "OPTION_BUY_ORPHAN_LIMIT_CANCELED symbol=%s contract=%s order_id=%s age_sec=%.1f ttl=%ds",
                    und,
                    sym,
                    oid,
                    age_sec,
                    ttl,
                )
            except Exception as exc:
                self.logger.warning(
                    "OPTION_BUY_ORPHAN_LIMIT_CANCEL_FAILED error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
        return canceled

    async def _monitor_and_cancel_limit_order(
        self,
        *,
        order_id,
        contract_symbol,
        underlying,
        order_qty,
    ):
        """Wait limit_order_cancel_seconds and cancel the LIMIT buy order if still unfilled (pure cancel)."""
        terminal_statuses = {"filled", "canceled", "cancelled", "expired", "rejected", "replaced"}
        oid_key = str(order_id)
        try:
            ttl = int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0)
            if ttl <= 0 or _cfg.OPTION_BUY_DRY_RUN:
                return
            await asyncio.sleep(ttl)
            if int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0) <= 0 or _cfg.OPTION_BUY_DRY_RUN:
                return

            try:
                ord_state = await asyncio.to_thread(self._get_broker_order_sync, order_id)
            except Exception as exc:
                self.logger.warning(
                    "OPTION_BUY_LIMIT_CANCEL_POLL_FAILED symbol=%s contract=%s order_id=%s error_type=%s detail=%s",
                    underlying,
                    contract_symbol,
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
                        self.last_buy_by_symbol.pop(underlying, None)
                        if hasattr(self.coordinator, "invalidate_option_contract"):
                            self.coordinator.invalidate_option_contract(underlying)
                    if hasattr(self.coordinator, "invalidate_shared_positions"):
                        self.coordinator.invalidate_shared_positions()
                    if hasattr(self.coordinator, "record_option_cancel_event"):
                        self.coordinator.record_option_cancel_event(
                            symbol=underlying,
                            canceled_at=cancel_dt,
                            contract=contract_symbol,
                            side="buy",
                            qty=max(1, int(round(ext_rem))) if ext_rem > 0 else order_qty,
                            filled_qty=ext_filled,
                            order_id=order_id,
                            reason=f"order_{st_str}",
                            status=st_str,
                            dry_run=False,
                        )
                    if hasattr(self.coordinator, "option_history") and hasattr(
                        self.coordinator.option_history, "record_order_canceled"
                    ):
                        self.coordinator.option_history.record_order_canceled(
                            contract=contract_symbol,
                            underlying=underlying,
                            side="buy",
                            order_id=order_id,
                            canceled_at=cancel_dt,
                            order_qty=order_qty,
                            filled_qty=ext_filled,
                            reason=f"order_{st_str}",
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
                    "OPTION_BUY_LIMIT_CANCEL_FAILED symbol=%s contract=%s order_id=%s error_type=%s detail=%s",
                    underlying,
                    contract_symbol,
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
                        "OPTION_BUY_LIMIT_FILLED_BEFORE_CANCEL symbol=%s contract=%s order_id=%s status=%s",
                        underlying,
                        contract_symbol,
                        order_id,
                        post_st,
                    )
                    return

            self.limit_order_cancels += 1
            cancel_dt = datetime.now(UTC)
            rem_int = max(1, int(round(post_rem)))
            if float(post_filled) <= 1e-9:
                self.last_buy_by_symbol.pop(underlying, None)
                if hasattr(self.coordinator, "invalidate_option_contract"):
                    self.coordinator.invalidate_option_contract(underlying)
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
                    contract=contract_symbol,
                    side="buy",
                    qty=rem_int,
                    filled_qty=post_filled,
                    order_id=order_id,
                    reason=f"limit_canceled(ttl={ttl}s,status={post_st})",
                    status=post_st,
                    dry_run=False,
                )
            if hasattr(self.coordinator, "option_history") and hasattr(
                self.coordinator.option_history, "record_order_canceled"
            ):
                self.coordinator.option_history.record_order_canceled(
                    contract=contract_symbol,
                    underlying=underlying,
                    side="buy",
                    order_id=order_id,
                    canceled_at=cancel_dt,
                    order_qty=order_qty,
                    filled_qty=post_filled,
                    reason=f"limit_canceled(ttl={ttl}s,status={post_st})",
                    status=post_st,
                    dry_run=False,
                )
            self.logger.info(
                "OPTION_BUY_LIMIT_CANCELED symbol=%s contract=%s order_id=%s ttl=%ds remaining_qty=%s status=%s",
                underlying,
                contract_symbol,
                order_id,
                ttl,
                rem_int,
                post_st,
            )
            logging.info(
                "OPTION_BUY_LIMIT_CANCELED symbol=%s contract=%s order_id=%s ttl=%ds remaining_qty=%s status=%s",
                underlying,
                contract_symbol,
                order_id,
                ttl,
                rem_int,
                post_st,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.logger.warning(
                "OPTION_BUY_LIMIT_CANCEL_MONITOR_ERROR symbol=%s contract=%s order_id=%s error_type=%s detail=%s",
                underlying,
                contract_symbol,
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
            if self._active_limit_monitors.get(oid_key) is cur_task:
                self._active_limit_monitors.pop(oid_key, None)

    def _schedule_limit_cancel_monitor(
        self,
        *,
        order_id,
        contract_symbol,
        underlying,
        order_qty,
    ):
        if int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0) <= 0 or _cfg.OPTION_BUY_DRY_RUN:
            return
        if order_id is None:
            return
        oid_key = str(order_id)
        if oid_key in self._active_limit_monitors:
            return
        try:
            loop = asyncio.get_running_loop()
            task = loop.create_task(
                self._monitor_and_cancel_limit_order(
                    order_id=order_id,
                    contract_symbol=contract_symbol,
                    underlying=underlying,
                    order_qty=order_qty,
                )
            )
            self._active_limit_monitors[oid_key] = task
        except RuntimeError:
            pass

    def _write_fallback_option_chain(self, symbol, rsi, signal, clean_payload):
        """Persist option-chain payload fetched directly by OptionBuyer."""
        directory = _cfg.LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in symbol)
        dt_disp = as_display_tz()
        tz_lbl = "".join(c for c in display_tz_abbr(dt_disp) if c.isalnum()) or "TZ"
        stamp = f"{dt_disp.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        rsi_tag = f"{rsi:.2f}" if rsi is not None else "na"
        path = (
            directory
            / f"optionchain-{self.provider}-{self.option_chain_provider.upper()}-{safe}-{signal.upper()}-rsi{rsi_tag}-{stamp}-{uuid4().hex[:6]}.json"
        )
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    def _schedule_orphan_limit_buy_cleanup(self, now_dt=None):
        """Run orphan limit-buy cancel scan in a non-blocking background task."""
        if (
            int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0) <= 0
            or _cfg.OPTION_BUY_DRY_RUN
            or self.client is None
            or self._orphan_scan_running
        ):
            return
        ref_now = now_dt or datetime.now(UTC)

        async def _runner():
            self._orphan_scan_running = True
            try:
                await asyncio.to_thread(
                    self._cancel_orphan_limit_buy_orders_sync, ref_now
                )
            except Exception as orphan_exc:
                self.logger.warning(
                    "OPTION_BUY_ORPHAN_CLEANUP_ERROR error_type=%s detail=%s",
                    type(orphan_exc).__name__,
                    orphan_exc,
                )
            finally:
                self._orphan_scan_running = False

        try:
            asyncio.get_running_loop().create_task(_runner())
        except RuntimeError:
            pass

    async def evaluate_and_buy(self, target_minute=None):
        """Evaluate all configured symbols on the 1-minute boundary and submit
        qualifying option orders using contracts returned by optionchainprovider."""
        async with self._eval_lock:
            self._last_1m_eval_mono = time.monotonic()
            return await self._run_buy_evaluation_cycle(
                target_minute=target_minute,
                cadence="1m",
                log_only=False,
            )

    async def evaluate_and_buy_15s_candidates(self, slot_dt=None, *, log_only=None):
        """Re-evaluate RSI buy-zone symbols on aligned 15s intra-minute boundaries.

        When log_only=True (default cadence 15s_log_only), logs PREVIEW_PASS / REJECTED
        cadence=15s entries for Candidate BUY LOG updates without placing any orders.
        When log_only=False (opt-in cadence 15s), enforces buy_eval_15s_confirm_ticks
        and duplicate-buy guards before submitting an intra-minute order.
        """
        eff_log_only = (
            str(_cfg.OPTION_BUY_EVAL_CADENCE or "15s_log_only").strip().lower() != "15s"
            if log_only is None
            else bool(log_only)
        )
        async with self._eval_lock:
            return await self._run_buy_evaluation_cycle(
                target_minute=slot_dt,
                cadence="15s",
                log_only=eff_log_only,
            )

    async def _run_buy_evaluation_cycle(
        self,
        *,
        target_minute=None,
        cadence="1m",
        log_only=False,
    ):
        """Shared evaluation engine for finalized 1m bars and intra-minute 15s candidates."""
        is_15s = str(cadence or "1m").strip().lower() == "15s"
        now = datetime.now(UTC)
        if is_15s:
            slot_dt = as_utc(target_minute) if isinstance(target_minute, datetime) else now
            minute_key = self._format_15s_slot_key(slot_dt)
            cur_1m_key = format_display_iso(minute_utc(now))
            self.last_eval_15s_utc = now.isoformat()
        else:
            if isinstance(target_minute, datetime):
                minute_key = format_display_iso(target_minute)
            elif isinstance(target_minute, str) and target_minute.strip():
                try:
                    minute_key = format_display_iso(target_minute)
                except Exception:
                    minute_key = str(target_minute)
            else:
                minute_key = format_display_iso(now.replace(second=0, microsecond=0))
            cur_1m_key = minute_key
            self.last_eval_minute_utc = now.isoformat()
            self.last_status = "evaluating"

        # Refresh tracking symbol gate synchronously when needed; otherwise refresh in the
        # background so entries never wait on an unused benchmark quote.
        nq_tracker = self._get_tracking_tracker()
        trk_sym_default = self._get_tracking_symbol()
        if nq_tracker is not None:
            if self._should_refresh_tracking_sync():
                try:
                    await nq_tracker.refresh_for_minute(target_minute)
                except Exception as exc:
                    self.logger.warning(
                        "OPTION_BUY_NASDAQ_REFRESH_ERROR symbol=%s error_type=%s detail=%s",
                        getattr(nq_tracker, "symbol", trk_sym_default),
                        type(exc).__name__,
                        exc,
                    )
            elif not is_15s:
                async def _bg_nq_refresh(_trk=nq_tracker, _tm=target_minute):
                    try:
                        await _trk.refresh_for_minute(_tm)
                    except Exception as exc:
                        self.logger.warning(
                            "OPTION_BUY_NASDAQ_REFRESH_ERROR symbol=%s error_type=%s detail=%s",
                            getattr(_trk, "symbol", trk_sym_default),
                            type(exc).__name__,
                            exc,
                        )

                try:
                    asyncio.get_running_loop().create_task(_bg_nq_refresh())
                except RuntimeError:
                    pass

        if len(self.attempted_minutes) > 1000:
            self.attempted_minutes.clear()
        if len(self.attempted_15s_slots) > 4000:
            self.attempted_15s_slots.clear()

        positions_loaded = False
        loaded_positions = []
        open_contracts = set()
        open_underlyings = set()
        open_option_count = 0
        buys_this_cycle = 0
        if is_15s and not log_only:
            recent_buy_window_count = sum(
                1
                for b_ts in self.last_buy_by_symbol.values()
                if b_ts is not None and (now - b_ts).total_seconds() < 60.0
            )
            buys_this_cycle = recent_buy_window_count
        spent_this_cycle = 0.0
        account_snapshot_cache = None
        account_snapshot_loaded = False

        async def ensure_open_positions():
            nonlocal positions_loaded, loaded_positions, open_contracts, open_underlyings, open_option_count
            if positions_loaded:
                return
            if self.client is None:
                positions = []
            elif hasattr(self.coordinator, "get_shared_positions"):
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
            loaded_positions = positions
            for pos in positions:
                if PositionMonitor._is_option(pos):
                    open_option_count += 1
                    raw_psym = (
                        pos.get("symbol")
                        if isinstance(pos, dict)
                        else getattr(pos, "symbol", "")
                    )
                    psym = str(raw_psym or "").strip().upper()
                    if psym:
                        open_contracts.add(psym)
                        und = self._infer_occ_underlying(psym)
                        if und:
                            open_underlyings.add(und)
            positions_loaded = True

        prefetched_raw_account = None
        prefetched_raw_account_loaded = False

        async def ensure_account_snapshot():
            nonlocal account_snapshot_cache, account_snapshot_loaded
            if account_snapshot_loaded:
                return account_snapshot_cache
            pm_router = (
                (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get("router")
            )
            pm_snap = getattr(pm_router, "account_snapshot", None) if pm_router else None
            if isinstance(pm_snap, dict) and pm_snap.get("updated_utc"):
                upd_dt = _opt_parse_utc(pm_snap.get("updated_utc"))
                if upd_dt is not None and (now - upd_dt).total_seconds() <= 60.0:
                    account_snapshot_cache = pm_snap
                    account_snapshot_loaded = True
                    return account_snapshot_cache
            if self.client is not None:
                if prefetched_raw_account_loaded:
                    acct_obj = prefetched_raw_account
                else:
                    acct_obj = await asyncio.to_thread(self.client.get_account)
                if acct_obj is not None:
                    account_snapshot_cache = extract_account_snapshot(
                        acct_obj,
                        positions=loaded_positions,
                        provider=self.transaction_provider,
                        coordinator=self.coordinator,
                        now_utc=now,
                    )
            account_snapshot_loaded = True
            return account_snapshot_cache

        chain_prov = str(self.option_chain_provider or "alpaca").strip().lower()
        tt_chain_client_shared = (
            (
                self.option_chain_client
                if isinstance(self.option_chain_client, TastytradeClient)
                else _build_tastytrade_quote_client(self.credentials)
            )
            if chain_prov == "tastytrade"
            else None
        )

        async def _fetch_chain_for_symbol(sym_arg, right_arg, spot_arg):
            async def _do_fetch():
                if chain_prov == "tastytrade":
                    return await asyncio.to_thread(
                        get_pruned_option_chain_tastytrade,
                        sym_arg,
                        tt_chain_client_shared,
                        right=right_arg,
                        spot_hint=spot_arg,
                        include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                        prefer_spot_hint=True,
                        return_dict=True,
                    )
                _alp_kwargs = {}
                if "option_type" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["option_type"] = str(right_arg or "CALL").strip().lower()
                if "spot_hint" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["spot_hint"] = spot_arg
                if "max_strikes" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["max_strikes"] = _cfg.OPTION_CHAIN_MAX_STRIKES
                if "return_dict" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["return_dict"] = True
                return await asyncio.to_thread(
                    get_pruned_option_chain,
                    sym_arg,
                    self.credentials["alpaca_key"],
                    self.credentials["alpaca_secret"],
                    self.option_chain_client,
                    **_alp_kwargs,
                )

            if hasattr(self.coordinator, "coalesce_option_chain_fetch"):
                return await self.coordinator.coalesce_option_chain_fetch(
                    sym_arg, right_arg, _do_fetch
                )
            return await _do_fetch()

        # In 15s mode, snapshot non-mutating live preview entries once so Phase 1 and Phase 3
        # inspect identical buy-zone symbols without extra work on symbols outside RSI zone.
        eval_symbols = self._get_eval_symbols()
        if not eval_symbols:
            return
        preview_15s_entries = {}
        if is_15s:
            for cand_sym in eval_symbols:
                if (cand_sym, minute_key) in self.attempted_15s_slots:
                    continue
                cand_prov, cand_entry, cand_hist, cand_is_live = (
                    self._select_live_preview_kinematics_entry(
                        self.coordinator, cand_sym
                    )
                )
                if not cand_entry or not cand_is_live:
                    self._15s_confirm_streak.pop(cand_sym, None)
                    continue
                tick_dt = _opt_parse_utc(
                    cand_entry.get("tick_time_utc") or cand_entry.get("timestamp")
                )
                if tick_dt is None or (now - tick_dt).total_seconds() > 120.0:
                    self._15s_confirm_streak.pop(cand_sym, None)
                    continue
                if not self._is_in_rsi_buy_zone(cand_entry, cand_hist):
                    self._15s_confirm_streak.pop(cand_sym, None)
                    continue
                preview_15s_entries[cand_sym] = (cand_prov, cand_entry, cand_hist)
            if not preview_15s_entries:
                return

        # Phase 1 (Pure CPU <1ms): Pre-identify symbols passing in-memory gates so
        # positions, account, and missing option chains can be prefetched concurrently.
        prefetched_chain_results = {}
        phase1_candidates = []
        nq_gate_ok_global, _, _, _ = self._evaluate_tracking_market_gates(nq_tracker)

        if nq_gate_ok_global:
            iter_syms = (
                list(preview_15s_entries.keys())
                if is_15s
                else list(eval_symbols)
            )
            for cand_sym in iter_syms:
                if is_15s:
                    cand_prov, cand_entry, cand_hist = preview_15s_entries[cand_sym]
                else:
                    if (cand_sym, minute_key) in self.attempted_minutes:
                        continue
                    cand_prov, cand_entry = self._select_kinematics_entry(cand_sym)
                    if not cand_entry:
                        continue
                    cand_hist = (
                        self.coordinator.kinematics_history.get((cand_prov, cand_sym))
                        if cand_prov is not None
                        else None
                    )
                cand_ok, cand_right, _ = self._evaluate_kinematics(
                    cand_entry, recent_history=cand_hist
                )
                if not cand_ok:
                    continue
                if _cfg.RSI_30D_ENABLED:
                    r30_v = cand_entry.get("rsi_30d")
                    if r30_v is None and hasattr(self.coordinator, "_compute_rsi_30d"):
                        r30_v = self.coordinator._compute_rsi_30d(
                            cand_sym, cand_entry.get("close")
                        )
                    r30_f = _opt_safe_float(r30_v, None)
                    if r30_f is None or r30_f <= float(_cfg.RSI_30D_MIN):
                        continue
                cand_last_buy = self.last_buy_by_symbol.get(cand_sym)
                if (
                    cand_last_buy is not None
                    and _cfg.OPTION_BUY_COOLDOWN_MINUTES > 0
                    and (now - cand_last_buy).total_seconds()
                    < _cfg.OPTION_BUY_COOLDOWN_MINUTES * 60
                ):
                    continue
                phase1_candidates.append((cand_sym, cand_right, cand_entry))

        # Phase 2: Concurrently prefetch positions, stale account object, and missing chains
        if phase1_candidates:
            gather_coros = [ensure_open_positions()]
            gather_tags = [("positions", None)]

            need_acct_fetch = False
            if self.client is not None and (
                _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0
                or _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT > 0
            ):
                pm_router = (
                    (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get("router")
                )
                pm_snap = getattr(pm_router, "account_snapshot", None) if pm_router else None
                pm_fresh = False
                if isinstance(pm_snap, dict) and pm_snap.get("updated_utc"):
                    upd_dt = _opt_parse_utc(pm_snap.get("updated_utc"))
                    if upd_dt is not None and (now - upd_dt).total_seconds() <= 60.0:
                        pm_fresh = True
                if not pm_fresh:
                    need_acct_fetch = True
            if need_acct_fetch:
                gather_coros.append(asyncio.to_thread(self.client.get_account))
                gather_tags.append(("account", None))

            has_chain_creds = (
                (tt_chain_client_shared is not None)
                if chain_prov == "tastytrade"
                else bool(
                    self.credentials.get("alpaca_key")
                    and self.credentials.get("alpaca_secret")
                )
            )
            if _cfg.OPTION_BUY_FETCH_IF_MISSING and has_chain_creds:
                # Avoid wasting chain fetches on underlyings already known held in recent cache
                recent_held_underlyings = set()
                if not _cfg.OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING:
                    pos_cache = getattr(self.coordinator, "_shared_positions_cache", None)
                    if pos_cache is not None and (time.monotonic() - pos_cache[0]) <= 15.0:
                        for p_item in pos_cache[1] or []:
                            if PositionMonitor._is_option(p_item):
                                raw_ps = (
                                    p_item.get("symbol")
                                    if isinstance(p_item, dict)
                                    else getattr(p_item, "symbol", "")
                                )
                                und_p = self._infer_occ_underlying(
                                    str(raw_ps or "").strip().upper()
                                )
                                if und_p:
                                    recent_held_underlyings.add(und_p)
                seen_prefetch_keys = set()
                for cand_sym, cand_right, cand_entry in phase1_candidates:
                    if cand_sym in recent_held_underlyings:
                        continue
                    cached_c = self.coordinator.latest_option_contract(
                        cand_sym, max_age_seconds=_cfg.OPTION_BUY_MAX_AGE_SECONDS
                    )
                    if cached_c is not None and cached_c.get("contract") is not None:
                        continue
                    pk = (cand_sym, cand_right)
                    if pk in seen_prefetch_keys:
                        continue
                    seen_prefetch_keys.add(pk)
                    gather_coros.append(
                        _fetch_chain_for_symbol(
                            cand_sym, cand_right, cand_entry.get("close")
                        )
                    )
                    gather_tags.append(("chain", pk))

            gather_results = await asyncio.gather(*gather_coros, return_exceptions=True)
            for (tag_kind, tag_key), res_val in zip(gather_tags, gather_results):
                if tag_kind == "account":
                    if not isinstance(res_val, Exception):
                        prefetched_raw_account = res_val
                        prefetched_raw_account_loaded = True
                elif tag_kind == "chain":
                    if isinstance(res_val, Exception):
                        prefetched_chain_results[tag_key] = (False, res_val)
                    else:
                        prefetched_chain_results[tag_key] = (True, res_val)

        cap_logged = False
        symbols_to_eval = (
            list(preview_15s_entries.keys())
            if is_15s
            else list(eval_symbols)
        )
        for symbol in symbols_to_eval:
            if (
                not (is_15s and log_only)
                and _cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE > 0
                and buys_this_cycle >= _cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE
            ):
                if not cap_logged:
                    self.logger.info(
                        "OPTION_BUY_CYCLE_CAP_REACHED count=%d limit=%d minute=%s",
                        buys_this_cycle,
                        _cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE,
                        minute_key,
                    )
                    cap_logged = True
                if is_15s:
                    provider, entry, _ = preview_15s_entries[symbol]
                    self._15s_confirm_streak.pop(symbol, None)
                else:
                    provider, entry = self._select_kinematics_entry(symbol)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"max_buys_per_minute_reached({buys_this_cycle}/{_cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE})",
                    cadence=cadence,
                )
                continue

            if is_15s:
                slot_dedup_key = (symbol, minute_key)
                if slot_dedup_key in self.attempted_15s_slots:
                    continue
                if not log_only and (symbol, cur_1m_key) in self.attempted_minutes:
                    provider, entry, _ = preview_15s_entries[symbol]
                    self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "SKIPPED",
                        "already_attempted_minute",
                        cadence=cadence,
                    )
                    continue
                provider, entry, recent_history = preview_15s_entries[symbol]
            else:
                dedup_key = (symbol, minute_key)
                if dedup_key in self.attempted_minutes:
                    provider, entry = self._select_kinematics_entry(symbol)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "SKIPPED",
                        "already_attempted_minute",
                        cadence=cadence,
                    )
                    continue

                provider, entry = self._select_kinematics_entry(symbol)
                if not entry:
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        "no_kinematics_entry",
                        cadence=cadence,
                    )
                    continue

                recent_history = (
                    self.coordinator.kinematics_history.get((provider, symbol))
                    if provider is not None
                    else None
                )

            qualifies, desired_right, reason = self._evaluate_kinematics(
                entry, recent_history=recent_history
            )
            if not qualifies:
                if is_15s:
                    self.attempted_15s_slots.add((symbol, minute_key))
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reason,
                    cadence=cadence,
                )
                continue

            if is_15s:
                self.attempted_15s_slots.add((symbol, minute_key))
            else:
                self.attempted_minutes.add(dedup_key)

            # Ex-ante market direction gate (OptionBuyer: QQQ >= prev_close & > open;
            # SqqqBuyer: inverse tracking_symbol < prev_close, ignoring nasdaq_must_be_above_open).
            nq_ok, nq_tag, nq_reason, nq_snap = self._evaluate_tracking_market_gates(nq_tracker)
            if not nq_ok:
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    nq_reason,
                    cadence=cadence,
                )
                snap_d = nq_snap if isinstance(nq_snap, dict) else {}
                if nq_tag == "nasdaq_below_open":
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=nasdaq_below_open detail=%s "
                        "nasdaq_symbol=%s open_price=%s current=%s open_diff=%s minute=%s",
                        symbol,
                        nq_reason,
                        snap_d.get("symbol", trk_sym_default),
                        snap_d.get("open_price"),
                        snap_d.get("current_price"),
                        snap_d.get("open_diff"),
                        minute_key,
                    )
                else:
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=%s detail=%s "
                        "nasdaq_symbol=%s prev_close=%s current=%s diff=%s minute=%s",
                        symbol,
                        nq_tag or "nasdaq_down",
                        nq_reason,
                        snap_d.get("symbol", trk_sym_default),
                        snap_d.get("prev_close") if snap_d.get("prev_close") is not None else snap_d.get("open_price"),
                        snap_d.get("current_price"),
                        snap_d.get("diff"),
                        minute_key,
                    )
                continue

            # Ex-ante gate: 30-day daily RSI must strictly exceed rsi_30d_min
            if _cfg.RSI_30D_ENABLED:
                rsi_30d_val = entry.get("rsi_30d")
                if rsi_30d_val is None and hasattr(self.coordinator, "_compute_rsi_30d"):
                    rsi_30d_val = self.coordinator._compute_rsi_30d(
                        symbol, entry.get("close")
                    )
                    if rsi_30d_val is not None:
                        entry = dict(entry)
                        entry["rsi_30d"] = rsi_30d_val
                rsi_30d_f = None
                if rsi_30d_val is not None and not isinstance(rsi_30d_val, bool):
                    try:
                        cand_f = float(rsi_30d_val)
                        if math.isfinite(cand_f):
                            rsi_30d_f = cand_f
                    except (TypeError, ValueError):
                        rsi_30d_f = None
                if rsi_30d_f is None:
                    r30_reason = f"rsi_30d_unavailable(min>{_cfg.RSI_30D_MIN:.1f})"
                    if is_15s:
                        self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        r30_reason,
                        cadence=cadence,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=rsi_30d_unavailable "
                        "detail=%s rsi_30d=n/a min=%s minute=%s",
                        symbol,
                        r30_reason,
                        _cfg.RSI_30D_MIN,
                        minute_key,
                    )
                    continue
                if rsi_30d_f <= float(_cfg.RSI_30D_MIN):
                    r30_reason = f"rsi_30d_below_min({rsi_30d_f:.2f}<={_cfg.RSI_30D_MIN:.1f})"
                    if is_15s:
                        self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        r30_reason,
                        cadence=cadence,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=rsi_30d_below_min "
                        "detail=%s rsi_30d=%.2f min=%s minute=%s",
                        symbol,
                        r30_reason,
                        rsi_30d_f,
                        _cfg.RSI_30D_MIN,
                        minute_key,
                    )
                    continue

            last_buy = self.last_buy_by_symbol.get(symbol)
            if (
                last_buy is not None
                and _cfg.OPTION_BUY_COOLDOWN_MINUTES > 0
                and (now - last_buy).total_seconds() < _cfg.OPTION_BUY_COOLDOWN_MINUTES * 60
            ):
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "cooldown_active",
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=cooldown_active minute=%s",
                    symbol,
                    minute_key,
                )
                continue

            try:
                await ensure_open_positions()
            except Exception as exc:
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"positions_check_failed({type(exc).__name__})",
                    cadence=cadence,
                )
                self.logger.warning(
                    "OPTION_BUY_POSITIONS_CHECK_FAILED symbol=%s error_type=%s detail=%s",
                    symbol,
                    type(exc).__name__,
                    exc,
                )
                continue

            if open_option_count >= _cfg.OPTION_BUY_MAX_OPEN_CONTRACTS:
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"max_open_contracts({open_option_count}/{_cfg.OPTION_BUY_MAX_OPEN_CONTRACTS})",
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=max_open_contracts count=%d limit=%d",
                    symbol,
                    open_option_count,
                    _cfg.OPTION_BUY_MAX_OPEN_CONTRACTS,
                )
                continue

            if not _cfg.OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING and symbol in open_underlyings:
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "underlying_option_already_held",
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=underlying_option_already_held",
                    symbol,
                )
                continue

            cached = self.coordinator.latest_option_contract(
                symbol, max_age_seconds=_cfg.OPTION_BUY_MAX_AGE_SECONDS
            )
            contract = cached["contract"] if cached else None
            clean_payload = cached.get("clean_payload") if cached else None
            contract_source = cached.get("source") if cached else None

            if contract is None and _cfg.OPTION_BUY_FETCH_IF_MISSING:
                if chain_prov == "tastytrade":
                    if tt_chain_client_shared is None:
                        if is_15s:
                            self._15s_confirm_streak.pop(symbol, None)
                        self._log_buy_analysis(
                            minute_key,
                            symbol,
                            provider,
                            entry,
                            "REJECTED",
                            "missing_tastytrade_prod_credentials",
                            cadence=cadence,
                        )
                        self.logger.warning(
                            "OPTION_BUY_SKIPPED provider=tastytrade symbol=%s reason=missing_tastytrade_prod_credentials",
                            symbol,
                        )
                        continue
                elif not self.credentials.get("alpaca_key") or not self.credentials.get(
                    "alpaca_secret"
                ):
                    if is_15s:
                        self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        "missing_alpaca_credentials",
                        cadence=cadence,
                    )
                    self.logger.warning(
                        "OPTION_BUY_SKIPPED provider=alpaca symbol=%s reason=missing_alpaca_credentials",
                        symbol,
                    )
                    continue
                try:
                    pk = (symbol, desired_right)
                    if pk in prefetched_chain_results:
                        pf_ok, pf_val = prefetched_chain_results.pop(pk)
                        if not pf_ok:
                            raise pf_val
                        raw_chain_res = pf_val
                    else:
                        raw_chain_res = await _fetch_chain_for_symbol(
                            symbol, desired_right, entry.get("close")
                        )
                    contract, clean_payload = _unpack_pruned_option_chain_result(
                        raw_chain_res
                    )
                    signal_label = "buy"
                    parsed_sym, _, _ = self._extract_contract_details(
                        contract, clean_payload, desired_right=desired_right
                    )
                    src_tag = f"{chain_prov.upper()}_{self.provider}"
                    if contract is not None and parsed_sym:
                        self.coordinator.record_option_contract(
                            symbol=symbol,
                            contract=contract,
                            signal=signal_label,
                            event_time=entry.get("timestamp"),
                            clean_payload=clean_payload,
                            source=src_tag,
                        )
                        contract_source = src_tag

                    # Persist option chain snapshot asynchronously so disk I/O never delays order submission
                    async def _bg_write_chain(
                        _sym=symbol,
                        _rsi=entry.get("rsi"),
                        _sig=signal_label,
                        _payload=clean_payload,
                    ):
                        try:
                            await asyncio.to_thread(
                                self._write_fallback_option_chain,
                                _sym,
                                _rsi,
                                _sig,
                                _payload,
                            )
                        except Exception as w_exc:
                            self.logger.warning(
                                "OPTION_BUY_CHAIN_WRITE_FAILED symbol=%s error_type=%s detail=%s",
                                _sym,
                                type(w_exc).__name__,
                                w_exc,
                            )

                    try:
                        asyncio.get_running_loop().create_task(_bg_write_chain())
                    except RuntimeError:
                        pass
                except Exception as exc:
                    if is_15s:
                        self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        f"option_chain_failed({type(exc).__name__}:{str(exc)[:100]})",
                        cadence=cadence,
                    )
                    self.logger.error(
                        "OPTION_BUY_CHAIN_FAILED provider=%s chain_provider=%s symbol=%s error_type=%s detail=%s",
                        provider or "none",
                        chain_prov,
                        symbol,
                        type(exc).__name__,
                        exc,
                    )
                    continue

            if contract is None:
                chain_err = _extract_option_chain_error_message(contract, clean_payload)
                reject_reason = (
                    f"no_option_contract({chain_err})"
                    if chain_err
                    else "no_contract_from_collect_option_chain"
                )
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_reason,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=%s trigger=%s",
                    symbol,
                    reject_reason,
                    reason,
                )
                continue

            acct_snap = None
            if _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE != "plus2_otm":
                max_1ct_budget = None
                if _cfg.OPTION_BUY_CONTRACT_BUDGET_STEPDOWN and (
                    _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0
                    or _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT > 0
                ):
                    try:
                        acct_snap = await ensure_account_snapshot()
                    except Exception as acct_exc:
                        self.logger.warning(
                            "OPTION_BUY_ACCOUNT_CHECK_FAILED symbol=%s stage=contract_selection error_type=%s detail=%s",
                            symbol,
                            type(acct_exc).__name__,
                            acct_exc,
                        )
                        acct_snap = None
                    max_1ct_budget = _compute_max_single_contract_budget(
                        max_single_trade_dollars=_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                        invest_buffer_withhold_pct=_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                        available_to_invest=(
                            acct_snap.get("available_to_invest")
                            if isinstance(acct_snap, dict)
                            else None
                        ),
                        balance_invested=(
                            acct_snap.get("balance_invested")
                            if isinstance(acct_snap, dict)
                            else None
                        ),
                        spent_this_cycle=spent_this_cycle,
                    )
                sel_contract, sel_meta, sel_reject = _select_ex_ante_option_contract(
                    clean_payload,
                    mode=_cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
                    desired_right=desired_right,
                    spot_hint=entry.get("close"),
                    max_spread_pct=_cfg.OPTION_BUY_MAX_SPREAD_PCT,
                    target_delta=_cfg.OPTION_BUY_CONTRACT_TARGET_DELTA,
                    delta_min=_cfg.OPTION_BUY_CONTRACT_DELTA_MIN,
                    delta_max=_cfg.OPTION_BUY_CONTRACT_DELTA_MAX,
                    min_open_interest=_cfg.OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
                    min_volume=_cfg.OPTION_BUY_CONTRACT_MIN_VOLUME,
                    max_contract_dollars=max_1ct_budget,
                    budget_stepdown=_cfg.OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
                    limit_aggression=_cfg.OPTION_BUY_LIMIT_AGGRESSION,
                    order_type=_cfg.OPTION_BUY_ORDER_TYPE,
                    open_contracts=open_contracts,
                    require_right_match=_cfg.OPTION_BUY_REQUIRE_RIGHT_MATCH,
                )
                if sel_contract is None:
                    reject_reason = sel_reject or f"no_candidate_matched(mode={_cfg.OPTION_BUY_CONTRACT_SELECTION_MODE})"
                    if is_15s:
                        self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        reject_reason,
                        cadence=cadence,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=%s mode=%s",
                        symbol,
                        reject_reason,
                        _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
                    )
                    continue
                contract = sel_contract
                sel_parts = [f"rank={sel_meta.get('otm_rank'):+d}"]
                if sel_meta.get("spread_pct") is not None:
                    sel_parts.append(f"spr={sel_meta['spread_pct']:.2f}%")
                if sel_meta.get("delta") is not None:
                    sel_parts.append(f"d={abs(float(sel_meta['delta'])):.2f}")
                if sel_meta.get("score") is not None:
                    sel_parts.append(f"score={sel_meta['score']:.2f}")
                if sel_meta.get("stepped_down"):
                    sel_parts.append("stepdown")
                reason = f"{reason}|sel={_cfg.OPTION_BUY_CONTRACT_SELECTION_MODE}({','.join(sel_parts)})"

            contract_symbol, limit_price, inferred_right = (
                self._extract_contract_details(
                    contract, clean_payload, desired_right=desired_right
                )
            )
            if not contract_symbol:
                chain_err = _extract_option_chain_error_message(contract, clean_payload)
                reject_reason = (
                    f"unparseable_contract({chain_err})"
                    if chain_err
                    else "unparseable_contract"
                )
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_reason,
                    cadence=cadence,
                )
                self.logger.warning(
                    "OPTION_BUY_SKIPPED symbol=%s reason=%s raw_contract=%s",
                    symbol,
                    reject_reason,
                    contract,
                )
                continue

            if _cfg.OPTIONS_ONLY and not _is_option_contract_symbol(contract_symbol):
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"options_only_non_option_contract(contract={contract_symbol})",
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=options_only_non_option_contract",
                    symbol,
                    contract_symbol,
                )
                continue

            if (
                _cfg.OPTION_BUY_REQUIRE_RIGHT_MATCH
                and inferred_right is not None
                and inferred_right != desired_right
            ):
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"right_mismatch(expected={desired_right},got={inferred_right})",
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=right_mismatch expected=%s got=%s",
                    symbol,
                    contract_symbol,
                    desired_right,
                    inferred_right,
                )
                continue

            if contract_symbol in open_contracts:
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "contract_already_held",
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=contract_already_held",
                    symbol,
                    contract_symbol,
                )
                continue

            contract_bid, contract_ask = self._extract_contract_quote(
                contract,
                clean_payload,
                contract_symbol=contract_symbol,
                desired_right=desired_right,
            )
            if contract_bid is not None and contract_bid <= 0:
                contract_bid = None
            if contract_ask is not None and contract_ask <= 0:
                contract_ask = None
            need_live_quote = (
                _cfg.OPTION_BUY_ORDER_TYPE == "limit"
                or contract_bid is None
                or contract_ask is None
            )
            if need_live_quote:
                snap_bid, snap_ask = contract_bid, contract_ask
                try:
                    live_bid, live_ask = await asyncio.to_thread(
                        self._fetch_option_quote, contract_symbol
                    )
                except Exception as q_exc:
                    logging.warning(
                        "OPTION_BUY_LIVE_QUOTE_ERROR provider=%s symbol=%s contract=%s error_type=%s detail=%s",
                        self.transaction_provider,
                        symbol,
                        contract_symbol,
                        type(q_exc).__name__,
                        q_exc,
                    )
                    live_bid, live_ask = None, None
                if live_bid is not None and live_bid <= 0:
                    live_bid = None
                if live_ask is not None and live_ask <= 0:
                    live_ask = None
                if _cfg.OPTION_BUY_ORDER_TYPE == "limit":
                    # Always prefer a fresh two-sided execution-broker quote for LIMIT buys
                    # so limit_price tracks the live broker order book rather than a cached chain snapshot.
                    if live_bid is not None and live_ask is not None and live_ask >= live_bid:
                        contract_bid = live_bid
                        contract_ask = live_ask
                        if snap_bid != live_bid or snap_ask != live_ask:
                            logging.info(
                                "OPTION_BUY_LIVE_QUOTE_REFRESH provider=%s symbol=%s contract=%s "
                                "snap_bid=%s snap_ask=%s live_bid=%.2f live_ask=%.2f",
                                self.transaction_provider,
                                symbol,
                                contract_symbol,
                                _fmt_log_price(snap_bid),
                                _fmt_log_price(snap_ask),
                                live_bid,
                                live_ask,
                            )
                    else:
                        if live_bid is not None and (
                            contract_ask is None or contract_ask >= live_bid
                        ):
                            contract_bid = live_bid
                        if live_ask is not None and (
                            contract_bid is None or live_ask >= contract_bid
                        ):
                            contract_ask = live_ask
                else:
                    if contract_bid is None and live_bid is not None:
                        contract_bid = live_bid
                    if contract_ask is None and live_ask is not None:
                        contract_ask = live_ask

            if (
                contract_bid is not None
                and contract_ask is not None
                and contract_bid > 0
                and contract_ask >= contract_bid
            ):
                mid_quote = (contract_bid + contract_ask) / 2.0
                spread_pct = (
                    ((contract_ask - contract_bid) / mid_quote) * 100.0
                    if mid_quote > 0
                    else 0.0
                )
                if (
                    _cfg.OPTION_BUY_MAX_SPREAD_PCT > 0
                    and spread_pct > _cfg.OPTION_BUY_MAX_SPREAD_PCT
                ):
                    if is_15s:
                        self._15s_confirm_streak.pop(symbol, None)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        f"spread_too_wide({spread_pct:.2f}%>{_cfg.OPTION_BUY_MAX_SPREAD_PCT:.2f}%)",
                        contract_symbol=contract_symbol,
                        cadence=cadence,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=spread_too_wide "
                        "spread_pct=%.2f%% max=%.2f%% bid=%.2f ask=%.2f",
                        symbol,
                        contract_symbol,
                        spread_pct,
                        _cfg.OPTION_BUY_MAX_SPREAD_PCT,
                        contract_bid,
                        contract_ask,
                    )
                    continue
            elif _cfg.OPTION_BUY_MAX_SPREAD_PCT > 0:
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"missing_quote_for_spread_check(bid={contract_bid},ask={contract_ask})",
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=missing_quote_for_spread_check bid=%s ask=%s",
                    symbol,
                    contract_symbol,
                    contract_bid,
                    contract_ask,
                )
                continue

            if _cfg.OPTION_BUY_ORDER_TYPE == "limit":
                if (
                    contract_bid is not None
                    and contract_ask is not None
                    and contract_ask >= contract_bid
                ):
                    raw_lp = (
                        contract_bid
                        + (contract_ask - contract_bid) * _cfg.OPTION_BUY_LIMIT_AGGRESSION
                    )
                    limit_price = round(
                        max(0.01, min(contract_ask, max(contract_bid, raw_lp))), 2
                    )
                elif (
                    limit_price is None or limit_price <= 0
                ) and contract_ask is not None:
                    limit_price = round(max(0.01, contract_ask), 2)
                elif (
                    limit_price is None or limit_price <= 0
                ) and contract_bid is not None:
                    limit_price = round(max(0.01, contract_bid), 2)

            est_unit_price = (
                limit_price
                if (
                    _cfg.OPTION_BUY_ORDER_TYPE == "limit"
                    and limit_price is not None
                    and limit_price > 0
                )
                else (
                    contract_ask
                    if contract_ask is not None
                    else (contract_bid if contract_bid is not None else limit_price)
                )
            )
            if acct_snap is None and (
                _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0
                or _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT > 0
            ):
                try:
                    acct_snap = await ensure_account_snapshot()
                except Exception as acct_exc:
                    self.logger.warning(
                        "OPTION_BUY_ACCOUNT_CHECK_FAILED symbol=%s contract=%s error_type=%s detail=%s",
                        symbol,
                        contract_symbol,
                        type(acct_exc).__name__,
                        acct_exc,
                    )
                    acct_snap = None

            order_qty, budget_reject, budget_info = _calculate_budget_scaled_qty(
                _cfg.OPTION_BUY_QTY,
                est_unit_price,
                max_single_trade_dollars=_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                invest_buffer_withhold_pct=_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                available_to_invest=(
                    acct_snap.get("available_to_invest")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                balance_invested=(
                    acct_snap.get("balance_invested")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                spent_this_cycle=spent_this_cycle,
                multiplier=100.0,
            )
            if budget_reject or order_qty < 1:
                c_cost = budget_info.get("contract_cost")
                rem_b = budget_info.get("remaining_investable_budget")
                reject_detail = (
                    f"{budget_reject}("
                    f"1ct=${c_cost:.2f}" if c_cost is not None else f"{budget_reject}(1ct=n/a"
                )
                if _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0:
                    reject_detail += f",single_cap=${_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS:.2f}"
                if rem_b is not None:
                    reject_detail += f",rem_budget=${rem_b:.2f},withhold={_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT:.1f}%"
                reject_detail += ")"
                if is_15s:
                    self._15s_confirm_streak.pop(symbol, None)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_detail,
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s contract=%s reason=%s desired_qty=%d "
                    "contract_cost=%s single_cap=%.2f remaining_budget=%s withhold_pct=%.1f%%",
                    symbol,
                    contract_symbol,
                    budget_reject or "budget_limit",
                    _cfg.OPTION_BUY_QTY,
                    _fmt_log_total(c_cost),
                    _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                    _fmt_log_total(rem_b),
                    _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                )
                continue

            if budget_info.get("scaled_down"):
                reason = f"{reason}|qty_scaled({_cfg.OPTION_BUY_QTY}->{order_qty}:{budget_info.get('scale_reason')})"
                self.logger.info(
                    "OPTION_BUY_QTY_SCALED_DOWN symbol=%s contract=%s orig_qty=%d scaled_qty=%d "
                    "unit_price=%s contract_cost=%s total_purchase=%s single_cap=%.2f "
                    "remaining_budget=%s withhold_pct=%.1f%% reason=%s",
                    symbol,
                    contract_symbol,
                    _cfg.OPTION_BUY_QTY,
                    order_qty,
                    _fmt_log_price(est_unit_price),
                    _fmt_log_total(budget_info.get("contract_cost")),
                    _fmt_log_total(_compute_order_total(est_unit_price, order_qty, is_option=True)),
                    _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                    _fmt_log_total(budget_info.get("remaining_investable_budget")),
                    _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                    budget_info.get("scale_reason"),
                )

            total_purchase = _compute_order_total(
                est_unit_price, order_qty, is_option=True
            )

            if is_15s:
                if log_only:
                    preview_price_str = (
                        f"${float(est_unit_price):.2f}"
                        if est_unit_price is not None and math.isfinite(float(est_unit_price))
                        else "n/a"
                    )
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "PREVIEW_PASS",
                        f"{reason}|preview_15s(est={preview_price_str},qty={order_qty})",
                        contract_symbol=contract_symbol,
                        cadence=cadence,
                    )
                    continue
                req_ticks = max(
                    1, int(getattr(_cfg, "OPTION_BUY_EVAL_15S_CONFIRM_TICKS", 2) or 2)
                )
                prev_streak = self._15s_confirm_streak.get(symbol)
                if (
                    isinstance(prev_streak, tuple)
                    and len(prev_streak) == 2
                    and prev_streak[0] is not None
                    and (now - prev_streak[0]).total_seconds() <= 35.0
                ):
                    confirm_count = int(prev_streak[1]) + 1
                else:
                    confirm_count = 1
                if confirm_count < req_ticks:
                    self._15s_confirm_streak[symbol] = (now, confirm_count)
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        f"PREVIEW_CONFIRM({confirm_count}/{req_ticks})",
                        f"{reason}|confirm_15s({confirm_count}/{req_ticks})",
                        contract_symbol=contract_symbol,
                        cadence=cadence,
                    )
                    continue
                self._15s_confirm_streak.pop(symbol, None)
                self.attempted_minutes.add((symbol, cur_1m_key))
                entry_dt_15s = _opt_parse_utc(
                    entry.get("minute") or entry.get("timestamp")
                )
                if entry_dt_15s is not None:
                    self.attempted_minutes.add(
                        (symbol, format_display_iso(minute_utc(entry_dt_15s)))
                    )
                reason = f"{reason}|cadence=15s(confirm={confirm_count}/{req_ticks})"
            else:
                self._15s_confirm_streak.pop(symbol, None)

            if _cfg.OPTION_BUY_DRY_RUN:
                tt_dry_info = "local"
                if isinstance(self.client, TastytradeClient):
                    try:
                        tt_dry_res = await asyncio.to_thread(
                            self.client.dry_run_order,
                            contract_symbol,
                            order_qty,
                            "buy",
                            _cfg.OPTION_BUY_ORDER_TYPE,
                            limit_price if _cfg.OPTION_BUY_ORDER_TYPE == "limit" else None,
                            "Day",
                            True,
                            symbol,
                        )
                        tt_dry_info = f"server_{getattr(tt_dry_res, 'status', 'ok')}"
                    except Exception as dry_exc:
                        tt_dry_info = f"server_err:{type(dry_exc).__name__}"
                        self.logger.warning(
                            "OPTION_BUY_SERVER_DRY_RUN_FAILED provider=tastytrade symbol=%s contract=%s detail=%s",
                            symbol,
                            contract_symbol,
                            dry_exc,
                        )
                self.dry_run_orders += 1
                buys_this_cycle += 1
                if total_purchase is not None and total_purchase > 0:
                    spent_this_cycle += float(total_purchase)
                self.last_buy_by_symbol[symbol] = now
                self.last_order_utc = now.isoformat()
                self.last_order_contract = contract_symbol
                self.last_order_symbol = symbol
                self.last_order_reason = reason
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "QUALIFIED_DRY_RUN",
                    reason,
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s provider=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s limit_price=%s total_purchase=%s "
                    "right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s cadence=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    provider,
                    symbol,
                    contract_symbol,
                    order_qty,
                    _cfg.OPTION_BUY_ORDER_TYPE,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    (
                        _fmt_log_price(limit_price)
                        if _cfg.OPTION_BUY_ORDER_TYPE == "limit"
                        else "n/a"
                    ),
                    _fmt_log_total(total_purchase),
                    inferred_right or desired_right,
                    contract_source,
                    reason,
                    entry.get("projected_price_next"),
                    entry.get("rsi"),
                    cadence,
                )
                logging.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s symbol=%s contract=%s qty=%d order_type=%s "
                    "bid=%s ask=%s total_purchase=%s trigger=%s cadence=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    symbol,
                    contract_symbol,
                    order_qty,
                    _cfg.OPTION_BUY_ORDER_TYPE,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_total(total_purchase),
                    reason,
                    cadence,
                )
                continue

            eff_buy_order_type = _cfg.OPTION_BUY_ORDER_TYPE
            eff_buy_limit = limit_price
            try:
                try:
                    order = await asyncio.to_thread(
                        self._submit_option_order,
                        contract_symbol,
                        order_qty,
                        eff_buy_limit,
                        False,
                    )
                except Exception as submit_exc:
                    if eff_buy_order_type != "limit" and _is_no_quote_market_rejection(
                        submit_exc
                    ):
                        fallback_candidates = [
                            eff_buy_limit,
                            contract_ask,
                            contract_bid,
                            self._first_pos_float(
                                contract, ("close_price", "mark_price", "last_price")
                            ),
                        ]
                        fallback_lp = next(
                            (
                                round(max(0.01, float(p)), 2)
                                for p in fallback_candidates
                                if p is not None
                                and math.isfinite(float(p))
                                and float(p) > 0
                            ),
                            None,
                        )
                        if fallback_lp is None:
                            raise
                        fb_qty, fb_reject, _ = _calculate_budget_scaled_qty(
                            order_qty,
                            fallback_lp,
                            max_single_trade_dollars=_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                            invest_buffer_withhold_pct=_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                            available_to_invest=(
                                acct_snap.get("available_to_invest")
                                if isinstance(acct_snap, dict)
                                else None
                            ),
                            balance_invested=(
                                acct_snap.get("balance_invested")
                                if isinstance(acct_snap, dict)
                                else None
                            ),
                            spent_this_cycle=spent_this_cycle,
                            multiplier=100.0,
                        )
                        if fb_reject or fb_qty < 1:
                            raise ValueError(
                                f"fallback_limit_exceeds_budget:{fb_reject or 'budget_limit'}@limit={fallback_lp:.2f}"
                            )
                        order_qty = fb_qty
                        eff_buy_order_type = "limit"
                        eff_buy_limit = fallback_lp
                        est_unit_price = fallback_lp
                        total_purchase = _compute_order_total(
                            est_unit_price, order_qty, is_option=True
                        )
                        self.logger.warning(
                            "OPTION_BUY_MARKET_FALLBACK_TO_LIMIT symbol=%s contract=%s "
                            "qty=%d limit_price=%.2f reason=no_available_quote",
                            symbol,
                            contract_symbol,
                            order_qty,
                            fallback_lp,
                        )
                        order = await asyncio.to_thread(
                            self._submit_option_order,
                            contract_symbol,
                            order_qty,
                            fallback_lp,
                            True,
                        )
                    else:
                        raise

                order_id = getattr(order, "id", None)
                order_status = getattr(order, "status", "submitted")
                filled_avg = self._first_pos_float(order, ("filled_avg_price",))
                actual_unit_price = (
                    filled_avg if filled_avg is not None else est_unit_price
                )
                actual_total_purchase = _compute_order_total(
                    actual_unit_price, order_qty, is_option=True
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
                buys_this_cycle += 1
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
                committed_amt = (
                    actual_total_purchase
                    if actual_total_purchase is not None
                    else total_purchase
                )
                if committed_amt is not None and committed_amt > 0:
                    spent_this_cycle += float(committed_amt)
                self.last_error_detail = None
                open_option_count += 1
                open_contracts.add(contract_symbol)
                open_underlyings.add(symbol)
                self.last_buy_by_symbol[symbol] = exec_at
                self.last_order_utc = exec_at.isoformat()
                self.last_order_contract = contract_symbol
                self.last_order_symbol = symbol
                self.last_order_reason = reason
                self.coordinator.record_option_buy_event(
                    symbol=symbol,
                    executed_at=exec_at,
                    contract=contract_symbol,
                    qty=order_qty,
                    order_id=order_id,
                    trigger_minute=minute_key,
                    reason=reason,
                    rsi=entry.get("rsi"),
                    dry_run=False,
                )
                if hasattr(self.coordinator, "option_history"):
                    self.coordinator.option_history.attach_clients(
                        credentials=self.credentials,
                        trading_client=self.client,
                        option_data_client=self.option_data_client,
                    )
                    self.coordinator.option_history.record_buy(
                        contract=contract_symbol,
                        underlying=symbol,
                        qty=order_qty,
                        entry_price=actual_unit_price,
                        executed_at=exec_at,
                        order_id=order_id,
                        reason=reason,
                        dry_run=False,
                        is_option=True,
                    )
                    if filled_avg is None and order_id is not None:
                        self.coordinator.option_history.schedule_order_fill_refresh(
                            self.client, order_id, contract_symbol, side="buy"
                        )
                if (
                    int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0) > 0
                    and eff_buy_order_type == "limit"
                    and order_id is not None
                    and self._order_status_str(order)
                    not in {"filled", "canceled", "cancelled", "expired", "rejected"}
                ):
                    self._schedule_limit_cancel_monitor(
                        order_id=order_id,
                        contract_symbol=contract_symbol,
                        underlying=symbol,
                        order_qty=order_qty,
                    )
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "QUALIFIED_SUBMITTED",
                    reason,
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.info(
                    "OPTION_BUY_SUBMITTED order_id=%s status=%s provider=%s symbol=%s "
                    "contract=%s qty=%d order_type=%s bid=%s ask=%s limit_price=%s "
                    "total_purchase=%s right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s cadence=%s",
                    order_id,
                    order_status,
                    provider,
                    symbol,
                    contract_symbol,
                    order_qty,
                    eff_buy_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    (
                        _fmt_log_price(eff_buy_limit)
                        if eff_buy_order_type == "limit"
                        else "n/a"
                    ),
                    _fmt_log_total(actual_total_purchase),
                    inferred_right or desired_right,
                    contract_source,
                    reason,
                    entry.get("projected_price_next"),
                    entry.get("rsi"),
                    cadence,
                )
                logging.info(
                    "OPTION_BUY_SUBMITTED order_id=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s total_purchase=%s trigger=%s cadence=%s",
                    order_id,
                    symbol,
                    contract_symbol,
                    order_qty,
                    eff_buy_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_total(actual_total_purchase),
                    reason,
                    cadence,
                )
            except Exception as exc:
                self.last_status = f"order_error: {type(exc).__name__}"
                self.last_error_detail = (
                    f"{symbol} ({contract_symbol}): {str(exc)[:140]}"
                )
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "QUALIFIED_ORDER_FAILED",
                    f"{type(exc).__name__}:{str(exc)[:120]}",
                    contract_symbol=contract_symbol,
                    cadence=cadence,
                )
                self.logger.error(
                    "OPTION_BUY_FAILED provider=%s symbol=%s contract=%s error_type=%s detail=%s",
                    provider or "none",
                    symbol,
                    contract_symbol,
                    type(exc).__name__,
                    exc,
                )

        if not (is_15s and log_only):
            # Schedule orphan limit-buy cleanup AFTER evaluating buys so it never delays entries
            self._schedule_orphan_limit_buy_cleanup(now)

            if not str(self.last_status).startswith("order_error"):
                self.last_status = (
                    "watching_dry_run" if _cfg.OPTION_BUY_DRY_RUN else "watching_live"
                )

    @staticmethod
    def _compute_suggested_limit_price(
        bid, ask, limit_aggression=None, fallback_price=None
    ):
        """Compute [option_buyer] limit price from (bid, ask) and limit_aggression."""
        raw_aggr = (
            _cfg.OPTION_BUY_LIMIT_AGGRESSION
            if limit_aggression is None
            else limit_aggression
        )
        try:
            aggr = min(1.0, max(0.0, float(raw_aggr)))
        except (TypeError, ValueError):
            aggr = 0.25

        bid_f = _opt_safe_float(bid, None)
        ask_f = _opt_safe_float(ask, None)
        if bid_f is not None and bid_f <= 0:
            bid_f = None
        if ask_f is not None and ask_f <= 0:
            ask_f = None

        if bid_f is not None and ask_f is not None and ask_f >= bid_f:
            raw_lp = bid_f + (ask_f - bid_f) * aggr
            return round(max(0.01, min(ask_f, max(bid_f, raw_lp))), 2)
        if ask_f is not None:
            return round(max(0.01, ask_f), 2)
        if bid_f is not None:
            return round(max(0.01, bid_f), 2)
        fb_f = _opt_safe_float(fallback_price, None)
        if fb_f is not None and fb_f > 0:
            return round(max(0.01, fb_f), 2)
        return None

    def _find_contract_in_chain_payload(
        self,
        contract_symbol,
        clean_payload,
        default_contract,
        *,
        expected_underlying,
        desired_right,
        spot_hint=None,
    ):
        """Resolve an explicit OCC contract symbol within a fetched chain snapshot."""
        target = str(contract_symbol or "").strip().upper()
        if not target or not re.match(r"^[A-Z0-9._-]{1,32}$", target):
            return None, None
        occ_und = self._infer_occ_underlying(target)
        if occ_und and occ_und != expected_underlying:
            return None, None
        occ_right = self._infer_occ_right(target)
        if occ_right and occ_right != desired_right:
            return None, None

        payload_dict = clean_payload if isinstance(clean_payload, dict) else {}
        chain = payload_dict.get("chain_snapshot")
        spot = _opt_safe_float(payload_dict.get("spot_ask_price"), None)
        if spot is None or spot <= 0:
            spot = _opt_safe_float(spot_hint, None)

        if isinstance(chain, list) and chain:
            if spot is not None and spot > 0:
                ranked = _assign_chain_otm_ranks(
                    chain, spot, desired_right=desired_right
                )
                for c in ranked:
                    if c.get("contract") == target:
                        return dict(c["raw"]), {
                            "mode": _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
                            "contract": target,
                            "strike": c.get("strike"),
                            "otm_rank": c.get("otm_rank"),
                            "spread_pct": c.get("spread_pct"),
                            "delta": c.get("delta"),
                            "open_interest": c.get("open_interest"),
                            "volume": c.get("volume"),
                            "reused_preview": True,
                        }
            for raw in chain:
                if not isinstance(raw, dict):
                    continue
                con = str(raw.get("contract") or raw.get("symbol") or "").strip().upper()
                if con == target:
                    return dict(raw), {
                        "mode": _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
                        "contract": target,
                        "strike": _opt_safe_float(raw.get("strike"), None),
                        "otm_rank": raw.get("otm_rank"),
                        "spread_pct": _opt_safe_float(raw.get("spread_pct"), None),
                        "delta": _opt_safe_float(raw.get("delta"), None),
                        "open_interest": raw.get("open_interest"),
                        "volume": raw.get("volume"),
                        "reused_preview": True,
                    }

        def_sym, _, def_right = self._extract_contract_details(
            default_contract, clean_payload, desired_right=desired_right
        )
        if def_sym == target and (def_right is None or def_right == desired_right):
            return default_contract, {
                "mode": _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
                "contract": target,
                "reused_preview": True,
            }
        return None, None

    async def _resolve_manual_buy_candidate(
        self,
        sym,
        qty_int,
        right_norm,
        *,
        order_type_hint=None,
        preferred_contract=None,
        contract_selection_mode=None,
        check_open_limit=True,
    ):
        """Fetch fresh chain, apply [option_buyer] selection rules, and live-quote the candidate."""
        default_sel_mode = (
            str(_cfg.OPTION_BUY_CONTRACT_SELECTION_MODE or "plus2_otm")
            .strip()
            .lower()
        )
        if default_sel_mode not in _cfg.VALID_OPTION_BUY_CONTRACT_SELECTION_MODES:
            default_sel_mode = "plus2_otm"
        if contract_selection_mode is not None and str(contract_selection_mode).strip():
            eff_sel_mode = str(contract_selection_mode).strip().lower()
            if eff_sel_mode not in _cfg.VALID_OPTION_BUY_CONTRACT_SELECTION_MODES:
                return False, 400, {
                    "status": "error",
                    "message": (
                        f"Invalid contract_selection_mode '{contract_selection_mode}'. "
                        f"Valid values: {', '.join(_cfg.ORDERED_OPTION_BUY_CONTRACT_SELECTION_MODES)}."
                    ),
                }
        else:
            eff_sel_mode = default_sel_mode

        is_dry_run = bool(_cfg.OPTION_BUY_DRY_RUN)
        client = self.client
        if client is None:
            pm_router = (
                (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get("router")
            )
            if pm_router is not None and getattr(pm_router, "client", None) is not None:
                client = pm_router.client
                self.client = client

        if client is None and not is_dry_run and check_open_limit:
            return False, 503, {
                "status": "error",
                "message": "Broker trading client is not configured for live Buy Now orders.",
            }

        chain_prov = str(self.option_chain_provider or "alpaca").strip().lower()
        tt_chain_client_shared = (
            (
                self.option_chain_client
                if isinstance(self.option_chain_client, TastytradeClient)
                else _build_tastytrade_quote_client(self.credentials)
            )
            if chain_prov == "tastytrade"
            else None
        )
        if chain_prov == "tastytrade":
            if tt_chain_client_shared is None:
                return False, 503, {
                    "status": "error",
                    "message": "Missing Tastytrade credentials for option chain selection.",
                }
        else:
            has_alp_keys = bool(
                self.credentials.get("alpaca_key")
                and self.credentials.get("alpaca_secret")
            )
            if not has_alp_keys and self.option_chain_client is None:
                return False, 503, {
                    "status": "error",
                    "message": "Missing Alpaca credentials for option chain selection.",
                }

        # 1) Inspect open option count / [option_buyer] max_open_contracts
        loaded_positions = []
        open_contracts = set()
        open_option_count = 0
        if client is not None:
            try:
                loaded_positions = list(
                    await asyncio.to_thread(client.get_all_positions) or []
                )
            except Exception as pos_exc:
                if not is_dry_run and check_open_limit:
                    return False, 502, {
                        "status": "error",
                        "message": f"Failed to fetch broker positions: {str(pos_exc)[:160]}",
                    }
                loaded_positions = []
            for pos in loaded_positions:
                if PositionMonitor._is_option(pos):
                    open_option_count += 1
                    raw_psym = (
                        pos.get("symbol")
                        if isinstance(pos, dict)
                        else getattr(pos, "symbol", "")
                    )
                    psym = str(raw_psym or "").strip().upper()
                    if psym:
                        open_contracts.add(psym)
        elif is_dry_run and hasattr(self.coordinator, "option_history"):
            with self.coordinator.option_history._lock:
                for psym, rec in (
                    self.coordinator.option_history.open_contracts or {}
                ).items():
                    if isinstance(rec, dict) and not rec.get("dry_run"):
                        open_option_count += 1
                        open_contracts.add(str(psym).strip().upper())

        max_open = int(_cfg.OPTION_BUY_MAX_OPEN_CONTRACTS or 0)
        if check_open_limit and max_open > 0 and open_option_count >= max_open:
            return False, 400, {
                "status": "error",
                "message": (
                    f"Blocked by [option_buyer] max_open_contracts limit "
                    f"({open_option_count}/{max_open} open contracts held)."
                ),
            }

        # 2) Resolve spot hint & kinematics context (bypassing automated entry gates)
        provider, entry = self._select_kinematics_entry(sym)
        spot_hint = entry.get("close") if isinstance(entry, dict) else None
        log_entry = (
            dict(entry)
            if isinstance(entry, dict)
            else {"symbol": sym, "close": spot_hint}
        )
        now = datetime.now(UTC)
        minute_key = format_display_iso(now.replace(second=0, microsecond=0))

        # 3) Fetch fresh option chain for (sym, right_norm)
        try:
            if chain_prov == "tastytrade":
                raw_chain_res = await asyncio.to_thread(
                    get_pruned_option_chain_tastytrade,
                    sym,
                    tt_chain_client_shared,
                    right=right_norm,
                    spot_hint=spot_hint,
                    include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                    prefer_spot_hint=True,
                    return_dict=True,
                )
            else:
                _alp_kwargs = {}
                if "option_type" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["option_type"] = right_norm.lower()
                if "spot_hint" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["spot_hint"] = spot_hint
                if "max_strikes" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["max_strikes"] = _cfg.OPTION_CHAIN_MAX_STRIKES
                if "return_dict" in _ALPACA_CHAIN_SIG_PARAMS:
                    _alp_kwargs["return_dict"] = True
                raw_chain_res = await asyncio.to_thread(
                    get_pruned_option_chain,
                    sym,
                    self.credentials.get("alpaca_key"),
                    self.credentials.get("alpaca_secret"),
                    self.option_chain_client,
                    **_alp_kwargs,
                )
            contract, clean_payload = _unpack_pruned_option_chain_result(raw_chain_res)
        except Exception as chain_exc:
            if check_open_limit:
                self._log_buy_analysis(
                    minute_key,
                    sym,
                    provider or "MANUAL",
                    log_entry,
                    "REJECTED",
                    f"manual_buy_chain_failed({type(chain_exc).__name__}:{str(chain_exc)[:100]})",
                )
            return False, 502, {
                "status": "error",
                "message": f"Option chain lookup failed for {sym} ({right_norm}): {str(chain_exc)[:160]}",
            }

        if contract is None:
            chain_err = _extract_option_chain_error_message(contract, clean_payload)
            err_detail = f"No qualifying {right_norm} option contract found for {sym}."
            if chain_err:
                err_detail = f"{err_detail} ({chain_err})"
            if check_open_limit:
                self._log_buy_analysis(
                    minute_key,
                    sym,
                    provider or "MANUAL",
                    log_entry,
                    "REJECTED",
                    f"manual_buy_no_contract({chain_err or 'empty_chain'})",
                )
            return False, 400, {"status": "error", "message": err_detail}

        # 4) Fetch account snapshot for budget stepdown & cap enforcement
        acct_snap = None
        if client is not None and (
            _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0
            or _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT > 0
        ):
            try:
                acct_obj = await asyncio.to_thread(client.get_account)
                if acct_obj is not None:
                    acct_snap = extract_account_snapshot(
                        acct_obj,
                        positions=loaded_positions,
                        provider=self.transaction_provider,
                        coordinator=self.coordinator,
                        now_utc=now,
                    )
            except Exception as acct_exc:
                self.logger.warning(
                    "MANUAL_BUY_ACCOUNT_CHECK_FAILED symbol=%s error_type=%s detail=%s",
                    sym,
                    type(acct_exc).__name__,
                    acct_exc,
                )
                pm_router = (
                    (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get(
                        "router"
                    )
                )
                pm_snap = (
                    getattr(pm_router, "account_snapshot", None) if pm_router else None
                )
                if isinstance(pm_snap, dict):
                    acct_snap = pm_snap

        # 5) Reuse previewed contract if valid in current chain, else apply [option_buyer] contract_selection_mode
        eff_ot_hint = str(
            order_type_hint or _cfg.OPTION_BUY_ORDER_TYPE or "limit"
        ).strip().lower()
        if eff_ot_hint not in {"limit", "market"}:
            eff_ot_hint = "market"
        sel_meta = None
        sel_tag = f"sel={eff_sel_mode}"

        pref_contract_obj = None
        pref_meta = None
        if preferred_contract:
            pref_contract_obj, pref_meta = self._find_contract_in_chain_payload(
                preferred_contract,
                clean_payload,
                contract,
                expected_underlying=sym,
                desired_right=right_norm,
                spot_hint=spot_hint,
            )

        if pref_contract_obj is not None:
            contract = pref_contract_obj
            sel_meta = dict(pref_meta or {})
            sel_meta["mode"] = eff_sel_mode
            sel_tag = (
                f"sel={eff_sel_mode}"
                f"(preview={sel_meta.get('contract') or preferred_contract})"
            )
        elif eff_sel_mode != "plus2_otm":
            total_budget_cap = _compute_max_single_contract_budget(
                max_single_trade_dollars=_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                invest_buffer_withhold_pct=_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                available_to_invest=(
                    acct_snap.get("available_to_invest")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                balance_invested=(
                    acct_snap.get("balance_invested")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                spent_this_cycle=0.0,
            )
            per_ct_cap = (
                (total_budget_cap / float(qty_int))
                if (total_budget_cap is not None and qty_int > 0)
                else total_budget_cap
            )
            sel_contract, sel_meta, sel_reject = _select_ex_ante_option_contract(
                clean_payload,
                mode=eff_sel_mode,
                desired_right=right_norm,
                spot_hint=spot_hint,
                max_spread_pct=_cfg.OPTION_BUY_MAX_SPREAD_PCT,
                target_delta=_cfg.OPTION_BUY_CONTRACT_TARGET_DELTA,
                delta_min=_cfg.OPTION_BUY_CONTRACT_DELTA_MIN,
                delta_max=_cfg.OPTION_BUY_CONTRACT_DELTA_MAX,
                min_open_interest=_cfg.OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
                min_volume=_cfg.OPTION_BUY_CONTRACT_MIN_VOLUME,
                max_contract_dollars=per_ct_cap,
                budget_stepdown=_cfg.OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
                limit_aggression=_cfg.OPTION_BUY_LIMIT_AGGRESSION,
                order_type=eff_ot_hint,
                open_contracts=open_contracts,
                require_right_match=True,
            )
            if sel_contract is None:
                reject_reason = sel_reject or (
                    f"no_candidate_matched(mode={eff_sel_mode})"
                )
                if check_open_limit:
                    self._log_buy_analysis(
                        minute_key,
                        sym,
                        provider or "MANUAL",
                        log_entry,
                        "REJECTED",
                        f"manual_buy_{reject_reason}",
                    )
                return False, 400, {
                    "status": "error",
                    "message": f"No {right_norm} contract matched selection mode '{eff_sel_mode}': {reject_reason}",
                }
            contract = sel_contract
            sel_parts = [f"rank={sel_meta.get('otm_rank'):+d}"]
            if sel_meta.get("spread_pct") is not None:
                sel_parts.append(f"spr={sel_meta['spread_pct']:.2f}%")
            if sel_meta.get("delta") is not None:
                sel_parts.append(f"d={abs(float(sel_meta['delta'])):.2f}")
            if sel_meta.get("stepped_down"):
                sel_parts.append("stepdown")
            sel_tag = (
                f"sel={eff_sel_mode}({','.join(sel_parts)})"
            )
        else:
            sel_tag = "sel=plus2_otm"

        contract_symbol, fallback_limit_price, inferred_right = (
            self._extract_contract_details(
                contract, clean_payload, desired_right=right_norm
            )
        )
        if not contract_symbol:
            return False, 400, {
                "status": "error",
                "message": f"Unable to parse selected {right_norm} option contract for {sym}.",
            }
        if _cfg.OPTIONS_ONLY and not _is_option_contract_symbol(contract_symbol):
            return False, 400, {
                "status": "error",
                "message": f"Selected symbol {contract_symbol} is not a valid option contract (options_only=true).",
            }
        if inferred_right is not None and inferred_right != right_norm:
            return False, 400, {
                "status": "error",
                "message": f"Selected contract {contract_symbol} is {inferred_right}, expected {right_norm}.",
            }

        if sel_meta is None:
            _, enriched_meta = self._find_contract_in_chain_payload(
                contract_symbol,
                clean_payload,
                contract,
                expected_underlying=sym,
                desired_right=right_norm,
                spot_hint=spot_hint,
            )
            sel_meta = enriched_meta or {"mode": eff_sel_mode}

        # 6) Extract chain quote and refresh live execution-broker bid/ask quote
        contract_bid, contract_ask = self._extract_contract_quote(
            contract,
            clean_payload,
            contract_symbol=contract_symbol,
            desired_right=right_norm,
        )
        if contract_bid is not None and contract_bid <= 0:
            contract_bid = None
        if contract_ask is not None and contract_ask <= 0:
            contract_ask = None
        if client is not None or self.option_data_client is not None:
            try:
                live_bid, live_ask = await asyncio.to_thread(
                    self._fetch_option_quote, contract_symbol
                )
            except Exception:
                live_bid, live_ask = None, None
            if live_bid is not None and live_bid <= 0:
                live_bid = None
            if live_ask is not None and live_ask <= 0:
                live_ask = None
            if live_bid is not None and live_ask is not None and live_ask >= live_bid:
                contract_bid = live_bid
                contract_ask = live_ask
            else:
                if live_bid is not None and (
                    contract_ask is None or contract_ask >= live_bid
                ):
                    contract_bid = live_bid
                if live_ask is not None and (
                    contract_bid is None or live_ask >= contract_bid
                ):
                    contract_ask = live_ask

        mid_price = None
        spread_pct = None
        if (
            contract_bid is not None
            and contract_ask is not None
            and contract_bid > 0
            and contract_ask >= contract_bid
        ):
            mid_price = round((contract_bid + contract_ask) / 2.0, 4)
            if mid_price > 0:
                spread_pct = round(((contract_ask - contract_bid) / mid_price) * 100.0, 2)

        suggested_limit_price = self._compute_suggested_limit_price(
            contract_bid,
            contract_ask,
            limit_aggression=_cfg.OPTION_BUY_LIMIT_AGGRESSION,
            fallback_price=fallback_limit_price,
        )
        est_market_unit = (
            contract_ask
            if contract_ask is not None
            else (
                contract_bid
                if contract_bid is not None
                else (
                    fallback_limit_price
                    if (fallback_limit_price is not None and fallback_limit_price > 0)
                    else self._first_pos_float(
                        contract, ("close_price", "mark_price", "last_price")
                    )
                )
            )
        )

        _, _, _, parsed_strike, _ = _parse_occ_contract(contract_symbol)
        strike_val = _opt_safe_float(
            (sel_meta or {}).get("strike"), parsed_strike
        )
        otm_rank = (sel_meta or {}).get("otm_rank")
        delta_val = _opt_safe_float((sel_meta or {}).get("delta"), None)

        return True, 200, {
            "is_dry_run": is_dry_run,
            "client": client,
            "chain_prov": chain_prov,
            "loaded_positions": loaded_positions,
            "open_contracts": open_contracts,
            "open_option_count": open_option_count,
            "max_open": max_open,
            "acct_snap": acct_snap,
            "provider": provider,
            "entry": entry,
            "log_entry": log_entry,
            "now": now,
            "minute_key": minute_key,
            "contract": contract,
            "clean_payload": clean_payload,
            "contract_symbol": contract_symbol,
            "inferred_right": inferred_right or right_norm,
            "fallback_limit_price": fallback_limit_price,
            "bid": contract_bid,
            "ask": contract_ask,
            "mid": mid_price,
            "spread_pct": spread_pct,
            "suggested_limit_price": suggested_limit_price,
            "est_market_unit": est_market_unit,
            "strike": strike_val,
            "otm_rank": otm_rank,
            "delta": delta_val,
            "selection_mode": eff_sel_mode,
            "default_selection_mode": default_sel_mode,
            "sel_tag": sel_tag,
        }

    async def preview_manual_buy_contract(
        self,
        symbol,
        qty=1,
        right="CALL",
        order_type=None,
        limit_price=None,
        preferred_contract=None,
        contract_selection_mode=None,
    ):
        """Return live contract selection, bid/ask quote, suggested limit price, and limit checks for Buy Now!."""
        sym = str(symbol or "").strip().upper()
        if not sym or not re.match(r"^[A-Z0-9._-]{1,16}$", sym):
            return False, 400, {"status": "error", "message": "Invalid ticker symbol."}

        right_norm = str(right or "CALL").strip().upper()
        if right_norm not in {"CALL", "PUT"}:
            return False, 400, {
                "status": "error",
                "message": "Option right must be CALL or PUT.",
            }

        if isinstance(qty, bool):
            qty_int = 1
        else:
            try:
                qty_val = float(qty if qty is not None else 1)
                qty_int = (
                    int(qty_val)
                    if (math.isfinite(qty_val) and qty_val >= 1)
                    else 1
                )
            except (TypeError, ValueError):
                qty_int = 1
        qty_int = min(10000, max(1, qty_int))

        default_order_type = str(_cfg.OPTION_BUY_ORDER_TYPE or "limit").strip().lower()
        if default_order_type not in {"limit", "market"}:
            default_order_type = "market"
        eff_order_type = (
            str(order_type).strip().lower()
            if order_type is not None
            else default_order_type
        )
        if eff_order_type not in {"limit", "market"}:
            eff_order_type = default_order_type

        custom_lp = None
        if limit_price is not None and not isinstance(limit_price, bool):
            try:
                lp_f = float(limit_price)
                if math.isfinite(lp_f) and 0.0 < lp_f <= 100000.0:
                    custom_lp = round(max(0.01, lp_f), 2)
            except (TypeError, ValueError):
                custom_lp = None

        ok, code, ctx = await self._resolve_manual_buy_candidate(
            sym,
            qty_int,
            right_norm,
            order_type_hint=eff_order_type,
            preferred_contract=preferred_contract,
            contract_selection_mode=contract_selection_mode,
            check_open_limit=False,
        )
        if not ok:
            return False, code, ctx

        is_dry_run = ctx["is_dry_run"]
        acct_snap = ctx["acct_snap"]
        eff_withhold = float(_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT or 0.0)
        if is_dry_run and acct_snap is None:
            eff_withhold = 0.0

        suggested_lp = ctx["suggested_limit_price"]
        active_lp = custom_lp if custom_lp is not None else suggested_lp
        est_market_unit = ctx["est_market_unit"]
        active_unit = (
            active_lp if eff_order_type == "limit" else est_market_unit
        )

        allowed_qty, budget_reject, budget_info = _calculate_budget_scaled_qty(
            qty_int,
            active_unit,
            max_single_trade_dollars=_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
            invest_buffer_withhold_pct=eff_withhold,
            available_to_invest=(
                acct_snap.get("available_to_invest")
                if isinstance(acct_snap, dict)
                else None
            ),
            balance_invested=(
                acct_snap.get("balance_invested")
                if isinstance(acct_snap, dict)
                else None
            ),
            spent_this_cycle=0.0,
            multiplier=100.0,
        )
        open_count = ctx["open_option_count"]
        max_open = ctx["max_open"]
        open_limit_reached = bool(max_open > 0 and open_count >= max_open)
        spread_pct = ctx["spread_pct"]
        max_spread_pct = float(_cfg.OPTION_BUY_MAX_SPREAD_PCT or 0.0)
        wide_spread_warning = bool(
            max_spread_pct > 0
            and spread_pct is not None
            and spread_pct > max_spread_pct
        )

        return True, 200, {
            "status": "ok",
            "symbol": sym,
            "right": ctx["inferred_right"],
            "qty": qty_int,
            "contract": ctx["contract_symbol"],
            "strike": ctx["strike"],
            "otm_rank": ctx["otm_rank"],
            "delta": ctx["delta"],
            "bid": ctx["bid"],
            "ask": ctx["ask"],
            "mid": ctx["mid"],
            "spread_pct": spread_pct,
            "max_spread_pct": max_spread_pct,
            "wide_spread_warning": wide_spread_warning,
            "order_type": eff_order_type,
            "default_order_type": default_order_type,
            "limit_aggression": float(_cfg.OPTION_BUY_LIMIT_AGGRESSION),
            "limit_order_cancel_seconds": int(
                _cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0
            ),
            "suggested_limit_price": suggested_lp,
            "est_limit_total": _compute_order_total(active_lp, qty_int, is_option=True),
            "est_market_total": _compute_order_total(
                est_market_unit, qty_int, is_option=True
            ),
            "contract_selection_mode": ctx["selection_mode"],
            "default_contract_selection_mode": ctx["default_selection_mode"],
            "valid_contract_selection_modes": list(
                _cfg.ORDERED_OPTION_BUY_CONTRACT_SELECTION_MODES
            ),
            "dry_run": is_dry_run,
            "open_option_count": open_count,
            "max_open_contracts": max_open,
            "open_limit_reached": open_limit_reached,
            "max_single_trade_dollars": float(
                _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS or 0.0
            ),
            "invest_buffer_withhold_pct": eff_withhold,
            "remaining_investable_budget": budget_info.get(
                "remaining_investable_budget"
            ),
            "allowed_qty": allowed_qty,
            "budget_reject": budget_reject,
        }

    async def manual_buy_contract(
        self,
        symbol,
        qty,
        right="CALL",
        order_type=None,
        limit_price=None,
        contract=None,
        contract_selection_mode=None,
    ):
        """Immediately buy (or dry-run) ``qty`` option contracts at LIMIT or MARKET for ``symbol``.

        Selects the option contract via configured ``[option_buyer]`` chain selection
        rules (or reuses the freshly previewed contract when it matches ``symbol`` and
        ``right``), respects ``[option_buyer] order_type`` / ``limit_aggression`` /
        ``limit_order_cancel_seconds`` / ``dry_run``, and strictly enforces
        ``max_open_contracts``, ``max_single_trade_dollars``, and
        ``invest_buffer_withhold_pct``.
        """
        sym = str(symbol or "").strip().upper()
        if not sym or not re.match(r"^[A-Z0-9._-]{1,16}$", sym):
            return False, 400, {"status": "error", "message": "Invalid ticker symbol."}

        right_norm = str(right or "CALL").strip().upper()
        if right_norm not in {"CALL", "PUT"}:
            return False, 400, {
                "status": "error",
                "message": "Option right must be CALL or PUT.",
            }

        if isinstance(qty, bool):
            return False, 400, {
                "status": "error",
                "message": "Quantity must be a whole integer >= 1.",
            }
        try:
            qty_num = float(qty)
        except (TypeError, ValueError):
            return False, 400, {
                "status": "error",
                "message": "Quantity must be a whole integer >= 1.",
            }
        if not math.isfinite(qty_num) or qty_num < 1 or qty_num != int(qty_num):
            return False, 400, {
                "status": "error",
                "message": "Quantity must be a whole integer >= 1.",
            }
        qty_int = int(qty_num)
        if qty_int > 10000:
            return False, 400, {
                "status": "error",
                "message": "Quantity exceeds safety limit (max 10,000 contracts per order).",
            }

        default_order_type = str(_cfg.OPTION_BUY_ORDER_TYPE or "market").strip().lower()
        if default_order_type not in {"limit", "market"}:
            default_order_type = "market"
        req_order_type = (
            str(order_type).strip().lower()
            if order_type is not None
            else default_order_type
        )
        if req_order_type not in {"limit", "market"}:
            return False, 400, {
                "status": "error",
                "message": "Order type must be limit or market.",
            }

        parsed_limit_price = None
        if limit_price is not None:
            if isinstance(limit_price, bool):
                return False, 400, {
                    "status": "error",
                    "message": "Limit price must be a positive number > $0.00.",
                }
            try:
                lp_num = float(limit_price)
            except (TypeError, ValueError):
                return False, 400, {
                    "status": "error",
                    "message": "Limit price must be a positive number > $0.00.",
                }
            if not math.isfinite(lp_num) or lp_num <= 0 or lp_num > 100000.0:
                return False, 400, {
                    "status": "error",
                    "message": "Limit price must be between $0.01 and $100,000.00.",
                }
            parsed_limit_price = round(max(0.01, lp_num), 2)

        pref_contract = None
        if contract is not None:
            cand_c = str(contract).strip().upper()
            if cand_c:
                if not re.match(r"^[A-Z0-9._-]{1,32}$", cand_c):
                    return False, 400, {
                        "status": "error",
                        "message": "Invalid option contract symbol.",
                    }
                pref_contract = cand_c

        async with self._manual_buy_lock:
            ok, code, ctx = await self._resolve_manual_buy_candidate(
                sym,
                qty_int,
                right_norm,
                order_type_hint=req_order_type,
                preferred_contract=pref_contract,
                contract_selection_mode=contract_selection_mode,
                check_open_limit=True,
            )
            if not ok:
                return False, code, ctx

            is_dry_run = ctx["is_dry_run"]
            client = ctx["client"]
            chain_prov = ctx["chain_prov"]
            acct_snap = ctx["acct_snap"]
            provider = ctx["provider"]
            log_entry = ctx["log_entry"]
            now = ctx["now"]
            minute_key = ctx["minute_key"]
            sel_contract = ctx["contract"]
            clean_payload = ctx["clean_payload"]
            contract_symbol = ctx["contract_symbol"]
            inferred_right = ctx["inferred_right"]
            contract_bid = ctx["bid"]
            contract_ask = ctx["ask"]

            eff_limit_price = None
            if req_order_type == "limit":
                eff_limit_price = (
                    parsed_limit_price
                    if parsed_limit_price is not None
                    else ctx["suggested_limit_price"]
                )
                if eff_limit_price is None or eff_limit_price <= 0:
                    return False, 400, {
                        "status": "error",
                        "message": (
                            f"Cannot place LIMIT buy for {contract_symbol}: "
                            "valid limit price or live bid/ask quote unavailable."
                        ),
                    }
                est_unit_price = eff_limit_price
                price_tag = f"limit=${eff_limit_price:.2f}"
            else:
                est_unit_price = ctx["est_market_unit"]
                price_tag = "market"

            reason = (
                f"manual_buy_now_{req_order_type}"
                f"(right={right_norm},qty={qty_int},{price_tag},{ctx['sel_tag']})"
            )

            # Enforce [option_buyer] max_single_trade_dollars & invest_buffer_withhold_pct
            eff_withhold = float(_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT or 0.0)
            if is_dry_run and acct_snap is None:
                eff_withhold = 0.0
            allowed_qty, budget_reject, budget_info = _calculate_budget_scaled_qty(
                qty_int,
                est_unit_price,
                max_single_trade_dollars=_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                invest_buffer_withhold_pct=eff_withhold,
                available_to_invest=(
                    acct_snap.get("available_to_invest")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                balance_invested=(
                    acct_snap.get("balance_invested")
                    if isinstance(acct_snap, dict)
                    else None
                ),
                spent_this_cycle=0.0,
                multiplier=100.0,
            )
            if budget_reject or allowed_qty < qty_int:
                c_cost = budget_info.get("contract_cost")
                rem_b = budget_info.get("remaining_investable_budget")
                req_total = (
                    round(c_cost * qty_int, 2)
                    if c_cost is not None
                    else _compute_order_total(est_unit_price, qty_int, is_option=True)
                )
                cap_parts = []
                if _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS > 0:
                    cap_parts.append(
                        f"max_single_trade_dollars=${_cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS:,.2f}"
                    )
                if rem_b is not None:
                    cap_parts.append(
                        f"remaining_budget=${rem_b:,.2f} (withhold={_cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT:.1f}%)"
                    )
                if budget_reject and "missing_price" in str(budget_reject):
                    cap_parts.append("live quote unavailable to verify dollar cap")
                elif budget_reject and "account_balance_unavailable" in str(budget_reject):
                    cap_parts.append("broker account snapshot unavailable for buffer check")
                cap_desc = (
                    ", ".join(cap_parts)
                    if cap_parts
                    else (budget_reject or "trade_limit")
                )
                max_hint = (
                    f"Max allowed qty: {allowed_qty}."
                    if allowed_qty >= 1
                    else "Even 1 contract exceeds configured limit."
                )
                req_str = f" (~${req_total:,.2f})" if req_total is not None else ""
                err_msg = (
                    f"Order {qty_int}x {contract_symbol}{req_str} blocked by [option_buyer] limits: "
                    f"{cap_desc}. {max_hint}"
                )
                self._log_buy_analysis(
                    minute_key,
                    sym,
                    provider or "MANUAL",
                    log_entry,
                    "REJECTED",
                    f"manual_buy_{budget_reject or 'qty_exceeds_limit'}(req={qty_int},allowed={allowed_qty})",
                    contract_symbol=contract_symbol,
                )
                return False, 400, {"status": "error", "message": err_msg}

            total_purchase = _compute_order_total(est_unit_price, qty_int, is_option=True)
            contract_source = f"{chain_prov.upper()}_MANUAL_BUY_NOW"
            self.coordinator.record_option_contract(
                symbol=sym,
                contract=sel_contract,
                signal="buy",
                event_time=log_entry.get("timestamp") or now.isoformat(),
                clean_payload=clean_payload,
                source=contract_source,
            )

            cancel_ttl = (
                int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0)
                if req_order_type == "limit"
                else 0
            )
            ttl_txt = f" (auto-cancel TTL {cancel_ttl}s)" if cancel_ttl > 0 else ""

            # Execute dry-run or live/paper LIMIT or MARKET buy
            if is_dry_run:
                tt_dry_info = "local"
                if isinstance(client, TastytradeClient):
                    try:
                        tt_dry_res = await asyncio.to_thread(
                            client.dry_run_order,
                            contract_symbol,
                            qty_int,
                            "buy",
                            req_order_type,
                            eff_limit_price if req_order_type == "limit" else None,
                            "Day",
                            True,
                            sym,
                        )
                        tt_dry_info = f"server_{getattr(tt_dry_res, 'status', 'ok')}"
                    except Exception as dry_exc:
                        tt_dry_info = f"server_err:{type(dry_exc).__name__}"
                self.dry_run_orders += 1
                self.last_buy_by_symbol[sym] = now
                self.last_order_utc = now.isoformat()
                self.last_order_contract = contract_symbol
                self.last_order_symbol = sym
                self.last_order_reason = reason
                self._log_buy_analysis(
                    minute_key,
                    sym,
                    provider or "MANUAL",
                    log_entry,
                    "QUALIFIED_DRY_RUN",
                    reason,
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s provider=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s limit_price=%s total_purchase=%s "
                    "right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s",
                    self.transaction_provider,
                    tt_dry_info,
                    provider or "MANUAL",
                    sym,
                    contract_symbol,
                    qty_int,
                    req_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_price(eff_limit_price) if req_order_type == "limit" else "n/a",
                    _fmt_log_total(total_purchase),
                    inferred_right,
                    contract_source,
                    reason,
                    log_entry.get("projected_price_next"),
                    log_entry.get("rsi"),
                )
                total_txt = (
                    f" (~${total_purchase:,.2f})"
                    if total_purchase is not None
                    else ""
                )
                px_desc = (
                    f" @ ${eff_limit_price:.2f}" if req_order_type == "limit" else ""
                )
                cfg_sec_lbl = "[sqqq_buyer] + [option_buyer]" if self.provider == "SQQQ_BUYER" else "[option_buyer]"
                return True, 200, {
                    "status": "ok",
                    "dry_run": True,
                    "symbol": sym,
                    "contract": contract_symbol,
                    "right": inferred_right,
                    "qty": qty_int,
                    "order_type": req_order_type,
                    "contract_selection_mode": ctx["selection_mode"],
                    "limit_price": eff_limit_price if req_order_type == "limit" else None,
                    "bid": contract_bid,
                    "ask": contract_ask,
                    "limit_order_cancel_seconds": cancel_ttl,
                    "est_unit_price": est_unit_price,
                    "est_total": total_purchase,
                    "message": (
                        f"DRY RUN: Simulated {req_order_type.upper()} buy for "
                        f"{qty_int}x {contract_symbol}{px_desc}{total_txt}{ttl_txt} "
                        f"({cfg_sec_lbl} dry_run = true)."
                    ),
                }

            try:
                order = await asyncio.to_thread(
                    self._submit_option_order,
                    contract_symbol,
                    qty_int,
                    eff_limit_price if req_order_type == "limit" else None,
                    req_order_type == "limit",
                    req_order_type == "market",
                )
                order_id = getattr(order, "id", None)
                order_status = getattr(order, "status", "submitted")
                filled_avg = self._first_pos_float(order, ("filled_avg_price",))
                actual_unit_price = (
                    filled_avg if filled_avg is not None else est_unit_price
                )
                actual_total_purchase = _compute_order_total(
                    actual_unit_price, qty_int, is_option=True
                )
                exec_at = datetime.now(UTC)
                raw_submitted = getattr(order, "submitted_at", None) or getattr(
                    order, "created_at", None
                )
                if isinstance(raw_submitted, datetime) and raw_submitted.tzinfo is not None:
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
                if hasattr(self.coordinator, "invalidate_shared_positions"):
                    self.coordinator.invalidate_shared_positions()
                pm_router = (
                    (_get_provider_registry().get("POSITIONS_MONITOR") or {}).get(
                        "router"
                    )
                )
                if pm_router is not None and hasattr(pm_router, "notify_trade_activity"):
                    pm_router.notify_trade_activity()

                self.last_error_detail = None
                self.last_buy_by_symbol[sym] = exec_at
                self.last_order_utc = exec_at.isoformat()
                self.last_order_contract = contract_symbol
                self.last_order_symbol = sym
                self.last_order_reason = reason
                self.coordinator.record_option_buy_event(
                    symbol=sym,
                    executed_at=exec_at,
                    contract=contract_symbol,
                    qty=qty_int,
                    order_id=order_id,
                    trigger_minute=minute_key,
                    reason=reason,
                    rsi=log_entry.get("rsi"),
                    dry_run=False,
                )
                if hasattr(self.coordinator, "option_history"):
                    self.coordinator.option_history.attach_clients(
                        credentials=self.credentials,
                        trading_client=client,
                        option_data_client=self.option_data_client,
                    )
                    self.coordinator.option_history.record_buy(
                        contract=contract_symbol,
                        underlying=sym,
                        qty=qty_int,
                        entry_price=actual_unit_price,
                        executed_at=exec_at,
                        order_id=order_id,
                        reason=reason,
                        dry_run=False,
                        is_option=True,
                    )
                    if filled_avg is None and order_id is not None:
                        self.coordinator.option_history.schedule_order_fill_refresh(
                            client, order_id, contract_symbol, side="buy"
                        )
                if (
                    req_order_type == "limit"
                    and cancel_ttl > 0
                    and order_id is not None
                ):
                    self._schedule_limit_cancel_monitor(
                        order_id=order_id,
                        contract_symbol=contract_symbol,
                        underlying=sym,
                        order_qty=qty_int,
                    )
                self._log_buy_analysis(
                    minute_key,
                    sym,
                    provider or "MANUAL",
                    log_entry,
                    "QUALIFIED_SUBMITTED",
                    reason,
                    contract_symbol=contract_symbol,
                )
                self.logger.info(
                    "OPTION_BUY_SUBMITTED order_id=%s status=%s provider=%s symbol=%s "
                    "contract=%s qty=%d order_type=%s bid=%s ask=%s limit_price=%s "
                    "total_purchase=%s right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s",
                    order_id,
                    order_status,
                    provider or "MANUAL",
                    sym,
                    contract_symbol,
                    qty_int,
                    req_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_price(eff_limit_price) if req_order_type == "limit" else "n/a",
                    _fmt_log_total(actual_total_purchase),
                    inferred_right,
                    contract_source,
                    reason,
                    log_entry.get("projected_price_next"),
                    log_entry.get("rsi"),
                )
                total_txt = (
                    f" (~${actual_total_purchase:,.2f})"
                    if actual_total_purchase is not None
                    else ""
                )
                px_desc = (
                    f" @ ${eff_limit_price:.2f}" if req_order_type == "limit" else ""
                )
                oid_txt = f" (order #{order_id})" if order_id is not None else ""
                return True, 200, {
                    "status": "ok",
                    "dry_run": False,
                    "symbol": sym,
                    "contract": contract_symbol,
                    "right": inferred_right,
                    "qty": qty_int,
                    "order_type": req_order_type,
                    "contract_selection_mode": ctx["selection_mode"],
                    "limit_price": eff_limit_price if req_order_type == "limit" else None,
                    "bid": contract_bid,
                    "ask": contract_ask,
                    "limit_order_cancel_seconds": cancel_ttl,
                    "order_id": str(order_id) if order_id is not None else None,
                    "order_status": str(getattr(order_status, "value", order_status)),
                    "unit_price": actual_unit_price,
                    "est_total": actual_total_purchase,
                    "message": (
                        f"{req_order_type.upper()} buy submitted for "
                        f"{qty_int}x {contract_symbol}{px_desc}{total_txt}{ttl_txt}{oid_txt}."
                    ),
                }
            except Exception as exc:
                self.last_status = f"order_error: {type(exc).__name__}"
                self.last_error_detail = f"{sym} ({contract_symbol}): {str(exc)[:140]}"
                self._log_buy_analysis(
                    minute_key,
                    sym,
                    provider or "MANUAL",
                    log_entry,
                    "QUALIFIED_ORDER_FAILED",
                    f"manual_buy_{type(exc).__name__}:{str(exc)[:120]}",
                    contract_symbol=contract_symbol,
                )
                self.logger.error(
                    "MANUAL_OPTION_BUY_FAILED symbol=%s contract=%s qty=%d order_type=%s error_type=%s detail=%s",
                    sym,
                    contract_symbol,
                    qty_int,
                    req_order_type,
                    type(exc).__name__,
                    exc,
                )
                return False, 400, {
                    "status": "error",
                    "dry_run": False,
                    "symbol": sym,
                    "contract": contract_symbol,
                    "message": (
                        f"Broker rejected {req_order_type.upper()} buy order for "
                        f"{contract_symbol}: {str(exc)[:160]}"
                    ),
                }

    async def run(self):
        self.coordinator.attach_event_loop(asyncio.get_running_loop())
        if not self._is_run_enabled():
            self.last_status = "disabled"
            self.logger.info(
                "%s_DISABLED reason=%s_ENABLED=false",
                self.provider,
                self.provider,
            )
            return
        if self.client is None:
            self.last_status = "disabled"
            self.logger.warning(
                "%s_DISABLED provider=%s reason=missing_credentials",
                self.provider,
                self.transaction_provider,
            )
            return

        self.last_status = "watching_dry_run" if _cfg.OPTION_BUY_DRY_RUN else "watching_live"
        extra_start = self._run_start_extra_fields()
        self.logger.info(
            "%s_START mode=%s%s buy_eval_cadence=%s(confirm=%d) options_only=%s entry_mode=%s sel_mode=%s win_et=%s..%s rsi_low<=%.2f lookback=%dm bounce_rsi<=%.2f qty=%d order_type=%s aggr=%.2f "
            "limit_cancel=%ds max_spread=%.2f%% pos_vel=%s max_per_min=%d cooldown_min=%d max_open=%d allowed=%s",
            self.provider,
            self.mode,
            extra_start,
            _cfg.OPTION_BUY_EVAL_CADENCE,
            _cfg.OPTION_BUY_EVAL_15S_CONFIRM_TICKS,
            _cfg.OPTIONS_ONLY,
            _cfg.OPTION_BUY_ENTRY_MODE,
            _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
            _cfg.OPTION_BUY_ENTRY_WINDOW_START_ET or "*",
            _cfg.OPTION_BUY_ENTRY_WINDOW_END_ET or "*",
            _cfg.OPTION_CHAIN_RSI_LOW,
            _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
            _cfg.OPTION_BUY_BOUNCE_RSI_MAX,
            _cfg.OPTION_BUY_QTY,
            _cfg.OPTION_BUY_ORDER_TYPE,
            _cfg.OPTION_BUY_LIMIT_AGGRESSION,
            _cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS,
            _cfg.OPTION_BUY_MAX_SPREAD_PCT,
            _cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY,
            _cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE,
            _cfg.OPTION_BUY_COOLDOWN_MINUTES,
            _cfg.OPTION_BUY_MAX_OPEN_CONTRACTS,
            sorted(_cfg.OPTION_BUY_ALLOWED_FORECASTS),
        )
        # Non-blocking startup cleanup for any orphaned unfilled limit buys from a prior process
        self._schedule_orphan_limit_buy_cleanup(datetime.now(UTC))
        wake_event = self.coordinator.subscribe_minute_finalized()
        last_processed_minute = self.coordinator.last_finalized
        try:
            while True:
                try:
                    now = datetime.now(UTC)
                    next_1m_wake = (
                        now.replace(second=0, microsecond=0)
                        + MINUTE
                        + self.coordinator.delay
                        + timedelta(seconds=1)
                    )
                    cad_mode = (
                        str(_cfg.OPTION_BUY_EVAL_CADENCE or "15s_log_only")
                        .strip()
                        .lower()
                    )
                    if cad_mode in {"15s_log_only", "15s"}:
                        next_15s_wake = self._next_15s_slot_utc(now)
                        next_wake = min(next_1m_wake, next_15s_wake)
                    else:
                        next_15s_wake = None
                        next_wake = next_1m_wake
                    wait_sec = max(1.0, (next_wake - now).total_seconds())
                    try:
                        await asyncio.wait_for(wake_event.wait(), timeout=wait_sec)
                        wake_event.clear()
                    except asyncio.TimeoutError:
                        pass

                    cur_finalized = self.coordinator.last_finalized
                    if cur_finalized is not None and cur_finalized != last_processed_minute:
                        await self.evaluate_and_buy(cur_finalized)
                        last_processed_minute = cur_finalized
                    elif (
                        cad_mode in {"15s_log_only", "15s"}
                        and next_15s_wake is not None
                        and datetime.now(UTC) >= next_15s_wake - timedelta(milliseconds=500)
                        and (time.monotonic() - self._last_1m_eval_mono) >= 5.0
                    ):
                        await self.evaluate_and_buy_15s_candidates(
                            slot_dt=datetime.now(UTC),
                            log_only=(cad_mode == "15s_log_only"),
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_status = f"error: {type(exc).__name__}"
                    self.logger.warning(
                        "%s_ERROR error_type=%s detail=%s",
                        self.provider,
                        type(exc).__name__,
                        exc,
                    )
                    await asyncio.sleep(2.0)
        finally:
            for mon_task in list(self._active_limit_monitors.values()):
                if not mon_task.done():
                    mon_task.cancel()
            self._active_limit_monitors.clear()


class SqqqBuyer(OptionBuyer):
    """Automated SQQQ option buyer inheriting [option_buyer] rules with two exceptions:

    1. Evaluates & purchases only [sqqq_buyer] purchase_symbol (default SQQQ).
    2. Unconditionally enforces [sqqq_buyer] tracking_symbol (default QQQ) strictly
       negative vs. previous close (inverse of nasdaq_must_be_positive), and ignores
       [general] nasdaq_must_be_above_open.
    """

    def __init__(
        self,
        keys,
        coordinator,
        client=None,
        option_chain_client=None,
        option_data_client=None,
        *,
        provider="SQQQ_BUYER",
    ):
        super().__init__(
            keys,
            coordinator,
            client=client,
            option_chain_client=option_chain_client,
            option_data_client=option_data_client,
            provider=provider,
        )

    def _is_run_enabled(self) -> bool:
        return bool(getattr(_cfg, "SQQQ_BUY_ENABLED", True))

    def _get_eval_symbols(self) -> list[str]:
        if not self._is_run_enabled():
            return []
        sym = (
            str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
            .strip()
            .upper()
        )
        return [sym] if sym else []

    def _get_tracking_tracker(self):
        return getattr(self.coordinator, "sqqq_tracker", None) or getattr(
            self.coordinator, "nasdaq_tracker", None
        )

    def _get_tracking_symbol(self) -> str:
        return (
            str(
                getattr(_cfg, "SQQQ_BUY_TRACKING_SYMBOL", "QQQ")
                or _cfg.NASDAQ_SYMBOL
                or "QQQ"
            )
            .strip()
            .upper()
            or "QQQ"
        )

    def _should_refresh_tracking_sync(self) -> bool:
        return True

    def _evaluate_tracking_market_gates(self, nq_tracker):
        """Enforce tracking_symbol < prev_close unconditionally; ignore nasdaq_must_be_above_open."""
        trk_sym = self._get_tracking_symbol()
        if nq_tracker is None:
            return (
                False,
                "sqqq_tracking_not_negative",
                f"sqqq_tracking_not_negative({trk_sym}_tracker_unavailable)",
                {"symbol": trk_sym},
            )
        ok, reason, snap = nq_tracker.evaluate_negative_buy_gate()
        if not ok:
            return False, "sqqq_tracking_not_negative", reason, snap
        return True, None, None, None

    def _owns_underlying_order(self, underlying: str) -> bool:
        sqqq_sym = (
            str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
            .strip()
            .upper()
        )
        return bool(sqqq_sym and str(underlying or "").strip().upper() == sqqq_sym)

    def _run_start_extra_fields(self) -> str:
        return f" tracking_symbol={self._get_tracking_symbol()} purchase_symbol={','.join(self._get_eval_symbols()) or 'SQQQ'}"


# RsiOptionChainCollector lives in lib/multistream/execution/chain_collector.py
# (re-exported above for backward compatibility).

# Backwards-compatible alias for external scripts importing legacy class name
AlpacaOptionBuyer = OptionBuyer

