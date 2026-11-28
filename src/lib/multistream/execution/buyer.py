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
from lib.multistream.trackers import _hist_minute_utc

__all__ = [
    "AlpacaOptionBuyer",
    "OptionBuyer",
    "RsiOptionChainCollector",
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


def set_buyer_runtime(*, logger_factory=None, provider_registry=None) -> None:
    """Register runtime logger factory and provider registry from multiStreamRSI.py."""
    global _LOGGER_FACTORY, _PROVIDER_REGISTRY
    if logger_factory is not None:
        _LOGGER_FACTORY = logger_factory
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
    ):
        self.provider = "OPTION_BUYER"
        self.credentials = dict(keys or {})
        self.coordinator = coordinator
        self.transaction_provider = (
            str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
        )
        self.option_chain_provider = (
            str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        )
        self.logger = _create_logger("OPTION_BUYER", self.transaction_provider.upper())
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
        self.last_order_utc = None
        self.last_order_contract = None
        self.last_order_symbol = None
        self.last_order_reason = None
        self.last_error_detail = None
        self.orders_submitted = 0
        self.dry_run_orders = 0
        self.last_buy_by_symbol = {}
        self.attempted_minutes = set()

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

    def _log_buy_analysis(
        self,
        minute_key,
        symbol,
        provider,
        entry,
        decision,
        reason,
        contract_symbol=None,
    ):
        rsi_s, v_s, a_s, pdelta_s = _extract_analysis_metrics(entry)
        rsi_30d_s = _extract_rsi_30d_metric(entry)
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
            reason,
            contract_symbol or "n/a",
        )

    def _submit_option_order(
        self, contract_symbol, qty, limit_price=None, force_limit=False
    ):
        """Place the option BUY order on configured TradingClient / TastytradeClient (blocking)."""
        use_limit = (_cfg.OPTION_BUY_ORDER_TYPE == "limit" or force_limit) and (
            limit_price is not None and limit_price > 0
        )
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
            / f"optionchain-OPTION_BUYER-{self.option_chain_provider.upper()}-{safe}-{signal.upper()}-rsi{rsi_tag}-{stamp}-{uuid4().hex[:6]}.json"
        )
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    async def evaluate_and_buy(self, target_minute=None):
        """Evaluate all configured symbols on the 1-minute boundary and submit
        qualifying option orders using contracts returned by optionchainprovider."""
        now = datetime.now(UTC)
        if isinstance(target_minute, datetime):
            minute_key = format_display_iso(target_minute)
        elif isinstance(target_minute, str) and target_minute.strip():
            try:
                minute_key = format_display_iso(target_minute)
            except Exception:
                minute_key = str(target_minute)
        else:
            minute_key = format_display_iso(now.replace(second=0, microsecond=0))
        self.last_eval_minute_utc = now.isoformat()
        self.last_status = "evaluating"

        # Ensure NASDAQ day-open & current-minute price are refreshed before evaluating buys
        nq_tracker = getattr(self.coordinator, "nasdaq_tracker", None)
        if nq_tracker is not None:
            try:
                await nq_tracker.refresh_for_minute(target_minute)
            except Exception as exc:
                self.logger.warning(
                    "OPTION_BUY_NASDAQ_REFRESH_ERROR symbol=%s error_type=%s detail=%s",
                    getattr(nq_tracker, "symbol", _cfg.NASDAQ_SYMBOL),
                    type(exc).__name__,
                    exc,
                )

        if len(self.attempted_minutes) > 1000:
            self.attempted_minutes.clear()

        positions_loaded = False
        loaded_positions = []
        open_contracts = set()
        open_underlyings = set()
        open_option_count = 0
        buys_this_cycle = 0
        spent_this_cycle = 0.0
        account_snapshot_cache = None
        account_snapshot_loaded = False

        async def ensure_open_positions():
            nonlocal positions_loaded, loaded_positions, open_contracts, open_underlyings, open_option_count
            if positions_loaded:
                return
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
                acct_obj = await asyncio.to_thread(self.client.get_account)
                account_snapshot_cache = extract_account_snapshot(
                    acct_obj,
                    positions=loaded_positions,
                    provider=self.transaction_provider,
                    coordinator=self.coordinator,
                    now_utc=now,
                )
            account_snapshot_loaded = True
            return account_snapshot_cache

        cap_logged = False
        for symbol in self.coordinator.symbols:
            if (
                _cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE > 0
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
                provider, entry = self._select_kinematics_entry(symbol)
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"max_buys_per_minute_reached({buys_this_cycle}/{_cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE})",
                )
                continue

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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reason,
                )
                continue

            self.attempted_minutes.add(dedup_key)

            # Ex-ante gate: NASDAQ must be positive vs. previous trading day's close
            if _cfg.NASDAQ_MUST_BE_POSITIVE:
                if nq_tracker is not None:
                    nq_ok, nq_reason, nq_snap = nq_tracker.evaluate_buy_gate()
                else:
                    nq_ok, nq_reason, nq_snap = (
                        False,
                        f"nasdaq_down({_cfg.NASDAQ_SYMBOL}_tracker_unavailable)",
                        {"symbol": _cfg.NASDAQ_SYMBOL},
                    )
                if not nq_ok:
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        nq_reason,
                    )
                    self.logger.info(
                        "OPTION_BUY_SKIPPED symbol=%s reason=nasdaq_down detail=%s "
                        "nasdaq_symbol=%s prev_close=%s current=%s diff=%s minute=%s",
                        symbol,
                        nq_reason,
                        nq_snap.get("symbol", _cfg.NASDAQ_SYMBOL),
                        nq_snap.get("prev_close") if nq_snap.get("prev_close") is not None else nq_snap.get("open_price"),
                        nq_snap.get("current_price"),
                        nq_snap.get("diff"),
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
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        r30_reason,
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
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        r30_reason,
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "cooldown_active",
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"positions_check_failed({type(exc).__name__})",
                )
                self.logger.warning(
                    "OPTION_BUY_POSITIONS_CHECK_FAILED symbol=%s error_type=%s detail=%s",
                    symbol,
                    type(exc).__name__,
                    exc,
                )
                continue

            if open_option_count >= _cfg.OPTION_BUY_MAX_OPEN_CONTRACTS:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"max_open_contracts({open_option_count}/{_cfg.OPTION_BUY_MAX_OPEN_CONTRACTS})",
                )
                self.logger.info(
                    "OPTION_BUY_SKIPPED symbol=%s reason=max_open_contracts count=%d limit=%d",
                    symbol,
                    open_option_count,
                    _cfg.OPTION_BUY_MAX_OPEN_CONTRACTS,
                )
                continue

            if not _cfg.OPTION_BUY_ALLOW_DUPLICATE_UNDERLYING and symbol in open_underlyings:
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "underlying_option_already_held",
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
                chain_prov = str(self.option_chain_provider or "alpaca").strip().lower()
                if chain_prov == "tastytrade":
                    tt_chain_client = (
                        self.option_chain_client
                        if isinstance(self.option_chain_client, TastytradeClient)
                        else _build_tastytrade_quote_client(self.credentials)
                    )
                    if tt_chain_client is None:
                        self._log_buy_analysis(
                            minute_key,
                            symbol,
                            provider,
                            entry,
                            "REJECTED",
                            "missing_tastytrade_prod_credentials",
                        )
                        self.logger.warning(
                            "OPTION_BUY_SKIPPED provider=tastytrade symbol=%s reason=missing_tastytrade_prod_credentials",
                            symbol,
                        )
                        continue
                elif not self.credentials.get("alpaca_key") or not self.credentials.get(
                    "alpaca_secret"
                ):
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        "missing_alpaca_credentials",
                    )
                    self.logger.warning(
                        "OPTION_BUY_SKIPPED provider=alpaca symbol=%s reason=missing_alpaca_credentials",
                        symbol,
                    )
                    continue
                try:
                    if chain_prov == "tastytrade":
                        raw_chain_res = await asyncio.to_thread(
                            get_pruned_option_chain_tastytrade,
                            symbol,
                            tt_chain_client,
                            right=desired_right,
                            spot_hint=entry.get("close"),
                            include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                            prefer_spot_hint=False,
                        )
                    else:
                        try:
                            _alp_sig_params = inspect.signature(
                                get_pruned_option_chain
                            ).parameters
                        except (TypeError, ValueError):
                            _alp_sig_params = {}
                        _alp_kwargs = {}
                        if "option_type" in _alp_sig_params:
                            _alp_kwargs["option_type"] = str(
                                desired_right or "CALL"
                            ).strip().lower()
                        raw_chain_res = await asyncio.to_thread(
                            get_pruned_option_chain,
                            symbol,
                            self.credentials["alpaca_key"],
                            self.credentials["alpaca_secret"],
                            self.option_chain_client,
                            **_alp_kwargs,
                        )
                    contract, clean_payload = _unpack_pruned_option_chain_result(
                        raw_chain_res
                    )
                    signal_label = "buy"
                    parsed_sym, _, _ = self._extract_contract_details(
                        contract, clean_payload, desired_right=desired_right
                    )
                    src_tag = f"{chain_prov.upper()}_OPTION_BUYER"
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
                    await asyncio.to_thread(
                        self._write_fallback_option_chain,
                        symbol,
                        entry.get("rsi"),
                        signal_label,
                        clean_payload,
                    )
                except Exception as exc:
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        f"option_chain_failed({type(exc).__name__}:{str(exc)[:100]})",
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_reason,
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
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        reject_reason,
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_reason,
                )
                self.logger.warning(
                    "OPTION_BUY_SKIPPED symbol=%s reason=%s raw_contract=%s",
                    symbol,
                    reject_reason,
                    contract,
                )
                continue

            if _cfg.OPTIONS_ONLY and not _is_option_contract_symbol(contract_symbol):
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"options_only_non_option_contract(contract={contract_symbol})",
                    contract_symbol=contract_symbol,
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"right_mismatch(expected={desired_right},got={inferred_right})",
                    contract_symbol=contract_symbol,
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    "contract_already_held",
                    contract_symbol=contract_symbol,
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
            if contract_bid is None or contract_ask is None:
                live_bid, live_ask = await asyncio.to_thread(
                    self._fetch_option_quote, contract_symbol
                )
                if contract_bid is None and live_bid is not None and live_bid > 0:
                    contract_bid = live_bid
                if contract_ask is None and live_ask is not None and live_ask > 0:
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
                    self._log_buy_analysis(
                        minute_key,
                        symbol,
                        provider,
                        entry,
                        "REJECTED",
                        f"spread_too_wide({spread_pct:.2f}%>{_cfg.OPTION_BUY_MAX_SPREAD_PCT:.2f}%)",
                        contract_symbol=contract_symbol,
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    f"missing_quote_for_spread_check(bid={contract_bid},ask={contract_ask})",
                    contract_symbol=contract_symbol,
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
                    "REJECTED",
                    reject_detail,
                    contract_symbol=contract_symbol,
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
                )
                self.logger.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s provider=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s limit_price=%s total_purchase=%s "
                    "right=%s contract_source=%s trigger=%s p_hat=%s rsi=%s",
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
                )
                logging.info(
                    "OPTION_BUY_DRY_RUN tx_provider=%s dry_mode=%s symbol=%s contract=%s qty=%d order_type=%s "
                    "bid=%s ask=%s total_purchase=%s trigger=%s",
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
                self._log_buy_analysis(
                    minute_key,
                    symbol,
                    provider,
                    entry,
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
                )
                logging.info(
                    "OPTION_BUY_SUBMITTED order_id=%s symbol=%s contract=%s qty=%d "
                    "order_type=%s bid=%s ask=%s total_purchase=%s trigger=%s",
                    order_id,
                    symbol,
                    contract_symbol,
                    order_qty,
                    eff_buy_order_type,
                    _fmt_log_price(contract_bid),
                    _fmt_log_price(contract_ask),
                    _fmt_log_total(actual_total_purchase),
                    reason,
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
                )
                self.logger.error(
                    "OPTION_BUY_FAILED provider=%s symbol=%s contract=%s error_type=%s detail=%s",
                    provider or "none",
                    symbol,
                    contract_symbol,
                    type(exc).__name__,
                    exc,
                )

        if not str(self.last_status).startswith("order_error"):
            self.last_status = (
                "watching_dry_run" if _cfg.OPTION_BUY_DRY_RUN else "watching_live"
            )

    async def run(self):
        self.coordinator.attach_event_loop(asyncio.get_running_loop())
        if not _cfg.OPTION_BUY_ENABLED:
            self.last_status = "disabled"
            self.logger.info("OPTION_BUYER_DISABLED reason=OPTION_BUY_ENABLED=false")
            return
        if self.client is None:
            self.last_status = "disabled"
            self.logger.warning(
                "OPTION_BUYER_DISABLED provider=%s reason=missing_credentials",
                self.transaction_provider,
            )
            return

        self.last_status = "watching_dry_run" if _cfg.OPTION_BUY_DRY_RUN else "watching_live"
        self.logger.info(
            "OPTION_BUYER_START mode=%s options_only=%s entry_mode=%s sel_mode=%s win_et=%s..%s rsi_low<=%.2f lookback=%dm bounce_rsi<=%.2f qty=%d order_type=%s aggr=%.2f "
            "max_spread=%.2f%% pos_vel=%s max_per_min=%d cooldown_min=%d max_open=%d allowed=%s",
            self.mode,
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
            _cfg.OPTION_BUY_MAX_SPREAD_PCT,
            _cfg.OPTION_BUY_REQUIRE_POSITIVE_VELOCITY,
            _cfg.OPTION_BUY_MAX_BUYS_PER_MINUTE,
            _cfg.OPTION_BUY_COOLDOWN_MINUTES,
            _cfg.OPTION_BUY_MAX_OPEN_CONTRACTS,
            sorted(_cfg.OPTION_BUY_ALLOWED_FORECASTS),
        )
        wake_event = self.coordinator.subscribe_minute_finalized()
        last_processed_minute = self.coordinator.last_finalized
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
                    await self.evaluate_and_buy(cur_finalized)
                    last_processed_minute = cur_finalized
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_status = f"error: {type(exc).__name__}"
                self.logger.warning(
                    "OPTION_BUYER_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
                await asyncio.sleep(2.0)


class RsiOptionChainCollector:
    """Always-on, rate-limit-safe RSI option-chain collector driven by [market_signal_providers] priority.

    Listens for finalized minutes on MinuteCoordinator, selects each symbol's best
    healthy provider according to [market_signal_providers] priority (e.g. TRADINGVIEW first or
    TASTYTRADE first, with automatic failover), and collects pruned option-chain
    snapshots whenever RSI crosses OPTION_CHAIN_RSI_LOW (BUY) or OPTION_CHAIN_RSI_HIGH (SELL).

    Built-in rate-limit safeguards:
      1. Per-(symbol, signal) cooldown aligned with OPTION_BUY_MAX_AGE_SECONDS (default 180s).
      2. Skips redundant fetches when a fresh cached snapshot for the same signal already exists.
      3. Tastytrade eager fetches pass include_greeks=False and prefer_spot_hint=True
         (1 REST call total, 0 extra DXLink WebSocket sessions).
      4. Strictly serialized behind a single asyncio.Lock with gentle inter-call pacing
         and automatic HTTP 429 cooldown backoff.
    """

    def __init__(self, credentials, coordinator, option_client=None):
        self.provider = "OPTION_CHAIN_COLLECTOR"
        self.credentials = dict(credentials or {})
        self.coordinator = coordinator
        self.option_client = (
            option_client
            if option_client is not None
            else build_option_chain_client(self.credentials)
        )
        self.option_chain_lock = asyncio.Lock()
        self.logger = _create_logger("OPTION_CHAIN_COLLECTOR", "_RSI")
        self._last_collected_monotonic = {}
        self._scheduled_keys = set()
        self._rate_limited_until = 0.0
        self._warned_missing_creds = False
        self._stats = {
            "collected": 0,
            "skipped_cooldown": 0,
            "skipped_cached": 0,
            "skipped_rate_limit": 0,
            "errors": 0,
            "last_collected_utc": None,
            "last_symbol": None,
            "last_provider": None,
        }

    def effective_cooldown_seconds(self):
        if _cfg.OPTION_CHAIN_RSI_COOLDOWN_SECONDS > 0:
            return float(_cfg.OPTION_CHAIN_RSI_COOLDOWN_SECONDS)
        return float(max(60, int(_cfg.OPTION_BUY_MAX_AGE_SECONDS)))

    def _credentials_ready(self, chain_prov):
        if chain_prov == "tastytrade":
            has_creds = bool(
                self.credentials.get("tastytrade_prod_client_secret")
                and self.credentials.get("tastytrade_prod_refresh_token")
            )
            return isinstance(self.option_client, TastytradeClient) and (
                has_creds or self.option_client.has_env_credentials("prod")
            )
        return bool(
            self.credentials.get("alpaca_key")
            and self.credentials.get("alpaca_secret")
            and self.option_client is not None
        )

    def _has_fresh_same_signal_cache(self, symbol, signal, max_age_seconds):
        cached = self.coordinator.latest_option_contract(
            symbol, max_age_seconds=max_age_seconds
        )
        if not cached:
            return False
        cached_sig = str(cached.get("signal") or "").strip().lower()
        return cached_sig == str(signal or "").strip().lower()

    def write_option_chain_payload(
        self, provider, symbol, rsi, signal, event_time, clean_payload
    ):
        """Write the full clean payload using the standard optionchain filename format."""
        directory = _cfg.LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in str(symbol))
        prov_tag = "".join(
            c if c.isalnum() or c in "-_" else "_" for c in str(provider or "UNKNOWN").upper()
        )
        try:
            bar_time = as_display_tz(event_time)
        except (TypeError, ValueError):
            bar_time = as_display_tz()
        tz_lbl = "".join(c for c in display_tz_abbr(bar_time) if c.isalnum()) or "TZ"
        stamp = f"{bar_time.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        filename = (
            f"optionchain-{prov_tag}-{safe}-{str(signal).upper()}-rsi{float(rsi):.2f}-"
            f"{stamp}-{uuid4().hex[:6]}.json"
        )
        path = directory / filename
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    async def collect_for_finalized_minute(self, finalized_minute=None):
        """Evaluate all symbols for the finalized minute using [market_signal_providers] priority."""
        target_minute = (
            minute_utc(finalized_minute)
            if finalized_minute is not None
            else self.coordinator.last_finalized
        )
        if target_minute is None:
            return 0
        target_minute = minute_utc(target_minute)
        finalized_iso = target_minute.isoformat()
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()

        if not self._credentials_ready(chain_prov):
            if not self._warned_missing_creds:
                self._warned_missing_creds = True
                self.logger.warning(
                    "OPTION_CHAIN_COLLECTOR_DISABLED chain_provider=%s reason=missing_credentials_or_client",
                    chain_prov,
                )
            return 0

        cooldown_sec = self.effective_cooldown_seconds()
        now_mono = time.monotonic()
        candidates = []

        for symbol in self.coordinator.symbols:
            provider, entry = _select_best_kinematics_entry(self.coordinator, symbol)
            if not provider or not isinstance(entry, dict):
                continue
            entry_min = _hist_minute_utc(entry)
            if entry_min is None or entry_min != target_minute:
                continue
            rsi = entry.get("rsi")
            if rsi is None:
                continue
            signal = rsi_signal(rsi)
            if signal is None:
                continue

            self.logger.info(
                "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
                provider,
                symbol,
                rsi,
                signal.upper(),
            )
            logging.info(
                "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
                provider,
                symbol,
                rsi,
                signal.upper(),
            )

            dedup_key = (symbol, finalized_iso, signal)
            if dedup_key in self._scheduled_keys:
                continue
            if len(self._scheduled_keys) > 1000:
                self._scheduled_keys.clear()
            self._scheduled_keys.add(dedup_key)

            last_ts = self._last_collected_monotonic.get((symbol, signal))
            if last_ts is not None and (now_mono - last_ts) < cooldown_sec:
                self._stats["skipped_cooldown"] += 1
                self.logger.debug(
                    "OPTION_CHAIN_COOLDOWN_SKIP provider=%s symbol=%s signal=%s rsi=%.4f remaining_s=%.1f",
                    provider,
                    symbol,
                    signal.upper(),
                    rsi,
                    cooldown_sec - (now_mono - last_ts),
                )
                continue

            if self._has_fresh_same_signal_cache(symbol, signal, cooldown_sec):
                self._stats["skipped_cached"] += 1
                self.logger.debug(
                    "OPTION_CHAIN_CACHE_SKIP provider=%s symbol=%s signal=%s rsi=%.4f",
                    provider,
                    symbol,
                    signal.upper(),
                    rsi,
                )
                continue

            candidates.append((symbol, provider, entry, signal))

        if not candidates:
            return 0

        collected_count = 0
        async with self.option_chain_lock:
            for idx, (symbol, provider, entry, signal) in enumerate(candidates):
                now_loop = time.monotonic()
                if now_loop < self._rate_limited_until:
                    self._stats["skipped_rate_limit"] += 1
                    self.logger.warning(
                        "OPTION_CHAIN_RATE_LIMIT_SKIP provider=%s symbol=%s signal=%s backoff_remaining_s=%.1f",
                        provider,
                        symbol,
                        signal.upper(),
                        self._rate_limited_until - now_loop,
                    )
                    continue

                # Re-check cache right before network call in case OptionBuyer fetched concurrently
                if self._has_fresh_same_signal_cache(symbol, signal, cooldown_sec):
                    self._stats["skipped_cached"] += 1
                    continue

                rsi = float(entry["rsi"])
                label = signal.upper()
                event_time = entry.get("timestamp") or finalized_iso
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
                            right="CALL",
                            spot_hint=entry.get("close"),
                            include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                            prefer_spot_hint=False,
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
                    self._stats["errors"] += 1
                    err_str = str(exc)
                    if "HTTP 429" in err_str or "429" in err_str:
                        self._rate_limited_until = (
                            time.monotonic() + _cfg.OPTION_CHAIN_429_BACKOFF_SECONDS
                        )
                        self.logger.warning(
                            "OPTION_CHAIN_RATE_LIMITED provider=%s chain_provider=%s symbol=%s backoff_s=%.1f",
                            provider,
                            chain_prov,
                            symbol,
                            _cfg.OPTION_CHAIN_429_BACKOFF_SECONDS,
                        )
                    self.logger.error(
                        "OPTION_CHAIN_FAILED provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                        provider,
                        chain_prov,
                        label,
                        symbol,
                        rsi,
                        type(exc).__name__,
                        exc,
                    )
                    continue

                self._last_collected_monotonic[(symbol, signal)] = time.monotonic()

                try:
                    path = await asyncio.to_thread(
                        self.write_option_chain_payload,
                        provider,
                        symbol,
                        rsi,
                        signal,
                        event_time,
                        clean_payload,
                    )
                except Exception as exc:
                    self._stats["errors"] += 1
                    self.logger.error(
                        "OPTION_CHAIN_WRITE_FAILED provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                        provider,
                        label,
                        symbol,
                        rsi,
                        type(exc).__name__,
                        exc,
                    )
                    continue

                parsed_sym, _, _ = OptionBuyer._extract_contract_details(
                    contract, clean_payload
                )
                if contract is None or not parsed_sym:
                    err_detail = (
                        _extract_option_chain_error_message(contract, clean_payload)
                        or "empty_chain"
                    )
                    self.logger.warning(
                        "OPTION_CHAIN_NO_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f detail=%s file=%s",
                        provider,
                        chain_prov,
                        label,
                        symbol,
                        rsi,
                        err_detail,
                        path.name,
                    )
                else:
                    self.coordinator.record_option_contract(
                        symbol=symbol,
                        contract=contract,
                        signal=signal,
                        event_time=event_time,
                        clean_payload=clean_payload,
                        source=f"{provider}:{chain_prov.upper()}",
                    )
                    self._stats["collected"] += 1
                    self._stats["last_collected_utc"] = datetime.now(UTC).isoformat()
                    self._stats["last_symbol"] = symbol
                    self._stats["last_provider"] = provider
                    collected_count += 1
                    self.logger.info(
                        "OPTION_CHAIN_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f contract=%s file=%s",
                        provider,
                        chain_prov,
                        label,
                        symbol,
                        rsi,
                        parsed_sym,
                        path.name,
                    )

                if _cfg.OPTION_CHAIN_PACING_SECONDS > 0 and idx < len(candidates) - 1:
                    await asyncio.sleep(_cfg.OPTION_CHAIN_PACING_SECONDS)

        return collected_count

    async def run(self):
        minute_event = self.coordinator.subscribe_minute_finalized()
        self.logger.info(
            "OPTION_CHAIN_COLLECTOR_START chain_provider=%s priority=%s cooldown_s=%.0f pacing_s=%.2f include_greeks=%s",
            str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower(),
            ",".join(_provider_priority_order()),
            self.effective_cooldown_seconds(),
            _cfg.OPTION_CHAIN_PACING_SECONDS,
            _cfg.OPTION_CHAIN_INCLUDE_GREEKS,
        )
        while True:
            await minute_event.wait()
            minute_event.clear()
            try:
                await self.collect_for_finalized_minute()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._stats["errors"] += 1
                self.logger.error(
                    "OPTION_CHAIN_COLLECTOR_LOOP_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )


# Backwards-compatible alias for external scripts importing legacy class name
AlpacaOptionBuyer = OptionBuyer
