"""Always-on, rate-limit-safe RSI option-chain collector.

Extracted from ``lib/multistream/execution/buyer.py`` with zero changes to
provider priority selection, cooldowns, pacing, HTTP 429 backoff, or disk
payload logging.
"""

import asyncio
import json
import logging
import time
from datetime import datetime
from uuid import uuid4

from lib.getOptionsContracts import get_pruned_option_chain
from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    TastytradeClient,
    _extract_option_chain_error_message,
    _unpack_pruned_option_chain_result,
    build_option_chain_client,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.config import _provider_priority_order
from lib.multistream.execution.position_monitor import _select_best_kinematics_entry
from lib.multistream.indicators import rsi_signal
from lib.multistream.time_utils import (
    UTC,
    as_display_tz,
    display_tz_abbr,
    minute_utc,
)
from lib.multistream.trackers import _hist_minute_utc

__all__ = [
    "RsiOptionChainCollector",
    "set_chain_collector_runtime",
]

_LOGGER_FACTORY = None


def set_chain_collector_runtime(*, logger_factory=None) -> None:
    """Register runtime logger factory injected from multiStreamRSI.py."""
    global _LOGGER_FACTORY
    if logger_factory is not None:
        _LOGGER_FACTORY = logger_factory


def _create_logger(name: str, suffix: str = ""):
    if callable(_LOGGER_FACTORY):
        return _LOGGER_FACTORY(name, suffix)
    return logging.getLogger(f"rsi.{name}{suffix}")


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
        from lib.multistream.execution.buyer import OptionBuyer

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
                    async def _do_fetch_chain():
                        if chain_prov == "tastytrade":
                            if not isinstance(self.option_client, TastytradeClient):
                                raise RuntimeError(
                                    "optionchainprovider=tastytrade requires a TastytradeClient (no fallbacks)"
                                )
                            return await asyncio.to_thread(
                                get_pruned_option_chain_tastytrade,
                                symbol,
                                self.option_client,
                                right="CALL",
                                spot_hint=entry.get("close"),
                                include_greeks=_cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                                prefer_spot_hint=True,
                                return_dict=True,
                            )
                        return await asyncio.to_thread(
                            get_pruned_option_chain,
                            symbol,
                            self.credentials["alpaca_key"],
                            self.credentials["alpaca_secret"],
                            self.option_client,
                            spot_hint=entry.get("close"),
                            max_strikes=_cfg.OPTION_CHAIN_MAX_STRIKES,
                            return_dict=True,
                        )

                    raw_chain_res = await self.coordinator.coalesce_option_chain_fetch(
                        symbol, "CALL", _do_fetch_chain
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

                parsed_sym, _, _ = OptionBuyer._extract_contract_details(
                    contract, clean_payload
                )
                if contract is not None and parsed_sym:
                    # Publish to coordinator memory immediately so OptionBuyer can use it without waiting on disk I/O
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

                async def _write_and_log_chain(
                    _prov=provider,
                    _cprov=chain_prov,
                    _sym=symbol,
                    _rsi=rsi,
                    _sig=signal,
                    _lbl=label,
                    _evt=event_time,
                    _payload=clean_payload,
                    _contract=contract,
                    _psym=parsed_sym,
                ):
                    try:
                        path = await asyncio.to_thread(
                            self.write_option_chain_payload,
                            _prov,
                            _sym,
                            _rsi,
                            _sig,
                            _evt,
                            _payload,
                        )
                    except Exception as exc:
                        self._stats["errors"] += 1
                        self.logger.error(
                            "OPTION_CHAIN_WRITE_FAILED provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                            _prov,
                            _lbl,
                            _sym,
                            _rsi,
                            type(exc).__name__,
                            exc,
                        )
                        return
                    if _contract is None or not _psym:
                        err_detail = (
                            _extract_option_chain_error_message(_contract, _payload)
                            or "empty_chain"
                        )
                        self.logger.warning(
                            "OPTION_CHAIN_NO_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f detail=%s file=%s",
                            _prov,
                            _cprov,
                            _lbl,
                            _sym,
                            _rsi,
                            err_detail,
                            path.name,
                        )
                    else:
                        self.logger.info(
                            "OPTION_CHAIN_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f contract=%s file=%s",
                            _prov,
                            _cprov,
                            _lbl,
                            _sym,
                            _rsi,
                            _psym,
                            path.name,
                        )

                asyncio.create_task(_write_and_log_chain())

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
