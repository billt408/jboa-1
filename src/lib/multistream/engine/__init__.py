"""Async streaming engine: MinuteCoordinator, ProviderRouter, and TradingviewProvider."""

from lib.multistream.engine.coordinator import (
    MinuteCoordinator,
    set_coordinator_runtime,
)
from lib.multistream.engine.providers import (
    FatalProviderError,
    ProviderRouter,
    TradingviewProvider,
    _normalize_tv_timeframe,
    _parse_tv_bar_start,
    _validate_tradingview_item,
    request_json,
    sanitize_provider_event,
    set_providers_runtime,
    validate_tradingview_payload,
)


def set_engine_runtime(
    *,
    run_id=None,
    logger_factory=None,
    summary_logger_factory=None,
    contract_details_extractor=None,
) -> None:
    """Register runtime logging and callback hooks for the streaming engine."""
    set_coordinator_runtime(
        run_id=run_id,
        summary_logger_factory=summary_logger_factory,
    )
    set_providers_runtime(
        logger_factory=logger_factory,
        contract_details_extractor=contract_details_extractor,
    )


__all__ = [
    "FatalProviderError",
    "MinuteCoordinator",
    "ProviderRouter",
    "TradingviewProvider",
    "_normalize_tv_timeframe",
    "_parse_tv_bar_start",
    "_validate_tradingview_item",
    "request_json",
    "sanitize_provider_event",
    "set_coordinator_runtime",
    "set_engine_runtime",
    "set_providers_runtime",
    "validate_tradingview_payload",
]
