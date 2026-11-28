"""Broker client implementations and zero-fallback trading/option-chain factories."""

from lib.multistream.brokers.tastytrade import (
    TastytradeClient,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.brokers.alpaca_factory import (
    _build_tastytrade_quote_client,
    _extract_option_chain_error_message,
    _looks_like_single_option_contract,
    _maybe_parse_json_str,
    _unpack_pruned_option_chain_result,
    build_option_chain_client,
    build_trading_client,
    diagnose_trading_client_config,
)

__all__ = [
    "TastytradeClient",
    "get_pruned_option_chain_tastytrade",
    "_build_tastytrade_quote_client",
    "_extract_option_chain_error_message",
    "_looks_like_single_option_contract",
    "_maybe_parse_json_str",
    "_unpack_pruned_option_chain_result",
    "build_option_chain_client",
    "build_trading_client",
    "diagnose_trading_client_config",
]
