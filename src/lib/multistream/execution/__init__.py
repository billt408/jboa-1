"""Execution layer package for multiStreamRSI (Step 8).

Exports position monitoring, dynamic exit rule evaluation, ex-ante option
contract selection, option buying, option chain collection, and option selling.
"""

from lib.multistream.execution.buyer import (
    AlpacaOptionBuyer,
    OptionBuyer,
    RsiOptionChainCollector,
    SqqqBuyer,
    _compute_order_total,
    _extract_analysis_metrics,
    _extract_rsi_30d_metric,
    _fmt_log_price,
    _fmt_log_total,
    _is_no_quote_market_rejection,
    set_buyer_runtime,
)
from lib.multistream.execution.position_monitor import (
    AlpacaPositionMonitor,
    PositionMonitor,
    _assign_chain_otm_ranks,
    _calculate_budget_scaled_qty,
    _compute_max_single_contract_budget,
    _evaluate_dynamic_contract_rules,
    _extract_account_field_num,
    _fetch_alpaca_portfolio_history,
    _format_rsi_unavailable_reason,
    _has_complete_kinematics,
    _has_finite_field,
    _kinematics_entry_rank,
    _replay_dynamic_exit_rules_timeline,
    _select_best_kinematics_entry,
    _select_ex_ante_option_contract,
    extract_account_snapshot,
    set_position_monitor_runtime,
)
from lib.multistream.execution.seller import (
    AlpacaOptionSeller,
    OptionSeller,
    set_seller_runtime,
)


def set_execution_runtime(*, logger_factory=None, provider_registry=None) -> None:
    """Wire runtime callbacks from multiStreamRSI.py into all execution modules."""
    set_position_monitor_runtime(logger_factory=logger_factory)
    set_buyer_runtime(
        logger_factory=logger_factory,
        provider_registry=provider_registry,
    )
    set_seller_runtime(logger_factory=logger_factory)


__all__ = [
    "AlpacaOptionBuyer",
    "AlpacaOptionSeller",
    "AlpacaPositionMonitor",
    "OptionBuyer",
    "OptionSeller",
    "PositionMonitor",
    "RsiOptionChainCollector",
    "SqqqBuyer",
    "_assign_chain_otm_ranks",
    "_calculate_budget_scaled_qty",
    "_compute_max_single_contract_budget",
    "_compute_order_total",
    "_evaluate_dynamic_contract_rules",
    "_extract_account_field_num",
    "_extract_analysis_metrics",
    "_extract_rsi_30d_metric",
    "_fetch_alpaca_portfolio_history",
    "_fmt_log_price",
    "_fmt_log_total",
    "_format_rsi_unavailable_reason",
    "_has_complete_kinematics",
    "_has_finite_field",
    "_is_no_quote_market_rejection",
    "_kinematics_entry_rank",
    "_replay_dynamic_exit_rules_timeline",
    "_select_best_kinematics_entry",
    "_select_ex_ante_option_contract",
    "extract_account_snapshot",
    "set_buyer_runtime",
    "set_execution_runtime",
    "set_position_monitor_runtime",
    "set_seller_runtime",
]
