#!/usr/bin/env python3
"""Standalone Option Strike Winner Analyzer (findthewinners.py).

Thin CLI entry point and backward-compatible facade for ``lib.findthewinners``.

Uses the strike analyzer logic shared with ``lib.multistream`` (without
requiring the ``[feature_toggles] strike_analyzer_enabled`` toggle or any
running web server/UI) to evaluate candidate option strikes (-2 ITM to +4 OTM)
from option buy time through the end of the NYSE trading session.

Outputs a nicely formatted report file to disk and prints summaries at the end
of execution:
1. A winning-contract-only summary per symbol with detailed reasons explaining
   why each contract won (Buy Time vs End of Session).
2. An overall strategy summary across all signals and symbols answering:
   - Did we buy the correct contract?
   - What is the optimal duration to hold before selling?
3. Non-hindsight entry & ex-ante rule diagnostics.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from lib.findthewinners import (  # noqa: E402
    CLOSE_TIME,
    HOLD_DURATION_BUCKETS,
    MARKET_TZ,
    MINUTE,
    OPEN_TIME,
    OPTION_CONTRACT_SYMBOL_RE,
    UTC,
    _CHAIN_TZ_ABBR_MAP,
    _OPTIONCHAIN_BUY_RE,
    _OPTIONCHAIN_SELL_RE,
    _OPTION_KV_KEY_RE,
    _OPTION_LOG_HEADER_RE,
    _STRIKE_RANK_LABELS,
    _TIMEZONE_ALIASES,
    _avg_or_none,
    _cand_return_at_horizon,
    _compute_entry_diagnostics,
    _compute_overall_strategy_summary,
    _fetch_option_bars_alpaca,
    _fetch_option_bars_tastytrade,
    _fmt_dollars,
    _fmt_opt,
    _fmt_pct,
    _infer_spot_from_chain_snapshot,
    _load_minute_summary_kinematics_index,
    _lookup_bar_carry_forward,
    _lookup_bar_near,
    _lookup_session_end_bar,
    _median_or_none,
    _opt_parse_utc,
    _opt_safe_float,
    _parse_chain_tz_stamp,
    _parse_occ_contract,
    _parse_option_log_timestamp,
    _parse_optionchain_file_meta,
    _pick_ex_ante_candidate,
    _quantile_or_none,
    _read_logged_trades,
    _resolve_default_paths,
    _resolve_display_timezone,
    _strip_ini_value,
    _summarize_peak_timing,
    _summarize_rule_outcomes,
    _to_dxlink_option_symbol,
    _to_dxlink_option_symbol_standalone,
    analyze_session_winners,
    as_utc,
    format_entry_diagnostics,
    format_full_report,
    format_overall_strategy_summary,
    format_winners_only_summary,
    load_standalone_config,
    main,
    minute_utc,
    parse_args,
    session_bounds,
    session_bounds_for_dt,
)

__all__ = [
    "CLOSE_TIME",
    "HOLD_DURATION_BUCKETS",
    "MARKET_TZ",
    "MINUTE",
    "OPEN_TIME",
    "OPTION_CONTRACT_SYMBOL_RE",
    "UTC",
    "_CHAIN_TZ_ABBR_MAP",
    "_OPTIONCHAIN_BUY_RE",
    "_OPTIONCHAIN_SELL_RE",
    "_OPTION_KV_KEY_RE",
    "_OPTION_LOG_HEADER_RE",
    "_STRIKE_RANK_LABELS",
    "_TIMEZONE_ALIASES",
    "_avg_or_none",
    "_cand_return_at_horizon",
    "_compute_entry_diagnostics",
    "_compute_overall_strategy_summary",
    "_fetch_option_bars_alpaca",
    "_fetch_option_bars_tastytrade",
    "_fmt_dollars",
    "_fmt_opt",
    "_fmt_pct",
    "_infer_spot_from_chain_snapshot",
    "_load_minute_summary_kinematics_index",
    "_lookup_bar_carry_forward",
    "_lookup_bar_near",
    "_lookup_session_end_bar",
    "_median_or_none",
    "_opt_parse_utc",
    "_opt_safe_float",
    "_parse_chain_tz_stamp",
    "_parse_occ_contract",
    "_parse_option_log_timestamp",
    "_parse_optionchain_file_meta",
    "_pick_ex_ante_candidate",
    "_quantile_or_none",
    "_read_logged_trades",
    "_resolve_default_paths",
    "_resolve_display_timezone",
    "_strip_ini_value",
    "_summarize_peak_timing",
    "_summarize_rule_outcomes",
    "_to_dxlink_option_symbol",
    "_to_dxlink_option_symbol_standalone",
    "analyze_session_winners",
    "as_utc",
    "format_entry_diagnostics",
    "format_full_report",
    "format_overall_strategy_summary",
    "format_winners_only_summary",
    "load_standalone_config",
    "main",
    "minute_utc",
    "parse_args",
    "session_bounds",
    "session_bounds_for_dt",
]

if __name__ == "__main__":
    sys.exit(main())
