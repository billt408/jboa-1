"""Command-line interface entry point for findthewinners."""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path

from lib.findthewinners.analyzer import analyze_session_winners
from lib.findthewinners.common import UTC, _resolve_display_timezone
from lib.findthewinners.config import _resolve_default_paths, load_standalone_config
from lib.findthewinners.reporting import (
    format_entry_diagnostics,
    format_full_report,
    format_overall_strategy_summary,
    format_winners_only_summary,
)

__all__ = ["main", "parse_args"]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Standalone option strike analyzer comparing option buy time vs end of "
            "session across -2 ITM to +4 OTM strikes, writing a formatted report file "
            "and a winning-contract-only summary per symbol."
        )
    )
    parser.add_argument(
        "--logs-dir",
        default=None,
        help="Path to logs directory containing optionchains/ and minute-summary-*.jsonl (default: ./logs)",
    )
    parser.add_argument(
        "--ini",
        default=None,
        help="Path to parms.ini for Alpaca credentials and display timezone (default: ./lib/parms.ini)",
    )
    parser.add_argument(
        "--output",
        "-o",
        default=None,
        help="Output report file path (default: <logs-dir>/strike_analysis/winners_<timestamp>.txt)",
    )
    parser.add_argument(
        "--symbol",
        default="",
        help="Optional underlying symbol filter (e.g. AAPL, NVDA)",
    )
    parser.add_argument(
        "--date",
        default="",
        help="Optional trading date filter YYYY-MM-DD",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of most-recent BUY signals to analyze",
    )
    parser.add_argument(
        "--include-dry-run",
        action="store_true",
        help="Include OPTION_BUY_DRY_RUN / OPTION_SELL_DRY_RUN log records when matching trades",
    )
    parser.add_argument(
        "--executed-only",
        action="store_true",
        help="Only analyze BUY signals that match an actual executed buy in option_buyer/*.log",
    )
    parser.add_argument(
        "--no-alpaca",
        "--no-bars",
        dest="no_alpaca",
        action="store_true",
        help="Skip remote option bar requests (use only local snapshots/sell chains)",
    )
    parser.add_argument(
        "--quiet",
        "-q",
        action="store_true",
        help="Suppress displaying individual input filenames as they are loaded",
    )
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    show_input_files = not args.quiet
    log_root, ini_path = _resolve_default_paths(args.logs_dir, args.ini)
    cfg = load_standalone_config(ini_path, show_input_files=show_input_files)
    display_tz, _ = _resolve_display_timezone(cfg["display_timezone"])
    run_at = datetime.now(UTC)
    tz_label = run_at.astimezone(display_tz).tzname() or cfg["display_timezone"]

    api_key = "" if args.no_alpaca else cfg["alpaca_key"]
    api_secret = "" if args.no_alpaca else cfg["alpaca_secret"]
    tt_secret = "" if args.no_alpaca else cfg["tastytrade_prod_client_secret"]
    tt_refresh = "" if args.no_alpaca else cfg["tastytrade_prod_refresh_token"]
    tt_cid = "" if args.no_alpaca else cfg["tastytrade_prod_client_id"]
    bar_prov = "" if args.no_alpaca else cfg["option_chain_provider"]

    analysis = analyze_session_winners(
        log_root=log_root,
        display_tz=display_tz,
        api_key=api_key,
        api_secret=api_secret,
        symbol_filter=args.symbol,
        date_filter=args.date,
        limit=args.limit,
        include_dry_run=args.include_dry_run,
        executed_only=args.executed_only,
        now_utc=run_at,
        show_input_files=show_input_files,
        bar_provider=bar_prov,
        tastytrade_client_secret=tt_secret,
        tastytrade_refresh_token=tt_refresh,
        tastytrade_client_id=tt_cid,
        tastytrade_prod_base_url=cfg["tastytrade_prod_base_url"],
    )

    if args.output:
        out_path = Path(args.output).expanduser().resolve()
    else:
        stamp = run_at.astimezone(display_tz).strftime("%Y%m%d-%H%M%S")
        out_path = log_root / "strike_analysis" / f"winners_{stamp}.txt"

    out_path.parent.mkdir(parents=True, exist_ok=True)
    report_text = format_full_report(analysis, display_tz, tz_label, run_at)
    out_path.write_text(report_text, encoding="utf-8")

    if show_input_files:
        print()
    print(f"Report written to: {out_path}")
    print()
    print(format_winners_only_summary(analysis, display_tz, tz_label))
    print()
    print(format_overall_strategy_summary(analysis, display_tz, tz_label))
    diag_txt = format_entry_diagnostics(analysis, display_tz, tz_label)
    if diag_txt:
        print()
        print(diag_txt)
    return 0
