"""Text report and terminal summary formatters for findthewinners."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from lib.findthewinners.common import (
    _fmt_dollars,
    _fmt_opt,
    _fmt_pct,
    _opt_parse_utc,
)

__all__ = [
    "format_entry_diagnostics",
    "format_full_report",
    "format_overall_strategy_summary",
    "format_winners_only_summary",
]


def format_overall_strategy_summary(
    analysis: dict, display_tz: ZoneInfo | None = None, tz_label: str = ""
) -> str:
    """Format the overall cross-symbol strategy summary answering:
    1) Did we buy the correct contract?
    2) What is the optimal duration to hold before selling across all data/symbols?
    """
    summary = analysis.get("summary") or {}
    overall = summary.get("overall_strategy") or {}
    cs = overall.get("contract_selection") or {}
    hd = overall.get("hold_duration") or {}

    lines = []
    sep = "=" * 96
    lines.append(sep)
    lines.append(
        "  OVERALL STRATEGY SUMMARY  (Did We Buy the Right Contract & Optimal Hold Duration?)"
    )
    lines.append(sep)
    lines.append(
        f"  Scope : {summary.get('total_signals', 0)} BUY signals across "
        f"{summary.get('unique_symbols', 0)} symbols "
        f"({summary.get('executed_signals', 0)} matched executed trades)"
    )

    if not overall or cs.get("effective_bought_count", 0) == 0:
        lines.append(
            "  No scored BUY signals with option bar/session-end data are available yet "
            "to evaluate contract accuracy or hold durations."
        )
        lines.append(sep)
        return "\n".join(lines)

    # Part A: Did we buy the correct contract?
    lines.append("")
    lines.append("  1. DID WE BUY THE CORRECT CONTRACT?")
    lines.append("  " + "-" * 92)
    lines.append(f"  Verdict : {cs.get('verdict_headline')}")
    for det in cs.get("verdict_details") or []:
        lines.append(f"            {det}")

    lines.append("")
    lines.append(
        f"  {'COHORT / COMPARISON':<38} {'COUNT':>6} {'#1 WINS':>9} {'WIN%':>7} "
        f"{'AVG EOD':>9} {'AVG PNL':>10} {'TOT PNL':>11}"
    )
    lines.append("  " + "-" * 92)

    if cs.get("executed_trades_count", 0) > 0:
        ex_win_txt = (
            f"{cs['executed_was_winner_count']}/{cs['executed_scored_count']}"
            if cs.get("executed_scored_count")
            else "--"
        )
        ex_m_pct = (
            f"{cs['executed_match_rate_pct']:.1f}%"
            if cs.get("executed_match_rate_pct") is not None
            else "--"
        )
        if cs.get("executed_closed_count", 0) > 0:
            lines.append(
                f"  {'Executed Trades (Actual Exit)':<38} {cs['executed_closed_count']:>6} {'--':>9} {'--':>7} "
                f"{_fmt_pct(cs.get('executed_avg_realized_ret_pct'), 2):>9} "
                f"{_fmt_dollars(cs.get('executed_avg_realized_pnl_dollars'), 2):>10} {'--':>11}"
            )
        lines.append(
            f"  {'Executed Contracts (Held to EOD)':<38} {cs['executed_scored_count']:>6} {ex_win_txt:>9} {ex_m_pct:>7} "
            f"{_fmt_pct(cs.get('executed_avg_eod_ret_pct'), 2):>9} "
            f"{_fmt_dollars(cs.get('executed_avg_eod_pnl_dollars'), 2):>10} {'--':>11}"
        )

    eff_cnt = cs.get("effective_bought_count", 0)
    eff_win_txt = f"{cs.get('effective_was_winner_count', 0)}/{eff_cnt}"
    eff_m_pct = (
        f"{cs['effective_match_rate_pct']:.1f}%"
        if cs.get("effective_match_rate_pct") is not None
        else "--"
    )
    lines.append(
        f"  {'All Signals: Bought / +2 OTM Baseline':<38} {eff_cnt:>6} {eff_win_txt:>9} {eff_m_pct:>7} "
        f"{_fmt_pct(cs.get('effective_avg_eod_ret_pct'), 2):>9} "
        f"{_fmt_dollars(cs.get('effective_avg_eod_pnl_dollars'), 2):>10} "
        f"{_fmt_dollars(cs.get('effective_total_eod_pnl_dollars'), 2):>11}"
    )
    lines.append(
        f"  {'All Signals: #1 Optimal Winner Strike':<38} {eff_cnt:>6} {f'{eff_cnt}/{eff_cnt}':>9} {'100.0%':>7} "
        f"{_fmt_pct(cs.get('optimal_winner_avg_eod_ret_pct'), 2):>9} "
        f"{_fmt_dollars(cs.get('optimal_winner_avg_eod_pnl_dollars'), 2):>10} "
        f"{_fmt_dollars(cs.get('optimal_winner_total_eod_pnl_dollars'), 2):>11}"
    )
    lines.append(
        f"  {'Missed Upside (Optimal - Bought)':<38} {eff_cnt:>6} {'--':>9} {'--':>7} "
        f"{_fmt_pct(cs.get('missed_eod_ret_gap_pct'), 2):>9} "
        f"{_fmt_dollars(cs.get('missed_eod_pnl_gap_dollars'), 2):>10} "
        f"{_fmt_dollars(cs.get('missed_eod_total_pnl_gap_dollars'), 2):>11}"
    )

    sym_sc = cs.get("symbol_scored_count", 0)
    if sym_sc > 0:
        lines.append(
            f"  Symbol Match Rate : {cs.get('symbol_bought_was_best_count', 0)}/{sym_sc} symbols "
            f"({cs.get('symbol_match_rate_pct', 0.0):.1f}%) had the bought/+2 OTM contract finish #1 overall."
        )
    if cs.get("effective_positive_eod_rate_pct") is not None:
        lines.append(
            f"  Profitable at EOD : {cs.get('effective_positive_eod_count', 0)}/{eff_cnt} bought/+2 OTM signals "
            f"({cs['effective_positive_eod_rate_pct']:.1f}%) finished green at EOD "
            f"(median {_fmt_pct(cs.get('effective_med_eod_ret_pct'), 2)})."
        )
    w_dist = cs.get("winning_rank_distribution") or []
    if w_dist:
        dist_str = ", ".join(
            f"{d['label']}: {d['wins']} ({d['share_pct']:.0f}%)" for d in w_dist
        )
        lines.append(f"  #1 Winner Ranks   : {dist_str}")

    # Part B: Optimal duration to hold before selling
    lines.append("")
    lines.append("  2. WHAT IS THE OPTIMAL DURATION TO HOLD BEFORE SELLING?")
    lines.append("  " + "-" * 92)
    for rec in hd.get("recommendations") or []:
        lines.append(f"  * {rec}")

    bp = hd.get("bought_peak_timing")
    wp = hd.get("winner_peak_timing")
    if bp or wp:
        lines.append("")
        if bp:
            lines.append(
                f"  Bought/+2 Time-to-Peak : Median {bp['median_minutes']:.0f}m  |  "
                f"Avg {bp['avg_minutes']:.1f}m  |  P25–P75 {bp['p25_minutes']:.0f}m–{bp['p75_minutes']:.0f}m  |  "
                f"Avg Peak {_fmt_pct(bp['avg_peak_ret_pct'], 2)} vs EOD {_fmt_pct(bp['avg_eod_ret_pct'], 2)}"
            )
        if wp:
            lines.append(
                f"  Winner Time-to-Peak    : Median {wp['median_minutes']:.0f}m  |  "
                f"Avg {wp['avg_minutes']:.1f}m  |  P25–P75 {wp['p25_minutes']:.0f}m–{wp['p75_minutes']:.0f}m  |  "
                f"Avg Peak {_fmt_pct(wp['avg_peak_ret_pct'], 2)} vs EOD {_fmt_pct(wp['avg_eod_ret_pct'], 2)}"
            )

    buckets = hd.get("duration_buckets") or []
    opt_b = hd.get("optimal_bought_duration")
    opt_key = opt_b["key"] if opt_b else None
    if buckets:
        lines.append("")
        lines.append(
            f"  {'HOLD DURATION':<15} {'EXACT N/MTM':>11} {'EXACT AVG':>10} {'MTM AVG':>9} "
            f"{'MTM MED':>9} {'WIN%':>7} {'AVG PNL':>10} {'WINNER':>9} {'ALL AVG':>9}"
        )
        lines.append("  " + "-" * 92)
        for b in buckets:
            bs = b["bought"]
            ws = b["winner"]
            al = b["all"]
            if bs["capped_n"] == 0 and al["capped_n"] == 0:
                continue
            star = "*" if (opt_key and b["key"] == opt_key) else " "
            lbl = f"{star}{b['label']}"
            n_txt = (
                f"{bs['exact_n']}/{bs['capped_n']}"
                if bs["exact_n"] != bs["capped_n"]
                else str(bs["capped_n"])
            )
            win_r = (
                f"{bs['capped_win_rate']:.1f}%"
                if bs["capped_win_rate"] is not None
                else "--"
            )
            lines.append(
                f"  {lbl:<15} {n_txt:>11} "
                f"{_fmt_pct(bs['exact_avg_ret'], 2):>10} "
                f"{_fmt_pct(bs['capped_avg_ret'], 2):>9} "
                f"{_fmt_pct(bs['capped_med_ret'], 2):>9} "
                f"{win_r:>7} "
                f"{_fmt_dollars(bs['capped_avg_pnl'], 2):>10} "
                f"{_fmt_pct(ws['capped_avg_ret'], 2):>9} "
                f"{_fmt_pct(al['capped_avg_ret'], 2):>9}"
            )
        lines.append(
            "  (* = optimal hold; EXACT AVG = bars around Xm only; MTM AVG carries last bar<=Xm + late-day EOD)"
        )

    lines.append(sep)
    return "\n".join(lines)


def format_entry_diagnostics(
    analysis: dict, display_tz: ZoneInfo | None = None, tz_label: str = ""
) -> str:
    """Format detailed signal, symbol, spread, delta, RSI, time-of-day, and ex-ante rule diagnostics."""
    summary = analysis.get("summary") or {}
    overall = summary.get("overall_strategy") or {}
    diag = overall.get("diagnostics") or {}
    if not diag:
        return ""

    h_key = diag.get("opt_hold_key", "30m")
    best_lbl = diag.get("best_rank_label", "-1 ITM")
    lines = []
    sep = "=" * 96
    lines.append(sep)
    lines.append(
        f"  SIGNAL & ENTRY DIAGNOSTICS  (Where Gains/Losses Come From | Non-Hindsight Rules @ {h_key} vs EOD)"
    )
    lines.append(sep)

    # A. Live Ex-Ante Rules
    ex_rules = diag.get("ex_ante_rules") or []
    if ex_rules:
        lines.append("")
        lines.append(
            "  A. LIVE EX-ANTE CONTRACT + EXIT RULES (NO HINDSIGHT REQUIRED AT BUY TIME)"
        )
        lines.append("  " + "-" * 92)
        lines.append(
            f"  {'LIVE RULE':<42} {'N':>5} {'WIN%':>7} {'AVG RET':>9} {'MED RET':>9} {'AVG PNL':>10} {'TOT PNL':>11}"
        )
        lines.append("  " + "-" * 92)
        for r in ex_rules:
            wr = f"{r['win_rate']:.1f}%" if r["win_rate"] is not None else "--"
            lines.append(
                f"  {r['label']:<42} {r['n']:>5} {wr:>7} "
                f"{_fmt_pct(r['avg_ret'], 2):>9} "
                f"{_fmt_pct(r['med_ret'], 2):>9} "
                f"{_fmt_dollars(r['avg_pnl'], 2):>10} "
                f"{_fmt_dollars(r['total_pnl'], 2):>11}"
            )

    # B. Per-Symbol Breakdown
    by_sym = diag.get("by_symbol") or []
    if by_sym:
        lines.append("")
        lines.append(
            f"  B. BY SYMBOL (Bought/+2 OTM vs Best Fixed Rank [{best_lbl}] @ {h_key} & EOD)"
        )
        lines.append("  " + "-" * 92)
        lines.append(
            f"  {'SYMBOL':<7} {'N':>4} {'BUY ' + h_key:>9} {'BUY WIN%':>9} {'BUY EOD':>9} "
            f"{best_lbl + ' ' + h_key:>11} {best_lbl + ' EOD':>11} {'BUY ' + h_key + '$':>11} {best_lbl + ' ' + h_key + '$':>13}"
        )
        lines.append("  " + "-" * 94)
        for s in by_sym:
            bo = s["bought_opt"]
            be = s["bought_eod"]
            ko = s["best_opt"]
            ke = s["best_eod"]
            b_wr = f"{bo['win_rate']:.1f}%" if bo["win_rate"] is not None else "--"
            lines.append(
                f"  {s['symbol']:<7} {s['signals']:>4} "
                f"{_fmt_pct(bo['avg_ret'], 2):>9} {b_wr:>9} {_fmt_pct(be['avg_ret'], 2):>9} "
                f"{_fmt_pct(ko['avg_ret'], 2):>11} {_fmt_pct(ke['avg_ret'], 2):>11} "
                f"{_fmt_dollars(bo['total_pnl'], 0):>11} {_fmt_dollars(ko['total_pnl'], 0):>13}"
            )

    # C-E. Event bucket breakdowns
    def _append_group_table(title: str, rows: list[dict]):
        if not rows:
            return
        lines.append("")
        lines.append(f"  {title}")
        lines.append("  " + "-" * 92)
        lines.append(
            f"  {'BUCKET':<26} {'N':>5} {'BUY ' + h_key:>9} {'BUY WIN%':>9} {'BUY EOD':>9} "
            f"{best_lbl + ' ' + h_key:>12} {best_lbl + ' WIN%':>11} {best_lbl + ' EOD':>12}"
        )
        lines.append("  " + "-" * 92)
        for r in rows:
            bo = r["bought_opt"]
            be = r["bought_eod"]
            ko = r["best_opt"]
            ke = r["best_eod"]
            b_wr = f"{bo['win_rate']:.1f}%" if bo["win_rate"] is not None else "--"
            k_wr = f"{ko['win_rate']:.1f}%" if ko["win_rate"] is not None else "--"
            lines.append(
                f"  {r['bucket']:<26} {r['signals']:>5} "
                f"{_fmt_pct(bo['avg_ret'], 2):>9} {b_wr:>9} {_fmt_pct(be['avg_ret'], 2):>9} "
                f"{_fmt_pct(ko['avg_ret'], 2):>12} {k_wr:>11} {_fmt_pct(ke['avg_ret'], 2):>12}"
            )

    _append_group_table("C. BY ENTRY RSI THRESHOLD", diag.get("by_rsi") or [])
    _append_group_table(
        "D. BY ENTRY TIME OF DAY (NYSE ET)", diag.get("by_time_of_day") or []
    )
    _append_group_table("E. BY KINEMATICS REGIME", diag.get("by_regime") or [])

    # F-G. Candidate Spread% & Delta Breakdown
    def _append_cand_table(title: str, rows: list[dict]):
        if not rows:
            return
        lines.append("")
        lines.append(f"  {title} (All Candidate Strikes -2 ITM..+4 OTM)")
        lines.append("  " + "-" * 92)
        lines.append(
            f"  {'BUCKET':<22} {'N':>6} {'AVG SPRD':>9} {h_key + ' AVG':>10} "
            f"{h_key + ' WIN%':>9} {'EOD AVG':>10} {'EOD WIN%':>9} {'EOD PNL/CTR':>12}"
        )
        lines.append("  " + "-" * 92)
        for r in rows:
            so = r["opt"]
            se = r["eod"]
            o_wr = f"{so['win_rate']:.1f}%" if so["win_rate"] is not None else "--"
            e_wr = f"{se['win_rate']:.1f}%" if se["win_rate"] is not None else "--"
            lines.append(
                f"  {r['bucket']:<22} {r['count']:>6} "
                f"{_fmt_opt(r['avg_spread'], 1, '', '%'):>9} "
                f"{_fmt_pct(so['avg_ret'], 2):>10} {o_wr:>9} "
                f"{_fmt_pct(se['avg_ret'], 2):>10} {e_wr:>9} "
                f"{_fmt_dollars(se['avg_pnl'], 2):>12}"
            )

    _append_cand_table("F. BY ENTRY BID-ASK SPREAD %", diag.get("by_spread") or [])
    _append_cand_table("G. BY ENTRY OPTION DELTA", diag.get("by_delta") or [])

    # H. Top Live Filter Combinations
    combos = diag.get("top_live_combos") or []
    if combos:
        lines.append("")
        lines.append(
            f"  H. TOP NON-HINDSIGHT LIVE FILTER COMBINATIONS (min N={diag.get('min_combo_sample', 1)})"
        )
        lines.append("  " + "-" * 92)
        lines.append(
            f"  {'FILTER COMBINATION':<49} {'N':>5} {'WIN%':>7} {'AVG RET':>9} {'AVG PNL':>10} {'TOT PNL':>11}"
        )
        lines.append("  " + "-" * 96)
        for c in combos:
            wr = f"{c['win_rate']:.1f}%" if c["win_rate"] is not None else "--"
            lines.append(
                f"  {c['description']:<49} {c['n']:>5} {wr:>7} "
                f"{_fmt_pct(c['avg_ret'], 2):>9} "
                f"{_fmt_dollars(c['avg_pnl'], 2):>10} "
                f"{_fmt_dollars(c['total_pnl'], 2):>11}"
            )

    lines.append(sep)
    return "\n".join(lines)


def format_winners_only_summary(
    analysis: dict, display_tz: ZoneInfo, tz_label: str
) -> str:
    """Format the end-of-execution summary showing ONLY the winning contract per symbol."""
    winners = analysis.get("winners_by_symbol") or []
    lines = []
    sep = "=" * 96
    sub = "-" * 96
    lines.append(sep)
    lines.append(
        "  WINNING CONTRACT SUMMARY BY SYMBOL  (Option Buy Time vs End of Session)"
    )
    lines.append(sep)

    if not winners:
        lines.append("  No BUY option-chain signals were found to determine winners.")
        lines.append(sep)
        return "\n".join(lines)

    # Compact winners-only overview table
    lines.append(
        f"  {'SYMBOL':<7} {'WINNING CONTRACT':<23} {'RANK':<8} {'BUY TIME (' + tz_label + ')':<19} "
        f"{'ENTRY':>8} {'EOD':>8} {'SESS RET':>10} {'PNL/CTR':>10}"
    )
    lines.append("  " + "-" * 92)
    for item in winners:
        sym = item["symbol"]
        if not item.get("has_winner") or not item.get("winner"):
            lines.append(
                f"  {sym:<7} {'(no bar data)':<23} {'--':<8} {'--':<19} "
                f"{'--':>8} {'--':>8} {'--':>10} {'--':>10}"
            )
            continue
        ev = item["event"]
        w = item["winner"]
        buy_short = (
            _opt_parse_utc(ev["option_buy_dt_utc"])
            .astimezone(display_tz)
            .strftime("%Y-%m-%d %H:%M")
        )
        lines.append(
            f"  {sym:<7} {w['contract']:<23} {w['label']:<8} {buy_short:<19} "
            f"{_fmt_opt(w['entry_price'], 2, '$'):>8} "
            f"{_fmt_opt(w['session_end_price'], 2, '$'):>8} "
            f"{_fmt_pct(w['session_return_pct'], 2):>10} "
            f"{_fmt_dollars(w['session_pnl_dollars'], 2):>10}"
        )

    lines.append("")
    lines.append("  DETAILED WINNER BREAKDOWN (WHY EACH CONTRACT WON)")
    lines.append(sub)

    for idx, item in enumerate(winners, start=1):
        sym = item["symbol"]
        ev = item["event"]
        if not item.get("has_winner") or not item.get("winner"):
            lines.append(f"  [{idx}] {sym} — No Winning Contract Determined")
            lines.append(f"      Reason: {item.get('reason_unavailable', 'No data')}")
            lines.append("")
            continue

        w = item["winner"]
        eod_bar_str = (
            _opt_parse_utc(w["session_end_bar_utc"])
            .astimezone(display_tz)
            .strftime("%Y-%m-%d %H:%M %Z")
            if w.get("session_end_bar_utc")
            else ev["eval_end_display"]
        )
        sess_note = " (Session In Progress)" if ev.get("session_in_progress") else ""
        lines.append(
            f"  [{idx}] {sym}  -->  WINNER: {w['contract']}  "
            f"({w['label']} | ${w['strike']:.2f} {ev['right']} | Exp {ev.get('expiry') or '--'})"
        )
        lines.append(
            f"      Buy Time      : {ev['option_buy_display']} "
            f"[{ev['buy_time_source']}]  |  Spot: ${ev['spot_price']:.2f}"
        )
        lines.append(
            f"      Session End   : {ev['session_close_display']}{sess_note} "
            f"(Evaluated bar: {eod_bar_str}, {ev['hold_to_close_minutes']:.0f}m from buy)"
        )
        lines.append(
            f"      Buy vs EOD    : Entry {_fmt_opt(w['entry_price'], 2, '$')} "
            f"(Bid {_fmt_opt(w['bid'], 2, '$')} / Ask {_fmt_opt(w['ask'], 2, '$')})  -->  "
            f"EOD {_fmt_opt(w['session_end_price'], 2, '$')}  |  "
            f"Return: {_fmt_pct(w['session_return_pct'], 2)}  |  "
            f"P&L/Contract: {_fmt_dollars(w['session_pnl_dollars'], 2)}"
        )
        if ev.get("matched_trade"):
            mt = ev["matched_trade"]
            lines.append(
                f"      Executed Trade: {mt.get('contract')} ({mt.get('status', 'open').upper()}) "
                f"Entry {_fmt_opt(mt.get('entry_price'), 2, '$')} / "
                f"Exit {_fmt_opt(mt.get('exit_price'), 2, '$')} "
                f"({_fmt_pct(mt.get('total_pnl_pct'), 1)})"
            )
        lines.append("      Why It Won    :")
        for r_line in item["reasons"]:
            lines.append(f"        - {r_line}")
        lines.append("")

    lines.append(sep)
    return "\n".join(lines)


def format_full_report(
    analysis: dict, display_tz: ZoneInfo, tz_label: str, run_at: datetime
) -> str:
    """Build the complete nicely formatted text report saved to disk."""
    summary = analysis.get("summary") or {}
    by_rank = summary.get("by_rank") or []
    events = analysis.get("events") or []

    lines = []
    sep = "=" * 96
    sub = "-" * 96

    lines.append(sep)
    lines.append(
        "  FINDTHEWINNERS.PY — OPTION STRIKE ANALYSIS REPORT (BUY TIME VS END OF SESSION)"
    )
    lines.append(sep)
    lines.append(
        f"  Generated At   : {run_at.astimezone(display_tz).strftime('%Y-%m-%d %H:%M:%S %Z')}"
    )
    lines.append(f"  Logs Directory : {analysis.get('log_root')}")
    lines.append(f"  Chains Source  : {analysis.get('chain_dir')}")
    mode_lbl = "EXECUTED-ONLY" if analysis.get("executed_only") else "ALL-SIGNALS"
    lines.append(
        f"  Filters        : symbol={analysis.get('symbol_filter') or 'ALL'} | "
        f"date={analysis.get('date_filter') or 'ALL'} | mode={mode_lbl}"
    )
    lines.append(
        f"  Signals Scanned: {summary.get('total_signals', 0)} BUY signals across "
        f"{summary.get('unique_symbols', 0)} unique symbols "
        f"({summary.get('executed_signals', 0)} matched executed trades)"
    )
    lines.append(f"  Market Bars    : {analysis.get('bars_note')}")
    unmatched = analysis.get("unmatched_trades") or []
    if unmatched:
        lines.append(
            f"  Unmatched Buys : {len(unmatched)} executed trade(s) had no BUY chain within [-120s, +600s]"
        )
        for u in unmatched:
            px_s = (
                f"${u['entry_price']:.2f}"
                if u.get("entry_price") is not None
                else "--"
            )
            lines.append(
                f"    - {u['symbol']} | {u['contract']} | {u['purchased_disp']} | entry={px_s} | {u['diag']}"
            )
    lines.append("")

    # Section 1: Overall Strategy Summary (Contract Correctness & Optimal Hold Duration)
    lines.append(format_overall_strategy_summary(analysis, display_tz, tz_label))
    lines.append("")

    # Section 2: Aggregate Strike-Rank Scoreboard
    lines.append(sub)
    lines.append(
        "  AGGREGATE STRIKE-RANK SCOREBOARD (-2 ITM TO +4 OTM | BUY TIME -> SESSION END)"
    )
    lines.append(sub)
    if by_rank:
        lines.append(
            f"  {'RANK':<9} {'N':>4} {'AVG ASK':>8} {'SPRD%':>7} {'DELTA':>7} "
            f"{'AVG +15m':>9} {'AVG +30m':>9} {'AVG +60m':>9} {'AVG SESS':>9} {'AVG PNL':>10} "
            f"{'AVG PEAK':>9} {'WIN%':>7} {'#1 WINS':>8}"
        )
        lines.append("  " + "-" * 102)
        for r in by_rank:
            tag = "*" if r["otm_rank"] == 2 else " "
            lines.append(
                f" {tag}{r['label']:<8} {r['count']:>4} "
                f"{_fmt_opt(r['avg_entry_ask'], 2, '$'):>8} "
                f"{_fmt_opt(r['avg_spread_pct'], 1, '', '%'):>7} "
                f"{_fmt_opt(r['avg_delta'], 2):>7} "
                f"{_fmt_pct(r['avg_ret_15m'], 1):>9} "
                f"{_fmt_pct(r['avg_ret_30m'], 1):>9} "
                f"{_fmt_pct(r['avg_ret_60m'], 1):>9} "
                f"{_fmt_pct(r['avg_ret_session'], 2):>9} "
                f"{_fmt_dollars(r['avg_pnl_session'], 2):>10} "
                f"{_fmt_pct(r['avg_ret_peak'], 1):>9} "
                f"{_fmt_opt(r['win_rate_session'], 1, '', '%'):>7} "
                f"{r['winner_count']:>8}"
            )
        lines.append("  (* denotes current +2 OTM default buy rule)")
    else:
        lines.append("  No aggregate strike-rank metrics available.")
    lines.append("")

    # Section 2B: Entry & Ex-Ante Strategy Diagnostics
    diag_text = format_entry_diagnostics(analysis, display_tz, tz_label)
    if diag_text:
        lines.append(diag_text)
        lines.append("")

    # Section 3: Per-Signal Detailed Breakdown
    lines.append(sub)
    lines.append("  DETAILED STRIKE COMPARISON PER BUY SIGNAL")
    lines.append(sub)
    if events:
        for ev in events:
            w = ev.get("winner")
            win_con = w["contract"] if w else "--"
            lines.append(
                f"  SIGNAL: {ev['symbol']} ({ev['right']})  |  "
                f"Buy Time: {ev['option_buy_display']}  -->  Session End: {ev['session_close_display']}"
            )
            lines.append(
                f"  Spot: ${ev['spot_price']:.2f} ({ev['spot_source']})  |  "
                f"EOD Spot: {_fmt_opt(ev['spot_eod'], 2, '$')} ({_fmt_pct(ev['spot_change_pct'], 2)})  |  "
                f"RSI: {_fmt_opt(ev['rsi'], 2)}  |  Exp: {ev.get('expiry') or '--'}  |  "
                f"Event Winner: {win_con}"
            )
            lines.append(
                f"  {'RANK':<8} {'CONTRACT':<22} {'STRIKE':>8} {'ENTRY':>8} {'EOD':>8} "
                f"{'SESS RET':>9} {'PNL/CTR':>10} {'PEAK RET':>9} {'SPRD%':>7} {'DELTA':>7} {'NOTE'}"
            )
            lines.append("  " + "-" * 92)
            for c in ev["candidates"]:
                notes = []
                if w and c["contract"] == w["contract"]:
                    notes.append("WINNER")
                if c.get("is_matched_contract"):
                    notes.append("BOUGHT")
                elif c.get("is_current_pick"):
                    notes.append("+2_RULE")
                lines.append(
                    f"  {c['label']:<8} {c['contract']:<22} "
                    f"{_fmt_opt(c['strike'], 2, '$'):>8} "
                    f"{_fmt_opt(c['entry_price'], 2, '$'):>8} "
                    f"{_fmt_opt(c['session_end_price'], 2, '$'):>8} "
                    f"{_fmt_pct(c['session_return_pct'], 2):>9} "
                    f"{_fmt_dollars(c['session_pnl_dollars'], 2):>10} "
                    f"{_fmt_pct(c['peak_return_pct'], 1):>9} "
                    f"{_fmt_opt(c['spread_pct'], 1, '', '%'):>7} "
                    f"{_fmt_opt(c['delta'], 2):>7} "
                    f"{','.join(notes)}"
                )
            lines.append("")
    else:
        lines.append("  No BUY option chain snapshots found matching filters.")
        lines.append("")

    # Section 4: Final Summary ONLY showing winning contract per symbol
    lines.append(format_winners_only_summary(analysis, display_tz, tz_label))
    return "\n".join(lines) + "\n"
