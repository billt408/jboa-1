"""Cross-signal strategy summary, hold-duration sweep, and ex-ante entry diagnostics."""

from __future__ import annotations

from lib.findthewinners.common import (
    HOLD_DURATION_BUCKETS,
    MARKET_TZ,
    _STRIKE_RANK_LABELS,
    _avg_or_none,
    _fmt_dollars,
    _fmt_pct,
    _median_or_none,
    _opt_parse_utc,
    _quantile_or_none,
)

__all__ = [
    "_cand_return_at_horizon",
    "_compute_entry_diagnostics",
    "_compute_overall_strategy_summary",
    "_pick_ex_ante_candidate",
    "_summarize_peak_timing",
    "_summarize_rule_outcomes",
]


def _summarize_peak_timing(cands: list[dict]) -> dict | None:
    mins = [c["peak_minutes"] for c in cands if c.get("peak_minutes") is not None]
    if not mins:
        return None
    pk_rets = [
        c["peak_return_pct"] for c in cands if c.get("peak_return_pct") is not None
    ]
    eod_rets = [
        c["session_return_pct"]
        for c in cands
        if c.get("session_return_pct") is not None
    ]
    givebacks = [
        round(c["peak_return_pct"] - c["session_return_pct"], 2)
        for c in cands
        if c.get("peak_return_pct") is not None
        and c.get("session_return_pct") is not None
    ]
    return {
        "count": len(mins),
        "avg_minutes": _avg_or_none(mins, 1),
        "median_minutes": _median_or_none(mins, 1),
        "p25_minutes": _quantile_or_none(mins, 0.25, 1),
        "p75_minutes": _quantile_or_none(mins, 0.75, 1),
        "min_minutes": round(min(mins), 1),
        "max_minutes": round(max(mins), 1),
        "avg_peak_ret_pct": _avg_or_none(pk_rets, 2),
        "avg_eod_ret_pct": _avg_or_none(eod_rets, 2),
        "avg_giveback_pct": _avg_or_none(givebacks, 2),
    }


def _compute_overall_strategy_summary(
    events_out: list[dict],
    winners_by_symbol: list[dict],
    by_rank_out: list[dict],
    best_rank_session: dict | None,
) -> dict:
    """Compute cross-signal, cross-symbol answers to:
    1) Did we buy the correct contract?
    2) What is the optimal duration to hold before selling?
    """
    scored_events = [ev for ev in events_out if ev.get("winner") is not None]

    # Identify each event's effective bought contract (matched executed trade if present, else +2 OTM default)
    effective_pairs: list[tuple[dict, dict, str]] = []
    executed_pairs: list[tuple[dict, dict | None, dict]] = []
    plus2_pairs: list[tuple[dict, dict]] = []
    winner_cands: list[dict] = []
    all_scored_cands: list[dict] = []

    rank_win_counts: dict[int, tuple[str, int]] = {}

    for ev in scored_events:
        w = ev["winner"]
        winner_cands.append(w)
        w_rk = w["otm_rank"]
        prev_label, prev_cnt = rank_win_counts.get(w_rk, (w["label"], 0))
        rank_win_counts[w_rk] = (prev_label, prev_cnt + 1)

        cands = ev.get("candidates") or []
        for c in cands:
            if c.get("session_return_pct") is not None:
                all_scored_cands.append(c)

        matched_cand = next(
            (
                c
                for c in cands
                if c.get("is_matched_contract")
                and c.get("session_return_pct") is not None
            ),
            None,
        )
        plus2_cand = next(
            (
                c
                for c in cands
                if c.get("otm_rank") == 2 and c.get("session_return_pct") is not None
            ),
            None,
        )
        if plus2_cand is not None:
            plus2_pairs.append((ev, plus2_cand))

        if ev.get("matched_trade") is not None:
            executed_pairs.append((ev, matched_cand, ev["matched_trade"]))

        if matched_cand is not None:
            effective_pairs.append((ev, matched_cand, "executed"))
        elif plus2_cand is not None:
            effective_pairs.append((ev, plus2_cand, "+2_rule"))

    # --- 1. Contract Selection ("Did we buy the correct contract?") ---
    exec_scored = [(ev, mc, tr) for ev, mc, tr in executed_pairs if mc is not None]
    exec_was_winner = sum(
        1 for ev, mc, _ in exec_scored if mc["contract"] == ev["winner"]["contract"]
    )
    exec_closed = [tr for _, _, tr in executed_pairs if tr.get("status") == "closed"]
    exec_open = [tr for _, _, tr in executed_pairs if tr.get("status") != "closed"]
    exec_realized_rets = [
        tr["total_pnl_pct"]
        for tr in exec_closed
        if tr.get("total_pnl_pct") is not None
    ]
    exec_realized_pnls = [
        tr["total_pnl_dollars"]
        for tr in exec_closed
        if tr.get("total_pnl_dollars") is not None
    ]
    exec_eod_rets = [mc["session_return_pct"] for _, mc, _ in exec_scored]
    exec_eod_pnls = [
        mc["session_pnl_dollars"]
        for _, mc, _ in exec_scored
        if mc.get("session_pnl_dollars") is not None
    ]
    exec_win_eod_rets = [
        ev["winner"]["session_return_pct"] for ev, _, _ in exec_scored
    ]
    exec_win_eod_pnls = [
        ev["winner"]["session_pnl_dollars"]
        for ev, _, _ in exec_scored
        if ev["winner"].get("session_pnl_dollars") is not None
    ]

    eff_eod_rets = [bc["session_return_pct"] for _, bc, _ in effective_pairs]
    eff_eod_pnls = [
        bc["session_pnl_dollars"]
        for _, bc, _ in effective_pairs
        if bc.get("session_pnl_dollars") is not None
    ]
    eff_peak_rets = [
        bc["peak_return_pct"]
        for _, bc, _ in effective_pairs
        if bc.get("peak_return_pct") is not None
    ]
    eff_win_eod_rets = [
        ev["winner"]["session_return_pct"] for ev, _, _ in effective_pairs
    ]
    eff_win_eod_pnls = [
        ev["winner"]["session_pnl_dollars"]
        for ev, _, _ in effective_pairs
        if ev["winner"].get("session_pnl_dollars") is not None
    ]
    eff_was_winner = sum(
        1
        for ev, bc, _ in effective_pairs
        if bc["contract"] == ev["winner"]["contract"]
    )
    eff_pos_eod = sum(1 for r in eff_eod_rets if r > 0)
    eff_exec_src_cnt = sum(1 for _, _, src in effective_pairs if src == "executed")
    eff_rule_src_cnt = sum(1 for _, _, src in effective_pairs if src == "+2_rule")

    plus2_was_winner = sum(
        1 for ev, pc in plus2_pairs if pc["contract"] == ev["winner"]["contract"]
    )
    plus2_eod_rets = [pc["session_return_pct"] for _, pc in plus2_pairs]
    plus2_eod_pnls = [
        pc["session_pnl_dollars"]
        for _, pc in plus2_pairs
        if pc.get("session_pnl_dollars") is not None
    ]

    # Symbol-level match: on each unique symbol's winning event, was the bought/+2 OTM contract the symbol winner?
    sym_scored = [
        item for item in winners_by_symbol if item.get("has_winner") and item.get("winner")
    ]
    sym_bought_best = 0
    for item in sym_scored:
        ev = item["event"]
        win_con = item["winner"]["contract"]
        matched_or_p2 = next(
            (c for c in ev["candidates"] if c.get("is_matched_contract")),
            item.get("default_plus2"),
        )
        if matched_or_p2 and matched_or_p2.get("contract") == win_con:
            sym_bought_best += 1

    eff_avg_ret = _avg_or_none(eff_eod_rets, 2)
    eff_win_avg_ret = _avg_or_none(eff_win_eod_rets, 2)
    eff_avg_pnl = _avg_or_none(eff_eod_pnls, 2)
    eff_win_avg_pnl = _avg_or_none(eff_win_eod_pnls, 2)
    eff_total_pnl = round(sum(eff_eod_pnls), 2) if eff_eod_pnls else None
    eff_win_total_pnl = round(sum(eff_win_eod_pnls), 2) if eff_win_eod_pnls else None

    missed_ret_gap = (
        round(eff_win_avg_ret - eff_avg_ret, 2)
        if (eff_win_avg_ret is not None and eff_avg_ret is not None)
        else None
    )
    missed_pnl_gap = (
        round(eff_win_avg_pnl - eff_avg_pnl, 2)
        if (eff_win_avg_pnl is not None and eff_avg_pnl is not None)
        else None
    )
    missed_total_pnl_gap = (
        round(eff_win_total_pnl - eff_total_pnl, 2)
        if (eff_win_total_pnl is not None and eff_total_pnl is not None)
        else None
    )

    winning_rank_dist = sorted(
        [
            {
                "otm_rank": rk,
                "label": lbl,
                "wins": cnt,
                "share_pct": (
                    round((cnt / len(scored_events)) * 100.0, 1)
                    if scored_events
                    else 0.0
                ),
            }
            for rk, (lbl, cnt) in rank_win_counts.items()
        ],
        key=lambda row: (row["wins"], -abs(row["otm_rank"] - 2)),
        reverse=True,
    )

    eff_match_pct = (
        round((eff_was_winner / len(effective_pairs)) * 100.0, 1)
        if effective_pairs
        else None
    )
    exec_match_pct = (
        round((exec_was_winner / len(exec_scored)) * 100.0, 1)
        if exec_scored
        else None
    )
    sym_match_pct = (
        round((sym_bought_best / len(sym_scored)) * 100.0, 1)
        if sym_scored
        else None
    )

    # Verdict logic
    if not effective_pairs:
        verdict_headline = (
            "INSUFFICIENT DATA — No scored BUY signals with bought/+2 OTM option bars."
        )
        verdict_details = []
    else:
        basis_txt = (
            "Executed contracts"
            if eff_rule_src_cnt == 0
            else (
                "Default +2 OTM contracts"
                if eff_exec_src_cnt == 0
                else f"Bought contracts ({eff_exec_src_cnt} executed + {eff_rule_src_cnt} +2 OTM baseline)"
            )
        )
        if eff_match_pct is not None and eff_match_pct >= 50.0 and (
            best_rank_session is None
            or best_rank_session["otm_rank"] == 2
            or (missed_ret_gap is not None and missed_ret_gap <= 5.0)
        ):
            verdict_headline = (
                f"YES (Mostly Optimal) — {basis_txt} won #1 at EOD in "
                f"{eff_was_winner}/{len(effective_pairs)} signals ({eff_match_pct:.1f}%)."
            )
        else:
            best_lbl = (
                best_rank_session["label"]
                if best_rank_session
                else (
                    winning_rank_dist[0]["label"]
                    if winning_rank_dist
                    else "other strikes"
                )
            )
            verdict_headline = (
                f"NO (Sub-Optimal Strike Selection) — {basis_txt} ranked #1 in only "
                f"{eff_was_winner}/{len(effective_pairs)} signals ({eff_match_pct:.1f}%), "
                f"while {best_lbl} delivered the highest average EOD return."
            )

        verdict_details = [
            f"Across {len(effective_pairs)} scored BUY signals ({len(sym_scored)} symbols): bought/+2 OTM averaged "
            f"{_fmt_pct(eff_avg_ret, 2)} ({_fmt_dollars(eff_avg_pnl, 2)}/ctr) at EOD vs optimal winners at "
            f"{_fmt_pct(eff_win_avg_ret, 2)} ({_fmt_dollars(eff_win_avg_pnl, 2)}/ctr) — leaving "
            f"{_fmt_pct(missed_ret_gap, 2)} ({_fmt_dollars(missed_pnl_gap, 2)}/ctr) on the table per signal."
        ]
        if best_rank_session:
            verdict_details.append(
                f"Highest-returning strike rank across all data/symbols was {best_rank_session['label']} "
                f"({_fmt_pct(best_rank_session['avg_ret'], 2)} avg EOD return)."
            )
        if winning_rank_dist:
            top_w = winning_rank_dist[0]
            verdict_details.append(
                f"Most frequent #1 signal winner: {top_w['label']} "
                f"({top_w['wins']}/{len(scored_events)} signals, {top_w['share_pct']:.1f}%)."
            )

    contract_selection = {
        "executed_trades_count": len(executed_pairs),
        "executed_scored_count": len(exec_scored),
        "executed_closed_count": len(exec_closed),
        "executed_open_count": len(exec_open),
        "executed_was_winner_count": exec_was_winner,
        "executed_match_rate_pct": exec_match_pct,
        "executed_avg_realized_ret_pct": _avg_or_none(exec_realized_rets, 2),
        "executed_avg_realized_pnl_dollars": _avg_or_none(exec_realized_pnls, 2),
        "executed_avg_eod_ret_pct": _avg_or_none(exec_eod_rets, 2),
        "executed_avg_eod_pnl_dollars": _avg_or_none(exec_eod_pnls, 2),
        "executed_winner_avg_eod_ret_pct": _avg_or_none(exec_win_eod_rets, 2),
        "executed_winner_avg_eod_pnl_dollars": _avg_or_none(exec_win_eod_pnls, 2),
        "effective_bought_count": len(effective_pairs),
        "effective_executed_source_count": eff_exec_src_cnt,
        "effective_plus2_source_count": eff_rule_src_cnt,
        "effective_was_winner_count": eff_was_winner,
        "effective_match_rate_pct": eff_match_pct,
        "effective_positive_eod_count": eff_pos_eod,
        "effective_positive_eod_rate_pct": (
            round((eff_pos_eod / len(eff_eod_rets)) * 100.0, 1)
            if eff_eod_rets
            else None
        ),
        "effective_avg_eod_ret_pct": eff_avg_ret,
        "effective_med_eod_ret_pct": _median_or_none(eff_eod_rets, 2),
        "effective_avg_eod_pnl_dollars": eff_avg_pnl,
        "effective_total_eod_pnl_dollars": eff_total_pnl,
        "effective_avg_peak_ret_pct": _avg_or_none(eff_peak_rets, 2),
        "optimal_winner_avg_eod_ret_pct": eff_win_avg_ret,
        "optimal_winner_avg_eod_pnl_dollars": eff_win_avg_pnl,
        "optimal_winner_total_eod_pnl_dollars": eff_win_total_pnl,
        "missed_eod_ret_gap_pct": missed_ret_gap,
        "missed_eod_pnl_gap_dollars": missed_pnl_gap,
        "missed_eod_total_pnl_gap_dollars": missed_total_pnl_gap,
        "plus2_scored_count": len(plus2_pairs),
        "plus2_was_winner_count": plus2_was_winner,
        "plus2_match_rate_pct": (
            round((plus2_was_winner / len(plus2_pairs)) * 100.0, 1)
            if plus2_pairs
            else None
        ),
        "plus2_avg_eod_ret_pct": _avg_or_none(plus2_eod_rets, 2),
        "plus2_avg_eod_pnl_dollars": _avg_or_none(plus2_eod_pnls, 2),
        "symbol_scored_count": len(sym_scored),
        "symbol_bought_was_best_count": sym_bought_best,
        "symbol_match_rate_pct": sym_match_pct,
        "winning_rank_distribution": winning_rank_dist,
        "best_rank_session": best_rank_session,
        "verdict_headline": verdict_headline,
        "verdict_details": verdict_details,
    }

    # --- 2. Hold Duration Sweep ("What is the optimal duration to hold before selling?") ---
    bought_cands = [bc for _, bc, _ in effective_pairs]

    def _horizon_stats(cands: list[dict], h_key: str | None, h_mins: int | None) -> dict:
        exact_rets, exact_pnls = [], []
        capped_rets, capped_pnls = [], []
        for c in cands:
            if h_key is None:
                sr = c.get("session_return_pct")
                sp = c.get("session_pnl_dollars")
                if sr is not None:
                    exact_rets.append(sr)
                    capped_rets.append(sr)
                if sp is not None:
                    exact_pnls.append(sp)
                    capped_pnls.append(sp)
            else:
                h_obj = (c.get("horizons") or {}).get(h_key)
                if h_obj and h_obj.get("ret_pct") is not None:
                    if h_obj.get("is_exact", True):
                        exact_rets.append(h_obj["ret_pct"])
                        if h_obj.get("pnl_dollars") is not None:
                            exact_pnls.append(h_obj["pnl_dollars"])
                    capped_rets.append(h_obj["ret_pct"])
                    if h_obj.get("pnl_dollars") is not None:
                        capped_pnls.append(h_obj["pnl_dollars"])
                else:
                    # Only fall back to EOD when the trading session actually ended before h_mins;
                    # do not substitute EOD prices for missing/illiquid intraday bars.
                    rem_m = c.get("session_minutes_remaining")
                    if (
                        rem_m is not None
                        and h_mins is not None
                        and rem_m < h_mins
                        and c.get("session_return_pct") is not None
                    ):
                        capped_rets.append(c["session_return_pct"])
                        if c.get("session_pnl_dollars") is not None:
                            capped_pnls.append(c["session_pnl_dollars"])

        exact_wins = sum(1 for r in exact_rets if r > 0)
        cap_wins = sum(1 for r in capped_rets if r > 0)
        return {
            "exact_n": len(exact_rets),
            "exact_avg_ret": _avg_or_none(exact_rets, 2),
            "exact_med_ret": _median_or_none(exact_rets, 2),
            "exact_win_rate": (
                round((exact_wins / len(exact_rets)) * 100.0, 1)
                if exact_rets
                else None
            ),
            "exact_avg_pnl": _avg_or_none(exact_pnls, 2),
            "capped_n": len(capped_rets),
            "capped_avg_ret": _avg_or_none(capped_rets, 2),
            "capped_med_ret": _median_or_none(capped_rets, 2),
            "capped_win_rate": (
                round((cap_wins / len(capped_rets)) * 100.0, 1)
                if capped_rets
                else None
            ),
            "capped_avg_pnl": _avg_or_none(capped_pnls, 2),
            "capped_total_pnl": round(sum(capped_pnls), 2) if capped_pnls else None,
        }

    duration_specs = [(k, m, f"Hold {lbl}") for k, m, lbl in HOLD_DURATION_BUCKETS] + [
        ("EOD", None, "Hold to EOD")
    ]
    duration_buckets = []
    for key, mins, label in duration_specs:
        hk = None if key == "EOD" else key
        b_st = _horizon_stats(bought_cands, hk, mins)
        w_st = _horizon_stats(winner_cands, hk, mins)
        a_st = _horizon_stats(all_scored_cands, hk, mins)
        duration_buckets.append(
            {
                "key": key,
                "minutes": mins,
                "label": label,
                "bought": b_st,
                "winner": w_st,
                "all": a_st,
            }
        )

    def _pick_best_bucket(cohort_key: str) -> dict | None:
        valid = [
            b
            for b in duration_buckets
            if b[cohort_key]["capped_avg_ret"] is not None
            and b[cohort_key]["capped_n"] > 0
        ]
        if not valid:
            return None
        # Prefer highest non-diluted capped average return,
        # tie-breaking on capped win rate, exact sample coverage, and shorter duration.
        best = max(
            valid,
            key=lambda b: (
                b[cohort_key]["capped_avg_ret"],
                b[cohort_key]["capped_win_rate"] or -1.0,
                b[cohort_key]["capped_avg_pnl"] or -1e9,
                b[cohort_key]["exact_n"],
                -(b["minutes"] if b["minutes"] is not None else 10_000),
            ),
        )
        return {
            "key": best["key"],
            "minutes": best["minutes"],
            "label": best["label"],
            **best[cohort_key],
        }

    opt_bought = _pick_best_bucket("bought")
    opt_winner = _pick_best_bucket("winner")
    opt_all = _pick_best_bucket("all")

    bought_peak = _summarize_peak_timing(bought_cands)
    winner_peak = _summarize_peak_timing(winner_cands)
    all_peak = _summarize_peak_timing(all_scored_cands)

    exec_hold_vals = [
        tr["hold_minutes"]
        for tr in exec_closed
        if tr.get("hold_minutes") is not None
    ]
    actual_hold_summary = (
        {
            "count": len(exec_hold_vals),
            "avg_hold_minutes": _avg_or_none(exec_hold_vals, 1),
            "median_hold_minutes": _median_or_none(exec_hold_vals, 1),
            "min_hold_minutes": round(min(exec_hold_vals), 1),
            "max_hold_minutes": round(max(exec_hold_vals), 1),
            "avg_realized_ret_pct": _avg_or_none(exec_realized_rets, 2),
            "avg_realized_pnl_dollars": _avg_or_none(exec_realized_pnls, 2),
        }
        if exec_hold_vals
        else None
    )

    duration_rec = []
    if opt_bought is not None:
        eod_b = next((b for b in duration_buckets if b["key"] == "EOD"), None)
        eod_ret_b = eod_b["bought"]["capped_avg_ret"] if eod_b else None
        diff_vs_eod = (
            round(opt_bought["capped_avg_ret"] - eod_ret_b, 2)
            if eod_ret_b is not None
            else None
        )
        exact_note = (
            f" (exact-bar avg {_fmt_pct(opt_bought['exact_avg_ret'], 2)} on {opt_bought['exact_n']} exact bars)"
            if (
                opt_bought.get("exact_avg_ret") is not None
                and opt_bought["exact_n"] > 0
                and opt_bought["key"] != "EOD"
            )
            else ""
        )
        if opt_bought["key"] == "EOD":
            duration_rec.append(
                f"Best hold duration for bought/+2 OTM contracts across all data & symbols is "
                f"Hold to EOD ({_fmt_pct(opt_bought['capped_avg_ret'], 2)} avg return, "
                f"{opt_bought['capped_win_rate']:.1f}% win rate, {_fmt_dollars(opt_bought['capped_avg_pnl'], 2)}/ctr)."
            )
        else:
            duration_rec.append(
                f"Optimal hold duration for bought/+2 OTM contracts across all data & symbols is "
                f"{opt_bought['minutes']} minutes (or EOD if shorter): "
                f"{_fmt_pct(opt_bought['capped_avg_ret'], 2)} avg return, "
                f"{opt_bought['capped_win_rate']:.1f}% win rate, "
                f"{_fmt_dollars(opt_bought['capped_avg_pnl'], 2)}/ctr{exact_note}"
                + (
                    f" — beating Hold-to-EOD ({_fmt_pct(eod_ret_b, 2)}) by {_fmt_pct(diff_vs_eod, 2)}."
                    if diff_vs_eod is not None
                    else "."
                )
            )
    if opt_winner is not None and (
        opt_bought is None
        or opt_winner["key"] != opt_bought["key"]
        or opt_winner["capped_avg_ret"] != opt_bought["capped_avg_ret"]
    ):
        duration_rec.append(
            f"For winning strikes (#1 EOD winners), the best checkpoint is {opt_winner['label']} "
            f"({_fmt_pct(opt_winner['capped_avg_ret'], 2)} avg return, "
            f"{opt_winner['capped_win_rate']:.1f}% win rate)."
        )
    if bought_peak is not None:
        duration_rec.append(
            f"Bought/+2 OTM contracts hit their intraday peak at a median of "
            f"{bought_peak['median_minutes']:.0f}m (avg {bought_peak['avg_minutes']:.0f}m, "
            f"IQR {bought_peak['p25_minutes']:.0f}m–{bought_peak['p75_minutes']:.0f}m) "
            f"with an avg peak of {_fmt_pct(bought_peak['avg_peak_ret_pct'], 2)}"
            + (
                f", giving back {bought_peak['avg_giveback_pct']:.2f} pct pts by EOD "
                f"({_fmt_pct(bought_peak['avg_eod_ret_pct'], 2)})."
                if (
                    bought_peak.get("avg_giveback_pct") is not None
                    and bought_peak["avg_giveback_pct"] > 0
                )
                else "."
            )
        )
    if actual_hold_summary is not None and opt_bought is not None:
        duration_rec.append(
            f"Actual closed trades were held an avg of {actual_hold_summary['avg_hold_minutes']:.1f}m "
            f"(median {actual_hold_summary['median_hold_minutes']:.1f}m) for "
            f"{_fmt_pct(actual_hold_summary['avg_realized_ret_pct'], 2)} "
            f"({_fmt_dollars(actual_hold_summary['avg_realized_pnl_dollars'], 2)}/ctr), vs optimal "
            f"{opt_bought['label']} at {_fmt_pct(opt_bought['capped_avg_ret'], 2)}."
        )

    hold_duration = {
        "duration_buckets": duration_buckets,
        "optimal_bought_duration": opt_bought,
        "optimal_winner_duration": opt_winner,
        "optimal_all_duration": opt_all,
        "bought_peak_timing": bought_peak,
        "winner_peak_timing": winner_peak,
        "all_peak_timing": all_peak,
        "executed_actual_hold": actual_hold_summary,
        "recommendations": duration_rec,
    }

    diagnostics = _compute_entry_diagnostics(
        events_out=events_out,
        best_rank_session=best_rank_session,
        opt_bought=opt_bought,
    )

    return {
        "contract_selection": contract_selection,
        "hold_duration": hold_duration,
        "diagnostics": diagnostics,
    }


def _cand_return_at_horizon(
    c: dict | None, h_key: str | None
) -> tuple[float | None, float | None]:
    """Return (ret_pct, pnl_dollars) for candidate c at horizon h_key ('30m', etc.) or EOD if None.

    Uses exact/carry-forward bar at h_key, falling back to EOD ONLY when session ended early.
    """
    if c is None:
        return None, None
    if h_key is None or h_key == "EOD":
        return c.get("session_return_pct"), c.get("session_pnl_dollars")
    h_obj = (c.get("horizons") or {}).get(h_key)
    if h_obj and h_obj.get("ret_pct") is not None:
        return h_obj.get("ret_pct"), h_obj.get("pnl_dollars")
    # Look up minutes for h_key
    h_mins = next((m for k, m, _ in HOLD_DURATION_BUCKETS if k == h_key), None)
    rem_m = c.get("session_minutes_remaining")
    if rem_m is not None and h_mins is not None and rem_m < h_mins:
        return c.get("session_return_pct"), c.get("session_pnl_dollars")
    return None, None


def _pick_ex_ante_candidate(ev: dict, mode: str) -> dict | None:
    """Select a candidate contract using ONLY live buy-time information (zero hindsight)."""
    cands = [
        c
        for c in (ev.get("candidates") or [])
        if c.get("entry_price") and c["entry_price"] > 0
    ]
    if not cands:
        return None
    if mode == "bought":
        return next(
            (c for c in cands if c.get("is_matched_contract")),
            next((c for c in cands if c.get("otm_rank") == 2), None),
        )
    if mode == "plus2":
        return next((c for c in cands if c.get("otm_rank") == 2), None)
    if mode.startswith("rank:"):
        rk = int(mode.split(":", 1)[1])
        return next((c for c in cands if c.get("otm_rank") == rk), None)
    if mode == "atm_itm_low_spread":
        pool = [
            c
            for c in cands
            if c.get("otm_rank") in (-1, 0)
            and (c.get("spread_pct") is None or c["spread_pct"] <= 3.0)
        ]
        if not pool:
            return None
        return min(
            pool,
            key=lambda c: (
                c.get("spread_pct") if c.get("spread_pct") is not None else 999.0,
                abs(c["otm_rank"]),
            ),
        )
    if mode == "delta_mid":
        # Target delta 0.45-0.65 (tiebreak lowest spread, closest to 0.55)
        pool = [
            c for c in cands if c.get("delta") is not None and 0.45 <= c["delta"] <= 0.65
        ]
        if not pool:
            pool = [c for c in cands if c.get("delta") is not None]
        if not pool:
            return None
        return min(
            pool,
            key=lambda c: (
                abs(c["delta"] - 0.55),
                c.get("spread_pct") if c.get("spread_pct") is not None else 999.0,
            ),
        )
    if mode == "delta_itm_low_spread":
        pool = [
            c
            for c in cands
            if c.get("delta") is not None
            and c["delta"] >= 0.55
            and (c.get("spread_pct") is None or c["spread_pct"] <= 3.0)
        ]
        if not pool:
            return None
        return min(
            pool,
            key=lambda c: (
                c.get("spread_pct") if c.get("spread_pct") is not None else 999.0,
                abs(c["delta"] - 0.65),
            ),
        )
    return None


def _summarize_rule_outcomes(pairs: list[tuple[dict | None, str | None]]) -> dict:
    rets, pnls = [], []
    for c, h_key in pairs:
        r, p = _cand_return_at_horizon(c, h_key)
        if r is not None:
            rets.append(r)
            if p is not None:
                pnls.append(p)
    wins = sum(1 for r in rets if r > 0)
    return {
        "n": len(rets),
        "win_rate": round((wins / len(rets)) * 100.0, 1) if rets else None,
        "avg_ret": _avg_or_none(rets, 2),
        "med_ret": _median_or_none(rets, 2),
        "avg_pnl": _avg_or_none(pnls, 2),
        "total_pnl": round(sum(pnls), 2) if pnls else None,
    }


def _compute_entry_diagnostics(
    events_out: list[dict],
    best_rank_session: dict | None,
    opt_bought: dict | None,
) -> dict:
    """Break down signal & candidate performance across symbols, RSI, spreads, deltas,
    time of day, kinematics regimes, and non-hindsight live rules."""
    opt_h_key = (
        opt_bought["key"] if (opt_bought and opt_bought["key"] != "EOD") else "30m"
    )
    best_rk = best_rank_session["otm_rank"] if best_rank_session else -1
    best_rk_lbl = (
        best_rank_session["label"]
        if best_rank_session
        else _STRIKE_RANK_LABELS.get(best_rk, "-1 ITM")
    )

    # 1. Live Ex-Ante Rule Comparison (no hindsight)
    ex_ante_specs = [
        ("Current Rule (+2 OTM @ EOD)", "plus2", "EOD"),
        (f"Bought/+2 OTM @ {opt_h_key}", "bought", opt_h_key),
        (f"Best Rank ({best_rk_lbl}) @ EOD", f"rank:{best_rk}", "EOD"),
        (f"Best Rank ({best_rk_lbl}) @ {opt_h_key}", f"rank:{best_rk}", opt_h_key),
        (f"0 ATM @ {opt_h_key}", "rank:0", opt_h_key),
        (f"ATM/ITM Spread<=3% @ {opt_h_key}", "atm_itm_low_spread", opt_h_key),
        (f"Delta 0.45-0.65 @ {opt_h_key}", "delta_mid", opt_h_key),
        (f"Delta>=0.55 & Spread<=3% @ {opt_h_key}", "delta_itm_low_spread", opt_h_key),
    ]
    ex_ante_rules = []
    for label, mode, h_k in ex_ante_specs:
        pairs = [(_pick_ex_ante_candidate(ev, mode), h_k) for ev in events_out]
        st = _summarize_rule_outcomes(pairs)
        ex_ante_rules.append({"label": label, "mode": mode, "horizon": h_k, **st})

    # 2. Per-Symbol Breakdown
    sym_groups: dict[str, list[dict]] = {}
    for ev in events_out:
        sym_groups.setdefault(ev["symbol"], []).append(ev)

    by_symbol = []
    for sym, evs in sorted(sym_groups.items()):
        bought_eod = _summarize_rule_outcomes(
            [(_pick_ex_ante_candidate(e, "bought"), "EOD") for e in evs]
        )
        bought_opt = _summarize_rule_outcomes(
            [(_pick_ex_ante_candidate(e, "bought"), opt_h_key) for e in evs]
        )
        best_eod = _summarize_rule_outcomes(
            [(_pick_ex_ante_candidate(e, f"rank:{best_rk}"), "EOD") for e in evs]
        )
        best_opt = _summarize_rule_outcomes(
            [(_pick_ex_ante_candidate(e, f"rank:{best_rk}"), opt_h_key) for e in evs]
        )
        if bought_eod["n"] == 0 and best_eod["n"] == 0:
            continue
        by_symbol.append(
            {
                "symbol": sym,
                "signals": len(evs),
                "bought_eod": bought_eod,
                "bought_opt": bought_opt,
                "best_eod": best_eod,
                "best_opt": best_opt,
            }
        )
    by_symbol.sort(
        key=lambda r: (
            r["best_opt"]["avg_ret"] if r["best_opt"]["avg_ret"] is not None else -1e9,
            r["bought_opt"]["avg_ret"]
            if r["bought_opt"]["avg_ret"] is not None
            else -1e9,
        ),
        reverse=True,
    )

    # Helper for grouping events into buckets
    def _group_events(bucket_fn) -> list[dict]:
        grouped: dict[str, list[dict]] = {}
        order: dict[str, int] = {}
        for ev in events_out:
            ord_k, lbl = bucket_fn(ev)
            if lbl is None:
                continue
            order[lbl] = ord_k
            grouped.setdefault(lbl, []).append(ev)
        rows = []
        for lbl in sorted(grouped.keys(), key=lambda k: order[k]):
            evs = grouped[lbl]
            b_opt = _summarize_rule_outcomes(
                [(_pick_ex_ante_candidate(e, "bought"), opt_h_key) for e in evs]
            )
            b_eod = _summarize_rule_outcomes(
                [(_pick_ex_ante_candidate(e, "bought"), "EOD") for e in evs]
            )
            k_opt = _summarize_rule_outcomes(
                [
                    (_pick_ex_ante_candidate(e, f"rank:{best_rk}"), opt_h_key)
                    for e in evs
                ]
            )
            k_eod = _summarize_rule_outcomes(
                [(_pick_ex_ante_candidate(e, f"rank:{best_rk}"), "EOD") for e in evs]
            )
            rows.append(
                {
                    "bucket": lbl,
                    "signals": len(evs),
                    "bought_opt": b_opt,
                    "bought_eod": b_eod,
                    "best_opt": k_opt,
                    "best_eod": k_eod,
                }
            )
        return rows

    # 3. Entry RSI Bucket Breakdown
    def _rsi_bucket(ev: dict):
        r = ev.get("rsi")
        if r is None:
            return (99, "RSI Missing")
        if r <= 20.0:
            return (1, "RSI <= 20")
        if r <= 25.0:
            return (2, "RSI 20-25")
        if r <= 30.0:
            return (3, "RSI 25-30")
        if r <= 35.0:
            return (4, "RSI 30-35")
        return (5, "RSI > 35")

    by_rsi = _group_events(_rsi_bucket)

    # 4. Time-of-Day (ET) Breakdown
    def _tod_bucket(ev: dict):
        dt_utc = _opt_parse_utc(ev.get("option_buy_dt_utc"))
        if dt_utc is None:
            return (99, "Unknown")
        et = dt_utc.astimezone(MARKET_TZ)
        mins = et.hour * 60 + et.minute
        if mins < 10 * 60 + 30:
            return (1, "09:30-10:30 ET (Open)")
        if mins < 12 * 60:
            return (2, "10:30-12:00 ET (Mid-AM)")
        if mins < 14 * 60:
            return (3, "12:00-14:00 ET (Midday)")
        return (4, "14:00-16:00 ET (PM)")

    by_time_of_day = _group_events(_tod_bucket)

    # 5. Kinematics Regime Breakdown
    def _regime_bucket(ev: dict):
        kin = ev.get("kinematics") or {}
        reg = kin.get("regime")
        v = kin.get("v")
        a = kin.get("a")
        if reg:
            return (1, str(reg))
        if v is not None and a is not None:
            if v > 0 and a > 0:
                return (2, "v>0, a>0 (Thrust)")
            if v <= 0 and a > 0:
                return (3, "v<=0, a>0 (Decel)")
            return (4, "v/a Bearish")
        return (99, "No Kinematics")

    by_regime = _group_events(_regime_bucket)

    # 6. Candidate Spread% & Delta Breakdown (across ALL scored candidates -2 ITM..+4 OTM)
    def _group_candidates(cand_bucket_fn) -> list[dict]:
        grouped: dict[str, list[dict]] = {}
        order: dict[str, int] = {}
        for ev in events_out:
            for c in ev.get("candidates") or []:
                if c.get("session_return_pct") is None:
                    continue
                ord_k, lbl = cand_bucket_fn(c)
                if lbl is None:
                    continue
                order[lbl] = ord_k
                grouped.setdefault(lbl, []).append(c)
        rows = []
        for lbl in sorted(grouped.keys(), key=lambda k: order[k]):
            cs = grouped[lbl]
            st_opt = _summarize_rule_outcomes([(c, opt_h_key) for c in cs])
            st_eod = _summarize_rule_outcomes([(c, "EOD") for c in cs])
            sprds = [c["spread_pct"] for c in cs if c.get("spread_pct") is not None]
            rows.append(
                {
                    "bucket": lbl,
                    "count": len(cs),
                    "avg_spread": _avg_or_none(sprds, 1),
                    "opt": st_opt,
                    "eod": st_eod,
                }
            )
        return rows

    def _spread_bucket(c: dict):
        sp = c.get("spread_pct")
        if sp is None:
            return (99, None)
        if sp <= 1.0:
            return (1, "Spread <= 1.0%")
        if sp <= 2.5:
            return (2, "Spread 1.0-2.5%")
        if sp <= 5.0:
            return (3, "Spread 2.5-5.0%")
        if sp <= 10.0:
            return (4, "Spread 5.0-10.0%")
        return (5, "Spread > 10.0%")

    def _delta_bucket(c: dict):
        d = c.get("delta")
        if d is None:
            return (99, None)
        ad = abs(d)
        if ad < 0.25:
            return (1, "Delta < 0.25")
        if ad < 0.40:
            return (2, "Delta 0.25-0.40")
        if ad < 0.55:
            return (3, "Delta 0.40-0.55")
        if ad < 0.70:
            return (4, "Delta 0.55-0.70")
        return (5, "Delta >= 0.70")

    by_spread = _group_candidates(_spread_bucket)
    by_delta = _group_candidates(_delta_bucket)

    # 7. Auto-Discovered Top Ex-Ante Filter Combinations (non-hindsight)
    min_sample = max(3, min(15, len(events_out) // 25)) if events_out else 1
    rsi_filters = [
        ("Any RSI", lambda e: True),
        ("RSI<=30", lambda e: e.get("rsi") is not None and e["rsi"] <= 30.0),
        ("RSI<=25", lambda e: e.get("rsi") is not None and e["rsi"] <= 25.0),
    ]
    spread_filters = [
        ("Any Spread", None),
        ("Spread<=3%", 3.0),
        ("Spread<=2%", 2.0),
    ]
    rank_modes = [
        ("-2 ITM", "rank:-2"),
        ("-1 ITM", "rank:-1"),
        ("0 ATM", "rank:0"),
        ("+1 OTM", "rank:1"),
        ("+2 OTM", "rank:2"),
        ("Delta 0.45-0.65", "delta_mid"),
    ]
    horizons_test = list(dict.fromkeys([opt_h_key, "15m", "30m", "EOD"]))

    combo_results = []
    for r_lbl, r_fn in rsi_filters:
        sub_evs = [e for e in events_out if r_fn(e)]
        if len(sub_evs) < min_sample:
            continue
        for sp_lbl, sp_cap in spread_filters:
            for rk_lbl, mode in rank_modes:
                picked = []
                for e in sub_evs:
                    c = _pick_ex_ante_candidate(e, mode)
                    if c is None:
                        continue
                    if sp_cap is not None and (
                        c.get("spread_pct") is None or c["spread_pct"] > sp_cap
                    ):
                        continue
                    picked.append(c)
                if len(picked) < min_sample:
                    continue
                for h_k in horizons_test:
                    st = _summarize_rule_outcomes([(c, h_k) for c in picked])
                    if st["n"] < min_sample or st["avg_ret"] is None:
                        continue
                    combo_results.append(
                        {
                            "description": f"{r_lbl} | {sp_lbl} | {rk_lbl} | Exit {h_k}",
                            **st,
                        }
                    )

    combo_results.sort(
        key=lambda row: (
            row["avg_ret"],
            row["win_rate"] or -1.0,
            row["n"],
        ),
        reverse=True,
    )
    top_combos = combo_results[:8]

    return {
        "opt_hold_key": opt_h_key,
        "best_rank": best_rk,
        "best_rank_label": best_rk_lbl,
        "ex_ante_rules": ex_ante_rules,
        "by_symbol": by_symbol,
        "by_rsi": by_rsi,
        "by_spread": by_spread,
        "by_delta": by_delta,
        "by_time_of_day": by_time_of_day,
        "by_regime": by_regime,
        "top_live_combos": top_combos,
        "min_combo_sample": min_sample,
    }
