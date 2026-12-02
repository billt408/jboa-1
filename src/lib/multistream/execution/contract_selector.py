"""Ex-ante option contract selector, OTM ranking, and capital budget sizing helpers.

Extracted from ``lib/multistream/execution/position_monitor.py`` with zero changes
to budget caps, buffer withholding math, OTM rank assignment, or composite/delta
ex-ante contract scoring.
"""

import json
import math

from lib.multistream.occ_utils import (
    _opt_safe_float,
    _parse_occ_contract,
)

__all__ = [
    "_assign_chain_otm_ranks",
    "_calculate_budget_scaled_qty",
    "_compute_max_single_contract_budget",
    "_select_ex_ante_option_contract",
]


def _calculate_budget_scaled_qty(
    desired_qty,
    unit_price,
    *,
    max_single_trade_dollars=0.0,
    invest_buffer_withhold_pct=0.0,
    available_to_invest=None,
    balance_invested=None,
    spent_this_cycle=0.0,
    multiplier=100.0,
):
    """Auto-scale option contract qty (whole integer >= 1) to stay within both
    max_single_trade_dollars and the invest_buffer_withhold_pct capital ceiling.

    Returns (effective_qty, reject_reason, details_dict).
    If even 1 contract exceeds a configured limit, returns (0, reason, details_dict).
    """
    orig_qty = max(1, int(desired_qty or 1))
    cap_single = max(0.0, float(max_single_trade_dollars or 0.0))
    withhold_pct = min(100.0, max(0.0, float(invest_buffer_withhold_pct or 0.0)))
    spent = max(0.0, float(spent_this_cycle or 0.0))
    details = {
        "original_qty": orig_qty,
        "scaled_qty": orig_qty,
        "scaled_down": False,
        "scale_reason": None,
        "contract_cost": None,
        "max_single_trade_dollars": cap_single,
        "invest_buffer_withhold_pct": withhold_pct,
        "max_investable_balance": None,
        "remaining_investable_budget": None,
        "single_trade_max_qty": orig_qty,
        "buffer_max_qty": orig_qty,
    }

    if unit_price is None or isinstance(unit_price, bool):
        if cap_single > 0 or withhold_pct > 0:
            return 0, "missing_price_for_budget_check", details
        return orig_qty, None, details
    try:
        up = float(unit_price)
    except (TypeError, ValueError):
        if cap_single > 0 or withhold_pct > 0:
            return 0, "missing_price_for_budget_check", details
        return orig_qty, None, details
    if not math.isfinite(up) or up <= 0:
        if cap_single > 0 or withhold_pct > 0:
            return 0, "missing_price_for_budget_check", details
        return orig_qty, None, details

    contract_cost = round(up * float(multiplier), 2)
    details["contract_cost"] = contract_cost
    if contract_cost <= 0:
        return 0, "missing_price_for_budget_check", details

    # 1) Single-trade dollar cap
    if cap_single > 0:
        s_qty = int(math.floor((cap_single + 1e-9) / contract_cost))
        while s_qty > 0 and round(s_qty * contract_cost, 2) > round(cap_single, 2):
            s_qty -= 1
        single_max_qty = max(0, s_qty)
    else:
        single_max_qty = orig_qty
    details["single_trade_max_qty"] = single_max_qty

    # 2) Investable balance buffer ceiling (available + invested) * (1 - withhold_pct/100)
    if available_to_invest is not None and balance_invested is not None:
        adj_avail = max(0.0, float(available_to_invest) - spent)
        adj_inv = max(0.0, float(balance_invested) + spent)
        total_base = round(adj_avail + adj_inv, 2)
        max_investable = round(total_base * (1.0 - withhold_pct / 100.0), 2)
        remaining_budget = round(
            max(0.0, min(adj_avail, max_investable - adj_inv)), 2
        )
        details["max_investable_balance"] = max_investable
        details["remaining_investable_budget"] = remaining_budget
        b_qty = int(math.floor((remaining_budget + 1e-9) / contract_cost))
        while b_qty > 0 and round(b_qty * contract_cost, 2) > remaining_budget:
            b_qty -= 1
        buffer_max_qty = max(0, b_qty)
    elif withhold_pct > 0:
        return 0, "account_balance_unavailable", details
    else:
        buffer_max_qty = orig_qty
    details["buffer_max_qty"] = buffer_max_qty

    effective_qty = int(min(orig_qty, single_max_qty, buffer_max_qty))
    details["scaled_qty"] = effective_qty

    if effective_qty < 1:
        if single_max_qty < 1 and (cap_single > 0):
            return 0, "max_single_trade_exceeded", details
        return 0, "invest_buffer_exceeded", details

    if effective_qty < orig_qty:
        details["scaled_down"] = True
        hit_single = cap_single > 0 and single_max_qty < orig_qty and single_max_qty <= buffer_max_qty
        hit_buffer = buffer_max_qty < orig_qty and buffer_max_qty <= single_max_qty
        if hit_single and hit_buffer:
            details["scale_reason"] = "max_single_trade_and_invest_buffer"
        elif hit_single:
            details["scale_reason"] = "max_single_trade_cap"
        else:
            details["scale_reason"] = "invest_buffer_cap"
    return effective_qty, None, details


def _compute_max_single_contract_budget(
    *,
    max_single_trade_dollars=0.0,
    invest_buffer_withhold_pct=0.0,
    available_to_invest=None,
    balance_invested=None,
    spent_this_cycle=0.0,
):
    """Compute the maximum dollar budget available for a single 1-contract option purchase.

    Matches the exact capital math in _calculate_budget_scaled_qty().
    Returns None when no budget ceiling is active.
    """
    cap_single = max(0.0, _opt_safe_float(max_single_trade_dollars, 0.0) or 0.0)
    withhold_pct = min(
        100.0, max(0.0, _opt_safe_float(invest_buffer_withhold_pct, 0.0) or 0.0)
    )
    spent = max(0.0, _opt_safe_float(spent_this_cycle, 0.0) or 0.0)

    bounds = []
    if cap_single > 0.0:
        bounds.append(cap_single)
    raw_avail = _opt_safe_float(available_to_invest, None)
    raw_inv = _opt_safe_float(balance_invested, None)
    if withhold_pct > 0.0 and raw_avail is not None and raw_inv is not None:
        raw_avail = max(0.0, raw_avail)
        raw_inv = max(0.0, raw_inv)
        total_investable = raw_avail + raw_inv
        max_allowed_invested = total_investable * max(0.0, (100.0 - withhold_pct) / 100.0)
        rem_budget = max(0.0, min(raw_avail, max_allowed_invested - raw_inv)) - spent
        bounds.append(max(0.0, rem_budget))
    if not bounds:
        return None
    return min(bounds)


def _assign_chain_otm_ranks(chain_snapshot, spot_price, desired_right="CALL"):
    """Assign exact findthewinners.py OTM ranks to a pruned chain_snapshot list.

    For CALL: strike <= spot sorted descending gets 0 (ATM), -1 (1 ITM), -2 (2 ITM), ...
              strike > spot sorted ascending gets +1 (1 OTM), +2 (2 OTM), +3, +4, ...
    For PUT:  strike >= spot sorted ascending gets 0 (ATM), -1 (1 ITM), -2 (2 ITM), ...
              strike < spot sorted descending gets +1 (1 OTM), +2 (2 OTM), +3, +4, ...
    Returns a list of normalized candidate dicts sorted by otm_rank ascending.
    """
    right_norm = str(desired_right or "CALL").strip().upper()
    if right_norm not in {"CALL", "PUT"}:
        right_norm = "CALL"
    spot = _opt_safe_float(spot_price, None)
    if not isinstance(chain_snapshot, list) or not chain_snapshot or spot is None or spot <= 0:
        return []

    valid_rows = []
    for raw in chain_snapshot:
        if not isinstance(raw, dict):
            continue
        con = str(raw.get("contract") or raw.get("symbol") or "").strip().upper()
        if not con:
            continue
        is_occ, _, parsed_right, parsed_strike, _ = _parse_occ_contract(con)
        strike = _opt_safe_float(raw.get("strike"), parsed_strike)
        if strike is None or strike <= 0:
            continue
        item_right = parsed_right if (is_occ and parsed_right in {"CALL", "PUT"}) else None
        bid = _opt_safe_float(raw.get("bid"), None)
        ask = _opt_safe_float(raw.get("ask"), None)
        if bid is not None and bid <= 0:
            bid = None
        if ask is not None and ask <= 0:
            ask = None
        mid = _opt_safe_float(raw.get("mid"), None)
        if (mid is None or mid <= 0) and bid is not None and ask is not None and ask >= bid:
            mid = round((bid + ask) / 2.0, 4)
        spread_pct = _opt_safe_float(raw.get("spread_pct"), None)
        if spread_pct is None and bid is not None and ask is not None and mid is not None and mid > 0 and ask >= bid:
            spread_pct = round(((ask - bid) / mid) * 100.0, 2)
        delta = _opt_safe_float(raw.get("delta"), None)
        theta = _opt_safe_float(raw.get("theta"), None)
        iv = _opt_safe_float(raw.get("iv"), None)
        oi_raw = _opt_safe_float(raw.get("open_interest"), None)
        vol_raw = _opt_safe_float(raw.get("volume"), None)
        valid_rows.append(
            {
                "raw": raw,
                "contract": con,
                "right": item_right,
                "strike": float(strike),
                "bid": bid,
                "ask": ask,
                "mid": mid,
                "spread_pct": spread_pct,
                "delta": delta,
                "abs_delta": abs(delta) if delta is not None else None,
                "theta": theta,
                "iv": iv,
                "open_interest": int(oi_raw) if oi_raw is not None and oi_raw >= 0 else None,
                "volume": int(vol_raw) if vol_raw is not None and vol_raw >= 0 else None,
            }
        )

    if right_norm == "CALL":
        itm_atm = sorted(
            [c for c in valid_rows if c["strike"] <= spot],
            key=lambda c: c["strike"],
            reverse=True,
        )
        otm = sorted(
            [c for c in valid_rows if c["strike"] > spot],
            key=lambda c: c["strike"],
        )
    else:
        itm_atm = sorted(
            [c for c in valid_rows if c["strike"] >= spot],
            key=lambda c: c["strike"],
        )
        otm = sorted(
            [c for c in valid_rows if c["strike"] < spot],
            key=lambda c: c["strike"],
            reverse=True,
        )

    ranked = []
    for idx, c in enumerate(itm_atm):
        row = dict(c)
        row["otm_rank"] = -idx
        ranked.append(row)
    for idx, c in enumerate(otm, start=1):
        row = dict(c)
        row["otm_rank"] = idx
        ranked.append(row)
    ranked.sort(key=lambda c: c["otm_rank"])
    return ranked


def _select_ex_ante_option_contract(
    clean_payload,
    *,
    mode="atm_itm_low_spread",
    desired_right="CALL",
    spot_hint=None,
    max_spread_pct=5.0,
    target_delta=0.55,
    delta_min=0.45,
    delta_max=0.70,
    min_open_interest=0,
    min_volume=0,
    max_contract_dollars=None,
    budget_stepdown=True,
    limit_aggression=0.25,
    order_type="limit",
    open_contracts=None,
    require_right_match=True,
):
    """Select an option contract from clean_payload using strictly live, zero-hindsight ex-ante rules.

    Mirrors findthewinners.py :: _pick_ex_ante_candidate() plus live liquidity and budget step-down.
    Returns (selected_raw_dict_or_None, metadata_dict, reject_reason_or_None).
    """
    sel_mode = str(mode or "plus2_otm").strip().lower()
    right_norm = str(desired_right or "CALL").strip().upper()
    held_set = {str(s).strip().upper() for s in (open_contracts or ())}

    payload = None
    if isinstance(clean_payload, dict):
        payload = clean_payload
    elif isinstance(clean_payload, str) and clean_payload.strip():
        try:
            parsed = json.loads(clean_payload)
            if isinstance(parsed, dict):
                payload = parsed
        except Exception:
            payload = None

    if not isinstance(payload, dict):
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=no_chain_payload)"

    chain = payload.get("chain_snapshot")
    if not isinstance(chain, list) or not chain:
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=empty_chain_snapshot)"

    spot = _opt_safe_float(payload.get("spot_ask_price"), None)
    if spot is None or spot <= 0:
        spot = _opt_safe_float(spot_hint, None)
    if spot is None or spot <= 0:
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=no_spot_price)"

    ranked = _assign_chain_otm_ranks(chain, spot, desired_right=right_norm)
    if not ranked:
        return None, {"mode": sel_mode}, f"no_candidate_matched(mode={sel_mode},reason=no_rankable_strikes)"

    # Helper to estimate 1-contract cost using the exact same pricing rule as evaluate_and_buy()
    def _est_1ct_cost(cand):
        b, a = cand.get("bid"), cand.get("ask")
        if b is None or a is None or b <= 0 or a < b:
            return None
        if str(order_type or "limit").strip().lower() == "limit":
            raw_lp = b + (a - b) * min(1.0, max(0.0, float(limit_aggression)))
            px = round(max(0.01, min(a, max(b, raw_lp))), 2)
        else:
            px = a
        return px * 100.0

    # Stage 1: Hard ex-ante quality & liquidity filters (pre-budget)
    pre_budget_pool = []
    counts = {
        "total": len(ranked),
        "right": 0,
        "held": 0,
        "quote": 0,
        "spread": 0,
        "oi": 0,
        "vol": 0,
        "budget": 0,
    }
    max_spr = max(0.0, float(max_spread_pct or 0.0))
    min_oi = max(0, int(min_open_interest or 0))
    min_vol = max(0, int(min_volume or 0))
    min_rejected_spread = None

    for c in ranked:
        if require_right_match and c["right"] is not None and c["right"] != right_norm:
            counts["right"] += 1
            continue
        if c["contract"] in held_set:
            counts["held"] += 1
            continue
        if c["bid"] is None or c["ask"] is None or c["bid"] <= 0 or c["ask"] < c["bid"]:
            counts["quote"] += 1
            continue
        if max_spr > 0 and (c["spread_pct"] is None or c["spread_pct"] > max_spr):
            counts["spread"] += 1
            if c["spread_pct"] is not None:
                if min_rejected_spread is None or c["spread_pct"] < min_rejected_spread:
                    min_rejected_spread = c["spread_pct"]
            continue
        if min_oi > 0 and (c["open_interest"] is None or c["open_interest"] < min_oi):
            counts["oi"] += 1
            continue
        if min_vol > 0 and (c["volume"] is None or c["volume"] < min_vol):
            counts["vol"] += 1
            continue
        c["est_1ct_cost"] = _est_1ct_cost(c)
        pre_budget_pool.append(c)

    if not pre_budget_pool:
        min_spr_tag = (
            f",min_spr={min_rejected_spread:.2f}%>{max_spr:.2f}%"
            if (counts["spread"] > 0 and min_rejected_spread is not None)
            else ""
        )
        return (
            None,
            {"mode": sel_mode, "counts": counts},
            (
                f"no_candidate_matched(mode={sel_mode},total={counts['total']},"
                f"bad_quote={counts['quote']},wide_spr={counts['spread']}{min_spr_tag},"
                f"low_oi={counts['oi']},low_vol={counts['vol']},held={counts['held']})"
            ),
        )

    # Stage 2: Budget filter (when budget_stepdown is True and max_contract_dollars is active)
    budget_cap = _opt_safe_float(max_contract_dollars, None)
    if budget_stepdown and budget_cap is not None:
        pool = []
        for c in pre_budget_pool:
            cost = c.get("est_1ct_cost")
            if cost is not None and cost <= budget_cap + 1e-6:
                pool.append(c)
            else:
                counts["budget"] += 1
    else:
        pool = list(pre_budget_pool)

    if not pool:
        return (
            None,
            {"mode": sel_mode, "counts": counts, "budget_cap": budget_cap},
            (
                f"no_candidate_matched(mode={sel_mode},reason=all_over_budget,"
                f"pre_budget={len(pre_budget_pool)},budget_cap=${budget_cap:.2f})"
                if budget_cap is not None
                else f"no_candidate_matched(mode={sel_mode},reason=empty_pool)"
            ),
        )

    def _spr_key(c):
        return c["spread_pct"] if c["spread_pct"] is not None else 999.0

    def _near_window(cands):
        w = [c for c in cands if -2 <= c["otm_rank"] <= 4]
        return w if w else cands

    chosen = None
    stepped_down = False
    score_val = None

    fixed_rank_map = {
        "itm2": -2,
        "itm1": -1,
        "atm": 0,
        "otm1": 1,
        "plus2_otm": 2,
    }
    if sel_mode in fixed_rank_map:
        target_rk = fixed_rank_map[sel_mode]
        chosen = next((c for c in pool if c["otm_rank"] == target_rk), None)
        if chosen is None and budget_stepdown and budget_cap is not None:
            # Step down outward only if the target rank existed pre-budget and was dropped for cost
            had_pre_budget = any(c["otm_rank"] == target_rk for c in pre_budget_pool)
            if had_pre_budget:
                cheaper = [c for c in pool if target_rk < c["otm_rank"] <= 4]
                if cheaper:
                    chosen = min(cheaper, key=lambda c: (c["otm_rank"], _spr_key(c)))
                    stepped_down = True

    elif sel_mode == "atm_itm_low_spread":
        primary = [c for c in pool if c["otm_rank"] in (-1, 0)]
        if primary:
            chosen = min(primary, key=lambda c: (_spr_key(c), abs(c["otm_rank"])))
        elif budget_stepdown and budget_cap is not None:
            had_pre_budget = any(c["otm_rank"] in (-1, 0) for c in pre_budget_pool)
            if had_pre_budget:
                cheaper = [c for c in pool if 1 <= c["otm_rank"] <= 4]
                if cheaper:
                    chosen = min(cheaper, key=lambda c: (c["otm_rank"], _spr_key(c)))
                    stepped_down = True

    elif sel_mode == "delta_mid":
        d_lo = min(float(delta_min), float(delta_max))
        d_hi = max(float(delta_min), float(delta_max))
        t_d = float(target_delta)
        in_band = [
            c for c in pool if c["abs_delta"] is not None and d_lo <= c["abs_delta"] <= d_hi
        ]
        if in_band:
            chosen = min(
                in_band,
                key=lambda c: (abs(c["abs_delta"] - t_d), _spr_key(c), abs(c["otm_rank"])),
            )
        else:
            with_delta = [c for c in _near_window(pool) if c["abs_delta"] is not None]
            if with_delta:
                chosen = min(
                    with_delta,
                    key=lambda c: (abs(c["abs_delta"] - t_d), _spr_key(c), abs(c["otm_rank"])),
                )
                if budget_stepdown and budget_cap is not None:
                    had_pre_band = any(
                        c["abs_delta"] is not None and d_lo <= c["abs_delta"] <= d_hi
                        for c in pre_budget_pool
                    )
                    if had_pre_band:
                        stepped_down = True

    elif sel_mode == "delta_itm_low_spread":
        d_floor = max(0.55, float(delta_min))
        d_ceil = max(0.85, float(delta_max))
        t_d = float(target_delta)
        itm_delta = [
            c
            for c in pool
            if c["abs_delta"] is not None and d_floor <= c["abs_delta"] <= d_ceil
        ]
        if itm_delta:
            chosen = min(
                itm_delta,
                key=lambda c: (_spr_key(c), abs(c["abs_delta"] - t_d), abs(c["otm_rank"])),
            )
        elif budget_stepdown and budget_cap is not None:
            had_pre_itm = any(
                c["abs_delta"] is not None and d_floor <= c["abs_delta"] <= d_ceil
                for c in pre_budget_pool
            )
            if had_pre_itm:
                fallback_d = [
                    c for c in _near_window(pool) if c["abs_delta"] is not None and c["abs_delta"] >= 0.35
                ]
                if fallback_d:
                    chosen = min(
                        fallback_d,
                        key=lambda c: (abs(c["abs_delta"] - t_d), _spr_key(c), abs(c["otm_rank"])),
                    )
                    stepped_down = True

    elif sel_mode == "composite_score":
        near = _near_window(pool)
        t_d = float(target_delta)
        spr_scale = max(max_spr, 5.0)
        best_pair = None
        for c in near:
            spr = _spr_key(c)
            spread_score = max(0.0, 1.0 - (spr / spr_scale))
            if c["abs_delta"] is not None:
                delta_score = max(0.0, 1.0 - (abs(c["abs_delta"] - t_d) / 0.35))
            else:
                delta_score = max(0.0, 1.0 - (abs(c["otm_rank"] + 0.5) / 4.0))
            if c["volume"] is not None or c["open_interest"] is not None:
                liq_raw = float(c["volume"] or 0) + 0.25 * float(c["open_interest"] or 0)
                liq_score = min(1.0, math.log1p(max(0.0, liq_raw)) / math.log1p(1000.0))
            else:
                liq_score = 0.5
            if c["theta"] is not None and c["mid"] is not None and c["mid"] > 0:
                theta_ratio = abs(c["theta"]) / c["mid"]
                theta_score = max(0.0, 1.0 - (theta_ratio / 0.15))
            else:
                theta_score = 0.5
            comp = (
                0.45 * spread_score
                + 0.35 * delta_score
                + 0.15 * liq_score
                + 0.05 * theta_score
            )
            # Higher composite score wins; tie-break by lower spread, then closer to ATM
            sort_key = (round(comp, 6), -spr, -abs(c["otm_rank"]))
            if best_pair is None or sort_key > best_pair[0]:
                best_pair = (sort_key, c, comp)
        if best_pair is not None:
            chosen = best_pair[1]
            score_val = round(best_pair[2], 3)

    if chosen is None:
        return (
            None,
            {"mode": sel_mode, "counts": counts, "pool_size": len(pool)},
            f"no_candidate_matched(mode={sel_mode},pool={len(pool)},wide_spr={counts['spread']},over_budget={counts['budget']})",
        )

    meta = {
        "mode": sel_mode,
        "contract": chosen["contract"],
        "strike": chosen["strike"],
        "otm_rank": chosen["otm_rank"],
        "spread_pct": chosen["spread_pct"],
        "delta": chosen["delta"],
        "open_interest": chosen["open_interest"],
        "volume": chosen["volume"],
        "est_1ct_cost": chosen.get("est_1ct_cost"),
        "stepped_down": stepped_down,
        "score": score_val,
        "pool_size": len(pool),
    }
    return dict(chosen["raw"]), meta, None
