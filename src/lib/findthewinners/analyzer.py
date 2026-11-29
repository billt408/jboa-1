"""Core session option-strike winner evaluator (Buy Time vs End of Session)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from lib.findthewinners.bars import (
    _fetch_option_bars_alpaca,
    _fetch_option_bars_tastytrade,
    _lookup_bar_carry_forward,
    _lookup_bar_near,
    _lookup_session_end_bar,
)
from lib.findthewinners.common import (
    HOLD_DURATION_BUCKETS,
    MARKET_TZ,
    MINUTE,
    UTC,
    _STRIKE_RANK_LABELS,
    _avg_or_none,
    _fmt_dollars,
    _infer_spot_from_chain_snapshot,
    _opt_parse_utc,
    _opt_safe_float,
    _parse_occ_contract,
    _parse_optionchain_file_meta,
    as_utc,
    minute_utc,
    session_bounds_for_dt,
)
from lib.findthewinners.loaders import (
    _load_minute_summary_kinematics_index,
    _read_logged_trades,
)
from lib.findthewinners.strategy import _compute_overall_strategy_summary

__all__ = ["analyze_session_winners"]


def analyze_session_winners(
    log_root: Path,
    display_tz: ZoneInfo,
    api_key: str = "",
    api_secret: str = "",
    symbol_filter: str = "",
    date_filter: str = "",
    limit: int | None = None,
    include_dry_run: bool = False,
    executed_only: bool = False,
    bars_override: dict | None = None,
    now_utc: datetime | None = None,
    show_input_files: bool = True,
    bar_provider: str = "",
    tastytrade_client_secret: str = "",
    tastytrade_refresh_token: str = "",
    tastytrade_client_id: str = "",
    tastytrade_prod_base_url: str = "https://api.tastyworks.com",
) -> dict:
    """Run strike analyzer logic from option buy time to end of session."""
    chain_dir = log_root / "optionchains"
    sym_q = str(symbol_filter or "").strip().upper()
    date_q = str(date_filter or "").strip()
    ref_now = as_utc(now_utc or datetime.now(UTC))

    if show_input_files:
        print(
            f"[INPUT dir] logs_dir={log_root} | optionchains={chain_dir}",
            flush=True,
        )

    if not chain_dir.exists() or not chain_dir.is_dir():
        if show_input_files:
            print(
                f"[INPUT optionchains] Directory not found: {chain_dir}",
                flush=True,
            )
        return {
            "log_root": str(log_root),
            "chain_dir": str(chain_dir),
            "symbol_filter": sym_q,
            "date_filter": date_q,
            "executed_only": bool(executed_only),
            "bars_available": False,
            "bars_note": f"Option chain directory not found: {chain_dir}",
            "summary": {
                "total_signals": 0,
                "unique_symbols": 0,
                "executed_signals": 0,
                "by_rank": [],
                "best_rank_session": None,
                "overall_strategy": None,
            },
            "events": [],
            "winners_by_symbol": [],
        }

    kin_index = _load_minute_summary_kinematics_index(
        log_root, show_input_files=show_input_files
    )
    all_trades = _read_logged_trades(
        log_root,
        display_tz=display_tz,
        include_dry_run=include_dry_run,
        show_input_files=show_input_files,
    )

    buy_records = []
    sell_records = []
    skipped_chains = 0
    error_chains_by_sym: dict[str, int] = {}

    chain_files = sorted(p for p in chain_dir.glob("*.json") if p.is_file())
    total_chains = len(chain_files)
    if show_input_files:
        print(
            f"[INPUT optionchains] Found {total_chains} file(s) in {chain_dir}",
            flush=True,
        )

    for chain_idx, path in enumerate(chain_files, 1):
        try:
            payload = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        except Exception as exc:
            skipped_chains += 1
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> SKIPPED (read/JSON error: {exc})",
                    flush=True,
                )
            continue
        if not isinstance(payload, dict) or payload.get("error"):
            skipped_chains += 1
            if isinstance(payload, dict):
                err_meta = _parse_optionchain_file_meta(
                    path, payload, display_tz=display_tz
                )
                if err_meta.get("symbol"):
                    error_chains_by_sym[err_meta["symbol"]] = (
                        error_chains_by_sym.get(err_meta["symbol"], 0) + 1
                    )
            reason = (
                f"error={payload.get('error')}"
                if isinstance(payload, dict)
                else "non-dict JSON"
            )
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> SKIPPED ({reason})",
                    flush=True,
                )
            continue
        meta = _parse_optionchain_file_meta(path, payload, display_tz=display_tz)
        if not meta["symbol"]:
            skipped_chains += 1
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> SKIPPED (no symbol)",
                    flush=True,
                )
            continue
        if sym_q and meta["symbol"] != sym_q:
            skipped_chains += 1
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> SKIPPED (symbol {meta['symbol']} != {sym_q})",
                    flush=True,
                )
            continue
        if date_q:
            local_day_str = meta["dt_utc"].astimezone(MARKET_TZ).date().isoformat()
            disp_day_str = meta["dt_utc"].astimezone(display_tz).date().isoformat()
            if date_q not in {local_day_str, disp_day_str}:
                skipped_chains += 1
                if show_input_files:
                    print(
                        f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> SKIPPED (date {local_day_str}/{disp_day_str} != {date_q})",
                        flush=True,
                    )
                continue
        ts_disp = meta["dt_utc"].astimezone(display_tz).strftime("%Y-%m-%d %H:%M:%S %Z")
        if meta["signal"] == "BUY":
            buy_records.append((meta["dt_utc"], path, payload, meta))
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> INCLUDED (BUY | {meta['symbol']} | {ts_disp})",
                    flush=True,
                )
        elif meta["signal"] == "SELL":
            sell_records.append((meta["dt_utc"], path, payload, meta))
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> INCLUDED (SELL | {meta['symbol']} | {ts_disp})",
                    flush=True,
                )
        else:
            skipped_chains += 1
            if show_input_files:
                print(
                    f"[INPUT optionchain ({chain_idx}/{total_chains})] {path} -> SKIPPED (signal={meta['signal']!r})",
                    flush=True,
                )

    if show_input_files:
        print(
            f"[INPUT optionchains] Scanned {total_chains} file(s): "
            f"{len(buy_records)} BUY, {len(sell_records)} SELL, {skipped_chains} skipped",
            flush=True,
        )

    prematched_by_path: dict[Path, dict] = {}
    unmatched_details: list[dict] = []
    if executed_only:
        raw_buy_count = len(buy_records)
        filtered_trades = []
        for tr in all_trades:
            if sym_q and tr.get("underlying") != sym_q:
                continue
            p_dt = tr.get("purchased_dt")
            if p_dt is None:
                continue
            if date_q:
                local_day_str = p_dt.astimezone(MARKET_TZ).date().isoformat()
                disp_day_str = p_dt.astimezone(display_tz).date().isoformat()
                if date_q not in {local_day_str, disp_day_str}:
                    continue
            filtered_trades.append(tr)

        # Match each actual executed trade 1-to-1 with its best BUY option-chain snapshot
        filtered_trades.sort(key=lambda t: t["purchased_dt"], reverse=True)
        used_paths: set[Path] = set()
        matched_buy_records = []
        unmatched_trades = []

        for tr in filtered_trades:
            p_dt = tr["purchased_dt"]
            tr_con = str(tr.get("contract") or "").strip().upper()
            best_rec = None
            best_score = None
            for rec in buy_records:
                signal_dt, rec_path, rec_payload, rec_meta = rec
                if rec_path in used_paths:
                    continue
                if rec_meta["symbol"] != tr["underlying"]:
                    continue
                diff = (p_dt - signal_dt).total_seconds()
                if not (-120.0 <= diff <= 600.0):
                    continue
                has_contract = any(
                    isinstance(c, dict)
                    and str(c.get("contract") or "").strip().upper() == tr_con
                    for c in (rec_payload.get("chain_snapshot") or [])
                )
                is_opt_buyer_chain = "OPTION_BUYER" in rec_path.name.upper()
                score = (
                    1 if has_contract else 0,
                    1 if is_opt_buyer_chain else 0,
                    -abs(diff),
                )
                if best_score is None or score > best_score:
                    best_score = score
                    best_rec = rec
            if best_rec is not None:
                used_paths.add(best_rec[1])
                prematched_by_path[best_rec[1]] = tr
                matched_buy_records.append(best_rec)
            else:
                unmatched_trades.append(tr)

        for tr in unmatched_trades:
            p_dt = tr["purchased_dt"]
            und = tr.get("underlying") or ""
            same_sym = [rec for rec in buy_records if rec[3].get("symbol") == und]
            nearest_all = min(
                same_sym,
                key=lambda r: abs((p_dt - r[0]).total_seconds()),
                default=None,
            )
            nearest_unused = min(
                [r for r in same_sym if r[1] not in used_paths],
                key=lambda r: abs((p_dt - r[0]).total_seconds()),
                default=None,
            )
            err_cnt = error_chains_by_sym.get(und, 0)
            if nearest_all is not None:
                diff_all = round((p_dt - nearest_all[0]).total_seconds(), 1)
                snap_ts = (
                    nearest_all[0]
                    .astimezone(display_tz)
                    .strftime("%Y-%m-%d %H:%M:%S %Z")
                )
                claimed_note = (
                    " [already claimed by another trade]"
                    if nearest_all[1] in used_paths and nearest_unused is None
                    else ""
                )
                diag = (
                    f"closest BUY snapshot {snap_ts} (diff={diff_all:+.0f}s, "
                    f"outside [-120s,+600s]){claimed_note}; {len(same_sym)} valid BUY chain(s)"
                )
            else:
                diag = f"0 valid BUY snapshots for {und}"
            if err_cnt:
                diag += f"; {err_cnt} skipped/error chain file(s)"
            unmatched_details.append(
                {
                    "symbol": und,
                    "contract": tr.get("contract"),
                    "purchased_dt": p_dt,
                    "purchased_disp": p_dt.astimezone(display_tz).strftime(
                        "%Y-%m-%d %H:%M:%S %Z"
                    ),
                    "entry_price": tr.get("entry_price"),
                    "reason": tr.get("reason"),
                    "diag": diag,
                }
            )

        buy_records = matched_buy_records
        if show_input_files:
            print(
                f"[INPUT executed_only] Matched {len(buy_records)} executed trade(s) to BUY snapshots "
                f"(filtered out {raw_buy_count - len(buy_records)} untraded/duplicate BUY snapshot(s))",
                flush=True,
            )
            if unmatched_details:
                print(
                    f"[INPUT executed_only] Note: {len(unmatched_details)} executed trade(s) had no matching "
                    f"optionchain BUY snapshot within [-120s, +600s]:",
                    flush=True,
                )
                for u in unmatched_details:
                    px_s = (
                        f"${u['entry_price']:.2f}"
                        if u["entry_price"] is not None
                        else "--"
                    )
                    print(
                        f"[INPUT executed_only]   Unmatched: {u['symbol']} | {u['contract']} | "
                        f"bought {u['purchased_disp']} | entry={px_s} | {u['diag']}",
                        flush=True,
                    )

    buy_records.sort(key=lambda item: item[0], reverse=True)
    if limit is not None and limit > 0:
        if show_input_files and len(buy_records) > limit:
            print(
                f"[INPUT optionchains] Applying --limit {limit}: keeping {limit} most recent BUY file(s) out of {len(buy_records)}",
                flush=True,
            )
        buy_records = buy_records[:limit]

    sell_by_sym_exp: dict[tuple[str, str], list] = {}
    for s_dt, _, s_payload, s_meta in sell_records:
        key = (s_meta["symbol"], s_meta["expiry"] or "")
        by_con = {}
        for c in s_payload.get("chain_snapshot") or []:
            if isinstance(c, dict) and c.get("contract"):
                by_con[str(c["contract"]).strip().upper()] = c
        sell_by_sym_exp.setdefault(key, []).append((s_dt, s_meta, by_con))

    prepared_events = []
    bar_ranges: dict[str, tuple[datetime, datetime]] = {}

    for signal_dt, path, payload, meta in buy_records:
        sym = meta["symbol"]
        spot, spot_source = _infer_spot_from_chain_snapshot(
            payload, signal_dt, sym, kin_index
        )
        if spot is None or spot <= 0:
            continue

        raw_opt_type = str(payload.get("option_type") or "").strip().upper()
        right = "PUT" if raw_opt_type == "PUT" else "CALL"
        chain = [
            dict(c)
            for c in (payload.get("chain_snapshot") or [])
            if isinstance(c, dict)
            and _opt_safe_float(c.get("strike"), None) is not None
            and c.get("contract")
        ]
        if not raw_opt_type and chain:
            _, _, first_r, _, _ = _parse_occ_contract(chain[0]["contract"])
            if first_r in {"CALL", "PUT"}:
                right = first_r

        # Match executed trade by underlying + purchase time [-120s, +600s]
        matched_trade = prematched_by_path.get(path)
        if matched_trade is None:
            best_tdiff = None
            for tr in all_trades:
                if tr["underlying"] != sym:
                    continue
                p_dt = tr.get("purchased_dt")
                if p_dt is None:
                    continue
                diff = (p_dt - signal_dt).total_seconds()
                if -120.0 <= diff <= 600.0:
                    if best_tdiff is None or abs(diff) < best_tdiff:
                        best_tdiff = abs(diff)
                        matched_trade = tr

        # Determine effective option buy time and NYSE session close
        option_buy_dt = (
            matched_trade["purchased_dt"]
            if (matched_trade and matched_trade.get("purchased_dt"))
            else signal_dt
        )
        buy_time_source = "executed_trade" if matched_trade else "signal_snapshot"
        buy_min = minute_utc(option_buy_dt)

        session_open_dt, session_close_dt = session_bounds_for_dt(option_buy_dt)
        session_in_progress = ref_now < session_close_dt
        eval_end_dt = (
            min(session_close_dt, minute_utc(ref_now) + MINUTE)
            if session_in_progress
            else session_close_dt
        )
        if eval_end_dt <= buy_min:
            eval_end_dt = session_close_dt

        # Match SELL exit-time option chain snapshot (prefer closest to session end if no trade sell)
        matched_sell_chain = None
        exp_key = (sym, meta["expiry"] or "")
        sell_cands = sell_by_sym_exp.get(exp_key, [])
        if sell_cands:
            best_sdiff = None
            for cand_dt, _, by_con in sell_cands:
                if buy_min <= cand_dt <= session_close_dt + timedelta(minutes=5):
                    sd = abs((session_close_dt - cand_dt).total_seconds())
                    if best_sdiff is None or sd < best_sdiff:
                        best_sdiff = sd
                        matched_sell_chain = by_con

        # Assign OTM ranks matching get_one_contract (+2 == 2nd OTM)
        if right == "CALL":
            itm_atm = sorted(
                [c for c in chain if float(c["strike"]) <= spot],
                key=lambda c: float(c["strike"]),
                reverse=True,
            )
            otm = sorted(
                [c for c in chain if float(c["strike"]) > spot],
                key=lambda c: float(c["strike"]),
            )
        else:
            itm_atm = sorted(
                [c for c in chain if float(c["strike"]) >= spot],
                key=lambda c: float(c["strike"]),
            )
            otm = sorted(
                [c for c in chain if float(c["strike"]) < spot],
                key=lambda c: float(c["strike"]),
                reverse=True,
            )

        ranked_cands = []
        for idx, c in enumerate(itm_atm[:3]):
            ranked_cands.append((-idx, c))
        for idx, c in enumerate(otm[:4], start=1):
            ranked_cands.append((idx, c))
        ranked_cands.sort(key=lambda pair: pair[0])

        start_req = buy_min - MINUTE
        end_req = eval_end_dt + MINUTE
        cand_list = []
        for rank, c in ranked_cands:
            con = str(c.get("contract") or "").strip().upper()
            if con and end_req > start_req:
                prev_r = bar_ranges.get(con)
                if prev_r is None:
                    bar_ranges[con] = (start_req, end_req)
                else:
                    bar_ranges[con] = (
                        min(prev_r[0], start_req),
                        max(prev_r[1], end_req),
                    )
            cand_list.append((rank, c, con))

        base_kin = (
            kin_index.get((buy_min.isoformat(), sym))
            or kin_index.get(((buy_min - MINUTE).isoformat(), sym))
            or {}
        )
        # Underlying spot at end of session from minute summaries (if present)
        end_min_probe = minute_utc(eval_end_dt)
        spot_eod = None
        for off_m in (0, -1, -2, -3, -5):
            k_eod = kin_index.get(
                ((end_min_probe + timedelta(minutes=off_m)).isoformat(), sym)
            )
            if k_eod and k_eod.get("close") and k_eod["close"] > 0:
                spot_eod = round(float(k_eod["close"]), 4)
                break

        prepared_events.append(
            {
                "event_id": path.name,
                "filename": path.name,
                "symbol": sym,
                "right": right,
                "expiry": meta["expiry"],
                "rsi": meta["rsi"] if meta["rsi"] is not None else base_kin.get("rsi"),
                "signal_dt": signal_dt,
                "option_buy_dt": option_buy_dt,
                "buy_time_source": buy_time_source,
                "buy_min": buy_min,
                "session_open_dt": session_open_dt,
                "session_close_dt": session_close_dt,
                "eval_end_dt": eval_end_dt,
                "session_in_progress": session_in_progress,
                "spot_price": spot,
                "spot_source": spot_source,
                "spot_eod": spot_eod,
                "kinematics": base_kin,
                "matched_trade": matched_trade,
                "matched_sell_chain": matched_sell_chain,
                "cand_list": cand_list,
            }
        )

    if bars_override is not None:
        bars_map = bars_override
        bars_available = True
        bars_note = f"Using supplied option bar dataset ({len(bars_map)} contracts)"
    else:
        pref = str(bar_provider or "").strip().lower()
        has_alp = bool(api_key and api_secret)
        has_tt = bool(tastytrade_client_secret and tastytrade_refresh_token)
        if pref == "tastytrade" or (pref != "alpaca" and not has_alp and has_tt):
            bars_map, bars_available, bars_note = _fetch_option_bars_tastytrade(
                bar_ranges,
                client_secret=tastytrade_client_secret,
                refresh_token=tastytrade_refresh_token,
                client_id=tastytrade_client_id,
                prod_base_url=tastytrade_prod_base_url,
            )
        else:
            bars_map, bars_available, bars_note = _fetch_option_bars_alpaca(
                bar_ranges, api_key=api_key, api_secret=api_secret
            )

    rank_stats = {
        rk: {
            "otm_rank": rk,
            "label": _STRIKE_RANK_LABELS[rk],
            "asks": [],
            "spreads": [],
            "deltas": [],
            "ret_15m": [],
            "ret_30m": [],
            "ret_60m": [],
            "ret_session": [],
            "pnl_session": [],
            "ret_peak": [],
            "winner_count": 0,
        }
        for rk in range(-2, 5)
    }

    events_out = []
    executed_count = 0

    for ev in prepared_events:
        tr = ev["matched_trade"]
        if tr is not None:
            executed_count += 1
        matched_con = tr.get("contract") if tr else None
        sell_chain = ev["matched_sell_chain"]

        candidates_out = []
        for rk, c, con in ev["cand_list"]:
            bid = _opt_safe_float(c.get("bid"), 0.0) or 0.0
            ask = _opt_safe_float(c.get("ask"), 0.0) or 0.0
            mid = _opt_safe_float(c.get("mid"), None)
            if mid is None and bid > 0 and ask > 0:
                mid = round((bid + ask) / 2.0, 4)
            spread_pct = _opt_safe_float(c.get("spread_pct"), None)
            if spread_pct is None and mid and mid > 0 and ask >= bid:
                spread_pct = round(((ask - bid) / mid) * 100.0, 2)
            delta_v = _opt_safe_float(c.get("delta"), None)
            iv_v = _opt_safe_float(c.get("iv"), None)
            oi_raw = _opt_safe_float(c.get("open_interest"), None)
            oi_v = int(oi_raw) if oi_raw is not None else None

            con_bars = bars_map.get(con, {})
            entry_bar_px = _lookup_bar_near(con_bars, ev["buy_min"])
            entry_ref = (
                ask
                if ask > 0
                else (
                    mid
                    if (mid and mid > 0)
                    else (_opt_safe_float(c.get("last_price"), None) or entry_bar_px)
                )
            )
            entry_source = (
                "chain_ask"
                if ask > 0
                else ("chain_mid" if (mid and mid > 0) else "bar_or_last")
            )

            # Intraday checkpoints for hold-duration analysis (separate exact bars vs carry-forward)
            session_mins_rem = max(
                0.0, round((ev["eval_end_dt"] - ev["buy_min"]).total_seconds() / 60.0, 1)
            )
            horizons = {}
            for h_key, h_mins, _ in HOLD_DURATION_BUCKETS:
                t_min = ev["buy_min"] + timedelta(minutes=h_mins)
                if t_min <= ev["eval_end_dt"]:
                    exact_px = _lookup_bar_near(con_bars, t_min)
                    if exact_px is not None:
                        px = exact_px
                        is_exact = True
                    else:
                        px = _lookup_bar_carry_forward(con_bars, ev["buy_min"], t_min)
                        is_exact = False
                else:
                    px = None
                    is_exact = False
                if px is not None and entry_ref and entry_ref > 0:
                    ret_p = round(((px - entry_ref) / entry_ref) * 100.0, 2)
                    pnl_d = round((px - entry_ref) * 100.0, 2)
                    horizons[h_key] = {
                        "price": round(px, 4),
                        "ret_pct": ret_p,
                        "pnl_dollars": pnl_d,
                        "is_exact": is_exact,
                    }
                    if is_exact and h_key in {"15m", "30m", "60m"}:
                        rank_stats[rk][f"ret_{h_key}"].append(ret_p)
                else:
                    horizons[h_key] = None

            # Core metric: Option Buy Time vs End of Session
            eod_px, eod_bar_dt, eod_source = _lookup_session_end_bar(
                con_bars,
                ev["buy_min"],
                ev["eval_end_dt"],
                sell_chain,
                con,
                ev["session_close_dt"],
            )
            session_ret_pct = None
            session_pnl_dollars = None
            session_price_diff = None
            if eod_px is not None and entry_ref and entry_ref > 0:
                session_price_diff = round(eod_px - entry_ref, 4)
                session_ret_pct = round(((eod_px - entry_ref) / entry_ref) * 100.0, 2)
                session_pnl_dollars = round((eod_px - entry_ref) * 100.0, 2)
                rank_stats[rk]["ret_session"].append(session_ret_pct)
                rank_stats[rk]["pnl_session"].append(session_pnl_dollars)

            # Peak & Max Drawdown between buy_min and eval_end_dt
            peak_px = None
            peak_dt = None
            trough_px = None
            trough_dt = None
            for bm, bval in sorted(con_bars.items()):
                if ev["buy_min"] < bm <= ev["eval_end_dt"]:
                    cand_h = bval.get("h") or bval.get("c")
                    cand_l = bval.get("l") or bval.get("c")
                    if cand_h and (peak_px is None or cand_h > peak_px):
                        peak_px = cand_h
                        peak_dt = bm
                    if cand_l and (trough_px is None or cand_l < trough_px):
                        trough_px = cand_l
                        trough_dt = bm

            peak_ret_pct = None
            max_dd_pct = None
            if peak_px is not None and entry_ref and entry_ref > 0:
                peak_ret_pct = round(((peak_px - entry_ref) / entry_ref) * 100.0, 2)
                rank_stats[rk]["ret_peak"].append(peak_ret_pct)
            if trough_px is not None and entry_ref and entry_ref > 0:
                max_dd_pct = round(((trough_px - entry_ref) / entry_ref) * 100.0, 2)

            peak_minutes = (
                max(0.0, round((peak_dt - ev["buy_min"]).total_seconds() / 60.0, 1))
                if peak_dt is not None
                else None
            )
            trough_minutes = (
                max(0.0, round((trough_dt - ev["buy_min"]).total_seconds() / 60.0, 1))
                if trough_dt is not None
                else None
            )

            if ask > 0:
                rank_stats[rk]["asks"].append(ask)
            if spread_pct is not None:
                rank_stats[rk]["spreads"].append(spread_pct)
            if delta_v is not None:
                rank_stats[rk]["deltas"].append(delta_v)

            candidates_out.append(
                {
                    "otm_rank": rk,
                    "label": _STRIKE_RANK_LABELS.get(rk, f"{rk:+d}"),
                    "contract": con,
                    "strike": round(float(c["strike"]), 4),
                    "bid": round(bid, 4),
                    "ask": round(ask, 4),
                    "mid": mid,
                    "spread_pct": spread_pct,
                    "delta": delta_v,
                    "iv": iv_v,
                    "open_interest": oi_v,
                    "entry_price": round(float(entry_ref), 4)
                    if entry_ref is not None
                    else None,
                    "entry_source": entry_source,
                    "session_end_price": round(float(eod_px), 4)
                    if eod_px is not None
                    else None,
                    "session_end_bar_utc": eod_bar_dt.isoformat()
                    if eod_bar_dt
                    else None,
                    "session_end_source": eod_source,
                    "session_price_diff": session_price_diff,
                    "session_return_pct": session_ret_pct,
                    "session_pnl_dollars": session_pnl_dollars,
                    "peak_price": round(float(peak_px), 4)
                    if peak_px is not None
                    else None,
                    "peak_return_pct": peak_ret_pct,
                    "peak_time_utc": peak_dt.isoformat() if peak_dt else None,
                    "peak_minutes": peak_minutes,
                    "trough_minutes": trough_minutes,
                    "max_drawdown_pct": max_dd_pct,
                    "session_minutes_remaining": session_mins_rem,
                    "is_current_pick": rk == 2,
                    "is_matched_contract": bool(matched_con and matched_con == con),
                    "horizons": horizons,
                }
            )

        # Rank candidates for this BUY event by Buy Time -> End of Session return %
        scored = [
            c for c in candidates_out if c.get("session_return_pct") is not None
        ]
        scored.sort(
            key=lambda c: (
                c["session_return_pct"],
                c["session_pnl_dollars"] or -1e9,
                -(c["spread_pct"] if c["spread_pct"] is not None else 999.0),
                -abs(c["otm_rank"] - 2),
            ),
            reverse=True,
        )
        ev_winner = scored[0] if scored else None
        ev_runner_up = scored[1] if len(scored) > 1 else None
        if ev_winner is not None and ev_winner["otm_rank"] in rank_stats:
            rank_stats[ev_winner["otm_rank"]]["winner_count"] += 1

        hold_to_close_mins = round(
            (ev["eval_end_dt"] - ev["option_buy_dt"]).total_seconds() / 60.0, 1
        )
        spot_chg_pct = (
            round(((ev["spot_eod"] - ev["spot_price"]) / ev["spot_price"]) * 100.0, 2)
            if (ev["spot_eod"] is not None and ev["spot_price"] > 0)
            else None
        )

        events_out.append(
            {
                "event_id": ev["event_id"],
                "filename": ev["filename"],
                "symbol": ev["symbol"],
                "right": ev["right"],
                "expiry": ev["expiry"],
                "rsi": round(float(ev["rsi"]), 2) if ev["rsi"] is not None else None,
                "signal_dt_utc": ev["signal_dt"].isoformat(),
                "option_buy_dt_utc": ev["option_buy_dt"].isoformat(),
                "option_buy_display": ev["option_buy_dt"]
                .astimezone(display_tz)
                .strftime("%Y-%m-%d %H:%M:%S %Z"),
                "buy_time_source": ev["buy_time_source"],
                "session_close_dt_utc": ev["session_close_dt"].isoformat(),
                "session_close_display": ev["session_close_dt"]
                .astimezone(display_tz)
                .strftime("%Y-%m-%d %H:%M:%S %Z"),
                "eval_end_dt_utc": ev["eval_end_dt"].isoformat(),
                "eval_end_display": ev["eval_end_dt"]
                .astimezone(display_tz)
                .strftime("%Y-%m-%d %H:%M:%S %Z"),
                "session_in_progress": ev["session_in_progress"],
                "hold_to_close_minutes": hold_to_close_mins,
                "spot_price": ev["spot_price"],
                "spot_source": ev["spot_source"],
                "spot_eod": ev["spot_eod"],
                "spot_change_pct": spot_chg_pct,
                "kinematics": ev["kinematics"],
                "matched_trade": tr,
                "winner": ev_winner,
                "runner_up": ev_runner_up,
                "candidates": candidates_out,
            }
        )

    # Aggregate scoreboard by strike rank
    by_rank_out = []
    best_rank_session = None
    for rk in range(-2, 5):
        st = rank_stats[rk]
        cnt = max(len(st["asks"]), len(st["ret_session"]), len(st["ret_15m"]))
        if cnt == 0:
            continue
        avg_sess = _avg_or_none(st["ret_session"])
        wins_sess = sum(1 for v in st["ret_session"] if v > 0)
        win_rate_sess = (
            round((wins_sess / len(st["ret_session"])) * 100.0, 1)
            if st["ret_session"]
            else None
        )
        row = {
            "otm_rank": rk,
            "label": st["label"],
            "count": cnt,
            "avg_entry_ask": _avg_or_none(st["asks"]),
            "avg_spread_pct": _avg_or_none(st["spreads"], 1),
            "avg_delta": _avg_or_none(st["deltas"], 2),
            "avg_ret_15m": _avg_or_none(st["ret_15m"]),
            "avg_ret_30m": _avg_or_none(st["ret_30m"]),
            "avg_ret_60m": _avg_or_none(st["ret_60m"]),
            "avg_ret_session": avg_sess,
            "avg_pnl_session": _avg_or_none(st["pnl_session"]),
            "avg_ret_peak": _avg_or_none(st["ret_peak"]),
            "win_rate_session": win_rate_sess,
            "winner_count": st["winner_count"],
        }
        by_rank_out.append(row)
        if avg_sess is not None and (
            best_rank_session is None or avg_sess > best_rank_session["avg_ret"]
        ):
            best_rank_session = {
                "otm_rank": rk,
                "label": st["label"],
                "avg_ret": avg_sess,
            }

    # Select ONE winning contract per symbol across all analyzed BUY events
    events_by_sym: dict[str, list[dict]] = {}
    for ev in events_out:
        events_by_sym.setdefault(ev["symbol"], []).append(ev)

    winners_by_symbol = []
    for sym in sorted(events_by_sym.keys()):
        sym_events = events_by_sym[sym]
        best_pair = None
        for ev in sym_events:
            for c in ev["candidates"]:
                if c.get("session_return_pct") is None:
                    continue
                score = (
                    c["session_return_pct"],
                    c["session_pnl_dollars"] or -1e9,
                    -(c["spread_pct"] if c["spread_pct"] is not None else 999.0),
                    -abs(c["otm_rank"] - 2),
                )
                if best_pair is None or score > best_pair[0]:
                    best_pair = (score, ev, c)

        if best_pair is None:
            latest_ev = sym_events[0]
            winners_by_symbol.append(
                {
                    "symbol": sym,
                    "signals_analyzed": len(sym_events),
                    "has_winner": False,
                    "reason_unavailable": "No option bars or session-end prices available for candidate strikes.",
                    "event": latest_ev,
                    "winner": None,
                    "runner_up": None,
                    "default_plus2": None,
                    "reasons": [
                        f"Analyzed {len(sym_events)} BUY signal(s), but Alpaca 1m option bars/session-end quotes were unavailable."
                    ],
                }
            )
            continue

        _, win_ev, win_c = best_pair
        # Runner-up among other candidates in the winning event (or across symbol events)
        same_ev_others = [
            c
            for c in win_ev["candidates"]
            if c["contract"] != win_c["contract"]
            and c.get("session_return_pct") is not None
        ]
        same_ev_others.sort(
            key=lambda c: (
                c["session_return_pct"],
                c["session_pnl_dollars"] or -1e9,
            ),
            reverse=True,
        )
        runner_up = same_ev_others[0] if same_ev_others else None
        plus2_cand = next(
            (c for c in win_ev["candidates"] if c["otm_rank"] == 2), None
        )

        # Build detailed human-readable reasons explaining why this contract won
        reasons = []
        s_ret = win_c["session_return_pct"]
        s_pnl = win_c["session_pnl_dollars"]
        reasons.append(
            f"Highest Buy-Time-to-Session-End return for {sym}: "
            f"{s_ret:+.2f}% ({_fmt_dollars(s_pnl, 2)} per 1 contract) "
            f"from ${win_c['entry_price']:.2f} ({win_c['entry_source']}) at buy time "
            f"to ${win_c['session_end_price']:.2f} ({win_c['session_end_source']}) at session end."
        )
        reasons.append(
            f"Ranked #1 of {len(same_ev_others) + 1} scored strikes (-2 ITM to +4 OTM) "
            f"in {win_ev['option_buy_display']} signal"
            + (
                f" (best across {len(sym_events)} BUY signals for {sym})."
                if len(sym_events) > 1
                else "."
            )
        )
        if runner_up is not None:
            margin_pct = round(s_ret - runner_up["session_return_pct"], 2)
            margin_usd = round(
                (s_pnl or 0.0) - (runner_up["session_pnl_dollars"] or 0.0), 2
            )
            reasons.append(
                f"Beat #2 runner-up {runner_up['contract']} ({runner_up['label']}, "
                f"{runner_up['session_return_pct']:+.2f}%) by {margin_pct:+.2f} percentage points "
                f"({_fmt_dollars(margin_usd, 2)}/contract)."
            )
        if plus2_cand is not None:
            if plus2_cand["contract"] == win_c["contract"]:
                reasons.append(
                    "Confirmed the default +2 OTM selection rule was optimal at session close."
                )
            elif plus2_cand.get("session_return_pct") is not None:
                diff_p2 = round(s_ret - plus2_cand["session_return_pct"], 2)
                reasons.append(
                    f"Outperformed default +2 OTM ({plus2_cand['contract']}, "
                    f"{plus2_cand['session_return_pct']:+.2f}%) by {diff_p2:+.2f} percentage points."
                )
        if win_c.get("peak_return_pct") is not None:
            pk_t = (
                _opt_parse_utc(win_c["peak_time_utc"])
                .astimezone(display_tz)
                .strftime("%H:%M %Z")
                if win_c.get("peak_time_utc")
                else "n/a"
            )
            dd_txt = (
                f", max drawdown {win_c['max_drawdown_pct']:+.2f}%"
                if win_c.get("max_drawdown_pct") is not None
                else ""
            )
            reasons.append(
                f"Intraday trajectory reached a session peak of ${win_c['peak_price']:.2f} "
                f"({win_c['peak_return_pct']:+.2f}% at {pk_t}){dd_txt}."
            )
        if (
            win_ev.get("spot_eod") is not None
            and win_ev.get("spot_change_pct") is not None
        ):
            reasons.append(
                f"Underlying {sym} moved from ${win_ev['spot_price']:.2f} at buy time "
                f"to ${win_ev['spot_eod']:.2f} at session end ({win_ev['spot_change_pct']:+.2f}%), "
                f"giving this {win_c['label']} (${win_c['strike']:.2f} {win_ev['right']}) strike strong leverage."
            )
        meta_bits = []
        if win_c.get("delta") is not None:
            meta_bits.append(f"Delta {win_c['delta']:.2f}")
        if win_c.get("iv") is not None:
            meta_bits.append(f"IV {win_c['iv'] * 100.0:.1f}%")
        if win_c.get("spread_pct") is not None:
            meta_bits.append(f"Entry Spread {win_c['spread_pct']:.1f}%")
        if win_c.get("open_interest") is not None:
            meta_bits.append(f"OI {win_c['open_interest']}")
        if win_ev.get("rsi") is not None:
            meta_bits.append(f"Buy RSI {win_ev['rsi']:.2f}")
        if (win_ev.get("kinematics") or {}).get("regime"):
            meta_bits.append(f"Regime {win_ev['kinematics']['regime']}")
        if meta_bits:
            reasons.append("Entry profile: " + " | ".join(meta_bits) + ".")

        winners_by_symbol.append(
            {
                "symbol": sym,
                "signals_analyzed": len(sym_events),
                "has_winner": True,
                "event": win_ev,
                "winner": win_c,
                "runner_up": runner_up,
                "default_plus2": plus2_cand,
                "reasons": reasons,
            }
        )

    overall_strategy = _compute_overall_strategy_summary(
        events_out=events_out,
        winners_by_symbol=winners_by_symbol,
        by_rank_out=by_rank_out,
        best_rank_session=best_rank_session,
    )

    return {
        "log_root": str(log_root),
        "chain_dir": str(chain_dir),
        "symbol_filter": sym_q,
        "date_filter": date_q,
        "executed_only": bool(executed_only),
        "unmatched_trades": unmatched_details,
        "bars_available": bars_available,
        "bars_note": bars_note,
        "summary": {
            "total_signals": len(events_out),
            "unique_symbols": len(winners_by_symbol),
            "executed_signals": executed_count,
            "by_rank": by_rank_out,
            "best_rank_session": best_rank_session,
            "overall_strategy": overall_strategy,
        },
        "events": events_out,
        "winners_by_symbol": winners_by_symbol,
    }
