"""Log, minute-summary kinematics, and executed-trade loaders for findthewinners."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from lib.findthewinners.common import (
    UTC,
    _OPTION_KV_KEY_RE,
    _OPTION_LOG_HEADER_RE,
    _infer_spot_from_chain_snapshot,
    _opt_parse_utc,
    _opt_safe_float,
    _parse_chain_tz_stamp,
    _parse_occ_contract,
    _parse_optionchain_file_meta,
    minute_utc,
)

__all__ = [
    "_infer_spot_from_chain_snapshot",
    "_load_minute_summary_kinematics_index",
    "_parse_chain_tz_stamp",
    "_parse_option_log_timestamp",
    "_parse_optionchain_file_meta",
    "_read_logged_trades",
]


def _load_minute_summary_kinematics_index(
    log_root: Path, show_input_files: bool = True
) -> dict:
    """Load {(minute_utc_iso, symbol): kinematics_dict} from minute-summary logs."""
    if not log_root.exists() or not log_root.is_dir():
        if show_input_files:
            print(
                f"[INPUT minute_summary] Directory not found: {log_root}",
                flush=True,
            )
        return {}

    files = sorted(
        p
        for p in (
            list(log_root.glob("minute-summary-*.jsonl"))
            + list(log_root.glob("minute-summary-*.json"))
        )
        if p.is_file()
    )
    if show_input_files:
        print(
            f"[INPUT minute_summary] Found {len(files)} file(s) in {log_root}",
            flush=True,
        )
    idx: dict[tuple[str, str], dict] = {}
    prov_priority = {
        "TRADINGVIEW": 5,
        "ALPACA": 4,
        "YAHOOFINANCE": 3,
        "TRADIER": 2,
        "TASTYTRADE": 1,
    }

    files_read = 0
    total_files = len(files)
    for file_idx, p in enumerate(files, 1):
        if show_input_files:
            print(
                f"[INPUT minute_summary ({file_idx}/{total_files})] {p}",
                flush=True,
            )
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                files_read += 1
                for raw in f:
                    line = raw.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    if not isinstance(rec, dict):
                        continue
                    dt = _opt_parse_utc(
                        rec.get("minute_start_utc")
                        or rec.get("minute_utc")
                        or rec.get("minute")
                    )
                    if dt is None:
                        continue
                    min_iso = minute_utc(dt).isoformat()
                    top_provider = str(rec.get("provider") or "").strip().upper()
                    syms_block = (
                        rec.get("symbols")
                        if isinstance(rec.get("symbols"), dict)
                        else {}
                    )
                    for sym_k, sym_val in syms_block.items():
                        if not isinstance(sym_val, dict):
                            continue
                        sym_u = str(sym_k).strip().upper()
                        # Shape A: {close, rsi, kinematics, ...} directly under symbol
                        if "close" in sym_val or "rsi" in sym_val or "status" in sym_val:
                            cand = sym_val
                            best_p = top_provider or str(
                                cand.get("provider") or "UNKNOWN"
                            ).upper()
                        else:
                            # Shape B: {provider_name: {close, rsi, ...}}
                            best_p = None
                            cand = None
                            for prov_name in (
                                "TRADINGVIEW",
                                "ALPACA",
                                "YAHOOFINANCE",
                                "TRADIER",
                                "TASTYTRADE",
                            ):
                                c_item = sym_val.get(prov_name)
                                if isinstance(c_item, dict) and (
                                    _opt_safe_float(c_item.get("close"), None)
                                    is not None
                                    or _opt_safe_float(c_item.get("rsi"), None)
                                    is not None
                                ):
                                    best_p, cand = prov_name, c_item
                                    if _opt_safe_float(c_item.get("rsi"), None) is not None:
                                        break
                            if cand is None:
                                for prov_name, c_item in sym_val.items():
                                    if isinstance(c_item, dict):
                                        best_p, cand = str(prov_name).upper(), c_item
                                        break
                        if not isinstance(cand, dict):
                            continue

                        close_v = _opt_safe_float(cand.get("close"), None)
                        rsi_v = _opt_safe_float(cand.get("rsi"), None)
                        if close_v is None and rsi_v is None:
                            continue

                        kin_nested = (
                            cand.get("kinematics")
                            if isinstance(cand.get("kinematics"), dict)
                            else {}
                        )
                        v_val = _opt_safe_float(
                            cand.get("smoothed_velocity")
                            if cand.get("smoothed_velocity") is not None
                            else (
                                cand.get("price_velocity")
                                if cand.get("price_velocity") is not None
                                else kin_nested.get("price_velocity_1m")
                            ),
                            None,
                        )
                        a_val = _opt_safe_float(
                            cand.get("smoothed_acceleration")
                            if cand.get("smoothed_acceleration") is not None
                            else (
                                cand.get("price_acceleration")
                                if cand.get("price_acceleration") is not None
                                else kin_nested.get("price_acceleration_1m")
                            ),
                            None,
                        )
                        regime_val = cand.get("regime") or kin_nested.get("regime")

                        new_entry = {
                            "provider": best_p,
                            "close": close_v,
                            "rsi": rsi_v,
                            "v": v_val,
                            "a": a_val,
                            "regime": regime_val,
                        }
                        existing = idx.get((min_iso, sym_u))
                        if existing is None:
                            idx[(min_iso, sym_u)] = new_entry
                        else:
                            new_score = (
                                1 if rsi_v is not None else 0,
                                prov_priority.get(best_p or "", 0),
                            )
                            old_score = (
                                1 if existing.get("rsi") is not None else 0,
                                prov_priority.get(existing.get("provider") or "", 0),
                            )
                            if new_score > old_score:
                                idx[(min_iso, sym_u)] = new_entry
        except OSError as exc:
            if show_input_files:
                print(
                    f"[INPUT minute_summary ({file_idx}/{total_files})] ERROR reading {p}: {exc}",
                    flush=True,
                )
            continue

    if show_input_files:
        print(
            f"[INPUT minute_summary] Loaded {len(idx)} (minute, symbol) entries from {files_read}/{total_files} file(s)",
            flush=True,
        )
    return idx


def _parse_option_log_timestamp(ts_full: str):
    if not ts_full:
        return None, 0
    s = ts_full.strip()
    ms = 0
    base = s
    if "," in s:
        base, ms_part = s.split(",", 1)
        try:
            ms = int(ms_part[:3].ljust(3, "0"))
        except ValueError:
            ms = 0
    try:
        naive = datetime.strptime(base, "%Y-%m-%d %H:%M:%S").replace(
            microsecond=ms * 1000
        )
        return naive, ms
    except ValueError:
        return None, ms


def _read_logged_trades(
    log_root: Path,
    display_tz: ZoneInfo,
    include_dry_run: bool = False,
    show_input_files: bool = True,
) -> list[dict]:
    """Reconstruct executed (and optionally dry-run) option trades from logs."""
    buys: list[dict] = []
    sells: list[dict] = []

    for subdir, stream in (("option_buyer", "BUY"), ("option_seller", "SELL")):
        d = log_root / subdir
        if not d.exists() or not d.is_dir():
            if show_input_files:
                print(f"[INPUT {subdir}] Directory not found: {d}", flush=True)
            continue
        log_files = sorted(p for p in d.glob("*.log") if p.is_file())
        if show_input_files:
            print(
                f"[INPUT {subdir}] Found {len(log_files)} file(s) in {d}",
                flush=True,
            )
        total_logs = len(log_files)
        for file_idx, path in enumerate(log_files, 1):
            if show_input_files:
                print(
                    f"[INPUT {subdir} ({file_idx}/{total_logs})] {path}",
                    flush=True,
                )
            try:
                raw_lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
            except OSError as exc:
                if show_input_files:
                    print(
                        f"[INPUT {subdir} ({file_idx}/{total_logs})] ERROR reading {path}: {exc}",
                        flush=True,
                    )
                continue

            file_recs = []
            canceled_oids: set[str] = set()
            utc_votes = 0
            disp_votes = 0
            for raw in raw_lines:
                line = raw.strip()
                if not line:
                    continue
                is_cancel_line = (
                    "OPTION_BUY_LIMIT_CANCELED" in line
                    or "OPTION_BUY_ORPHAN_LIMIT_CANCELED" in line
                    or "OPTION_SELL_LIMIT_CANCELED" in line
                    or "OPTION_SELL_ORPHAN_LIMIT_CANCELED" in line
                )
                if stream == "BUY":
                    is_target = "OPTION_BUY_SUBMITTED" in line or (
                        include_dry_run and "OPTION_BUY_DRY_RUN" in line
                    )
                else:
                    is_target = "OPTION_SELL_SUBMITTED" in line or (
                        include_dry_run and "OPTION_SELL_DRY_RUN" in line
                    )
                if not is_target and not is_cancel_line and "minute=" not in line:
                    continue
                m = _OPTION_LOG_HEADER_RE.match(line)
                if not m:
                    continue
                ts_full, _, event, rest = (
                    m.group(1),
                    m.group(2),
                    m.group(3),
                    (m.group(4) or "").strip(),
                )
                kv_m = list(_OPTION_KV_KEY_RE.finditer(rest))
                kv = {}
                for idx, km in enumerate(kv_m):
                    k = km.group(1)
                    v_start = km.end()
                    v_end = (
                        kv_m[idx + 1].start() if idx + 1 < len(kv_m) else len(rest)
                    )
                    kv[k] = rest[v_start:v_end].strip()

                if is_cancel_line:
                    c_oid = str(kv.get("order_id") or "").strip()
                    if c_oid and c_oid.lower() not in {"none", "n/a", "na"}:
                        canceled_oids.add(c_oid)
                    continue

                naive, _ = _parse_option_log_timestamp(ts_full)
                if naive is None:
                    continue
                dt_utc = naive.replace(tzinfo=UTC)
                dt_disp = naive.replace(tzinfo=display_tz)
                hint = None
                raw_min = kv.get("minute")
                if raw_min and raw_min not in {"n/a", "none", "None"}:
                    p_min = _opt_parse_utc(raw_min)
                    if p_min is not None:
                        diff_u = abs((dt_utc - p_min).total_seconds())
                        diff_d = abs((dt_disp - p_min).total_seconds())
                        if diff_u + 1800.0 < diff_d and diff_u < 7200.0:
                            hint = "utc"
                            utc_votes += 1
                        elif diff_d + 1800.0 < diff_u and diff_d < 7200.0:
                            hint = "display"
                            disp_votes += 1

                if is_target:
                    file_recs.append((event, kv, naive, hint, "DRY_RUN" in event))

            file_is_utc = utc_votes > 0 and utc_votes > disp_votes
            seen_order_ids: set[str] = set()
            for event, kv, naive, hint, is_dry in file_recs:
                oid = str(kv.get("order_id") or "").strip()
                if oid and oid.lower() not in {"none", "n/a", "na"}:
                    if oid in canceled_oids:
                        continue
                    if oid in seen_order_ids:
                        continue
                    seen_order_ids.add(oid)
                use_utc = (hint == "utc") or (hint is None and file_is_utc)
                exec_dt = (
                    naive.replace(tzinfo=UTC)
                    if use_utc
                    else naive.replace(tzinfo=display_tz).astimezone(UTC)
                )
                if stream == "BUY":
                    und = str(kv.get("symbol") or "").strip().upper()
                    con = str(kv.get("contract") or "").strip().upper()
                else:
                    und = str(kv.get("underlying") or "").strip().upper()
                    con = str(
                        kv.get("contract") or kv.get("symbol") or ""
                    ).strip().upper()
                if con and (not und or und in {"NONE", "N/A"}):
                    _, und, _, _, _ = _parse_occ_contract(con)
                if not con or con in {"NONE", "N/A"}:
                    continue
                _, parsed_und, _, _, expiry = _parse_occ_contract(con)
                if not und or und in {"NONE", "N/A"}:
                    und = parsed_und

                qty_val = _opt_safe_float(kv.get("qty"), 1.0) or 1.0
                ask_px = _opt_safe_float(kv.get("ask"), None)
                bid_px = _opt_safe_float(kv.get("bid"), None)
                lim_px = _opt_safe_float(kv.get("limit_price"), None)
                tot_buy = _opt_safe_float(kv.get("total_purchase"), None)
                tot_sell = _opt_safe_float(kv.get("total_sale"), None)

                unit_px = None
                if stream == "BUY":
                    if tot_buy is not None and tot_buy > 0 and qty_val > 0:
                        unit_px = round(tot_buy / (qty_val * 100.0), 4)
                    else:
                        unit_px = lim_px or ask_px or bid_px
                    buys.append(
                        {
                            "contract": con,
                            "underlying": und,
                            "expiry": expiry,
                            "dt_utc": exec_dt,
                            "price": unit_px,
                            "qty": qty_val,
                            "order_id": oid or None,
                            "dry_run": is_dry,
                            "reason": kv.get("trigger") or event,
                        }
                    )
                else:
                    if tot_sell is not None and tot_sell > 0 and qty_val > 0:
                        unit_px = round(tot_sell / (qty_val * 100.0), 4)
                    else:
                        unit_px = lim_px or bid_px or ask_px
                    sells.append(
                        {
                            "contract": con,
                            "underlying": und,
                            "expiry": expiry,
                            "dt_utc": exec_dt,
                            "price": unit_px,
                            "qty": qty_val,
                            "order_id": oid or None,
                            "dry_run": is_dry,
                            "reason": kv.get("kind") or kv.get("trigger") or event,
                        }
                    )

    buys.sort(key=lambda r: r["dt_utc"])
    sells.sort(key=lambda r: r["dt_utc"])

    trades = []
    used_sells = set()
    for b in buys:
        matched_sell = None
        for idx, s in enumerate(sells):
            if idx in used_sells:
                continue
            if s["contract"] != b["contract"]:
                continue
            if s["dt_utc"] >= b["dt_utc"]:
                matched_sell = s
                used_sells.add(idx)
                break

        entry_p = b.get("price")
        exit_p = matched_sell.get("price") if matched_sell else None
        sold_dt = matched_sell.get("dt_utc") if matched_sell else None
        hold_min = (
            round((sold_dt - b["dt_utc"]).total_seconds() / 60.0, 2)
            if sold_dt is not None
            else None
        )
        pnl_pct = (
            round(((exit_p - entry_p) / entry_p) * 100.0, 2)
            if (entry_p and exit_p and entry_p > 0)
            else None
        )
        pnl_dollars = (
            round((exit_p - entry_p) * 100.0 * b["qty"], 2)
            if (entry_p and exit_p)
            else None
        )
        trades.append(
            {
                "status": "closed" if matched_sell else "open",
                "contract": b["contract"],
                "underlying": b["underlying"],
                "expiry": b["expiry"],
                "entry_price": entry_p,
                "exit_price": exit_p,
                "purchased_dt": b["dt_utc"],
                "sold_dt": sold_dt,
                "hold_minutes": hold_min,
                "total_pnl_pct": pnl_pct,
                "total_pnl_dollars": pnl_dollars,
                "dry_run": b["dry_run"],
                "reason": (
                    matched_sell.get("reason") if matched_sell else b.get("reason")
                ),
            }
        )
    if show_input_files:
        print(
            f"[INPUT option_trades] Parsed {len(buys)} BUY and {len(sells)} SELL log record(s) -> {len(trades)} trade(s)",
            flush=True,
        )
    return trades
