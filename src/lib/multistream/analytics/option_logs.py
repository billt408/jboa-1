"""Option buyer/seller decision & trade log parsers.

Extracted from multiStreamRSI.py (Step 9 — Analytics & Web Server).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``.
"""

import math
import re
import threading
from collections import OrderedDict, deque
from datetime import datetime, timezone

from lib.multistream import config as _cfg

_OPTION_LOG_FILE_CACHE_LOCK = threading.Lock()
_OPTION_LOG_FILE_CACHE: "OrderedDict[tuple, tuple]" = OrderedDict()
_OPTION_LOG_DATE_COUNTS_CACHE: "OrderedDict[tuple, tuple]" = OrderedDict()
_OPTION_LOG_FILE_CACHE_MAX_ENTRIES = 512

__all__ = [
    "_OPTION_BUY_ANALYSIS_RE",
    "_OPTION_KV_KEY_RE",
    "_OPTION_LOG_HEADER_RE",
    "_OPTION_SELL_ANALYSIS_RE",
    "_list_provider_option_log_files",
    "_normalize_option_log_record_tz",
    "_option_log_is_qualified",
    "_option_log_is_rejected",
    "_parse_option_log_bound_epoch",
    "_parse_option_log_line",
    "_parse_option_log_timestamp",
    "_resolve_latest_option_log_file",
    "display_today_start_epoch",
    "get_option_log_date_counts",
    "read_latest_buy_decisions_by_symbol",
    "read_option_analysis_logs",
    "read_option_trade_log_details",
]


def _resolve_latest_option_log_file(subdir: str, preferred_name: str):
    """Return current session's option log file if non-empty, else newest *.log in subdir."""
    directory = _cfg.LOG_ROOT / subdir
    if not directory.exists() or not directory.is_dir():
        return None
    preferred = directory / preferred_name
    try:
        if preferred.exists() and preferred.is_file() and preferred.stat().st_size > 0:
            return preferred
    except OSError:
        pass
    candidates = []
    for p in directory.glob("*.log"):
        try:
            st = p.stat()
            if p.is_file():
                candidates.append((st.st_size > 0, st.st_mtime, p.name, p))
        except OSError:
            continue
    if not candidates:
        return preferred if preferred.exists() and preferred.is_file() else None
    candidates.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
    return candidates[0][3]


def _list_provider_option_log_files_with_mtime(subdir: str, prefix: str):
    """Return ``[(Path, st_mtime), ...]`` for ``*.log`` files in LOG_ROOT/subdir matching prefix (newest first).

    Does not filter on st_size > 0 because open, actively-appended log files on
    Windows NTFS can report stale st_size == 0 in directory metadata until flushed.
    """
    directory = _cfg.LOG_ROOT / subdir
    if not directory.exists() or not directory.is_dir():
        return []
    prefix_upper = str(prefix or "").upper()
    candidates = []
    for p in directory.glob("*.log"):
        try:
            if not p.is_file():
                continue
            if prefix_upper and not p.name.upper().startswith(prefix_upper):
                continue
            st = p.stat()
            candidates.append((float(st.st_mtime), p.name, p))
        except OSError:
            continue
    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return [(item[2], item[0]) for item in candidates]


def _list_provider_option_log_files(subdir: str, prefix: str):
    """Return all *.log files in LOG_ROOT/subdir matching prefix (newest first)."""
    return [p for p, _mtime in _list_provider_option_log_files_with_mtime(subdir, prefix)]


def _list_all_buyer_log_files_with_mtime(tx_tag: str):
    """Return ``[(Path, st_mtime), ...]`` across both option_buyer and sqqq_buyer (newest first)."""
    combined = list(
        _list_provider_option_log_files_with_mtime(
            "option_buyer", f"{tx_tag}-OPTION_BUYER-"
        )
    )
    combined.extend(
        _list_provider_option_log_files_with_mtime(
            "sqqq_buyer", f"{tx_tag}-SQQQ_BUYER-"
        )
    )
    combined.sort(key=lambda item: (item[1], item[0].name), reverse=True)
    return combined


_OPTION_LOG_HEADER_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}(?:,\d+)?)\s+"
    r"(INFO|WARNING|ERROR|DEBUG|CRITICAL)\s+(\S+)(?:\s+(.*))?$"
)
_OPTION_BUY_ANALYSIS_RE = re.compile(
    r"^minute=(?P<minute>\S+)\s+symbol=(?P<symbol>\S+)\s+provider=(?P<provider>\S+)\s+"
    r"rsi=(?P<rsi>\S+)(?:\s+rsi_30d=(?P<rsi_30d>\S+))?\s+"
    r"v=(?P<v>\S+)\s+a=(?P<a>\S+)\s+projected_delta=(?P<projected_delta>\S+)\s+pnl%=(?P<pnl>\S+)\s+"
    r"decision=(?P<decision>\S+)\s+reason=(?P<reason>.*?)\s+contract=(?P<contract>\S+)"
    r"(?:\s+cadence=(?P<cadence>\S+))?\s*$"
)
_OPTION_SELL_ANALYSIS_RE = re.compile(
    r"^minute=(?P<minute>\S+)\s+contract=(?P<contract>\S+)\s+underlying=(?P<underlying>\S+)\s+"
    r"provider=(?P<provider>\S+)\s+rsi=(?P<rsi>\S+)(?:\s+rsi_30d=(?P<rsi_30d>\S+))?\s+"
    r"v=(?P<v>\S+)\s+a=(?P<a>\S+)\s+projected_delta=(?P<projected_delta>\S+)\s+pnl%=(?P<pnl>\S+)\s+"
    r"decision=(?P<decision>\S+)\s+reason=(?P<reason>.*)$"
)
_OPTION_KV_KEY_RE = re.compile(r"(?:^|\s)([A-Za-z_][A-Za-z0-9_%]*)=")


def _parse_option_log_timestamp(ts_full: str):
    """Parse log header timestamp 'YYYY-MM-DD HH:MM:SS[,mmm]' -> (naive_dt, ms) or (None, 0)."""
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


def _normalize_option_log_record_tz(rec: dict, force_utc_source=None):
    """Normalize log record timestamp to DISPLAY_TZ and compute UTC epoch sort key.

    Older runs before TzFormatter logged %(asctime)s in UTC while newer runs emit
    DISPLAY_TZ; comparing against minute=... (which carries an explicit offset)
    detects legacy UTC lines and normalizes them so BUY/SELL rows sort and
    interleave accurately across files.
    Returns 'utc', 'display', or None indicating detected source timezone.
    """
    ts_full = rec.get("timestamp") or ""
    naive, ms = _parse_option_log_timestamp(ts_full)
    seq = rec.get("_seq", 0)
    if naive is None:
        rec["timestamp_epoch_ms"] = None
        rec["_sort_key"] = (0.0, seq)
        return None

    dt_utc = naive.replace(tzinfo=timezone.utc)
    dt_disp = naive.replace(tzinfo=_cfg.DISPLAY_TZ)
    detected = None
    minute_raw = rec.get("minute")
    if minute_raw and minute_raw not in {"n/a", "none", "None"}:
        try:
            parsed_min = datetime.fromisoformat(
                str(minute_raw).strip().replace("Z", "+00:00")
            )
            if parsed_min.tzinfo is None:
                parsed_min = parsed_min.replace(tzinfo=timezone.utc)
            diff_utc = abs((dt_utc - parsed_min).total_seconds())
            diff_disp = abs((dt_disp - parsed_min).total_seconds())
            if diff_utc + 1800.0 < diff_disp and diff_utc < 7200.0:
                detected = "utc"
            elif diff_disp + 1800.0 < diff_utc and diff_disp < 7200.0:
                detected = "display"
            elif diff_utc <= diff_disp and diff_disp - diff_utc > 900.0:
                detected = "utc"
            else:
                detected = "display"
        except ValueError:
            detected = None

    use_utc = (detected == "utc") or (detected is None and force_utc_source is True)
    if use_utc:
        dt_local = dt_utc.astimezone(_cfg.DISPLAY_TZ)
        rec["timestamp"] = (
            f"{dt_local.strftime('%Y-%m-%d %H:%M:%S')},{ms:03d}"
            if "," in ts_full
            else dt_local.strftime("%Y-%m-%d %H:%M:%S")
        )
        rec["timestamp_short"] = dt_local.strftime("%m-%d %H:%M:%S")
        epoch = dt_utc.timestamp()
    else:
        epoch = dt_disp.astimezone(timezone.utc).timestamp()

    rec["timestamp_epoch_ms"] = int(round(epoch * 1000.0))
    rec["_sort_key"] = (epoch, seq)
    return detected


def _parse_option_log_line(raw_line: str, stream: str, seq: int = 0):
    """Parse one line from option_buyer or option_seller log into a structured record."""
    line = (raw_line or "").strip()
    if not line:
        return None
    m = _OPTION_LOG_HEADER_RE.match(line)
    if not m:
        return None

    ts_full = m.group(1)
    ts_short = ts_full[5:19] if len(ts_full) >= 19 else ts_full
    level = m.group(2)
    event = m.group(3)
    rest = (m.group(4) or "").strip()

    # Ignore startup/config lifecycle banners so an empty log doesn't report phantom Buy/Sell counts
    if event in {
        "OPTION_BUYER_START",
        "OPTION_SELLER_START",
        "OPTION_BUYER_DISABLED",
        "OPTION_SELLER_DISABLED",
        "OPTION_BUY_CYCLE_CAP_REACHED",
        "SQQQ_BUYER_START",
        "SQQQ_BUYER_DISABLED",
        "SQQQ_BUY_CYCLE_CAP_REACHED",
    }:
        return None

    rec = {
        "timestamp": ts_full,
        "timestamp_short": ts_short,
        "level": level,
        "event": event,
        "stream": stream,
        "minute": None,
        "symbol": "none",
        "contract": "n/a",
        "provider": "none",
        "rsi": "n/a",
        "rsi_30d": "n/a",
        "v": "n/a",
        "a": "n/a",
        "projected_delta": "n/a",
        "pnl_pct": "n/a",
        "decision": event,
        "reason": rest,
        "cadence": "1m",
        "raw_message": rest,
        "_seq": seq,
        "_sort_key": (0.0, seq),
    }

    if event == "OPTION_BUY_ANALYSIS":
        bm = _OPTION_BUY_ANALYSIS_RE.match(rest)
        if bm:
            rec["minute"] = bm.group("minute")
            rec["symbol"] = bm.group("symbol")
            rec["provider"] = bm.group("provider")
            rec["rsi"] = bm.group("rsi")
            rec["rsi_30d"] = bm.group("rsi_30d") or "n/a"
            rec["v"] = bm.group("v")
            rec["a"] = bm.group("a")
            rec["projected_delta"] = bm.group("projected_delta")
            rec["pnl_pct"] = bm.group("pnl")
            rec["decision"] = bm.group("decision")
            rec["reason"] = bm.group("reason").strip()
            rec["contract"] = bm.group("contract")
            rec["cadence"] = (bm.group("cadence") or "1m").strip().lower() or "1m"
            return rec

    if event == "OPTION_SELL_ANALYSIS":
        sm = _OPTION_SELL_ANALYSIS_RE.match(rest)
        if sm:
            contract_val = sm.group("contract")
            underlying_val = sm.group("underlying")
            rec["minute"] = sm.group("minute")
            rec["contract"] = contract_val
            rec["symbol"] = (
                underlying_val
                if underlying_val not in {"n/a", "none", ""}
                else contract_val
            )
            rec["provider"] = sm.group("provider")
            rec["rsi"] = sm.group("rsi")
            rec["rsi_30d"] = sm.group("rsi_30d") or "n/a"
            rec["v"] = sm.group("v")
            rec["a"] = sm.group("a")
            rec["projected_delta"] = sm.group("projected_delta")
            rec["pnl_pct"] = sm.group("pnl")
            rec["decision"] = sm.group("decision")
            rec["reason"] = sm.group("reason").strip()
            return rec

    # Fallback / generic parser for execution, hold, watch, skip, start, and error lines.
    # Ignore key= matches inside parentheses (e.g. HTTPSConnectionPool(host='...', port=443) ... (read timeout=20.0))
    # so free-form error details are never truncated.
    raw_kv_matches = list(_OPTION_KV_KEY_RE.finditer(rest))
    kv_matches = []
    if raw_kv_matches:
        paren_depth = 0
        depth_at = [0] * len(rest)
        for ch_idx, ch in enumerate(rest):
            depth_at[ch_idx] = paren_depth
            if ch == "(":
                paren_depth += 1
            elif ch == ")" and paren_depth > 0:
                paren_depth -= 1

        kv_matches = [
            km for km in raw_kv_matches
            if depth_at[km.start(1)] == 0
        ]

    kv = {}
    for idx, km in enumerate(kv_matches):
        key = km.group(1)
        val_start = km.end()
        val_end = (
            kv_matches[idx + 1].start() if idx + 1 < len(kv_matches) else len(rest)
        )
        kv[key] = rest[val_start:val_end].strip()

    if kv.get("minute"):
        rec["minute"] = kv["minute"]
    if kv.get("provider") and kv["provider"] not in {"None", ""}:
        rec["provider"] = kv["provider"]
    if kv.get("rsi") and kv["rsi"] not in {"None", ""}:
        rec["rsi"] = kv["rsi"]
    if kv.get("rsi_30d") and kv["rsi_30d"] not in {"None", ""}:
        rec["rsi_30d"] = kv["rsi_30d"]
    if kv.get("v") and kv["v"] not in {"None", ""}:
        rec["v"] = kv["v"]
    if kv.get("a") and kv["a"] not in {"None", ""}:
        rec["a"] = kv["a"]
    if kv.get("projected_delta") and kv["projected_delta"] not in {"None", ""}:
        rec["projected_delta"] = kv["projected_delta"]

    pnl_raw = kv.get("pnl%") or kv.get("pnl_pct") or kv.get("pnl")
    if pnl_raw and pnl_raw not in {"None", ""}:
        rec["pnl_pct"] = pnl_raw

    if stream == "SELL":
        und = kv.get("underlying")
        raw_sym = kv.get("symbol")
        contract_val = kv.get("contract")
        rec["symbol"] = (
            und if (und and und not in {"n/a", "none", "None"}) else (raw_sym or "none")
        )
        if contract_val and contract_val not in {"n/a", "none", "None"}:
            rec["contract"] = contract_val
        elif raw_sym and raw_sym != rec["symbol"]:
            rec["contract"] = raw_sym
    else:
        if kv.get("symbol"):
            rec["symbol"] = kv["symbol"]
        if kv.get("contract") and kv["contract"] not in {"None", ""}:
            rec["contract"] = kv["contract"]

    decision_map = {
        "OPTION_BUY_DRY_RUN": "DRY_RUN_ORDER",
        "OPTION_BUY_SUBMITTED": "ORDER_SUBMITTED",
        "OPTION_BUY_SKIPPED": "SKIPPED",
        "OPTION_BUY_FAILED": "ORDER_FAILED",
        "OPTION_BUY_MARKET_FALLBACK_TO_LIMIT": "MARKET_FALLBACK_LIMIT",
        "OPTION_BUY_LIMIT_CANCELED": "LIMIT_CANCELED",
        "OPTION_BUY_ORPHAN_LIMIT_CANCELED": "ORPHAN_LIMIT_CANCELED",
        "OPTION_BUY_LIMIT_FILLED_BEFORE_CANCEL": "FILLED_BEFORE_CANCEL",
        "OPTION_BUYER_START": "ENGINE_START",
        "OPTION_BUYER_DISABLED": "ENGINE_DISABLED",
        "OPTION_SELL_TRAILING_HOLD": "TRAILING_HOLD",
        "OPTION_SELL_STOP_LOSS_HOLD": "STOP_LOSS_HOLD",
        "OPTION_SELL_STOP_LOSS_WATCH": "STOP_LOSS_WATCH",
        "OPTION_SELL_HOLD_GRACE_ACTIVE": "HOLD_GRACE",
        "OPTION_SELL_SKIPPED": "SKIPPED",
        "OPTION_SELL_FAILED": "ORDER_FAILED",
        "OPTION_SELL_MARKET_FALLBACK_TO_LIMIT": "MARKET_FALLBACK_LIMIT",
        "OPTION_SELL_LIMIT_CANCELED": "LIMIT_CANCELED",
        "OPTION_SELL_ORPHAN_LIMIT_CANCELED": "ORPHAN_LIMIT_CANCELED",
        "OPTION_SELL_LIMIT_FILLED_BEFORE_CANCEL": "FILLED_BEFORE_CANCEL",
        "OPTION_SELLER_START": "ENGINE_START",
        "OPTION_SELLER_DISABLED": "ENGINE_DISABLED",
    }
    if event in {"OPTION_SELL_DRY_RUN", "OPTION_SELL_SUBMITTED"}:
        base_dec = (
            "DRY_RUN_ORDER" if event == "OPTION_SELL_DRY_RUN" else "ORDER_SUBMITTED"
        )
        kind_val = kv.get("kind")
        rec["decision"] = f"{base_dec}({kind_val})" if kind_val else base_dec
    elif event in decision_map:
        rec["decision"] = decision_map[event]
    elif kv.get("decision"):
        rec["decision"] = kv["decision"]
    if kv.get("cadence") and kv["cadence"] not in {"None", ""}:
        rec["cadence"] = str(kv["cadence"]).strip().lower() or "1m"

    # Build clean human-readable reason for non-analysis lines
    if kv.get("trigger"):
        parts = [kv["trigger"]]
        if kv.get("order_type"):
            parts.append(f"type={kv['order_type']}")
        if kv.get("qty"):
            parts.append(f"qty={kv['qty']}")
        if kv.get("bid") or kv.get("ask"):
            parts.append(f"bid={kv.get('bid', 'n/a')} ask={kv.get('ask', 'n/a')}")
        if kv.get("total_purchase"):
            parts.append(f"cost={kv['total_purchase']}")
        elif kv.get("total_sale"):
            parts.append(f"proceeds={kv['total_sale']}")
        rec["reason"] = " · ".join(parts)
    elif kv.get("detail"):
        err_t = kv.get("error_type", "")
        rec["reason"] = f"{err_t}: {kv['detail']}".strip(": ")
    elif kv.get("reason"):
        rec["reason"] = kv["reason"]
    else:
        rec["reason"] = rest or event

    return rec


def _option_log_is_qualified(rec: dict) -> bool:
    dec_u = str(rec.get("decision") or "").upper()
    ev_u = str(rec.get("event") or "").upper()
    if "FAILED" in dec_u or "FAILED" in ev_u:
        return False
    return "QUALIFIED" in dec_u or "SUBMITTED" in ev_u or "DRY_RUN" in ev_u


def _option_log_is_rejected(rec: dict) -> bool:
    dec_u = str(rec.get("decision") or "").upper()
    ev_u = str(rec.get("event") or "").upper()
    return (
        "FAILED" in dec_u
        or "FAILED" in ev_u
        or "REJECTED" in dec_u
        or "SKIPPED" in dec_u
        or "HOLD" in dec_u
        or "WATCH" in dec_u
        or "SKIPPED" in ev_u
        or "HOLD" in ev_u
    )


def _parse_option_log_bound_epoch(raw_ms=None, raw_iso=None, is_stop: bool = False):
    """Parse an optional Start/Stop query bound (UTC epoch ms or ISO timestamp) -> UTC float seconds."""
    if raw_ms is not None and str(raw_ms).strip() != "":
        try:
            ms_val = float(str(raw_ms).strip())
            if math.isfinite(ms_val) and ms_val > 0.0:
                return ms_val / 1000.0
        except (TypeError, ValueError):
            pass
    if raw_iso is not None and str(raw_iso).strip() != "":
        txt = str(raw_iso).strip()
        try:
            dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=_cfg.DISPLAY_TZ)
            epoch_sec = dt.astimezone(timezone.utc).timestamp()
            if is_stop and len(txt) <= 16:
                epoch_sec += 59.999
            return epoch_sec
        except ValueError:
            return None
    return None


def _load_cached_option_log_file(path, stream: str, per_file_cap: int):
    """Parse (or return cached) records for a single option buyer/seller log file.

    Cache invalidates automatically on file mtime_ns, st_size, per_file_cap, or DISPLAY_TZ change.
    Cached record dicts are treated as immutable; callers must copy before mutating.
    """
    try:
        st = path.stat()
    except OSError:
        return None

    tz_key = str(getattr(_cfg, "DISPLAY_TZ", "UTC"))
    cache_key = (str(path), stream, int(per_file_cap), tz_key)
    sig = (getattr(st, "st_mtime_ns", int(st.st_mtime * 1e9)), st.st_size)

    with _OPTION_LOG_FILE_CACHE_LOCK:
        cached = _OPTION_LOG_FILE_CACHE.get(cache_key)
        if (
            cached is not None
            and cached[0] == sig
            and not (st.st_size == 0 and len(cached[1]) == 0)
        ):
            _OPTION_LOG_FILE_CACHE.move_to_end(cache_key)
            return cached[1]

    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            tail_lines = deque(f, maxlen=per_file_cap)
    except OSError:
        return None

    if not tail_lines:
        records_tuple = ()
    else:
        file_records = []
        utc_votes = 0
        disp_votes = 0
        line_seq = 0
        for raw in tail_lines:
            line_seq += 1
            parsed = _parse_option_log_line(raw, stream=stream, seq=line_seq)
            if parsed is not None:
                hint = _normalize_option_log_record_tz(parsed)
                if hint == "utc":
                    utc_votes += 1
                elif hint == "display":
                    disp_votes += 1
                file_records.append((parsed, hint))

        file_is_utc = utc_votes > 0 and utc_votes > disp_votes
        normalized = []
        last_analysis_epoch_by_sym = {}
        for parsed, hint in file_records:
            if hint is None and file_is_utc:
                _normalize_option_log_record_tz(parsed, force_utc_source=True)
            row_epoch = parsed["_sort_key"][0]
            ev_name = str(parsed.get("event") or "").upper()
            rec_sym = str(parsed.get("symbol") or "").strip().upper()
            if ev_name in {"OPTION_BUY_ANALYSIS", "OPTION_SELL_ANALYSIS"}:
                if rec_sym and rec_sym not in {"NONE", "N/A"}:
                    last_analysis_epoch_by_sym[rec_sym] = row_epoch
            elif ev_name in {
                "OPTION_BUY_SKIPPED",
                "OPTION_SELL_SKIPPED",
                "OPTION_BUY_CHAIN_FAILED",
                "OPTION_SELL_CHAIN_FAILED",
            }:
                prev_ep = last_analysis_epoch_by_sym.get(rec_sym)
                if prev_ep is not None and abs(row_epoch - prev_ep) <= 2.5:
                    # Paired raw OPTION_*_SKIPPED / OPTION_*_CHAIN_FAILED line immediately duplicates the
                    # structured OPTION_*_ANALYSIS REJECTED row (which already has RSI/30D/v/a).
                    continue
            if stream == "BUY":
                path_u = path.name.upper()
                path_pos = path.as_posix().lower()
                parsed["buyer_source"] = (
                    "SQQQ_BUYER"
                    if ("SQQQ_BUYER" in path_u or "/sqqq_buyer/" in path_pos)
                    else "OPTION_BUYER"
                )
            parsed["_epoch"] = row_epoch
            parsed["_line_seq"] = parsed["_seq"]
            parsed["_is_qualified"] = _option_log_is_qualified(parsed)
            parsed["_is_rejected"] = _option_log_is_rejected(parsed)
            parsed["_search_blob"] = (
                f"{parsed.get('symbol', '')} {parsed.get('contract', '')} "
                f"{parsed.get('provider', '')} {parsed.get('reason', '')} "
                f"{parsed.get('event', '')}"
            ).upper()
            normalized.append(parsed)
        records_tuple = tuple(normalized)

    if st.st_size > 0 or len(records_tuple) > 0:
        with _OPTION_LOG_FILE_CACHE_LOCK:
            _OPTION_LOG_FILE_CACHE[cache_key] = (sig, records_tuple)
            _OPTION_LOG_FILE_CACHE.move_to_end(cache_key)
            while len(_OPTION_LOG_FILE_CACHE) > _OPTION_LOG_FILE_CACHE_MAX_ENTRIES:
                _OPTION_LOG_FILE_CACHE.popitem(last=False)

    return records_tuple


def _record_match_symbol_keys(rec: dict) -> tuple[str, ...]:
    """Return canonical symbol/underlying keys matching _matches_exact_symbol rules."""
    keys = []
    rec_sym = str(rec.get("symbol") or "").strip().upper()
    rec_sym_compact = rec_sym.replace(" ", "")
    if rec_sym_compact:
        keys.append(rec_sym_compact)
        for idx, ch in enumerate(rec_sym_compact):
            if ch.isdigit():
                if idx > 0:
                    keys.append(rec_sym_compact[:idx])
                break
    if rec_sym in {"", "NONE", "N/A", "--"}:
        rec_ct_compact = str(rec.get("contract") or "").strip().upper().replace(" ", "")
        if rec_ct_compact:
            keys.append(rec_ct_compact)
            for idx, ch in enumerate(rec_ct_compact):
                if ch.isdigit():
                    if idx > 0:
                        keys.append(rec_ct_compact[:idx])
                    break
    return tuple(dict.fromkeys(keys))


def _get_cached_file_date_counts(path, stream: str, per_file_cap: int):
    """Return stat-cached ``({sym_key: {date_str: count}}, {date_str: count})`` for one log file."""
    try:
        st = path.stat()
    except OSError:
        return None
    disp_tz = getattr(_cfg, "DISPLAY_TZ", timezone.utc)
    tz_key = str(disp_tz)
    cache_key = (str(path), stream, int(per_file_cap), tz_key)
    sig = (getattr(st, "st_mtime_ns", int(st.st_mtime * 1e9)), st.st_size)

    with _OPTION_LOG_FILE_CACHE_LOCK:
        cached = _OPTION_LOG_DATE_COUNTS_CACHE.get(cache_key)
        if cached is not None and cached[0] == sig:
            _OPTION_LOG_DATE_COUNTS_CACHE.move_to_end(cache_key)
            return cached[1], cached[2]

    records = _load_cached_option_log_file(path, stream, per_file_cap)
    if records is None:
        return None

    sym_dates: dict[str, dict[str, int]] = {}
    all_dates: dict[str, int] = {}
    min_bucket_date: dict[int, str] = {}

    for rec in records:
        ep = float(rec.get("_epoch") or 0.0)
        if ep > 0.0:
            mb = int(ep // 60.0)
            dk = min_bucket_date.get(mb)
            if dk is None:
                dk = datetime.fromtimestamp(ep, disp_tz).strftime("%Y-%m-%d")
                min_bucket_date[mb] = dk
        else:
            ts_s = str(rec.get("timestamp") or "").strip()
            dk = ts_s[:10] if len(ts_s) >= 10 and ts_s[4:5] == "-" and ts_s[7:8] == "-" else None
        if not dk:
            continue
        all_dates[dk] = all_dates.get(dk, 0) + 1
        for sk in _record_match_symbol_keys(rec):
            bucket = sym_dates.get(sk)
            if bucket is None:
                sym_dates[sk] = {dk: 1}
            else:
                bucket[dk] = bucket.get(dk, 0) + 1

    with _OPTION_LOG_FILE_CACHE_LOCK:
        _OPTION_LOG_DATE_COUNTS_CACHE[cache_key] = (sig, sym_dates, all_dates)
        _OPTION_LOG_DATE_COUNTS_CACHE.move_to_end(cache_key)
        while len(_OPTION_LOG_DATE_COUNTS_CACHE) > _OPTION_LOG_FILE_CACHE_MAX_ENTRIES:
            _OPTION_LOG_DATE_COUNTS_CACHE.popitem(last=False)

    return sym_dates, all_dates


def get_option_log_date_counts(
    stream_filter: str = "BUY",
    exact_symbol: str = "",
    limit_per_file: int = 50000,
) -> dict[str, int]:
    """Return ``{YYYY-MM-DD: count}`` across matching option log files without copying records."""
    tx_tag = str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA"
    norm_stream = str(stream_filter or "all").strip().upper()
    if norm_stream not in {"BUY", "SELL", "SQQQ"}:
        norm_stream = "ALL"
    per_file_cap = max(1000, min(200000, int(limit_per_file or 50000)))
    target_sym = str(exact_symbol or "").strip().upper().replace(" ", "")

    streams = []
    if norm_stream == "SQQQ":
        streams.append(
            ("BUY", _list_provider_option_log_files_with_mtime("sqqq_buyer", f"{tx_tag}-SQQQ_BUYER-"))
        )
    elif norm_stream in {"ALL", "BUY"}:
        streams.append(
            ("BUY", _list_all_buyer_log_files_with_mtime(tx_tag))
        )
    if norm_stream in {"ALL", "SELL"}:
        streams.append(
            ("SELL", _list_provider_option_log_files_with_mtime("option_seller", f"{tx_tag}-OPTION_SELLER-"))
        )

    totals: dict[str, int] = {}
    for stream, candidates in streams:
        for path, _mtime in candidates:
            res = _get_cached_file_date_counts(path, stream, per_file_cap)
            if not res:
                continue
            sym_dates, all_dates = res
            src_counts = sym_dates.get(target_sym, {}) if target_sym else all_dates
            for dk, cnt in src_counts.items():
                totals[dk] = totals.get(dk, 0) + cnt
    return totals


def _export_option_log_record(rec: dict) -> dict:
    """Create a JSON-safe shallow copy of a cached record without internal metadata."""
    out = {
        k: v
        for k, v in rec.items()
        if not k.startswith("_") and k != "raw_message"
    }
    if not out.get("reason") and rec.get("raw_message"):
        out["raw_message"] = rec["raw_message"]
    return out


def read_option_analysis_logs(
    limit_per_file: int = 50000,
    max_total_entries: int = 500,
    stream_filter: str = "all",
    decision_filter: str = "all",
    search_query: str = "",
    start_epoch: float = None,
    stop_epoch: float = None,
    offset: int = 0,
    exact_symbol: str = "",
):
    """Read, filter, merge, and paginate Option Buyer & Option Seller log files (newest first)."""
    tx_tag = str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA"
    buyer_candidates = _list_all_buyer_log_files_with_mtime(tx_tag)
    seller_candidates = _list_provider_option_log_files_with_mtime(
        "option_seller", f"{tx_tag}-OPTION_SELLER-"
    )

    try:
        requested_limit = int(max_total_entries if max_total_entries is not None else 500)
    except (TypeError, ValueError):
        requested_limit = 500
    per_file_cap = max(1000, min(200000, int(limit_per_file or 50000)))
    # Keep single HTTP response bounded so browser rendering never freezes
    page_limit = 500 if requested_limit <= 0 else max(1, min(5000, requested_limit))
    try:
        safe_offset = max(0, int(offset or 0))
    except (TypeError, ValueError):
        safe_offset = 0

    norm_stream = str(stream_filter or "all").strip().upper()
    if norm_stream not in {"BUY", "SELL", "SQQQ"}:
        norm_stream = "ALL"

    norm_decision = str(decision_filter or "all").strip().upper()
    if norm_decision not in {"QUALIFIED", "REJECTED"}:
        norm_decision = "ALL"

    q_upper = str(search_query or "").strip().upper()
    q_is_single_alpha_sym = len(q_upper) == 1 and q_upper.isalpha()
    exact_sym_upper = str(exact_symbol or "").strip().upper()
    # Skip opening/parsing log files last modified strictly before start_epoch (with 60s flush/skew slack)
    mtime_cutoff = (float(start_epoch) - 60.0) if start_epoch is not None else None

    def _matches_exact_symbol(rec_dict: dict, target_sym: str) -> bool:
        rec_sym = str(rec_dict.get("symbol") or "").strip().upper()
        rec_sym_compact = rec_sym.replace(" ", "")
        if rec_sym == target_sym or rec_sym_compact == target_sym:
            return True
        # Handle OCC contract strings stored in symbol or contract (e.g., V261218C00300000 -> V)
        tlen = len(target_sym)
        if (
            rec_sym_compact.startswith(target_sym)
            and len(rec_sym_compact) > tlen
            and rec_sym_compact[tlen].isdigit()
        ):
            return True
        rec_ct_compact = str(rec_dict.get("contract") or "").strip().upper().replace(" ", "")
        if rec_sym in {"", "NONE", "N/A", "--"} and rec_ct_compact:
            if rec_ct_compact == target_sym or (
                rec_ct_compact.startswith(target_sym)
                and len(rec_ct_compact) > tlen
                and rec_ct_compact[tlen].isdigit()
            ):
                return True
        return False

    by_stream = {"BUY": [], "SELL": []}
    active_files = {"BUY": [], "SELL": []}

    for stream, paths_with_mtime in (("BUY", buyer_candidates), ("SELL", seller_candidates)):
        file_has_records = set()
        # Iterate oldest -> newest so file_idx preserves chronological order across files
        for file_idx, (path, file_mtime) in enumerate(reversed(paths_with_mtime)):
            if mtime_cutoff is not None and file_mtime < mtime_cutoff:
                continue
            records = _load_cached_option_log_file(path, stream, per_file_cap)
            if not records:
                continue
            file_has_records.add(path)

            dest = by_stream[stream]
            for rec in records:
                row_epoch = rec["_epoch"]
                if start_epoch is not None and (row_epoch <= 0.0 or row_epoch < start_epoch):
                    continue
                if stop_epoch is not None and (row_epoch <= 0.0 or row_epoch > stop_epoch):
                    continue
                if exact_sym_upper and not _matches_exact_symbol(rec, exact_sym_upper):
                    continue
                if q_upper:
                    if q_is_single_alpha_sym:
                        if not _matches_exact_symbol(rec, q_upper):
                            continue
                    elif q_upper not in rec["_search_blob"]:
                        continue
                dest.append((row_epoch, file_idx, rec["_line_seq"], rec))

        active_files[stream] = [p for p, _mtime in paths_with_mtime if p in file_has_records]

    # Tallies across ALL matching files before paginating
    count_buy_side = 0
    count_sqqq_side = 0
    count_sell_side = 0
    count_qualified = 0
    count_rejected = 0
    matched_rows = []

    for st_name in ("BUY", "SELL"):
        st_items = by_stream[st_name]
        for item in st_items:
            rec = item[3]
            is_sqqq_row = (st_name == "BUY" and rec.get("buyer_source") == "SQQQ_BUYER")
            row_in_dec_pool = (
                norm_stream == "ALL"
                or norm_stream == st_name
                or (norm_stream == "SQQQ" and is_sqqq_row)
            )
            is_q = rec["_is_qualified"]
            is_r = rec["_is_rejected"]
            if row_in_dec_pool:
                if is_q:
                    count_qualified += 1
                if is_r:
                    count_rejected += 1
            matches_dec = (
                norm_decision == "ALL"
                or (norm_decision == "QUALIFIED" and is_q)
                or (norm_decision == "REJECTED" and is_r)
            )
            if matches_dec:
                if st_name == "BUY":
                    count_buy_side += 1
                    if is_sqqq_row:
                        count_sqqq_side += 1
                else:
                    count_sell_side += 1
                if row_in_dec_pool:
                    matched_rows.append(item)

    count_all_side = count_buy_side + count_sell_side
    total_matched = len(matched_rows)

    matched_rows.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
    page_slice = matched_rows[safe_offset : safe_offset + page_limit]
    selected = [_export_option_log_record(item[3]) for item in page_slice]

    buyer_files = active_files["BUY"]
    sqqq_buyer_files = [p for p in buyer_files if "SQQQ_BUYER" in p.name.upper()]
    seller_files = active_files["SELL"]
    return {
        "provider": tx_tag,
        "buyer_log_file": buyer_files[0].name if buyer_files else None,
        "sqqq_buyer_log_file": sqqq_buyer_files[0].name if sqqq_buyer_files else None,
        "seller_log_file": seller_files[0].name if seller_files else None,
        "buyer_log_files": [p.name for p in buyer_files],
        "sqqq_buyer_log_files": [p.name for p in sqqq_buyer_files],
        "seller_log_files": [p.name for p in seller_files],
        "counts": {
            "total": count_all_side,
            "buy": count_buy_side,
            "sqqq": count_sqqq_side,
            "sell": count_sell_side,
            "qualified": count_qualified,
            "rejected": count_rejected,
            "matched": total_matched,
            "returned": len(selected),
            "offset": safe_offset,
            "limit": page_limit,
            "has_more": (safe_offset + len(selected)) < total_matched,
        },
        "entries": selected,
    }


def read_option_trade_log_details(
    symbol: str = "",
    contract: str = "",
    buy_epoch: float = None,
    sell_epoch: float = None,
    context: int = 3,
    limit_per_file: int = 100000,
):
    """Find the triggering BUY and (if applicable) SELL log entries for a trade,
    plus `context` entries immediately prior and `context` entries immediately after each."""
    tx_tag = str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA"
    sym_u = str(symbol or "").strip().upper()
    contract_u = str(contract or "").strip().upper()
    if not sym_u and contract_u:
        occ_m = re.match(r"^([A-Z]{1,6})\d{6}[CP]\d{8}$", contract_u)
        if occ_m:
            sym_u = occ_m.group(1)

    ctx = max(1, min(20, int(context if context is not None else 3)))
    per_file_cap = max(int(limit_per_file or 100000), 50000)

    buyer_candidates = [
        p for p, _mtime in _list_all_buyer_log_files_with_mtime(tx_tag)
    ]
    seller_candidates = _list_provider_option_log_files(
        "option_seller", f"{tx_tag}-OPTION_SELLER-"
    )

    def _load_stream_rows(stream_name, paths, match_fn):
        keyed_rows = []
        used_files = []
        # Read oldest file -> newest file so chronological sequence is natural
        for file_idx, path in enumerate(reversed(paths)):
            records = _load_cached_option_log_file(path, stream_name, per_file_cap)
            if not records:
                continue
            used_files.append(path.name)
            for rec in records:
                if match_fn(rec):
                    keyed_rows.append((rec["_epoch"], file_idx, rec["_line_seq"], rec))
        keyed_rows.sort(key=lambda item: (item[0], item[1], item[2]))
        return [item[3] for item in keyed_rows], list(reversed(used_files))

    def _row_matches_symbol(r):
        r_sym = str(r.get("symbol") or "").strip().upper()
        r_con = str(r.get("contract") or "").strip().upper()
        if sym_u and r_sym == sym_u:
            return True
        if contract_u and r_con == contract_u:
            return True
        return False

    def _row_matches_contract(r):
        r_con = str(r.get("contract") or "").strip().upper()
        return bool(contract_u and r_con == contract_u)

    def _is_trigger_entry(r, stream_name):
        dec = str(r.get("decision") or "").upper()
        ev = str(r.get("event") or "").upper()
        if "FAILED" in dec or "FAILED" in ev:
            return False
        if _option_log_is_qualified(r):
            return True
        if stream_name == "BUY" and (dec == "BUY" or "BUY_SUBMITTED" in ev or "BUY_DRY_RUN" in ev):
            return True
        if stream_name == "SELL" and (dec == "SELL" or "SELL_SUBMITTED" in ev or "SELL_DRY_RUN" in ev):
            return True
        return False

    def _pick_trigger_index(rows, target_epoch, stream_name):
        if not rows:
            return None

        def _time_diff(r):
            ep = r["_sort_key"][0]
            if target_epoch is None or target_epoch <= 0.0 or ep <= 0.0:
                return None
            return abs(ep - target_epoch)

        # Tier 1: Exact contract + qualified/executed within 10 min (or closest overall if no epoch)
        # Tier 2: Exact symbol + qualified/executed within 10 min
        # Tier 3: Exact contract closest within 15 min
        # Tier 4: Exact symbol closest within 15 min
        best_idx = None
        best_rank = None
        for idx, r in enumerate(rows):
            is_con = _row_matches_contract(r)
            is_trig = _is_trigger_entry(r, stream_name)
            diff = _time_diff(r)

            if target_epoch is not None and target_epoch > 0.0:
                if diff is None:
                    continue
                # Prefer entries near the trade timestamp
                if is_con and is_trig and diff <= 600.0:
                    rank = (0, diff)
                elif is_trig and diff <= 600.0:
                    rank = (1, diff)
                elif is_con and diff <= 900.0:
                    rank = (2, diff)
                elif diff <= 900.0:
                    rank = (3, diff)
                elif is_con and is_trig:
                    rank = (4, diff)
                else:
                    continue
            else:
                if is_con and is_trig:
                    rank = (0, -idx)
                elif is_trig:
                    rank = (1, -idx)
                elif is_con:
                    rank = (2, -idx)
                else:
                    rank = (3, -idx)

            if best_rank is None or rank < best_rank:
                best_rank = rank
                best_idx = idx
        return best_idx

    def _slice_context(rows, trig_idx, side_label):
        if trig_idx is None or not rows:
            return []
        lo = max(0, trig_idx - ctx)
        hi = min(len(rows), trig_idx + ctx + 1)
        out = []
        for i in range(lo, hi):
            item = _export_option_log_record(rows[i])
            item["window_side"] = side_label
            item["offset"] = i - trig_idx
            item["is_trigger"] = (i == trig_idx)
            out.append(item)
        return out

    buy_rows, buyer_files = _load_stream_rows("BUY", buyer_candidates, _row_matches_symbol)
    buy_trig_idx = _pick_trigger_index(buy_rows, buy_epoch, "BUY")
    buy_entries = _slice_context(buy_rows, buy_trig_idx, "BUY")

    sell_applicable = sell_epoch is not None and sell_epoch > 0.0
    sell_rows_all, seller_files = _load_stream_rows("SELL", seller_candidates, _row_matches_symbol)
    # For seller logs, prefer filtering strictly to the contract if contract rows exist
    sell_rows_contract = [r for r in sell_rows_all if _row_matches_contract(r)] if contract_u else []
    sell_pool = sell_rows_contract if sell_rows_contract else sell_rows_all
    sell_trig_idx = _pick_trigger_index(sell_pool, sell_epoch, "SELL") if (sell_applicable or sell_rows_contract) else None
    # If contract is open (no sell_epoch), only show sell window if a trigger SELL actually exists
    if not sell_applicable and sell_trig_idx is not None:
        if not _is_trigger_entry(sell_pool[sell_trig_idx], "SELL"):
            sell_trig_idx = None
    sell_entries = _slice_context(sell_pool, sell_trig_idx, "SELL")

    return {
        "provider": tx_tag,
        "symbol": sym_u,
        "contract": contract_u,
        "context": ctx,
        "buyer_log_files": buyer_files,
        "seller_log_files": seller_files,
        "buy_window": {
            "matched": buy_trig_idx is not None,
            "total_symbol_rows": len(buy_rows),
            "entries": buy_entries,
        },
        "sell_window": {
            "applicable": bool(sell_applicable or sell_trig_idx is not None),
            "matched": sell_trig_idx is not None,
            "total_rows": len(sell_pool),
            "entries": sell_entries,
        },
    }


_OCC_UNDERLYING_RE = re.compile(r"^([A-Z]{1,6})\d{6}[CP]\d{8}$")


def _extract_buy_log_symbol(rec: dict) -> str:
    """Resolve canonical underlying ticker from a parsed BUY log record."""
    rec_sym = str(rec.get("symbol") or "").strip().upper().replace(" ", "")
    if rec_sym and rec_sym not in {"NONE", "N/A", "--"}:
        occ_m = _OCC_UNDERLYING_RE.match(rec_sym)
        return occ_m.group(1) if occ_m else rec_sym
    rec_ct = str(rec.get("contract") or "").strip().upper().replace(" ", "")
    if rec_ct and rec_ct not in {"NONE", "N/A", "--"}:
        occ_m = _OCC_UNDERLYING_RE.match(rec_ct)
        return occ_m.group(1) if occ_m else rec_ct
    return ""


def display_today_start_epoch() -> float:
    """Return midnight today in DISPLAY_TZ as a UTC epoch float (seconds)."""
    disp_tz = getattr(_cfg, "DISPLAY_TZ", timezone.utc)
    now_disp = datetime.now(disp_tz)
    return now_disp.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


def read_latest_buy_decisions_by_symbol(
    symbols=None,
    limit_per_file: int = 50000,
    start_epoch: float = None,
):
    """Return the newest today/realtime cached option_buyer log record keyed by underlying symbol."""
    today_start_ep = display_today_start_epoch()
    today_start_ms = int(round(today_start_ep * 1000.0))
    if start_epoch is None:
        start_epoch = today_start_ep
    else:
        try:
            parsed_start = float(start_epoch)
            start_epoch = (
                min(parsed_start, today_start_ep)
                if math.isfinite(parsed_start) and parsed_start > 0.0
                else today_start_ep
            )
        except (TypeError, ValueError):
            start_epoch = today_start_ep
    mtime_cutoff = start_epoch - 60.0

    tx_tag = str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA"
    buyer_candidates = _list_all_buyer_log_files_with_mtime(tx_tag)
    per_file_cap = max(1000, min(200000, int(limit_per_file or 50000)))
    target_syms = None
    if symbols is not None:
        norm = {str(s or "").strip().upper() for s in symbols if str(s or "").strip()}
        target_syms = norm

    if target_syms is not None and len(target_syms) == 0:
        return {
            "provider": tx_tag,
            "start_epoch": start_epoch,
            "today_start_ms": today_start_ms,
            "buyer_log_files": [p.name for p, _m in buyer_candidates],
            "entries": {},
        }

    latest_by_sym = {}
    active_files = []
    newest_idx = len(buyer_candidates) - 1
    for file_idx, (path, file_mtime) in enumerate(reversed(buyer_candidates)):
        if file_idx != newest_idx and file_mtime < mtime_cutoff:
            continue
        records = _load_cached_option_log_file(path, "BUY", per_file_cap)
        if not records:
            continue
        active_files.append(path)
        for rec in records:
            row_epoch = rec["_epoch"]
            if row_epoch <= 0.0 or row_epoch < start_epoch:
                continue
            sym = _extract_buy_log_symbol(rec)
            if not sym:
                continue
            if target_syms is not None and sym not in target_syms:
                continue
            rank = (row_epoch, file_idx, rec["_line_seq"])
            prev = latest_by_sym.get(sym)
            if prev is None or rank > prev[0]:
                latest_by_sym[sym] = (rank, rec)

    exported = {
        sym: _export_option_log_record(pair[1])
        for sym, pair in sorted(latest_by_sym.items())
    }
    return {
        "provider": tx_tag,
        "start_epoch": start_epoch,
        "today_start_ms": today_start_ms,
        "buyer_log_files": [p.name for p in reversed(active_files)],
        "entries": exported,
    }
