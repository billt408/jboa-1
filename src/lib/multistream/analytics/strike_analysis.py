"""Option chain strike analysis and FindBest contract evaluator.

Extracted from multiStreamRSI.py (Step 9 — Analytics & Web Server).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``.
"""

import json
import math
import os
import re
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from alpaca.data.timeframe import TimeFrame

from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    TastytradeClient,
    _build_tastytrade_quote_client,
)
from lib.multistream.config import (
    _capture_active_trade_parms_snapshot,
    _load_parms_snapshot_by_id,
    _provider_priority_order,
    load_settings,
    resolve_parms_ini_path,
)
from lib.multistream.execution import (
    _evaluate_dynamic_contract_rules,
    _replay_dynamic_exit_rules_timeline,
)
from lib.multistream.occ_utils import (
    _opt_safe_float,
    _parse_occ_contract,
)
from lib.multistream.time_utils import (
    MINUTE,
    UTC,
    _opt_parse_utc,
    as_display_tz,
    as_utc,
    format_display_ts,
    minute_utc,
)

__all__ = [
    "_CHAIN_TZ_ABBR_MAP",
    "_MINUTE_KINEMATICS_CACHE",
    "_MINUTE_KINEMATICS_CACHE_LOCK",
    "_OPTIONCHAIN_BUY_RE",
    "_OPTIONCHAIN_HOLD_RE",
    "_OPTIONCHAIN_SELL_RE",
    "_STRIKE_BAR_CACHE",
    "_STRIKE_BAR_CACHE_LOCK",
    "_STRIKE_RANK_LABELS",
    "_compute_findbest_view_metrics",
    "_fetch_strike_option_bars_cached",
    "_infer_spot_from_chain_snapshot",
    "_load_minute_summary_kinematics_index",
    "_parse_chain_tz_stamp",
    "_parse_optionchain_file_meta",
    "_resolve_alpaca_option_data_client_for_analysis",
    "_resolve_tastytrade_option_data_client_for_analysis",
    "analyze_findbest_contract",
    "analyze_option_chain_strikes",
    "set_strike_analysis_runtime",
]

_PROVIDER_REGISTRY = {}


def set_strike_analysis_runtime(*, provider_registry=None) -> None:
    """Register shared PROVIDER_REGISTRY reference from multiStreamRSI.py."""
    global _PROVIDER_REGISTRY
    if provider_registry is not None:
        _PROVIDER_REGISTRY = provider_registry


def _get_provider_registry() -> dict:
    return _PROVIDER_REGISTRY if isinstance(_PROVIDER_REGISTRY, dict) else {}


_STRIKE_BAR_CACHE_LOCK = threading.Lock()
_STRIKE_BAR_CACHE = {}
_MINUTE_KINEMATICS_CACHE_LOCK = threading.Lock()
_MINUTE_KINEMATICS_CACHE = {"sig": None, "index": {}}

_CHAIN_TZ_ABBR_MAP = {
    "PST": "America/Los_Angeles",
    "PDT": "America/Los_Angeles",
    "EST": "America/New_York",
    "EDT": "America/New_York",
    "CST": "America/Chicago",
    "CDT": "America/Chicago",
    "MST": "America/Denver",
    "MDT": "America/Denver",
    "UTC": "UTC",
    "GMT": "UTC",
}

_OPTIONCHAIN_BUY_RE = re.compile(
    r"^optionchain-(.+?)-([A-Za-z0-9._-]+)-BUY-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)
_OPTIONCHAIN_SELL_RE = re.compile(
    r"^optionchain-(.+?)-([A-Za-z0-9._-]+)-SELL-(.+?)-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)
_OPTIONCHAIN_HOLD_RE = re.compile(
    r"^optionchain-(.+)-([A-Za-z0-9._]+)-HOLD_1M-rsi([0-9.naNA]+)-(\d{8}T\d{6})_([A-Za-z]+)-([0-9a-fA-F]+)\.json$"
)

_STRIKE_RANK_LABELS = {
    -2: "-2 ITM",
    -1: "-1 ITM",
    0: "0 ATM",
    1: "+1 OTM",
    2: "+2 OTM",
    3: "+3 OTM",
    4: "+4 OTM",
}


def _parse_chain_tz_stamp(stamp_str: str, tz_abbr: str):
    try:
        naive = datetime.strptime(stamp_str, "%Y%m%dT%H%M%S")
    except ValueError:
        return None
    tz_name = _CHAIN_TZ_ABBR_MAP.get(str(tz_abbr or "").strip().upper())
    try:
        tz = ZoneInfo(tz_name) if tz_name else _cfg.DISPLAY_TZ
    except Exception:
        tz = _cfg.DISPLAY_TZ
    return naive.replace(tzinfo=tz).astimezone(UTC)


def _parse_optionchain_file_meta(path: Path, payload: dict):
    """Extract (signal_side, symbol, rsi, event_dt_utc, source, expiry, trigger) from filename + JSON."""
    name = path.name
    side = None
    sym = None
    rsi = None
    dt_utc = None
    source = None
    trigger = None

    m_buy = _OPTIONCHAIN_BUY_RE.match(name)
    if m_buy:
        source, sym, rsi_raw, stamp_s, tz_s, _ = m_buy.groups()
        side = "BUY"
        rsi = _opt_safe_float(rsi_raw, None)
        dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s)
    else:
        m_sell = _OPTIONCHAIN_SELL_RE.match(name)
        if m_sell:
            source, sym, trigger, rsi_raw, stamp_s, tz_s, _ = m_sell.groups()
            side = "SELL"
            rsi = _opt_safe_float(rsi_raw, None)
            dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s)
        else:
            m_hold = _OPTIONCHAIN_HOLD_RE.match(name)
            if m_hold:
                source, sym, rsi_raw, stamp_s, tz_s, _ = m_hold.groups()
                side = "HOLD"
                trigger = "hold_1m"
                rsi = _opt_safe_float(rsi_raw, None)
                dt_utc = _parse_chain_tz_stamp(stamp_s, tz_s)

    if isinstance(payload, dict):
        if payload.get("underlying"):
            sym = str(payload.get("underlying")).strip().upper()
        ts_resolved = None
        for ts_k in ("sell_utc_timestamp", "utc_timestamp"):
            parsed_ts = _opt_parse_utc(payload.get(ts_k))
            if parsed_ts is not None:
                ts_resolved = parsed_ts
                break
        if ts_resolved is None:
            raw_ts = payload.get("timestamp")
            if isinstance(raw_ts, str) and raw_ts.strip():
                try:
                    parsed_raw = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
                    if parsed_raw.tzinfo is not None:
                        ts_resolved = as_utc(parsed_raw)
                    elif dt_utc is None:
                        ts_resolved = parsed_raw.replace(tzinfo=_cfg.DISPLAY_TZ).astimezone(UTC)
                except ValueError:
                    pass
        if ts_resolved is not None:
            dt_utc = ts_resolved
        if trigger is None and payload.get("exit_trigger"):
            trigger = str(payload.get("exit_trigger"))

    if dt_utc is None:
        try:
            dt_utc = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        except OSError:
            dt_utc = datetime.now(UTC)

    expiry = None
    if isinstance(payload, dict):
        exp_raw = str(payload.get("expiration_date") or "").strip()
        if exp_raw:
            expiry = exp_raw[:10]
        if not expiry:
            for item in payload.get("chain_snapshot") or []:
                if isinstance(item, dict) and item.get("contract"):
                    is_o, _, _, _, exp_p = _parse_occ_contract(item["contract"])
                    if is_o and exp_p:
                        expiry = exp_p
                        break

    return {
        "signal": side,
        "symbol": str(sym or "").strip().upper(),
        "rsi": rsi,
        "dt_utc": as_utc(dt_utc),
        "source": source or (payload.get("provider") if isinstance(payload, dict) else None),
        "expiry": expiry,
        "trigger": trigger,
    }


def _load_minute_summary_kinematics_index():
    """Load {(minute_utc_iso, symbol): kinematics_dict} from logs/minute-summary-*.jsonl (stat-cached)."""
    if not _cfg.LOG_ROOT.exists() or not _cfg.LOG_ROOT.is_dir():
        return {}
    files = []
    for p in sorted(_cfg.LOG_ROOT.glob("minute-summary-*.jsonl")):
        try:
            if not p.is_file():
                continue
            st = p.stat()
            files.append((p, (str(p), int(st.st_mtime_ns), int(st.st_size))))
        except OSError:
            continue

    sig = tuple(item[1] for item in files)
    with _MINUTE_KINEMATICS_CACHE_LOCK:
        if _MINUTE_KINEMATICS_CACHE["sig"] == sig:
            return _MINUTE_KINEMATICS_CACHE["index"]

    idx = {}
    for p, _ in files:
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                for raw in f:
                    line = raw.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    dt = _opt_parse_utc(
                        rec.get("minute_start_utc")
                        or rec.get("minute_utc")
                        or rec.get("minute")
                    )
                    if dt is None:
                        continue
                    min_iso = minute_utc(dt).isoformat()
                    rec_provider = str(rec.get("provider") or "").strip().upper() or None
                    nq_block = rec.get("nasdaq_market") if isinstance(rec.get("nasdaq_market"), dict) else None
                    nq_is_pos = (
                        nq_block.get("is_positive")
                        if (isinstance(nq_block, dict) and isinstance(nq_block.get("is_positive"), bool))
                        else None
                    )
                    nq_diff_pct = (
                        _opt_safe_float(nq_block.get("diff_pct"), None)
                        if isinstance(nq_block, dict)
                        else None
                    )
                    if nq_is_pos is not None:
                        idx[(min_iso, "__NASDAQ__")] = {
                            "is_positive": nq_is_pos,
                            "diff_pct": nq_diff_pct,
                        }
                    syms_block = rec.get("symbols") if isinstance(rec.get("symbols"), dict) else {}
                    prio_order = list(_provider_priority_order())

                    def _prov_rank(p_name):
                        pu = str(p_name or "").strip().upper()
                        try:
                            return prio_order.index(pu)
                        except ValueError:
                            return len(prio_order) + 1

                    for sym_k, raw_sym_val in syms_block.items():
                        if not isinstance(raw_sym_val, dict):
                            continue
                        sym_u = str(sym_k).strip().upper()
                        best_p = None
                        best_e = None
                        # Support both flat per-provider MINUTE_SUMMARY lines and nested {sym: {prov: {...}}} lines
                        if rec_provider and any(
                            k in raw_sym_val for k in ("close", "rsi", "rsi_30d", "kinematics", "status")
                        ):
                            kin_sub = raw_sym_val.get("kinematics") if isinstance(raw_sym_val.get("kinematics"), dict) else {}
                            merged_e = dict(kin_sub)
                            merged_e.update(raw_sym_val)
                            best_p = rec_provider
                            best_e = merged_e
                        else:
                            for prov_name in prio_order:
                                cand = raw_sym_val.get(prov_name)
                                if isinstance(cand, dict) and (
                                    _opt_safe_float(cand.get("close"), None) is not None
                                    or _opt_safe_float(cand.get("rsi"), None) is not None
                                ):
                                    best_p, best_e = prov_name, cand
                                    if _opt_safe_float(cand.get("rsi"), None) is not None:
                                        break
                            if best_e is None:
                                for prov_name, cand in raw_sym_val.items():
                                    if isinstance(cand, dict):
                                        best_p, best_e = prov_name, cand
                                        break
                        if isinstance(best_e, dict):
                            close_val = _opt_safe_float(best_e.get("close"), None)
                            rsi_val = _opt_safe_float(best_e.get("rsi"), None)
                            rsi_30d_val = _opt_safe_float(best_e.get("rsi_30d"), None)
                            v_val = _opt_safe_float(
                                best_e.get("smoothed_velocity")
                                if best_e.get("smoothed_velocity") is not None
                                else best_e.get("price_velocity"),
                                None,
                            )
                            a_val = _opt_safe_float(
                                best_e.get("smoothed_acceleration")
                                if best_e.get("smoothed_acceleration") is not None
                                else best_e.get("price_acceleration"),
                                None,
                            )
                            cand_entry = {
                                "provider": best_p,
                                "close": close_val,
                                "rsi": rsi_val,
                                "rsi_30d": rsi_30d_val,
                                "v": v_val,
                                "a": a_val,
                                "regime": best_e.get("regime"),
                                "nasdaq_is_positive": nq_is_pos,
                                "nasdaq_diff_pct": nq_diff_pct,
                            }
                            existing = idx.get((min_iso, sym_u))
                            if existing is None:
                                idx[(min_iso, sym_u)] = cand_entry
                            else:
                                # Prefer higher-priority provider or one with finite RSI/rsi_30d
                                new_score = (
                                    1 if rsi_val is not None else 0,
                                    1 if close_val is not None else 0,
                                    -_prov_rank(best_p),
                                )
                                old_score = (
                                    1 if existing.get("rsi") is not None else 0,
                                    1 if existing.get("close") is not None else 0,
                                    -_prov_rank(existing.get("provider")),
                                )
                                if new_score > old_score:
                                    if cand_entry["rsi_30d"] is None and existing.get("rsi_30d") is not None:
                                        cand_entry["rsi_30d"] = existing["rsi_30d"]
                                    if cand_entry["nasdaq_is_positive"] is None and existing.get("nasdaq_is_positive") is not None:
                                        cand_entry["nasdaq_is_positive"] = existing["nasdaq_is_positive"]
                                        cand_entry["nasdaq_diff_pct"] = existing.get("nasdaq_diff_pct")
                                    idx[(min_iso, sym_u)] = cand_entry
                                else:
                                    if existing.get("rsi_30d") is None and rsi_30d_val is not None:
                                        existing["rsi_30d"] = rsi_30d_val
                                    if existing.get("nasdaq_is_positive") is None and nq_is_pos is not None:
                                        existing["nasdaq_is_positive"] = nq_is_pos
                                        existing["nasdaq_diff_pct"] = nq_diff_pct
        except OSError:
            continue

    with _MINUTE_KINEMATICS_CACHE_LOCK:
        _MINUTE_KINEMATICS_CACHE["sig"] = sig
        _MINUTE_KINEMATICS_CACHE["index"] = idx
    return idx


def _infer_spot_from_chain_snapshot(payload: dict, dt_utc: datetime, symbol: str, kin_index: dict):
    """Recover spot price at chain capture time: explicit -> minute summary close -> strike/distance consensus."""
    if isinstance(payload, dict):
        sp = _opt_safe_float(payload.get("spot_ask_price"), None)
        if sp is not None and sp > 0:
            return round(sp, 4), "snapshot"

    base_min = minute_utc(as_utc(dt_utc))
    for offset in (0, -1, 1, -2):
        m_iso = (base_min + timedelta(minutes=offset)).isoformat()
        kin = kin_index.get((m_iso, symbol))
        if kin and kin.get("close") is not None and kin["close"] > 0:
            return round(float(kin["close"]), 4), "minute_summary"

    chain = payload.get("chain_snapshot") if isinstance(payload, dict) else None
    pairs = []
    for c in chain or []:
        if not isinstance(c, dict):
            continue
        k = _opt_safe_float(c.get("strike"), None)
        d = _opt_safe_float(c.get("distance_from_spot"), None)
        if k is not None and d is not None and k > 0 and d >= 0:
            pairs.append((k, d))
    if not pairs:
        return None, "missing"

    # Candidate spots: k + d (strike below spot) or k - d (strike above spot)
    candidates = []
    for k, d in pairs[:30]:
        if k + d > 0:
            candidates.append(round(k + d, 4))
        if k - d > 0:
            candidates.append(round(k - d, 4))
    if not candidates:
        return None, "missing"

    best_s = None
    best_err = None
    for cand in set(candidates):
        err = sum(abs(abs(k - cand) - d) for k, d in pairs)
        if best_err is None or err < best_err:
            best_err = err
            best_s = cand
    if best_s is not None and best_s > 0:
        return round(best_s, 4), "inferred_from_chain"
    return None, "missing"


def _resolve_alpaca_option_data_client_for_analysis(coordinator=None):
    """Return an Alpaca OptionHistoricalDataClient if credentials are configured, else None."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        if getattr(oh, "_option_data_client", None) is not None:
            return oh._option_data_client
        creds = getattr(oh, "_credentials", None) or {}
        if creds.get("alpaca_key") and creds.get("alpaca_secret"):
            try:
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                client = OptionHistoricalDataClient(creds["alpaca_key"], creds["alpaca_secret"])
                oh._option_data_client = client
                return client
            except Exception:
                pass

    for reg_key in ("OPTION_BUYER", "OPTION_SELLER", "POSITIONS_MONITOR"):
        router = (_get_provider_registry().get(reg_key) or {}).get("router")
        if router is None:
            continue
        oc = getattr(router, "option_data_client", None)
        if oc is not None and not isinstance(oc, TastytradeClient):
            return oc
        rc = getattr(router, "credentials", None) or {}
        if rc.get("alpaca_key") and rc.get("alpaca_secret"):
            try:
                try:
                    from alpaca.data.historical.option import OptionHistoricalDataClient
                except ImportError:
                    from alpaca.data.historical import OptionHistoricalDataClient
                return OptionHistoricalDataClient(rc["alpaca_key"], rc["alpaca_secret"])
            except Exception:
                pass

    env_key = os.getenv("ALPACA_API_KEY", "").strip()
    env_sec = os.getenv("ALPACA_SECRET_KEY", "").strip()
    if not env_key or not env_sec:
        try:
            _, loaded_keys = load_settings(resolve_parms_ini_path())
            env_key = env_key or str((loaded_keys or {}).get("alpaca_key") or "").strip()
            env_sec = env_sec or str((loaded_keys or {}).get("alpaca_secret") or "").strip()
        except Exception:
            pass
    if env_key and env_sec:
        try:
            try:
                from alpaca.data.historical.option import OptionHistoricalDataClient
            except ImportError:
                from alpaca.data.historical import OptionHistoricalDataClient
            return OptionHistoricalDataClient(env_key, env_sec)
        except Exception:
            return None
    return None


def _resolve_tastytrade_option_data_client_for_analysis(coordinator=None):
    """Return a Tastytrade Prod TastytradeClient if credentials are configured, else None."""
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        tc = getattr(oh, "_trading_client", None)
        if isinstance(tc, TastytradeClient) and tc.has_env_credentials("prod"):
            return tc
        creds = getattr(oh, "_credentials", None) or {}
        if creds.get("tastytrade_prod_client_secret") and creds.get(
            "tastytrade_prod_refresh_token"
        ):
            try:
                client = _build_tastytrade_quote_client(creds)
                if client is not None:
                    return client
            except Exception:
                pass

    for reg_key in (
        "OPTION_CHAIN_COLLECTOR",
        "OPTION_BUYER",
        "OPTION_SELLER",
        "POSITIONS_MONITOR",
        "TRADINGVIEW",
    ):
        router = (_get_provider_registry().get(reg_key) or {}).get("router")
        if router is None:
            continue
        for attr in ("option_client", "option_chain_client", "_exit_chain_client", "client"):
            cand = getattr(router, attr, None)
            if isinstance(cand, TastytradeClient) and cand.has_env_credentials("prod"):
                return cand
        rc = getattr(router, "credentials", None) or {}
        if rc.get("tastytrade_prod_client_secret") and rc.get(
            "tastytrade_prod_refresh_token"
        ):
            try:
                client = _build_tastytrade_quote_client(rc)
                if client is not None:
                    return client
            except Exception:
                pass

    env_creds = {
        "tastytrade_prod_client_id": os.getenv("TASTYTRADE_PROD_CLIENT_ID", "").strip(),
        "tastytrade_prod_client_secret": os.getenv(
            "TASTYTRADE_PROD_CLIENT_SECRET", ""
        ).strip(),
        "tastytrade_prod_refresh_token": os.getenv(
            "TASTYTRADE_PROD_REFRESH_TOKEN", ""
        ).strip(),
    }
    if env_creds["tastytrade_prod_client_secret"] and env_creds[
        "tastytrade_prod_refresh_token"
    ]:
        try:
            return _build_tastytrade_quote_client(env_creds)
        except Exception:
            pass
    try:
        loaded_keys, _ = load_settings()
        if isinstance(loaded_keys, dict):
            return _build_tastytrade_quote_client(loaded_keys)
    except Exception:
        pass
    return None


def _fetch_strike_option_bars_cached(symbol_ranges, coordinator=None, force_refresh=False):
    """Fetch {contract: {minute_dt: {"c": float, "h": float}}} from Alpaca or Tastytrade Prod DXLink with TTL cache."""
    bars_out = {sym: {} for sym in symbol_ranges.keys()}
    if not symbol_ranges:
        return bars_out, True, None

    now_utc = datetime.now(UTC)
    now_mono = time.monotonic()
    to_fetch = {}

    if not force_refresh:
        with _STRIKE_BAR_CACHE_LOCK:
            for sym, (s_dt, e_dt) in symbol_ranges.items():
                s_min = minute_utc(as_utc(s_dt))
                e_min = minute_utc(as_utc(e_dt))
                cached = _STRIKE_BAR_CACHE.get(sym)
                if cached is not None:
                    ttl = 90.0 if (now_utc - e_min).total_seconds() < 7200.0 else 3600.0
                    c_start = cached.get("start_min")
                    c_end = cached.get("end_min")
                    if (
                        (now_mono - cached.get("fetched_mono", 0.0)) < ttl
                        and c_start is not None
                        and c_end is not None
                        and c_start <= s_min
                        and c_end >= e_min
                    ):
                        bars_out[sym] = {
                            m: dict(v)
                            for m, v in (cached.get("bars") or {}).items()
                            if s_min <= m <= e_min
                        }
                        continue
                to_fetch[sym] = (s_min, e_min)
    else:
        to_fetch = {
            sym: (minute_utc(as_utc(r[0])), minute_utc(as_utc(r[1])))
            for sym, r in symbol_ranges.items()
        }

    # Overlay any live/in-memory tracker history points first
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        with oh._lock:
            tracked_pools = list(oh.open_contracts.values()) + list(oh.closed_contracts)
        for item in tracked_pools:
            con = str(item.get("contract") or "").strip().upper()
            if con not in bars_out:
                continue
            for pt in item.get("history") or []:
                pt_dt = _opt_parse_utc(pt.get("minute_utc") or pt.get("timestamp"))
                pt_p = _opt_safe_float(pt.get("price"), None)
                if pt_dt is not None and pt_p is not None and pt_p > 0:
                    m_k = minute_utc(pt_dt)
                    bars_out[con].setdefault(m_k, {"c": pt_p, "h": pt_p})

    if not to_fetch:
        return bars_out, True, None

    preferred_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
    fetched_map = {}
    used_provider_label = None

    if preferred_prov == "tastytrade":
        tt_client = _resolve_tastytrade_option_data_client_for_analysis(coordinator)
        if tt_client is not None:
            fetched_map = tt_client.get_historical_bars_batch(to_fetch, is_option=True) or {}
            used_provider_label = "Tastytrade DXLink"
        else:
            return (
                bars_out,
                False,
                "Tastytrade Prod option bar credentials unavailable (showing snapshot quotes & trades only)",
            )
    else:
        client = _resolve_alpaca_option_data_client_for_analysis(coordinator)
        if client is None:
            tt_client = _resolve_tastytrade_option_data_client_for_analysis(coordinator)
            if tt_client is not None:
                fetched_map = tt_client.get_historical_bars_batch(to_fetch, is_option=True) or {}
                used_provider_label = "Tastytrade DXLink"
            else:
                return (
                    bars_out,
                    False,
                    "Alpaca/Tastytrade option bar credentials unavailable (showing snapshot quotes & trades only)",
                )
        else:
            try:
                from alpaca.data.requests import OptionBarsRequest
            except Exception:
                return bars_out, False, "alpaca.data.requests.OptionBarsRequest unavailable"

            def _parse_bar_list(sym_u, raw_bars):
                per_min = {}
                for b in raw_bars or []:
                    ts = _opt_parse_utc(
                        b.get("timestamp") if isinstance(b, dict) else getattr(b, "timestamp", None)
                    )
                    close_p = _opt_safe_float(
                        b.get("close") if isinstance(b, dict) else getattr(b, "close", None), None
                    )
                    high_p = _opt_safe_float(
                        b.get("high") if isinstance(b, dict) else getattr(b, "high", None), None
                    )
                    if ts is not None and close_p is not None and close_p > 0:
                        mk = minute_utc(ts)
                        h_eff = high_p if (high_p is not None and high_p >= close_p) else close_p
                        per_min[mk] = {"c": round(float(close_p), 4), "h": round(float(h_eff), 4)}
                return per_min

            items = list(to_fetch.items())
            chunk_size = 10
            for i in range(0, len(items), chunk_size):
                chunk = items[i : i + chunk_size]
                chunk_syms = [s for s, _ in chunk]
                min_start = min(r[0] for _, r in chunk)
                max_end = max(r[1] for _, r in chunk) + MINUTE
                try:
                    req = OptionBarsRequest(
                        symbol_or_symbols=chunk_syms,
                        timeframe=TimeFrame.Minute,
                        start=min_start,
                        end=max_end,
                    )
                    resp = client.get_option_bars(req)
                    raw_dict = getattr(resp, "data", resp)
                    if isinstance(raw_dict, dict):
                        for raw_sym, b_list in raw_dict.items():
                            s_u = str(raw_sym).strip().upper()
                            fetched_map[s_u] = _parse_bar_list(s_u, b_list)
                    for s_u in chunk_syms:
                        fetched_map.setdefault(s_u, {})
                except Exception:
                    for s_u, (s_min, e_min) in chunk:
                        try:
                            req = OptionBarsRequest(
                                symbol_or_symbols=s_u,
                                timeframe=TimeFrame.Minute,
                                start=s_min,
                                end=e_min + MINUTE,
                            )
                            resp = client.get_option_bars(req)
                            raw_dict = getattr(resp, "data", resp)
                            if isinstance(raw_dict, dict):
                                b_list = raw_dict.get(s_u) or (
                                    next(iter(raw_dict.values()), []) if raw_dict else []
                                )
                                fetched_map[s_u] = _parse_bar_list(s_u, b_list)
                            else:
                                fetched_map[s_u] = {}
                        except Exception:
                            fetched_map[s_u] = {}
            used_provider_label = "Alpaca"

    with _STRIKE_BAR_CACHE_LOCK:
        for s_u, (s_min, e_min) in to_fetch.items():
            fresh_bars = fetched_map.get(s_u, {})
            existing = _STRIKE_BAR_CACHE.get(s_u)
            if existing is not None:
                merged = dict(existing.get("bars") or {})
                merged.update(fresh_bars)
                new_start = min(existing.get("start_min") or s_min, s_min)
                new_end = max(existing.get("end_min") or e_min, e_min)
            else:
                merged = dict(fresh_bars)
                new_start = s_min
                new_end = e_min
            _STRIKE_BAR_CACHE[s_u] = {
                "fetched_mono": now_mono,
                "start_min": new_start,
                "end_min": new_end,
                "bars": merged,
            }
            for mk, bval in merged.items():
                if s_min <= mk <= e_min:
                    bars_out[s_u][mk] = dict(bval)

    return bars_out, True, f"{used_provider_label or 'Option'} 1m bars fetched for {len(bars_out)} strike contracts"


def analyze_option_chain_strikes(
    coordinator=None, symbol_filter: str = "", limit: int = 25, force_refresh: bool = False
):
    """Compare candidate option strikes (-2 ITM to +4 OTM) captured at BUY signals across sell horizons."""
    chain_dir = _cfg.LOG_ROOT / "optionchains"
    sym_q = str(symbol_filter or "").strip().upper()
    try:
        eff_limit = max(1, min(100, int(limit or 25)))
    except (TypeError, ValueError):
        eff_limit = 25

    if not chain_dir.exists() or not chain_dir.is_dir():
        return {
            "symbol_filter": sym_q,
            "limit": eff_limit,
            "bars_available": True,
            "bars_note": "No optionchains directory yet",
            "summary": {
                "total_signals": 0,
                "executed_signals": 0,
                "exit_chains_matched": 0,
                "by_rank": [],
                "best_rank_15m": None,
                "best_rank_actual": None,
            },
            "events": [],
        }

    kin_index = _load_minute_summary_kinematics_index()
    buy_records = []
    sell_records = []

    for path in chain_dir.glob("*.json"):
        try:
            if not path.is_file():
                continue
            raw_txt = path.read_text(encoding="utf-8", errors="replace")
            payload = json.loads(raw_txt)
        except Exception:
            continue
        if not isinstance(payload, dict) or payload.get("error"):
            continue
        meta = _parse_optionchain_file_meta(path, payload)
        if not meta["symbol"]:
            continue
        if sym_q and meta["symbol"] != sym_q:
            continue
        if meta["signal"] == "BUY":
            buy_records.append((meta["dt_utc"], path, payload, meta))
        elif meta["signal"] == "SELL":
            sell_records.append((meta["dt_utc"], path, payload, meta))

    buy_records.sort(key=lambda item: item[0], reverse=True)
    buy_records = buy_records[:eff_limit]

    # Collect known trades (closed + open + submitted logs) to match BUY signals with actual trades
    all_trades = []
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    if oh is not None:
        with oh._lock:
            for c in oh.closed_contracts:
                if isinstance(c, dict) and not c.get("dry_run"):
                    all_trades.append({
                        "status": "closed",
                        "contract": str(c.get("contract") or "").strip().upper(),
                        "underlying": str(c.get("underlying") or "").strip().upper(),
                        "expiry": c.get("expiry"),
                        "entry_price": _opt_safe_float(c.get("entry_price"), None),
                        "exit_price": _opt_safe_float(c.get("exit_price"), None),
                        "purchased_dt": _opt_parse_utc(c.get("purchased_at_utc")),
                        "sold_dt": _opt_parse_utc(c.get("sold_at_utc")),
                        "hold_minutes": _opt_safe_float(c.get("hold_minutes"), None),
                        "total_pnl_pct": _opt_safe_float(c.get("total_pnl_pct"), None),
                        "total_pnl_dollars": _opt_safe_float(c.get("total_pnl_dollars"), None),
                        "reason": c.get("reason") or c.get("buy_reason"),
                    })
            for c in oh.open_contracts.values():
                if isinstance(c, dict) and not c.get("dry_run"):
                    all_trades.append({
                        "status": "open",
                        "contract": str(c.get("contract") or "").strip().upper(),
                        "underlying": str(c.get("underlying") or "").strip().upper(),
                        "expiry": c.get("expiry"),
                        "entry_price": _opt_safe_float(c.get("entry_price"), None),
                        "exit_price": _opt_safe_float(c.get("current_price"), None),
                        "purchased_dt": _opt_parse_utc(c.get("purchased_at_utc")),
                        "sold_dt": None,
                        "hold_minutes": None,
                        "total_pnl_pct": _opt_safe_float(c.get("pnl_pct"), None),
                        "total_pnl_dollars": _opt_safe_float(c.get("pnl_dollars"), None),
                        "reason": c.get("buy_reason"),
                    })

    # Pre-index SELL optionchain snapshots by (symbol, expiry)
    sell_by_sym_exp = {}
    for s_dt, _, s_payload, s_meta in sell_records:
        key = (s_meta["symbol"], s_meta["expiry"] or "")
        by_con = {}
        for c in s_payload.get("chain_snapshot") or []:
            if isinstance(c, dict) and c.get("contract"):
                by_con[str(c["contract"]).strip().upper()] = c
        sell_by_sym_exp.setdefault(key, []).append((s_dt, s_meta, by_con))

    now_utc = datetime.now(UTC)
    prepared_events = []
    bar_ranges = {}

    for buy_dt, path, payload, meta in buy_records:
        sym = meta["symbol"]
        spot, spot_source = _infer_spot_from_chain_snapshot(payload, buy_dt, sym, kin_index)
        if spot is None or spot <= 0:
            continue

        # Determine dominant option type
        raw_opt_type = str(payload.get("option_type") or "").strip().upper()
        right = "PUT" if raw_opt_type == "PUT" else "CALL"
        chain = [
            dict(c) for c in (payload.get("chain_snapshot") or [])
            if isinstance(c, dict) and _opt_safe_float(c.get("strike"), None) is not None and c.get("contract")
        ]
        if not raw_opt_type and chain:
            _, _, first_r, _, _ = _parse_occ_contract(chain[0]["contract"])
            if first_r in {"CALL", "PUT"}:
                right = first_r

        # Match executed trade by underlying + purchase time [-120s, +600s]
        matched_trade = None
        best_tdiff = None
        for tr in all_trades:
            if tr["underlying"] != sym:
                continue
            p_dt = tr.get("purchased_dt")
            if p_dt is None:
                continue
            diff = (p_dt - buy_dt).total_seconds()
            if -120.0 <= diff <= 600.0:
                if best_tdiff is None or abs(diff) < best_tdiff:
                    best_tdiff = abs(diff)
                    matched_trade = tr

        # Match SELL exit-time option chain snapshot
        matched_sell_chain = None
        exp_key = (sym, meta["expiry"] or "")
        sell_cands = sell_by_sym_exp.get(exp_key, [])
        if matched_trade and matched_trade.get("sold_dt") is not None:
            sdt = matched_trade["sold_dt"]
            best_sdiff = None
            for cand_dt, cand_meta, by_con in sell_cands:
                sd = abs((cand_dt - sdt).total_seconds())
                if sd <= 240.0 and (best_sdiff is None or sd < best_sdiff):
                    best_sdiff = sd
                    matched_sell_chain = by_con
        elif sell_cands:
            for cand_dt, _, by_con in sell_cands:
                sd = (cand_dt - buy_dt).total_seconds()
                if 30.0 <= sd <= 21600.0:
                    matched_sell_chain = by_con
                    break

        # Assign OTM ranks matching get_one_contract (+2 == 2nd OTM)
        if right == "CALL":
            itm_atm = sorted([c for c in chain if float(c["strike"]) <= spot], key=lambda c: float(c["strike"]), reverse=True)
            otm = sorted([c for c in chain if float(c["strike"]) > spot], key=lambda c: float(c["strike"]))
        else:
            itm_atm = sorted([c for c in chain if float(c["strike"]) >= spot], key=lambda c: float(c["strike"]))
            otm = sorted([c for c in chain if float(c["strike"]) < spot], key=lambda c: float(c["strike"]), reverse=True)

        ranked_cands = []
        for idx, c in enumerate(itm_atm[:3]):
            ranked_cands.append((-idx, c))
        for idx, c in enumerate(otm[:4], start=1):
            ranked_cands.append((idx, c))
        ranked_cands.sort(key=lambda pair: pair[0])

        buy_min = minute_utc(buy_dt)
        sold_dt = matched_trade.get("sold_dt") if matched_trade else None
        horizon_end = buy_min + timedelta(minutes=65)
        if sold_dt is not None:
            horizon_end = max(horizon_end, minute_utc(sold_dt) + timedelta(minutes=3))
        horizon_end = min(horizon_end, buy_min + timedelta(minutes=390), minute_utc(now_utc) + MINUTE)
        start_req = buy_min - MINUTE

        cand_list = []
        for rank, c in ranked_cands:
            con = str(c.get("contract") or "").strip().upper()
            if con and horizon_end > start_req:
                prev_r = bar_ranges.get(con)
                if prev_r is None:
                    bar_ranges[con] = (start_req, horizon_end)
                else:
                    bar_ranges[con] = (min(prev_r[0], start_req), max(prev_r[1], horizon_end))
            cand_list.append((rank, c, con))

        base_kin = kin_index.get((buy_min.isoformat(), sym)) or kin_index.get(((buy_min - MINUTE).isoformat(), sym)) or {}
        prepared_events.append({
            "event_id": path.name,
            "filename": path.name,
            "symbol": sym,
            "right": right,
            "expiry": meta["expiry"],
            "rsi": meta["rsi"] if meta["rsi"] is not None else base_kin.get("rsi"),
            "rsi_30d": base_kin.get("rsi_30d"),
            "buy_dt": buy_dt,
            "buy_min": buy_min,
            "horizon_end": horizon_end,
            "spot_price": spot,
            "spot_source": spot_source,
            "kinematics": base_kin,
            "matched_trade": matched_trade,
            "matched_sell_chain": matched_sell_chain,
            "cand_list": cand_list,
        })

    bars_map, bars_available, bars_note = _fetch_strike_option_bars_cached(
        bar_ranges, coordinator=coordinator, force_refresh=force_refresh
    )

    def _lookup_bar_near(con_bars, target_min):
        if not con_bars:
            return None
        if target_min in con_bars:
            return con_bars[target_min].get("c")
        for delta_m in (-1, 1, -2, 2, -3):
            cand = con_bars.get(target_min + timedelta(minutes=delta_m))
            if cand and cand.get("c"):
                return cand["c"]
        return None

    events_out = []
    rank_stats = {
        rk: {
            "otm_rank": rk,
            "label": _STRIKE_RANK_LABELS[rk],
            "asks": [],
            "spreads": [],
            "deltas": [],
            "ret_5m": [],
            "ret_10m": [],
            "ret_15m": [],
            "ret_30m": [],
            "ret_60m": [],
            "ret_actual": [],
            "ret_peak": [],
            "best_15m": 0,
            "best_actual": 0,
        }
        for rk in range(-2, 5)
    }

    executed_count = 0
    exit_chain_count = 0

    for ev in prepared_events:
        tr = ev["matched_trade"]
        if tr is not None:
            executed_count += 1
        sell_chain = ev["matched_sell_chain"]
        if sell_chain is not None:
            exit_chain_count += 1

        sold_min = minute_utc(tr["sold_dt"]) if (tr and tr.get("sold_dt")) else None
        matched_con = tr.get("contract") if tr else None

        candidates_out = []
        best_15_rk, best_15_ret = None, None
        best_act_rk, best_act_ret = None, None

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
                ask if ask > 0 else (mid if (mid and mid > 0) else (_opt_safe_float(c.get("last_price"), None) or entry_bar_px))
            )

            horizons = {}
            for h_key, h_mins in (("5m", 5), ("10m", 10), ("15m", 15), ("30m", 30), ("60m", 60)):
                t_min = ev["buy_min"] + timedelta(minutes=h_mins)
                px = _lookup_bar_near(con_bars, t_min) if t_min <= now_utc else None
                if px is not None and entry_ref and entry_ref > 0:
                    ret_p = round(((px - entry_ref) / entry_ref) * 100.0, 2)
                    pnl_d = round((px - entry_ref) * 100.0, 2)
                    horizons[h_key] = {"price": round(px, 4), "ret_pct": ret_p, "pnl_dollars": pnl_d}
                    rank_stats[rk][f"ret_{h_key}"].append(ret_p)
                    if h_key == "15m" and (best_15_ret is None or ret_p > best_15_ret):
                        best_15_ret = ret_p
                        best_15_rk = rk
                else:
                    horizons[h_key] = None

            # Actual exit horizon
            act_px = None
            if sold_min is not None:
                if matched_con == con and tr.get("exit_price") and tr["exit_price"] > 0:
                    act_px = float(tr["exit_price"])
                else:
                    act_px = _lookup_bar_near(con_bars, sold_min)
            if act_px is not None and entry_ref and entry_ref > 0:
                act_ret = round(((act_px - entry_ref) / entry_ref) * 100.0, 2)
                horizons["actual"] = {
                    "price": round(act_px, 4),
                    "ret_pct": act_ret,
                    "pnl_dollars": round((act_px - entry_ref) * 100.0, 2),
                }
                rank_stats[rk]["ret_actual"].append(act_ret)
                if best_act_ret is None or act_ret > best_act_ret:
                    best_act_ret = act_ret
                    best_act_rk = rk
            else:
                horizons["actual"] = None

            # Peak within hold/60m window
            peak_px = None
            for bm, bval in con_bars.items():
                if ev["buy_min"] < bm <= ev["horizon_end"]:
                    cand_h = bval.get("h") or bval.get("c")
                    if cand_h and (peak_px is None or cand_h > peak_px):
                        peak_px = cand_h
            if peak_px is not None and entry_ref and entry_ref > 0:
                pk_ret = round(((peak_px - entry_ref) / entry_ref) * 100.0, 2)
                horizons["peak"] = {
                    "price": round(peak_px, 4),
                    "ret_pct": pk_ret,
                    "pnl_dollars": round((peak_px - entry_ref) * 100.0, 2),
                }
                rank_stats[rk]["ret_peak"].append(pk_ret)
            else:
                horizons["peak"] = None

            if ask > 0:
                rank_stats[rk]["asks"].append(ask)
            if spread_pct is not None:
                rank_stats[rk]["spreads"].append(spread_pct)
            if delta_v is not None:
                rank_stats[rk]["deltas"].append(delta_v)

            exit_snap = sell_chain.get(con) if sell_chain else None
            exit_bid = _opt_safe_float(exit_snap.get("bid"), None) if exit_snap else None
            exit_ask = _opt_safe_float(exit_snap.get("ask"), None) if exit_snap else None
            exit_spread_pct = _opt_safe_float(exit_snap.get("spread_pct"), None) if exit_snap else None
            if exit_spread_pct is None and exit_bid and exit_ask and exit_ask >= exit_bid and (exit_bid + exit_ask) > 0:
                exit_mid = (exit_bid + exit_ask) / 2.0
                exit_spread_pct = round(((exit_ask - exit_bid) / exit_mid) * 100.0, 2)

            candidates_out.append({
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
                "is_current_pick": rk == 2,
                "is_matched_contract": bool(matched_con and matched_con == con),
                "exit_bid": exit_bid,
                "exit_ask": exit_ask,
                "exit_spread_pct": exit_spread_pct,
                "horizons": horizons,
            })

        if best_15_rk is not None and best_15_rk in rank_stats:
            rank_stats[best_15_rk]["best_15m"] += 1
        if best_act_rk is not None and best_act_rk in rank_stats:
            rank_stats[best_act_rk]["best_actual"] += 1

        disp_dt = as_display_tz(ev["buy_dt"])
        tr_out = None
        if tr is not None:
            tr_out = {
                "status": tr.get("status"),
                "contract": tr.get("contract"),
                "entry_price": tr.get("entry_price"),
                "exit_price": tr.get("exit_price"),
                "hold_minutes": tr.get("hold_minutes"),
                "total_pnl_pct": tr.get("total_pnl_pct"),
                "total_pnl_dollars": tr.get("total_pnl_dollars"),
                "reason": tr.get("reason"),
            }

        events_out.append({
            "event_id": ev["event_id"],
            "filename": ev["filename"],
            "symbol": ev["symbol"],
            "right": ev["right"],
            "expiry": ev["expiry"],
            "rsi": round(float(ev["rsi"]), 2) if ev["rsi"] is not None else None,
            "rsi_30d": round(float(ev["rsi_30d"]), 2) if ev.get("rsi_30d") is not None else None,
            "timestamp_utc": ev["buy_dt"].isoformat(),
            "timestamp_display": format_display_ts(ev["buy_dt"], "%Y-%m-%d %H:%M %Z"),
            "timestamp_short": disp_dt.strftime("%m-%d %H:%M"),
            "spot_price": ev["spot_price"],
            "spot_source": ev["spot_source"],
            "kinematics": ev["kinematics"],
            "matched_trade": tr_out,
            "best_rank_15m": best_15_rk,
            "best_rank_15m_label": _STRIKE_RANK_LABELS.get(best_15_rk) if best_15_rk is not None else None,
            "best_rank_actual": best_act_rk,
            "best_rank_actual_label": _STRIKE_RANK_LABELS.get(best_act_rk) if best_act_rk is not None else None,
            "candidates": candidates_out,
        })

    def _avg_or_none(vals, dec=2):
        return round(sum(vals) / len(vals), dec) if vals else None

    by_rank_out = []
    best_summary_15m = None
    best_summary_actual = None

    for rk in range(-2, 5):
        st = rank_stats[rk]
        cnt = max(len(st["asks"]), len(st["ret_15m"]), len(st["ret_5m"]), len(st["ret_actual"]))
        if cnt == 0:
            continue
        avg_15 = _avg_or_none(st["ret_15m"])
        avg_act = _avg_or_none(st["ret_actual"])
        wins_15 = sum(1 for v in st["ret_15m"] if v > 0)
        win_rate_15 = round((wins_15 / len(st["ret_15m"])) * 100.0, 1) if st["ret_15m"] else None
        row = {
            "otm_rank": rk,
            "label": st["label"],
            "count": cnt,
            "avg_entry_ask": _avg_or_none(st["asks"]),
            "avg_spread_pct": _avg_or_none(st["spreads"], 1),
            "avg_delta": _avg_or_none(st["deltas"], 2),
            "avg_ret_5m": _avg_or_none(st["ret_5m"]),
            "avg_ret_10m": _avg_or_none(st["ret_10m"]),
            "avg_ret_15m": avg_15,
            "avg_ret_30m": _avg_or_none(st["ret_30m"]),
            "avg_ret_60m": _avg_or_none(st["ret_60m"]),
            "avg_ret_actual": avg_act,
            "avg_ret_peak": _avg_or_none(st["ret_peak"]),
            "win_rate_15m": win_rate_15,
            "best_count_15m": st["best_15m"],
            "best_count_actual": st["best_actual"],
        }
        by_rank_out.append(row)
        if avg_15 is not None and (best_summary_15m is None or avg_15 > best_summary_15m["avg_ret"]):
            best_summary_15m = {"otm_rank": rk, "label": st["label"], "avg_ret": avg_15}
        if avg_act is not None and (best_summary_actual is None or avg_act > best_summary_actual["avg_ret"]):
            best_summary_actual = {"otm_rank": rk, "label": st["label"], "avg_ret": avg_act}

    return {
        "symbol_filter": sym_q,
        "limit": eff_limit,
        "bars_available": bars_available,
        "bars_note": bars_note,
        "summary": {
            "total_signals": len(events_out),
            "executed_signals": executed_count,
            "exit_chains_matched": exit_chain_count,
            "by_rank": by_rank_out,
            "best_rank_15m": best_summary_15m,
            "best_rank_actual": best_summary_actual,
        },
        "events": events_out,
    }


def _compute_findbest_view_metrics(
    points: list,
    entry_price: float,
    exit_price: float,
    qty: int,
    buy_dt: datetime,
    sell_dt: datetime,
    live_params: dict,
):
    """Compute core Find Best statistics + lib/parms.ini tuning analytics for a point timeline."""
    ordered = sorted(points, key=lambda p: (p["timestamp_epoch_ms"], 0 if p["source"] == "optionchain" else 1))
    total = len(ordered)
    chain_count = sum(1 for p in ordered if p["source"] == "optionchain")
    hist_count = sum(1 for p in ordered if p["source"] != "optionchain")

    actual_pnl_pct = (
        round(((exit_price - entry_price) / entry_price) * 100.0, 2)
        if (entry_price is not None and entry_price > 0 and exit_price is not None)
        else None
    )
    actual_pnl_dollars = (
        round((exit_price - entry_price) * qty * 100.0, 2)
        if (entry_price is not None and exit_price is not None)
        else None
    )

    if total == 0:
        return {
            "total_points": 0,
            "chain_points_count": 0,
            "history_points_count": 0,
            "profitable_count": 0,
            "profitable_pct_of_total": 0.0,
            "profitable_avg_pnl_pct": None,
            "profitable_avg_pnl_dollars": None,
            "profitable_median_pnl_pct": None,
            "losing_count": 0,
            "losing_pct_of_total": 0.0,
            "losing_avg_pnl_pct": None,
            "losing_avg_pnl_dollars": None,
            "losing_median_pnl_pct": None,
            "breakeven_count": 0,
            "best_point": None,
            "worst_point": None,
            "profit_left_pct": None,
            "profit_left_dollars": None,
            "exit_capture_efficiency_pct": None,
            "post_peak_drawdown_pct": None,
            "profit_target_ladder": [],
            "trailing_stop_grid": [],
            "diagnostics": {},
            "liquidity": {"chain_samples": 0},
            "tuning_insights": [],
            "points": [],
        }

    # Annotate running high-water mark & relative drawdown from peak (exact OptionSeller formula)
    running_peak_pnl = None
    for p in ordered:
        pnl_p = p["pnl_pct"]
        if running_peak_pnl is None or pnl_p > running_peak_pnl:
            running_peak_pnl = pnl_p
        peak_factor = 1.0 + (running_peak_pnl / 100.0)
        cur_factor = 1.0 + (pnl_p / 100.0)
        if peak_factor > 0 and cur_factor < peak_factor:
            dd = ((peak_factor - cur_factor) / peak_factor) * 100.0
        else:
            dd = 0.0
        p["running_peak_pnl_pct"] = round(running_peak_pnl, 2)
        p["drawdown_from_peak_pct"] = round(dd, 2)

    profitable = [p for p in ordered if p["pnl_pct"] > 0]
    losing = [p for p in ordered if p["pnl_pct"] < 0]
    breakeven = [p for p in ordered if p["pnl_pct"] == 0]

    def _median(vals):
        if not vals:
            return None
        s = sorted(vals)
        n = len(s)
        mid = n // 2
        return round((s[mid] if n % 2 == 1 else (s[mid - 1] + s[mid]) / 2.0), 2)

    prof_avg_pct = (
        round(sum(p["pnl_pct"] for p in profitable) / len(profitable), 2)
        if profitable
        else None
    )
    prof_avg_dol = (
        round(sum(p["pnl_dollars"] for p in profitable) / len(profitable), 2)
        if profitable
        else None
    )
    loss_avg_pct = (
        round(sum(p["pnl_pct"] for p in losing) / len(losing), 2)
        if losing
        else None
    )
    loss_avg_dol = (
        round(sum(p["pnl_dollars"] for p in losing) / len(losing), 2)
        if losing
        else None
    )

    best_pt = max(ordered, key=lambda p: (p["pnl_pct"], -p["timestamp_epoch_ms"]))
    worst_pt = min(ordered, key=lambda p: (p["pnl_pct"], p["timestamp_epoch_ms"]))

    profit_left_pct = (
        round(best_pt["pnl_pct"] - actual_pnl_pct, 2)
        if actual_pnl_pct is not None
        else None
    )
    profit_left_dollars = (
        round(best_pt["pnl_dollars"] - actual_pnl_dollars, 2)
        if actual_pnl_dollars is not None
        else None
    )
    exit_capture_eff = (
        round((actual_pnl_pct / best_pt["pnl_pct"]) * 100.0, 1)
        if (actual_pnl_pct is not None and best_pt["pnl_pct"] > 0)
        else None
    )
    post_peak_dd = None
    if actual_pnl_pct is not None:
        pf = 1.0 + (best_pt["pnl_pct"] / 100.0)
        cf = 1.0 + (actual_pnl_pct / 100.0)
        if pf > 0 and cf < pf:
            post_peak_dd = round(((pf - cf) / pf) * 100.0, 2)
        else:
            post_peak_dd = 0.0

    # Profit Target Ladder ([option_seller] profit_target_pct)
    cfg_pt = float(live_params.get("profit_target_pct") or 25.0)
    target_levels = sorted(set([5.0, 10.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0, round(cfg_pt, 2)]))
    pt_ladder = []
    for lvl in target_levels:
        hit_pt = next((p for p in ordered if p["pnl_pct"] >= lvl), None)
        pt_ladder.append({
            "target_pct": lvl,
            "is_current_param": abs(lvl - cfg_pt) < 1e-6,
            "hit": hit_pt is not None,
            "first_hit_epoch_ms": hit_pt["timestamp_epoch_ms"] if hit_pt else None,
            "first_hit_minutes": hit_pt["minutes_after_buy"] if hit_pt else None,
            "first_hit_price": hit_pt["price"] if hit_pt else None,
            "first_hit_pnl_pct": hit_pt["pnl_pct"] if hit_pt else None,
            "first_hit_pnl_dollars": hit_pt["pnl_dollars"] if hit_pt else None,
            "vs_actual_dollars": (
                round(hit_pt["pnl_dollars"] - actual_pnl_dollars, 2)
                if (hit_pt is not None and actual_pnl_dollars is not None)
                else None
            ),
        })

    # Trailing Stop Replay Grid ([option_seller] trailing_activation_pct / trailing_drawdown_pct / v < 0)
    cfg_ts_act = float(live_params.get("trailing_activation_pct") or 10.0)
    cfg_ts_dd = float(live_params.get("trailing_drawdown_pct") or 5.0)
    cfg_ts_vel = bool(live_params.get("trailing_require_negative_velocity", True))

    candidate_pairs = [
        (round(cfg_ts_act, 2), round(cfg_ts_dd, 2), cfg_ts_vel, True),
        (round(cfg_ts_act, 2), round(cfg_ts_dd, 2), not cfg_ts_vel, False),
        (5.0, 3.0, cfg_ts_vel, False),
        (5.0, 5.0, cfg_ts_vel, False),
        (8.0, 4.0, cfg_ts_vel, False),
        (10.0, 3.0, cfg_ts_vel, False),
        (10.0, 5.0, cfg_ts_vel, False),
        (10.0, 8.0, cfg_ts_vel, False),
        (15.0, 5.0, cfg_ts_vel, False),
        (15.0, 8.0, cfg_ts_vel, False),
        (20.0, 5.0, cfg_ts_vel, False),
        (20.0, 10.0, cfg_ts_vel, False),
    ]
    seen_ts = set()
    ts_grid = []
    for act_p, dd_p, req_v, is_cur in candidate_pairs:
        key = (act_p, dd_p, req_v)
        if key in seen_ts:
            continue
        seen_ts.add(key)
        armed = False
        trig_pt = None
        pk = None
        for p in ordered:
            cur_pnl = p["pnl_pct"]
            if pk is None or cur_pnl > pk:
                pk = cur_pnl
            if pk >= act_p:
                armed = True
                pf = 1.0 + (pk / 100.0)
                cf = 1.0 + (cur_pnl / 100.0)
                dd = ((pf - cf) / pf) * 100.0 if (pf > 0 and cf < pf) else 0.0
                if dd > dd_p:
                    vel_ok = True
                    if req_v:
                        v_val = p.get("v")
                        vel_ok = v_val is not None and v_val < 0
                    if vel_ok:
                        trig_pt = p
                        break
        ts_grid.append({
            "activation_pct": act_p,
            "drawdown_pct": dd_p,
            "require_neg_vel": req_v,
            "is_current": is_cur,
            "is_best": False,
            "armed": armed,
            "triggered": trig_pt is not None,
            "exit_epoch_ms": trig_pt["timestamp_epoch_ms"] if trig_pt else None,
            "exit_minutes": trig_pt["minutes_after_buy"] if trig_pt else None,
            "exit_pnl_pct": trig_pt["pnl_pct"] if trig_pt else None,
            "exit_pnl_dollars": trig_pt["pnl_dollars"] if trig_pt else None,
            "vs_actual_dollars": (
                round(trig_pt["pnl_dollars"] - actual_pnl_dollars, 2)
                if (trig_pt is not None and actual_pnl_dollars is not None)
                else None
            ),
        })

    triggered_ts = [r for r in ts_grid if r["triggered"] and r["exit_pnl_pct"] is not None]
    best_ts_row = None
    if triggered_ts:
        best_ts_row = max(triggered_ts, key=lambda r: r["exit_pnl_pct"])
        best_ts_row["is_best"] = True

    # Diagnostics: Tier 2 RSI/Kinematics & Tier 4 Stop-Loss/Hold Grace
    cfg_rsi_high = float(live_params.get("rsi_high") or 65.0)
    cfg_sl_pct = float(live_params.get("stop_loss_pct") or 10.0)
    cfg_sl_hard = float(live_params.get("stop_loss_hard_pct") or 15.0)
    cfg_min_hold = int(live_params.get("min_hold_minutes") or 5)

    rsi_pts = [p for p in ordered if p.get("rsi") is not None]
    max_rsi_pt = max(rsi_pts, key=lambda p: p["rsi"]) if rsi_pts else None
    first_rsi_high_pt = next((p for p in rsi_pts if p["rsi"] >= cfg_rsi_high), None)

    cur_sl_streak = 0
    max_sl_streak = 0
    breached_hard_sl = False
    grace_pnls = []
    for p in ordered:
        if p["pnl_pct"] <= -cfg_sl_pct:
            cur_sl_streak += 1
            if cur_sl_streak > max_sl_streak:
                max_sl_streak = cur_sl_streak
        else:
            cur_sl_streak = 0
        if cfg_sl_hard > 0 and p["pnl_pct"] < -cfg_sl_hard:
            breached_hard_sl = True
        if cfg_min_hold > 0 and p["minutes_after_buy"] is not None and p["minutes_after_buy"] <= cfg_min_hold:
            grace_pnls.append(p["pnl_pct"])

    diagnostics = {
        "peak_rsi": best_pt.get("rsi"),
        "peak_v": best_pt.get("v"),
        "peak_a": best_pt.get("a"),
        "peak_regime": best_pt.get("regime"),
        "max_rsi": max_rsi_pt["rsi"] if max_rsi_pt else None,
        "max_rsi_pnl_pct": max_rsi_pt["pnl_pct"] if max_rsi_pt else None,
        "first_rsi_high_epoch_ms": first_rsi_high_pt["timestamp_epoch_ms"] if first_rsi_high_pt else None,
        "first_rsi_high_pnl_pct": first_rsi_high_pt["pnl_pct"] if first_rsi_high_pt else None,
        "max_consecutive_below_sl": max_sl_streak,
        "breached_hard_sl": breached_hard_sl,
        "min_pnl_during_grace": round(min(grace_pnls), 2) if grace_pnls else None,
    }

    # Option Chain Liquidity & Greeks Averages
    chain_pts = [p for p in ordered if p["source"] == "optionchain"]
    def _avg_field(items, key):
        vals = [p[key] for p in items if p.get(key) is not None and math.isfinite(p[key])]
        return round(sum(vals) / len(vals), 4) if vals else None

    spreads = [p["spread_pct"] for p in chain_pts if p.get("spread_pct") is not None]
    liquidity = {
        "chain_samples": len(chain_pts),
        "avg_spread_pct": round(sum(spreads) / len(spreads), 2) if spreads else None,
        "max_spread_pct": round(max(spreads), 2) if spreads else None,
        "min_spread_pct": round(min(spreads), 2) if spreads else None,
        "avg_delta": _avg_field(chain_pts, "delta"),
        "avg_iv": _avg_field(chain_pts, "iv"),
        "avg_theta": _avg_field(chain_pts, "theta"),
        "avg_volume": _avg_field(chain_pts, "volume"),
        "avg_open_interest": _avg_field(chain_pts, "open_interest"),
    }

    # Deterministic lib/parms.ini Tuning Insights
    insights = []
    if best_pt["pnl_pct"] > 0:
        if best_pt["pnl_pct"] < cfg_pt:
            insights.append(
                f"Peak return reached +{best_pt['pnl_pct']:.2f}% (+${best_pt['pnl_dollars']:.2f}) at +{best_pt['minutes_after_buy']:.1f}m, "
                f"below current [option_seller] profit_target_pct={cfg_pt:.1f}%. Lowering profit_target_pct toward +{max(5.0, math.floor(best_pt['pnl_pct'] / 5.0) * 5.0):.0f}% would have locked profit on this trade."
            )
        else:
            insights.append(
                f"Peak return (+{best_pt['pnl_pct']:.2f}%) exceeded current [option_seller] profit_target_pct={cfg_pt:.1f}%."
            )
    else:
        insights.append(
            f"Contract never traded above entry (best was {best_pt['pnl_pct']:+.2f}% at +{best_pt['minutes_after_buy']:.1f}m) — tune [option_buyer] entry filters (rsi_low / kinematics / bounce) rather than exit targets."
        )

    if profit_left_dollars is not None and profit_left_dollars > 0 and best_pt["pnl_pct"] > 0:
        insights.append(
            f"Profit left on table: +${profit_left_dollars:.2f} (+{profit_left_pct:.2f}% from peak to exit, post-peak drawdown {post_peak_dd:.2f}%)."
        )

    if best_ts_row is not None and actual_pnl_dollars is not None:
        if best_ts_row["vs_actual_dollars"] is not None and best_ts_row["vs_actual_dollars"] > 0:
            insights.append(
                f"Best simulated trailing stop: trailing_activation_pct={best_ts_row['activation_pct']:.1f}, "
                f"trailing_drawdown_pct={best_ts_row['drawdown_pct']:.1f} ({'v<0' if best_ts_row['require_neg_vel'] else 'any v'}) "
                f"→ {best_ts_row['exit_pnl_pct']:+.2f}% (${best_ts_row['exit_pnl_dollars']:+.2f}, +${best_ts_row['vs_actual_dollars']:.2f} vs actual)."
            )
    elif best_pt["pnl_pct"] >= 5.0 and best_pt["pnl_pct"] < cfg_ts_act:
        insights.append(
            f"Trailing stop never armed because peak (+{best_pt['pnl_pct']:.2f}%) stayed below trailing_activation_pct={cfg_ts_act:.1f}%."
        )

    if best_pt.get("rsi") is not None and best_pt["pnl_pct"] > 0:
        if best_pt["rsi"] < cfg_rsi_high:
            insights.append(
                f"Most profitable point occurred at underlying RSI={best_pt['rsi']:.2f} (< current [option_buyer] rsi_high={cfg_rsi_high:.1f}), so Tier 2 overbought RSI did not fire at the peak."
            )
        else:
            insights.append(
                f"Most profitable point aligned with overbought RSI={best_pt['rsi']:.2f} (>= rsi_high={cfg_rsi_high:.1f})."
            )

    if diagnostics["min_pnl_during_grace"] is not None and diagnostics["min_pnl_during_grace"] <= -cfg_sl_pct:
        if best_pt["pnl_pct"] > 0:
            insights.append(
                f"Hold grace [option_seller] min_hold_minutes={cfg_min_hold}m absorbed an early dip to {diagnostics['min_pnl_during_grace']:+.2f}% before the contract recovered to +{best_pt['pnl_pct']:.2f}%."
            )
        else:
            insights.append(
                f"Contract dipped to {diagnostics['min_pnl_during_grace']:+.2f}% inside the {cfg_min_hold}m grace window and never recovered."
            )

    if liquidity["avg_spread_pct"] is not None and liquidity["avg_spread_pct"] > float(live_params.get("buy_max_spread_pct") or 12.0):
        insights.append(
            f"Wide option-chain bid-ask spreads observed (avg {liquidity['avg_spread_pct']:.2f}%, max {liquidity['max_spread_pct']:.2f}% vs [option_buyer] max_spread_pct={float(live_params.get('buy_max_spread_pct') or 12.0):.1f}%) — consider tightening max_spread_pct or reviewing limit_discount_pct."
        )

    return {
        "total_points": total,
        "chain_points_count": chain_count,
        "history_points_count": hist_count,
        "profitable_count": len(profitable),
        "profitable_pct_of_total": round((len(profitable) / total) * 100.0, 1),
        "profitable_avg_pnl_pct": prof_avg_pct,
        "profitable_avg_pnl_dollars": prof_avg_dol,
        "profitable_median_pnl_pct": _median([p["pnl_pct"] for p in profitable]),
        "losing_count": len(losing),
        "losing_pct_of_total": round((len(losing) / total) * 100.0, 1),
        "losing_avg_pnl_pct": loss_avg_pct,
        "losing_avg_pnl_dollars": loss_avg_dol,
        "losing_median_pnl_pct": _median([p["pnl_pct"] for p in losing]),
        "breakeven_count": len(breakeven),
        "best_point": best_pt,
        "worst_point": worst_pt,
        "profit_left_pct": profit_left_pct,
        "profit_left_dollars": profit_left_dollars,
        "exit_capture_efficiency_pct": exit_capture_eff,
        "post_peak_drawdown_pct": post_peak_dd,
        "profit_target_ladder": pt_ladder,
        "trailing_stop_grid": ts_grid,
        "diagnostics": diagnostics,
        "liquidity": liquidity,
        "tuning_insights": insights,
        "points": ordered,
    }


def analyze_findbest_contract(
    coordinator=None,
    trade_id: str = "",
    contract: str = "",
    underlying: str = "",
    buy_utc: str = "",
    sell_utc: str = "",
    entry_price=None,
    exit_price=None,
    qty=None,
    is_open: bool = False,
    kin_index=None,
):
    """Analyze all option chain captures & 1m contract history for a closed OR currently open contract."""
    matched_closed = None
    matched_open = None
    oh = getattr(coordinator, "option_history", None) if coordinator is not None else None
    req_tid = str(trade_id or "").strip()
    req_con = str(contract or "").strip().upper()
    req_und = str(underlying or "").strip().upper()
    resolved_open = bool(is_open)

    if oh is not None:
        with oh._lock:
            closed_pool = [dict(c) for c in (oh.closed_contracts or []) if isinstance(c, dict)]
            open_rec = dict(oh.open_contracts[req_con]) if (req_con and req_con in oh.open_contracts) else None
        if resolved_open and open_rec is not None:
            matched_open = open_rec
        else:
            if req_tid:
                matched_closed = next(
                    (c for c in closed_pool if str(c.get("trade_id") or "").strip() == req_tid),
                    None,
                )
            if matched_closed is None and req_con:
                req_buy_dt = _opt_parse_utc(buy_utc)
                cands = [
                    c for c in closed_pool
                    if str(c.get("contract") or "").strip().upper() == req_con
                ]
                if cands:
                    if req_buy_dt is not None:
                        matched_closed = min(
                            cands,
                            key=lambda c: abs(
                                ((_opt_parse_utc(c.get("purchased_at_utc")) or req_buy_dt) - req_buy_dt).total_seconds()
                            ),
                        )
                    else:
                        matched_closed = cands[0]
            if matched_closed is None and open_rec is not None:
                matched_open = open_rec
                resolved_open = True

    matched_rec = matched_open if resolved_open else matched_closed

    eff_con = (
        str(matched_rec.get("contract") or "").strip().upper()
        if matched_rec
        else req_con
    )
    eff_und = (
        str(matched_rec.get("underlying") or "").strip().upper()
        if matched_rec
        else req_und
    )
    if not eff_und and eff_con:
        _, parsed_u, _, _, _ = _parse_occ_contract(eff_con)
        if parsed_u:
            eff_und = parsed_u

    buy_dt = _opt_parse_utc(
        (matched_rec.get("purchased_at_utc") if matched_rec else None) or buy_utc
    )
    if buy_dt is None and matched_rec is not None:
        for hpt in matched_rec.get("history") or []:
            if isinstance(hpt, dict) and not hpt.get("pre_entry"):
                cand_dt = _opt_parse_utc(hpt.get("timestamp") or hpt.get("minute_utc"))
                if cand_dt is not None:
                    buy_dt = cand_dt
                    break

    now_utc = datetime.now(UTC)
    if resolved_open:
        sell_dt = _opt_parse_utc(sell_utc) or now_utc
    else:
        sell_dt = _opt_parse_utc(
            (matched_closed.get("sold_at_utc") if matched_closed else None) or sell_utc
        )

    eff_entry = _opt_safe_float(
        (matched_rec.get("entry_price") if matched_rec else None)
        if (matched_rec and matched_rec.get("entry_price") is not None)
        else entry_price,
        None,
    )
    if resolved_open:
        eff_exit = _opt_safe_float(
            (matched_open.get("current_price") if matched_open else None)
            if (matched_open and matched_open.get("current_price") is not None)
            else exit_price,
            None,
        )
    else:
        eff_exit = _opt_safe_float(
            (matched_closed.get("exit_price") if matched_closed else None)
            if (matched_closed and matched_closed.get("exit_price") is not None)
            else exit_price,
            None,
        )
    try:
        eff_qty = max(
            1,
            int(
                (matched_rec.get("qty") if matched_rec else None)
                or qty
                or 1
            ),
        )
    except (TypeError, ValueError):
        eff_qty = 1

    if not eff_con or buy_dt is None or sell_dt is None:
        raise ValueError(
            "Unable to resolve contract timeframe (missing contract, buy_utc, or end timestamp)."
        )
    if eff_entry is None or eff_entry <= 0:
        raise ValueError(
            f"Entry price unavailable or non-positive for contract {eff_con}."
        )
    if sell_dt < buy_dt:
        buy_dt, sell_dt = sell_dt, buy_dt

    hold_minutes = max(0.0, (sell_dt - buy_dt).total_seconds() / 60.0)
    win_start = buy_dt - timedelta(seconds=60)
    win_end = sell_dt + timedelta(seconds=60)

    if kin_index is None:
        kin_index = _load_minute_summary_kinematics_index()

    def _lookup_kin(dt_u):
        base_m = minute_utc(as_utc(dt_u))
        for off in (0, -1, 1):
            k = kin_index.get(((base_m + timedelta(minutes=off)).isoformat(), eff_und))
            if k is not None:
                return k
        return None

    def _make_point(
        dt_u,
        source,
        price,
        price_field=None,
        bid=None,
        ask=None,
        mid=None,
        spread_pct=None,
        delta=None,
        gamma=None,
        theta=None,
        iv=None,
        volume=None,
        open_interest=None,
        stock_price=None,
        signal=None,
        trigger=None,
        meta_rsi=None,
        filename=None,
    ):
        dt_u = as_utc(dt_u)
        ep_ms = int(round(dt_u.timestamp() * 1000.0))
        mins_after = round((dt_u - buy_dt).total_seconds() / 60.0, 2)
        prog_pct = (
            round(max(0.0, min(100.0, ((dt_u - buy_dt).total_seconds() / max(1.0, (sell_dt - buy_dt).total_seconds())) * 100.0)), 1)
            if sell_dt > buy_dt
            else 100.0
        )
        pnl_p = round(((price - eff_entry) / eff_entry) * 100.0, 2)
        pnl_d = round((price - eff_entry) * eff_qty * 100.0, 2)
        kin = _lookup_kin(dt_u)
        eff_stk = stock_price if (stock_price is not None and stock_price > 0) else (kin.get("close") if kin else None)
        eff_rsi = kin.get("rsi") if (kin and kin.get("rsi") is not None) else meta_rsi
        return {
            "timestamp_utc": dt_u.isoformat(),
            "timestamp_epoch_ms": ep_ms,
            "minute_key": minute_utc(dt_u).isoformat(),
            "minutes_after_buy": mins_after,
            "hold_progress_pct": prog_pct,
            "source": source,
            "price": round(float(price), 4),
            "price_field": price_field,
            "pnl_pct": pnl_p,
            "pnl_dollars": pnl_d,
            "bid": round(float(bid), 4) if bid is not None else None,
            "ask": round(float(ask), 4) if ask is not None else None,
            "mid": round(float(mid), 4) if mid is not None else None,
            "spread_pct": round(float(spread_pct), 2) if spread_pct is not None else None,
            "delta": round(float(delta), 4) if delta is not None else None,
            "gamma": round(float(gamma), 4) if gamma is not None else None,
            "theta": round(float(theta), 4) if theta is not None else None,
            "iv": round(float(iv), 4) if iv is not None else None,
            "volume": round(float(volume), 2) if volume is not None else None,
            "open_interest": round(float(open_interest), 2) if open_interest is not None else None,
            "stock_price": round(float(eff_stk), 4) if eff_stk is not None else None,
            "rsi": round(float(eff_rsi), 2) if eff_rsi is not None else None,
            "rsi_30d": round(float(kin["rsi_30d"]), 2) if (kin and kin.get("rsi_30d") is not None) else None,
            "v": round(float(kin["v"]), 4) if (kin and kin.get("v") is not None) else None,
            "a": round(float(kin["a"]), 4) if (kin and kin.get("a") is not None) else None,
            "regime": kin.get("regime") if kin else None,
            "signal": signal,
            "trigger": trigger,
            "filename": filename,
        }

    # 1. Scan logs/optionchains/*.json between buy_dt and sell_dt
    chain_points = []
    chain_files_scanned = 0
    chain_files_in_window = 0
    chain_dir = _cfg.LOG_ROOT / "optionchains"
    if chain_dir.exists() and chain_dir.is_dir():
        for path in sorted(chain_dir.glob("*.json")):
            if not path.is_file():
                continue
            chain_files_scanned += 1
            try:
                raw_txt = path.read_text(encoding="utf-8", errors="replace")
                payload = json.loads(raw_txt)
            except Exception:
                continue
            if not isinstance(payload, dict) or payload.get("error"):
                continue
            meta = _parse_optionchain_file_meta(path, payload)
            if eff_und and meta["symbol"] and meta["symbol"] != eff_und:
                continue
            dt_u = meta["dt_utc"]
            if dt_u < win_start or dt_u > win_end:
                continue
            chain_files_in_window += 1

            # Locate exact matching contract inside chain_snapshot
            matched_row = None
            for item in payload.get("chain_snapshot") or []:
                if not isinstance(item, dict):
                    continue
                item_con = str(item.get("contract") or item.get("symbol") or "").strip().upper()
                if item_con == eff_con:
                    matched_row = item
                    break
            if matched_row is None:
                continue

            bid_v = _opt_safe_float(matched_row.get("bid"), None)
            ask_v = _opt_safe_float(matched_row.get("ask"), None)
            mid_v = _opt_safe_float(matched_row.get("mid"), None)
            if mid_v is None and bid_v is not None and ask_v is not None and bid_v > 0 and ask_v > 0:
                mid_v = (bid_v + ask_v) / 2.0
            last_v = _opt_safe_float(
                matched_row.get("last_price") if matched_row.get("last_price") is not None else matched_row.get("last"),
                None,
            )
            spread_v = _opt_safe_float(matched_row.get("spread_pct"), None)
            if spread_v is None and bid_v is not None and ask_v is not None and mid_v is not None and mid_v > 0:
                spread_v = ((ask_v - bid_v) / mid_v) * 100.0

            # Use executable sell price (bid > mid > last > ask)
            px, px_field = None, None
            for val, lbl in ((bid_v, "bid"), (mid_v, "mid"), (last_v, "last"), (ask_v, "ask")):
                if val is not None and val > 0:
                    px, px_field = val, lbl
                    break
            if px is None:
                continue

            spot_v = _opt_safe_float(payload.get("spot_ask_price"), None)
            chain_points.append(
                _make_point(
                    dt_u=dt_u,
                    source="optionchain",
                    price=px,
                    price_field=px_field,
                    bid=bid_v,
                    ask=ask_v,
                    mid=mid_v,
                    spread_pct=spread_v,
                    delta=_opt_safe_float(matched_row.get("delta"), None),
                    gamma=_opt_safe_float(matched_row.get("gamma"), None),
                    theta=_opt_safe_float(matched_row.get("theta"), None),
                    iv=_opt_safe_float(matched_row.get("iv"), None),
                    volume=_opt_safe_float(matched_row.get("volume"), None),
                    open_interest=_opt_safe_float(matched_row.get("open_interest"), None),
                    stock_price=spot_v,
                    signal=meta.get("signal"),
                    trigger=meta.get("trigger"),
                    meta_rsi=meta.get("rsi"),
                    filename=path.name,
                )
            )

    # 2. Collect 1-minute tracked contract history points between buy_dt and sell_dt
    #    (automatically uses enriched bid/mid & Greeks when open_position_capture_mode = contract_quote)
    history_points = []
    if matched_rec is not None:
        for pt in matched_rec.get("history") or []:
            if not isinstance(pt, dict) or pt.get("pre_entry"):
                continue
            pt_dt = _opt_parse_utc(pt.get("timestamp") or pt.get("minute_utc"))
            bid_v = _opt_safe_float(pt.get("bid"), None)
            ask_v = _opt_safe_float(pt.get("ask"), None)
            mid_v = _opt_safe_float(pt.get("mid"), None)
            if mid_v is None and bid_v and ask_v and bid_v > 0 and ask_v >= bid_v:
                mid_v = (bid_v + ask_v) / 2.0
            spr_v = _opt_safe_float(pt.get("spread_pct"), None)
            if spr_v is None and bid_v and ask_v and mid_v and mid_v > 0 and ask_v >= bid_v:
                spr_v = ((ask_v - bid_v) / mid_v) * 100.0
            raw_px = _opt_safe_float(pt.get("price"), None)
            if bid_v is not None and bid_v > 0:
                pt_px, pt_px_field = bid_v, "quote_bid"
            elif mid_v is not None and mid_v > 0:
                pt_px, pt_px_field = mid_v, "quote_mid"
            else:
                pt_px, pt_px_field = raw_px, str(pt.get("source") or "1m")
            if pt_dt is None or pt_px is None or pt_px <= 0:
                continue
            if pt_dt < win_start or pt_dt > win_end:
                continue
            history_points.append(
                _make_point(
                    dt_u=pt_dt,
                    source="history",
                    price=pt_px,
                    price_field=pt_px_field,
                    bid=bid_v,
                    ask=ask_v,
                    mid=mid_v,
                    spread_pct=spr_v,
                    delta=_opt_safe_float(pt.get("delta"), None),
                    gamma=_opt_safe_float(pt.get("gamma"), None),
                    theta=_opt_safe_float(pt.get("theta"), None),
                    iv=_opt_safe_float(pt.get("iv"), None),
                    volume=_opt_safe_float(pt.get("volume"), None),
                    open_interest=_opt_safe_float(pt.get("open_interest"), None),
                    stock_price=_opt_safe_float(pt.get("stock_price"), None),
                )
            )

    # 3. Build Combined timeline (all optionchain captures + 1m history bars for minutes without a chain capture)
    chain_minute_keys = {p["minute_key"] for p in chain_points}
    combined_points = list(chain_points) + [
        dict(p) for p in history_points if p["minute_key"] not in chain_minute_keys
    ]

    live_params = _capture_active_trade_parms_snapshot()
    recorded_snap = None
    recorded_snap_id = None
    if matched_rec is not None:
        recorded_snap_id = (
            matched_rec.get("parms_snapshot_id")
            or matched_rec.get("parms_snapshot_buy_id")
        )
        for snap_key in ("parms_snapshot", "parms_snapshot_buy"):
            cand_snap = matched_rec.get(snap_key)
            if isinstance(cand_snap, dict) and cand_snap:
                recorded_snap = dict(cand_snap)
                if not recorded_snap_id:
                    recorded_snap_id = cand_snap.get("parms_snapshot_id")
                break
        if recorded_snap is None and recorded_snap_id:
            full_loaded = _load_parms_snapshot_by_id(recorded_snap_id)
            if isinstance(full_loaded, dict) and isinstance(full_loaded.get("active_trading_parms"), dict):
                recorded_snap = dict(full_loaded["active_trading_parms"])
                recorded_snap["parms_snapshot_id"] = recorded_snap_id
                # Backfill [general] & [kinematics] keys from full sections for pre-v0.1.37 snapshots
                secs = full_loaded.get("sections") if isinstance(full_loaded.get("sections"), dict) else {}
                gen_s = secs.get("general") if isinstance(secs.get("general"), dict) else {}
                kin_s = secs.get("kinematics") if isinstance(secs.get("kinematics"), dict) else {}
                if "nasdaq_must_be_positive" not in recorded_snap and "nasdaq_must_be_positive" in gen_s:
                    recorded_snap["nasdaq_must_be_positive"] = str(gen_s["nasdaq_must_be_positive"]).strip().lower() in {"1", "true", "yes", "on"}
                if "rsi_30d_enabled" not in recorded_snap and "rsi_30d_enabled" in gen_s:
                    recorded_snap["rsi_30d_enabled"] = str(gen_s["rsi_30d_enabled"]).strip().lower() in {"1", "true", "yes", "on"}
                if "rsi_30d_min" not in recorded_snap and "rsi_30d_min" in gen_s:
                    v_r30 = _opt_safe_float(gen_s["rsi_30d_min"], None)
                    if v_r30 is not None:
                        recorded_snap["rsi_30d_min"] = round(v_r30, 2)
                if "smooth_method" not in recorded_snap and "smooth_method" in kin_s:
                    sm_m = str(kin_s["smooth_method"]).strip().lower()
                    if sm_m in {"hma", "ema", "none"}:
                        recorded_snap["smooth_method"] = sm_m
                if "smooth_period" not in recorded_snap and "smooth_period" in kin_s:
                    v_sp = _opt_safe_float(kin_s["smooth_period"], None)
                    if v_sp is not None and v_sp >= 2:
                        recorded_snap["smooth_period"] = int(round(v_sp))
    if recorded_snap is not None:
        effective_params = dict(live_params)
        effective_params.update(recorded_snap)
        parms_source = "recorded_at_trade"
    else:
        effective_params = dict(live_params)
        parms_source = "current_parms_fallback"

    actual_pnl_pct = (
        round(((eff_exit - eff_entry) / eff_entry) * 100.0, 2)
        if (eff_exit is not None and eff_entry > 0)
        else None
    )
    actual_pnl_dollars = (
        round((eff_exit - eff_entry) * eff_qty * 100.0, 2)
        if eff_exit is not None
        else None
    )

    comb_metrics = _compute_findbest_view_metrics(
        [dict(p) for p in combined_points], eff_entry, eff_exit, eff_qty, buy_dt, sell_dt, effective_params
    )
    # Build per-contract Dynamic Exit Rules readout (Peak-Ratcheting + Vol/Spread-Adaptive)
    osel_ref = (_get_provider_registry().get("OPTION_SELLER") or {}).get("router")
    live_dyn_state = (
        dict(osel_ref.dynamic_rules_state_by_symbol.get(eff_con))
        if (resolved_open and osel_ref is not None and eff_con in getattr(osel_ref, "dynamic_rules_state_by_symbol", {}))
        else None
    )
    ordered_comb = comb_metrics.get("points") or []
    eff_dyn_mode = str(effective_params.get("dynamic_rules_mode") or _cfg.OPTION_SELL_DYNAMIC_RULES_MODE)
    if live_dyn_state is None:
        pnl_seq = [p["pnl_pct"] for p in ordered_comb if p.get("pnl_pct") is not None]
        latest_pt = ordered_comb[-1] if ordered_comb else None
        cur_p_dyn = (
            actual_pnl_pct
            if actual_pnl_pct is not None
            else (latest_pt["pnl_pct"] if latest_pt else None)
        )
        pk_p_dyn = (
            max([x for x in pnl_seq if x is not None] + ([cur_p_dyn] if cur_p_dyn is not None else []))
            if (pnl_seq or cur_p_dyn is not None)
            else None
        )
        dd_p_dyn = 0.0
        if pk_p_dyn is not None and cur_p_dyn is not None:
            pf_d = 1.0 + (pk_p_dyn / 100.0)
            cf_d = 1.0 + (cur_p_dyn / 100.0)
            if pf_d > 0 and cf_d < pf_d:
                dd_p_dyn = ((pf_d - cf_d) / pf_d) * 100.0
        spr_vals = [p["spread_pct"] for p in ordered_comb if p.get("spread_pct") is not None]
        latest_spr = spr_vals[-1] if spr_vals else None
        latest_v = latest_pt.get("v") if latest_pt else None
        live_dyn_state = _evaluate_dynamic_contract_rules(
            pnl_pct=cur_p_dyn,
            peak_pnl_pct=pk_p_dyn,
            drawdown_pct=dd_p_dyn,
            pnl_series=pnl_seq,
            spread_pct=latest_spr,
            hold_minutes=hold_minutes,
            underlying_v=latest_v,
            loss_streak=int((comb_metrics.get("diagnostics") or {}).get("max_consecutive_below_sl") or 0),
            static_params=effective_params,
            mode=eff_dyn_mode,
        )
        live_dyn_state["underlying"] = eff_und

    live_dyn_state["replay"] = _replay_dynamic_exit_rules_timeline(
        ordered_points=ordered_comb,
        entry_price=eff_entry,
        exit_price=eff_exit,
        qty=eff_qty,
        actual_pnl_pct=actual_pnl_pct,
        actual_pnl_dollars=actual_pnl_dollars,
        is_open=bool(resolved_open),
        static_params=effective_params,
        mode=eff_dyn_mode,
    )

    return {
        "trade": {
            "trade_id": (matched_closed.get("trade_id") if matched_closed else req_tid) or None,
            "is_open": bool(resolved_open),
            "contract": eff_con,
            "underlying": eff_und,
            "qty": eff_qty,
            "entry_price": round(eff_entry, 4),
            "exit_price": round(eff_exit, 4) if eff_exit is not None else None,
            "buy_utc": buy_dt.isoformat(),
            "buy_epoch_ms": int(round(buy_dt.timestamp() * 1000.0)),
            "sell_utc": sell_dt.isoformat(),
            "sell_epoch_ms": int(round(sell_dt.timestamp() * 1000.0)),
            "hold_minutes": round(hold_minutes, 2),
            "actual_pnl_pct": actual_pnl_pct,
            "actual_pnl_dollars": actual_pnl_dollars,
        },
        "chain_files_scanned": chain_files_scanned,
        "chain_files_in_window": chain_files_in_window,
        "parms_source": parms_source,
        "parms_snapshot_id": recorded_snap_id if parms_source == "recorded_at_trade" else live_params.get("parms_snapshot_id"),
        "current_parms": effective_params,
        "live_current_parms": live_params,
        "dynamic_rules": live_dyn_state,
        "views": {
            "combined": comb_metrics,
            "optionchains": _compute_findbest_view_metrics(
                [dict(p) for p in chain_points], eff_entry, eff_exit, eff_qty, buy_dt, sell_dt, effective_params
            ),
            "history": _compute_findbest_view_metrics(
                [dict(p) for p in history_points], eff_entry, eff_exit, eff_qty, buy_dt, sell_dt, effective_params
            ),
        },
    }
