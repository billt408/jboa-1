"""Redacted parameter snapshot persistence, loading, and listing for JBOA-RSI.

Extracted from ``lib.multistream.config`` so snapshot redaction, deduplication,
atomic persistence into ``logs/parms_snapshots/``, and trade-level snapshot
captures live in a dedicated module while staying synchronized with live config.
"""

from __future__ import annotations

import configparser
import hashlib
import json
import logging
import os
import re
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Optional

from lib.multistream.ini_parser import _parse_ini_text_tolerant, _strip_ini_value

UTC = timezone.utc

_PARMS_SNAPSHOT_LOCK = threading.Lock()
_ACTIVE_PARMS_SNAPSHOT_MEMO: Dict[str, dict] = {}
_PARMS_SNAPSHOT_ID_RE = re.compile(r"^[a-f0-9]{8,64}$")

_SECRET_INI_KEY_SUBSTRINGS = (
    "secret",
    "token",
    "password",
    "passwd",
    "passphrase",
    "api_key",
    "apikey",
    "auth_key",
    "private_key",
    "client_id",
    "credential",
    "bearer",
    "cookie",
    "jwt",
    "ssl_key",
    "cert_key",
    "key_file",
    "account_number",
    "account_id",
)

_CREDENTIAL_INI_SECTIONS = frozenset({
    "alpaca_api",
    "tradier",
    "twelvedata_api",
    "tastytrade_api",
    "llm_configuration",
    "credentials",
    "dashboard",
    "webhook",
})

_CREDENTIAL_SECTION_SECRET_KEYS = frozenset({
    "key",
    "api",
    "username",
    "user",
    "email",
    "login",
    "account",
    "acct",
    "secret",
})


def _get_parms_snapshots_dir() -> Path:
    import lib.multistream.config as _cfg

    return _cfg.LOG_ROOT / "parms_snapshots"


def _is_secret_ini_key(section: str, key: str) -> bool:
    """Return True if an INI (section, key) may hold credentials, tokens, or private secrets."""
    sec_l = str(section or "").strip().lower()
    key_l = str(key or "").strip().lower()
    if any(tok in key_l for tok in _SECRET_INI_KEY_SUBSTRINGS):
        return True
    if sec_l in _CREDENTIAL_INI_SECTIONS and key_l in _CREDENTIAL_SECTION_SECRET_KEYS:
        return True
    if sec_l in _CREDENTIAL_INI_SECTIONS and (key_l.endswith("_key") or key_l.endswith("_user")):
        return True
    return False


def _build_active_trading_parms_dict() -> dict:
    """Collect the active trading parameters dict from live config state."""
    import lib.multistream.config as _cfg

    return {
        "profit_target_enabled": bool(_cfg.OPTION_SELL_PROFIT_TARGET_ENABLED),
        "profit_target_pct": round(float(_cfg.OPTION_SELL_PROFIT_TARGET_PCT), 2),
        "rsi_high": round(float(_cfg.OPTION_CHAIN_RSI_HIGH), 2),
        "take_profit_require_profit": bool(_cfg.OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT),
        "take_profit_min_pnl_pct": round(float(_cfg.OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT), 2),
        "trailing_stop_enabled": bool(_cfg.OPTION_SELL_TRAILING_STOP_ENABLED),
        "trailing_activation_pct": round(float(_cfg.OPTION_SELL_TRAILING_ACTIVATION_PCT), 2),
        "trailing_drawdown_pct": round(float(_cfg.OPTION_SELL_TRAILING_DRAWDOWN_PCT), 2),
        "trailing_require_negative_velocity": bool(_cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY),
        "stop_loss_enabled": bool(_cfg.OPTION_SELL_STOP_LOSS_ENABLED),
        "stop_loss_pct": round(float(_cfg.OPTION_SELL_STOP_LOSS_PCT), 2),
        "stop_loss_consecutive_minutes": int(_cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES),
        "stop_loss_require_kinematics": bool(_cfg.OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS),
        "stop_loss_hard_pct": round(float(_cfg.OPTION_SELL_STOP_LOSS_HARD_PCT), 2),
        "min_hold_minutes": int(_cfg.OPTION_SELL_MIN_HOLD_MINUTES),
        "buy_max_spread_pct": round(float(_cfg.OPTION_BUY_MAX_SPREAD_PCT), 2),
        "entry_window_start_et": str(_cfg.OPTION_BUY_ENTRY_WINDOW_START_ET or "").strip(),
        "entry_window_end_et": str(_cfg.OPTION_BUY_ENTRY_WINDOW_END_ET or "").strip(),
        "open_position_capture_mode": str(_cfg.OPTION_SELL_OPEN_POSITION_CAPTURE_MODE),
        "dynamic_rules_mode": str(_cfg.OPTION_SELL_DYNAMIC_RULES_MODE),
        "dynamic_ratchet_tiers": str(_cfg.OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW),
        "dynamic_breakeven_activation_pct": round(float(_cfg.OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT), 2),
        "dynamic_vol_adapt_enabled": bool(_cfg.OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED),
        "dynamic_min_samples": int(_cfg.OPTION_SELL_DYNAMIC_MIN_SAMPLES),
        "eod_flatten_enabled": bool(_cfg.OPTION_SELL_EOD_FLATTEN_ENABLED),
        "eod_flatten_time_et": str(_cfg.OPTION_SELL_EOD_FLATTEN_TIME_ET),
        "eod_flatten_force_market": bool(_cfg.OPTION_SELL_EOD_FLATTEN_FORCE_MARKET),
        "eod_flatten_min_profit_hold_pct": round(float(_cfg.OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT), 2),
        "buy_limit_order_cancel_seconds": int(_cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS),
        "buy_eval_cadence": str(_cfg.OPTION_BUY_EVAL_CADENCE),
        "buy_eval_15s_confirm_ticks": int(_cfg.OPTION_BUY_EVAL_15S_CONFIRM_TICKS),
        "sell_limit_order_cancel_seconds": int(_cfg.OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS),
        "fast_pnl_exit_enabled": bool(_cfg.OPTION_SELL_FAST_PNL_EXIT_ENABLED),
        "open_position_poll_seconds": int(_cfg.OPTION_OPEN_POSITION_POLL_SECONDS),
        "chain_max_strikes": int(_cfg.OPTION_CHAIN_MAX_STRIKES),
        "early_finalize_quorum_pct": round(float(_cfg.EARLY_FINALIZE_QUORUM_PCT), 1),
        "early_finalize_primary_only": bool(_cfg.EARLY_FINALIZE_PRIMARY_ONLY),
        "stagnant_exit_enabled": bool(_cfg.OPTION_SELL_STAGNANT_EXIT_ENABLED),
        "stagnant_exit_minutes": int(_cfg.OPTION_SELL_STAGNANT_EXIT_MINUTES),
        "stagnant_exit_min_pnl_pct": round(float(_cfg.OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT), 2),
        "stagnant_exit_max_pnl_pct": round(float(_cfg.OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT), 2),
        "stagnant_exit_require_nonpositive_velocity": bool(_cfg.OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY),
        "nasdaq_must_be_positive": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
        "nasdaq_must_be_above_open": bool(_cfg.NASDAQ_MUST_BE_ABOVE_OPEN),
        "sqqq_buyer_enabled": bool(_cfg.SQQQ_BUY_ENABLED),
        "sqqq_buyer_tracking_symbol": str(_cfg.SQQQ_BUY_TRACKING_SYMBOL),
        "sqqq_buyer_purchase_symbol": str(_cfg.SQQQ_BUY_PURCHASE_SYMBOL),
        "rsi_30d_enabled": bool(_cfg.RSI_30D_ENABLED),
        "rsi_30d_min": round(float(_cfg.RSI_30D_MIN), 2),
        "smooth_method": str(_cfg.KINEMATICS_SMOOTH_METHOD),
        "smooth_period": int(_cfg.KINEMATICS_SMOOTH_PERIOD),
    }


def _build_redacted_ini_snapshot_payload(cfg=None, ini_path=None):
    """Build a canonical redacted full-parms.ini snapshot dict + human-readable INI string."""
    import lib.multistream.config as _cfg

    resolved_path = None
    try:
        resolved_path = _cfg.resolve_parms_ini_path(ini_path)
    except Exception:
        resolved_path = None

    if cfg is None and resolved_path is not None and resolved_path.is_file():
        try:
            raw_text = resolved_path.read_text(encoding="utf-8")
            cfg = _parse_ini_text_tolerant(raw_text, source_label=str(resolved_path))
        except Exception as exc:
            logging.warning("PARMS_SNAPSHOT_READ_ERROR path=%s detail=%s", resolved_path, exc)
            cfg = None

    sections_out = {}
    redacted_count = 0
    if cfg is not None:
        for sec in sorted(cfg.sections()):
            sec_dict = {}
            for k in sorted(cfg.options(sec)):
                raw_val = cfg.get(sec, k, fallback="")
                clean_val = _strip_ini_value(raw_val)
                if _is_secret_ini_key(sec, k):
                    if clean_val != "":
                        sec_dict[k] = "<REDACTED>"
                        redacted_count += 1
                    else:
                        sec_dict[k] = ""
                else:
                    sec_dict[k] = clean_val
            sections_out[sec] = sec_dict

    active_trading = _build_active_trading_parms_dict()

    canonical_basis = {
        "sections": sections_out,
        "active_trading_parms": active_trading,
    }
    digest = hashlib.sha256(
        json.dumps(canonical_basis, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    snap_id = digest[:12]

    ini_lines = [
        f"; Redacted JBOA-RSI parms.ini snapshot (id={snap_id}, app_version={_cfg.APP_VERSION})",
        f"; Captured UTC: {datetime.now(UTC).isoformat()}",
        f"; Redacted secret keys: {redacted_count}",
        "",
    ]
    for sec, kv in sections_out.items():
        ini_lines.append(f"[{sec}]")
        for k, v in kv.items():
            ini_lines.append(f"{k} = {v}")
        ini_lines.append("")
    redacted_ini_text = "\n".join(ini_lines).rstrip() + "\n"

    payload = {
        "snapshot_id": snap_id,
        "sha256": digest,
        "app_version": str(_cfg.APP_VERSION),
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source_ini": resolved_path.name if resolved_path is not None else "parms.ini",
        "redacted_key_count": redacted_count,
        "section_count": len(sections_out),
        "sections": sections_out,
        "active_trading_parms": active_trading,
    }
    return snap_id, payload, redacted_ini_text


def _persist_full_parms_snapshot(cfg=None, ini_path=None):
    """Deduplicate and atomically persist the full redacted parms.ini into logs/parms_snapshots/."""
    import lib.multistream.config as _cfg

    try:
        snap_id, payload, redacted_ini_text = _build_redacted_ini_snapshot_payload(cfg=cfg, ini_path=ini_path)
        snap_dir = _get_parms_snapshots_dir()
        json_path = snap_dir / f"parms_{snap_id}.json"
        ini_out_path = snap_dir / f"parms_{snap_id}.ini"

        with _PARMS_SNAPSHOT_LOCK:
            _cfg._ACTIVE_PARMS_SNAPSHOT_ID = snap_id
            _ACTIVE_PARMS_SNAPSHOT_MEMO[snap_id] = payload
            snap_dir.mkdir(parents=True, exist_ok=True)
            wrote_new = False
            if not json_path.is_file():
                tmp_json = snap_dir / f".parms_{snap_id}.json.tmp.{os.getpid()}"
                tmp_json.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
                os.replace(tmp_json, json_path)
                wrote_new = True
            if not ini_out_path.is_file():
                tmp_ini = snap_dir / f".parms_{snap_id}.ini.tmp.{os.getpid()}"
                tmp_ini.write_text(redacted_ini_text, encoding="utf-8")
                os.replace(tmp_ini, ini_out_path)
                wrote_new = True
            # Record chronological activation timeline so reverts/restarts map timestamps accurately
            try:
                hist_path = snap_dir / "snapshot_history.jsonl"
                now_iso = datetime.now(UTC).isoformat()
                should_append = True
                if hist_path.is_file():
                    try:
                        lines = hist_path.read_text(encoding="utf-8").splitlines()
                        if lines:
                            last_rec = json.loads(lines[-1])
                            if isinstance(last_rec, dict) and last_rec.get("snapshot_id") == snap_id:
                                last_ts = last_rec.get("ts_utc")
                                if last_ts:
                                    last_dt = datetime.fromisoformat(str(last_ts).replace("Z", "+00:00"))
                                    if abs((datetime.now(UTC) - last_dt).total_seconds()) < 5.0:
                                        should_append = False
                    except Exception:
                        should_append = True
                if should_append:
                    with hist_path.open("a", encoding="utf-8") as fh:
                        fh.write(
                            json.dumps(
                                {
                                    "ts_utc": now_iso,
                                    "snapshot_id": snap_id,
                                    "app_version": str(_cfg.APP_VERSION),
                                },
                                separators=(",", ":"),
                            )
                            + "\n"
                        )
            except Exception as hist_exc:
                logging.warning("PARMS_SNAPSHOT_HISTORY_WRITE_ERROR detail=%s", hist_exc)

        if wrote_new:
            logging.info(
                "PARMS_SNAPSHOT_SAVED id=%s sections=%d redacted_keys=%d json=%s ini=%s",
                snap_id,
                payload["section_count"],
                payload["redacted_key_count"],
                json_path,
                ini_out_path,
            )
        _cfg.sync_config_mirrors()
        return snap_id, payload
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_PERSIST_ERROR detail=%s", exc)
        return _cfg._ACTIVE_PARMS_SNAPSHOT_ID, None


def _load_parms_snapshot_by_id(snapshot_id: Optional[str]):
    """Load a persisted redacted full parms.ini snapshot from logs/parms_snapshots/ by hash ID."""
    clean_id = str(snapshot_id or "").strip().lower()
    if not clean_id or not _PARMS_SNAPSHOT_ID_RE.fullmatch(clean_id):
        return None
    with _PARMS_SNAPSHOT_LOCK:
        cached = _ACTIVE_PARMS_SNAPSHOT_MEMO.get(clean_id)
        if isinstance(cached, dict):
            return dict(cached)
    try:
        snap_dir = _get_parms_snapshots_dir().resolve()
        json_path = (snap_dir / f"parms_{clean_id}.json").resolve()
        if json_path.parent != snap_dir or not json_path.is_file():
            return None
        loaded = json.loads(json_path.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            return None
        ini_path = (snap_dir / f"parms_{clean_id}.ini").resolve()
        if ini_path.parent == snap_dir and ini_path.is_file():
            try:
                loaded["redacted_ini_text"] = ini_path.read_text(encoding="utf-8")
            except Exception:
                pass
        with _PARMS_SNAPSHOT_LOCK:
            _ACTIVE_PARMS_SNAPSHOT_MEMO[clean_id] = dict(loaded)
        return loaded
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_LOAD_ERROR id=%s detail=%s", clean_id, exc)
        return None


def _list_parms_snapshots(limit: int = 50):
    """Return metadata for persisted redacted parms.ini snapshots in logs/parms_snapshots/."""
    items = []
    try:
        snap_dir = _get_parms_snapshots_dir()
        if not snap_dir.is_dir():
            return items
        files = sorted(
            snap_dir.glob("parms_*.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[: max(1, int(limit))]
        for p in files:
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    continue
                sid = str(data.get("snapshot_id") or "").strip().lower()
                if not sid:
                    continue
                items.append({
                    "snapshot_id": sid,
                    "app_version": data.get("app_version"),
                    "created_at_utc": data.get("created_at_utc"),
                    "section_count": int(data.get("section_count") or len(data.get("sections") or {})),
                    "redacted_key_count": int(data.get("redacted_key_count") or 0),
                    "json_file": f"logs/parms_snapshots/parms_{sid}.json",
                    "ini_file": f"logs/parms_snapshots/parms_{sid}.ini",
                })
            except Exception:
                continue
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_LIST_ERROR detail=%s", exc)
    return items


def _capture_active_trade_parms_snapshot():
    """Ensure the full redacted parms.ini snapshot is persisted in logs/parms_snapshots/
    and return a compact trade-level reference + active trading parms dict."""
    import lib.multistream.config as _cfg

    snap_id = _cfg._ACTIVE_PARMS_SNAPSHOT_ID
    if not snap_id:
        snap_id, _ = _cfg._persist_full_parms_snapshot()
    out = {
        "parms_snapshot_id": snap_id,
        "parms_snapshot_file": f"logs/parms_snapshots/parms_{snap_id}.json" if snap_id else None,
        "app_version": str(_cfg.APP_VERSION),
        "captured_at_utc": datetime.now(UTC).isoformat(),
    }
    out.update(_build_active_trading_parms_dict())
    return out


def _parse_snapshot_utc(ts_val) -> Optional[datetime]:
    """Parse an ISO-8601 timestamp string or datetime into a UTC-aware datetime."""
    if isinstance(ts_val, datetime):
        return ts_val.astimezone(UTC) if ts_val.tzinfo else ts_val.replace(tzinfo=UTC)
    if not ts_val:
        return None
    try:
        dt = datetime.fromisoformat(str(ts_val).strip().replace("Z", "+00:00"))
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    except Exception:
        return None


def _compact_trade_snapshot_from_full(full_snap: dict, recovered: bool = False) -> dict:
    """Convert a persisted full parms_<id>.json dict into the compact trade-level snapshot dict."""
    sid = str(full_snap.get("snapshot_id") or "").strip().lower() or None
    out = {
        "parms_snapshot_id": sid,
        "parms_snapshot_file": f"logs/parms_snapshots/parms_{sid}.json" if sid else None,
        "app_version": str(full_snap.get("app_version") or ""),
        "captured_at_utc": full_snap.get("created_at_utc") or datetime.now(UTC).isoformat(),
    }
    if recovered:
        out["recovered_by_timestamp"] = True
    atp = full_snap.get("active_trading_parms")
    if isinstance(atp, dict):
        out.update(atp)
    return out


def _resolve_parms_snapshot_for_timestamp(target_ts) -> Optional[dict]:
    """Recover the redacted parms.ini snapshot that was active at ``target_ts``.

    Checks ``logs/parms_snapshots/snapshot_history.jsonl`` first (exact chronological
    activation log), then falls back to scanning ``logs/parms_snapshots/parms_*.json``
    by ``created_at_utc`` (or file mtime). Never returns a snapshot created strictly
    after ``target_ts`` (plus a 5-second clock-jitter buffer).
    """
    target_dt = _parse_snapshot_utc(target_ts)
    if target_dt is None:
        return None
    cutoff_dt = target_dt + timedelta(seconds=5)
    try:
        snap_dir = _get_parms_snapshots_dir()
        if not snap_dir.is_dir():
            return None

        # 1) Check exact activation timeline (snapshot_history.jsonl) first
        hist_path = snap_dir / "snapshot_history.jsonl"
        best_hist_dt = None
        best_hist_id = None
        if hist_path.is_file():
            try:
                for line in hist_path.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    if not isinstance(rec, dict):
                        continue
                    sid = str(rec.get("snapshot_id") or "").strip().lower()
                    ts_dt = _parse_snapshot_utc(rec.get("ts_utc"))
                    if not sid or ts_dt is None or not _PARMS_SNAPSHOT_ID_RE.fullmatch(sid):
                        continue
                    if ts_dt <= cutoff_dt and (best_hist_dt is None or ts_dt >= best_hist_dt):
                        best_hist_dt = ts_dt
                        best_hist_id = sid
            except Exception as exc:
                logging.warning("PARMS_SNAPSHOT_HISTORY_READ_ERROR detail=%s", exc)

        if best_hist_id:
            loaded = _load_parms_snapshot_by_id(best_hist_id)
            if isinstance(loaded, dict):
                return _compact_trade_snapshot_from_full(loaded, recovered=True)

        # 2) Fallback: scan persisted parms_*.json files by created_at_utc (<= target_dt)
        best_file_dt = None
        best_file_snap = None
        for p in snap_dir.glob("parms_*.json"):
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    continue
                sid = str(data.get("snapshot_id") or "").strip().lower()
                if not sid or not _PARMS_SNAPSHOT_ID_RE.fullmatch(sid):
                    continue
                snap_dt = _parse_snapshot_utc(data.get("created_at_utc"))
                if snap_dt is None:
                    snap_dt = datetime.fromtimestamp(p.stat().st_mtime, tz=UTC)
                if snap_dt <= cutoff_dt and (best_file_dt is None or snap_dt >= best_file_dt):
                    best_file_dt = snap_dt
                    best_file_snap = data
            except Exception:
                continue

        if best_file_snap is not None:
            return _compact_trade_snapshot_from_full(best_file_snap, recovered=True)
    except Exception as exc:
        logging.warning("PARMS_SNAPSHOT_RESOLVE_TS_ERROR detail=%s", exc)
    return None


__all__ = [
    "_PARMS_SNAPSHOT_LOCK",
    "_ACTIVE_PARMS_SNAPSHOT_MEMO",
    "_PARMS_SNAPSHOT_ID_RE",
    "_SECRET_INI_KEY_SUBSTRINGS",
    "_CREDENTIAL_INI_SECTIONS",
    "_CREDENTIAL_SECTION_SECRET_KEYS",
    "_get_parms_snapshots_dir",
    "_is_secret_ini_key",
    "_build_active_trading_parms_dict",
    "_build_redacted_ini_snapshot_payload",
    "_persist_full_parms_snapshot",
    "_load_parms_snapshot_by_id",
    "_list_parms_snapshots",
    "_capture_active_trade_parms_snapshot",
    "_resolve_parms_snapshot_for_timestamp",
]
