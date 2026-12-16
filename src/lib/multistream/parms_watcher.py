"""Background ``parms.ini`` change watcher and secret-redacting INI editor helpers.

Watches the active ``parms.ini`` file for external or dashboard-driven edits
against the startup baseline SHA-256 digest, exposes status metadata for the
dashboard header indicator, and provides atomic secret-preserving read/write
operations for the dashboard ``Edit parms.ini`` modal.
"""

from __future__ import annotations

import asyncio
import configparser
import difflib
import hashlib
import json
import logging
import math
import os
import re
import tempfile
import threading
from datetime import datetime
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

from lib.utils import JsonIniParser

from lib.multistream import config as _cfg
from lib.multistream.ini_parser import (
    _INI_DECORATIVE_BANNER_RE,
    _INI_SECTION_RE,
    _KNOWN_PROVIDERS,
    _parse_provider_priority,
    _sanitize_ini_orphan_lines,
    _sanitize_parms_for_json_ini,
    _strip_ini_value,
    load_tradier_token,
    parse_provider_enabled,
    write_bytes_atomic_or_inplace,
)
from lib.multistream.parms_snapshots import _is_secret_ini_key
from lib.multistream.time_utils import UTC, _TIMEZONE_ALIASES, _parse_et_clock_minutes

REDACTED_SENTINEL = "<REDACTED>"
MAX_PARMS_INI_BYTES = 262144  # 256 KB upper bound for safety

_PARMS_FILE_IO_LOCK = threading.Lock()


class ParmsValidationError(ValueError):
    """Structured validation error carrying exact INI line/section/key/value metadata."""

    def __init__(self, errors: list[dict], message: Optional[str] = None):
        self.errors: list[dict] = list(errors or [])
        if message is None:
            if len(self.errors) == 1:
                e0 = self.errors[0]
                loc = f"Line {e0['line']} " if e0.get("line") else ""
                sec_key = (
                    f"[{e0['section']}] {e0['key']}".strip()
                    if e0.get("key")
                    else (f"[{e0['section']}]" if e0.get("section") else "parms.ini")
                )
                message = f"{loc}{sec_key}: {e0.get('reason') or 'Invalid value'}"
            elif self.errors:
                parts = []
                for idx, err in enumerate(self.errors[:3], start=1):
                    loc = f"L{err['line']} " if err.get("line") else ""
                    sk = f"[{err['section']}] {err['key']}".strip() if err.get("key") else f"[{err.get('section') or 'parms'}]"
                    parts.append(f"({idx}) {loc}{sk}: {err.get('reason')}")
                extra = f" (+{len(self.errors) - 3} more)" if len(self.errors) > 3 else ""
                message = f"{len(self.errors)} validation errors: {'; '.join(parts)}{extra}"
            else:
                message = "Invalid parms.ini configuration."
        super().__init__(message)


def _split_ini_value_and_comment(val_part: str) -> tuple[str, str, str]:
    """Split an INI right-hand value into ``(leading_ws, val_core, trailing_comment)``
    while ignoring ``;`` / ``#`` characters inside quoted strings.
    """
    if not isinstance(val_part, str):
        return "", "", ""
    in_quote: Optional[str] = None
    escaped = False
    comment_idx: Optional[int] = None
    for idx, ch in enumerate(val_part):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_quote == '"':
            escaped = True
            continue
        if ch in {"'", '"'}:
            if in_quote is None:
                in_quote = ch
            elif in_quote == ch:
                in_quote = None
            continue
        if in_quote is None and ch in {";", "#"}:
            comment_idx = idx
            break

    if comment_idx is not None:
        raw_before = val_part[:comment_idx]
        raw_comment = val_part[comment_idx:]
    else:
        raw_before = val_part
        raw_comment = ""

    trimmed_before = raw_before.rstrip()
    ws_before_comment = raw_before[len(trimmed_before) :]
    leading_len = len(trimmed_before) - len(trimmed_before.lstrip())
    leading_ws = trimmed_before[:leading_len]
    val_core = trimmed_before[leading_len:]
    trailing_with_ws = ws_before_comment + raw_comment
    return leading_ws, val_core, trailing_with_ws


def _parse_json_dict_literal(val_core: str) -> Optional[dict]:
    """Return parsed dict if ``val_core`` is a JSON object literal, else None."""
    txt = str(val_core or "").strip()
    if not (txt.startswith("{") and txt.endswith("}")):
        return None
    try:
        parsed = json.loads(txt)
    except Exception:
        return None
    return parsed if isinstance(parsed, dict) else None


def _redact_json_dict_secrets(orig_dict: dict) -> tuple[dict, int]:
    """Return a copy of ``orig_dict`` with non-empty secret string values masked."""
    out = {}
    redacted_sub = 0
    for sk, sv in orig_dict.items():
        if isinstance(sv, str):
            if sv.strip() != "":
                out[sk] = REDACTED_SENTINEL
                redacted_sub += 1
            else:
                out[sk] = ""
        elif sv is None or isinstance(sv, (bool, int, float)):
            out[sk] = sv
        else:
            out[sk] = REDACTED_SENTINEL
            redacted_sub += 1
    return out, redacted_sub


def _redact_ini_val_core(
    section_l: str, key_l: str, val_core: str
) -> tuple[str, int, dict]:
    """Redact a single INI value core if it belongs to a secret/API-key field.

    Returns ``(display_val_core, redacted_field_count, secret_record)``.
    """
    orig_dict = _parse_json_dict_literal(val_core)
    if orig_dict is not None:
        redacted_dict, sub_cnt = _redact_json_dict_secrets(orig_dict)
        return (
            json.dumps(redacted_dict),
            (1 if sub_cnt > 0 else 0),
            {
                "orig_val_core": val_core,
                "orig_dict": orig_dict,
                "had_secret": sub_cnt > 0,
            },
        )

    stripped = val_core.strip()
    if not stripped:
        return (
            val_core,
            0,
            {"orig_val_core": val_core, "orig_dict": None, "had_secret": False},
        )

    if len(stripped) >= 2 and stripped[0] == stripped[-1] and stripped[0] in {'"', "'"}:
        q = stripped[0]
        inner = stripped[1:-1]
        if inner.strip() == "":
            return (
                val_core,
                0,
                {"orig_val_core": val_core, "orig_dict": None, "had_secret": False},
            )
        return (
            f"{q}{REDACTED_SENTINEL}{q}",
            1,
            {"orig_val_core": val_core, "orig_dict": None, "had_secret": True},
        )

    return (
        REDACTED_SENTINEL,
        1,
        {"orig_val_core": val_core, "orig_dict": None, "had_secret": True},
    )


def redact_parms_ini_text(raw_text: str) -> tuple[str, list[dict], int]:
    """Mask secrets & API keys inside ``raw_text`` while preserving comments and formatting.

    Returns ``(redacted_text, sections_index, redacted_count)``.
    """
    lines = raw_text.splitlines(keepends=True)
    out_lines = []
    sections = []
    seen_sections = set()
    current_section = ""
    redacted_keys = 0

    for line_no, line in enumerate(lines, start=1):
        nl = "\r\n" if line.endswith("\r\n") else ("\n" if line.endswith("\n") else "")
        body = line[: -len(nl)] if nl else line
        stripped = body.strip()

        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            sec_raw = sec_match.group(1).strip()
            current_section = sec_raw.lower()
            if current_section not in seen_sections:
                seen_sections.add(current_section)
                sections.append({"name": sec_raw, "line": line_no})
            out_lines.append(line)
            continue

        if not stripped or stripped[0] in {";", "#"} or "=" not in body:
            out_lines.append(line)
            continue

        key_part, val_part = body.split("=", 1)
        key_name = key_part.strip()
        key_l = key_name.lower()

        if _is_secret_ini_key(current_section, key_l):
            leading_ws, val_core, trailing_comment = _split_ini_value_and_comment(
                val_part
            )
            masked_core, cnt, _rec = _redact_ini_val_core(
                current_section, key_l, val_core
            )
            redacted_keys += cnt
            out_lines.append(
                f"{key_part}={leading_ws}{masked_core}{trailing_comment}{nl}"
            )
        else:
            out_lines.append(line)

    return "".join(out_lines), sections, redacted_keys


def _collect_existing_secrets_map(raw_text: str) -> dict[tuple[str, str], dict]:
    """Extract existing on-disk secret raw values keyed by ``(section_l, key_l)``."""
    secrets_map: dict[tuple[str, str], dict] = {}
    current_section = ""
    for line in raw_text.splitlines():
        body = line.rstrip("\r\n")
        stripped = body.strip()
        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            current_section = sec_match.group(1).strip().lower()
            continue
        if not stripped or stripped[0] in {";", "#"} or "=" not in body:
            continue
        key_part, val_part = body.split("=", 1)
        key_l = key_part.strip().lower()
        if _is_secret_ini_key(current_section, key_l):
            _lws, val_core, _tc = _split_ini_value_and_comment(val_part)
            _masked, _cnt, rec = _redact_ini_val_core(current_section, key_l, val_core)
            secrets_map[(current_section, key_l)] = rec
    return secrets_map


def merge_redacted_parms_ini_text(edited_text: str, existing_raw_text: str) -> str:
    """Restore unchanged ``<REDACTED>`` secret placeholders using ``existing_raw_text``."""
    secrets_map = _collect_existing_secrets_map(existing_raw_text)
    lines = edited_text.splitlines(keepends=True)
    out_lines = []
    current_section = ""

    for line_no, line in enumerate(lines, start=1):
        nl = "\r\n" if line.endswith("\r\n") else ("\n" if line.endswith("\n") else "")
        body = line[: -len(nl)] if nl else line
        stripped = body.strip()

        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            current_section = sec_match.group(1).strip().lower()
            out_lines.append(line)
            continue

        if not stripped or stripped[0] in {";", "#"} or "=" not in body:
            out_lines.append(line)
            continue

        key_part, val_part = body.split("=", 1)
        key_name = key_part.strip()
        key_l = key_name.lower()

        if not _is_secret_ini_key(current_section, key_l):
            out_lines.append(line)
            continue

        leading_ws, val_core, trailing_comment = _split_ini_value_and_comment(val_part)
        sub_stripped = val_core.strip()
        orig_rec = secrets_map.get((current_section, key_l))

        is_whole_redacted = sub_stripped in {
            REDACTED_SENTINEL,
            f'"{REDACTED_SENTINEL}"',
            f"'{REDACTED_SENTINEL}'",
        }
        if is_whole_redacted:
            if not orig_rec or not orig_rec.get("had_secret"):
                eq_idx = body.find("=")
                v_start = (eq_idx + 1 + len(leading_ws)) if eq_idx >= 0 else None
                v_end = (v_start + len(val_core)) if v_start is not None else None
                raise ParmsValidationError(
                    [
                        {
                            "section": current_section,
                            "key": key_name,
                            "line": line_no,
                            "value": sub_stripped,
                            "value_start_col": v_start,
                            "value_end_col": v_end,
                            "reason": f"No previous secret exists on disk for '{REDACTED_SENTINEL}'. Enter a real value or remove the placeholder.",
                            "raw_line": body,
                        }
                    ]
                )
            restored = orig_rec["orig_val_core"]
            out_lines.append(
                f"{key_part}={leading_ws}{restored}{trailing_comment}{nl}"
            )
            continue

        if sub_stripped.startswith("{"):
            eq_idx = body.find("=")
            v_start = (eq_idx + 1 + len(leading_ws)) if eq_idx >= 0 else None
            v_end = (v_start + len(val_core)) if v_start is not None else None
            try:
                sub_dict = json.loads(sub_stripped)
            except Exception as exc:
                raise ParmsValidationError(
                    [
                        {
                            "section": current_section,
                            "key": key_name,
                            "line": line_no,
                            "value": sub_stripped[:80],
                            "value_start_col": v_start,
                            "value_end_col": v_end,
                            "reason": f"Invalid JSON object literal ({exc}).",
                            "raw_line": body,
                        }
                    ]
                ) from exc
            if not isinstance(sub_dict, dict):
                raise ParmsValidationError(
                    [
                        {
                            "section": current_section,
                            "key": key_name,
                            "line": line_no,
                            "value": sub_stripped[:80],
                            "value_start_col": v_start,
                            "value_end_col": v_end,
                            "reason": "Expected JSON object literal {...}.",
                            "raw_line": body,
                        }
                    ]
                )
            orig_dict = orig_rec.get("orig_dict") if orig_rec else None
            for sk, sv in list(sub_dict.items()):
                if sv == REDACTED_SENTINEL:
                    if isinstance(orig_dict, dict) and sk in orig_dict:
                        sub_dict[sk] = orig_dict[sk]
                    else:
                        raise ParmsValidationError(
                            [
                                {
                                    "section": current_section,
                                    "key": f"{key_name}.{sk}",
                                    "line": line_no,
                                    "value": REDACTED_SENTINEL,
                                    "value_start_col": v_start,
                                    "value_end_col": v_end,
                                    "reason": f"No previous secret exists on disk for '{sk}: {REDACTED_SENTINEL}'.",
                                    "raw_line": body,
                                }
                            ]
                        )
            if isinstance(orig_dict, dict) and sub_dict == orig_dict and orig_rec.get("orig_val_core"):
                merged_core = orig_rec["orig_val_core"]
            else:
                merged_core = json.dumps(sub_dict)
            out_lines.append(
                f"{key_part}={leading_ws}{merged_core}{trailing_comment}{nl}"
            )
            continue

        if REDACTED_SENTINEL in sub_stripped:
            eq_idx = body.find("=")
            v_start = (eq_idx + 1 + len(leading_ws)) if eq_idx >= 0 else None
            v_end = (v_start + len(val_core)) if v_start is not None else None
            raise ParmsValidationError(
                [
                    {
                        "section": current_section,
                        "key": key_name,
                        "line": line_no,
                        "value": sub_stripped,
                        "value_start_col": v_start,
                        "value_end_col": v_end,
                        "reason": f"Replace the full '{REDACTED_SENTINEL}' marker cleanly rather than mixing it with new characters.",
                        "raw_line": body,
                    }
                ]
            )

        out_lines.append(line)

    return "".join(out_lines)


_TICKER_RE = re.compile(r"^[A-Za-z0-9._^-]{1,16}$")
_VALID_FORECAST_NAMES = frozenset(
    {
        "bullish_reversal",
        "bullish_continuation",
        "bullish_momentum",
        "bullish_decelerating",
        "bearish_reversal",
        "bearish_continuation",
        "bearish_momentum",
        "bearish_decelerating",
        "neutral",
    }
)
_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "WARN", "ERROR", "CRITICAL"})
_JSON_INI_DECODED_SECTIONS = frozenset(
    {"symbols", "alpaca_api", "alpaca", "tradier", "twelvedata_api", "logging", "llm_configuration"}
)

_KNOWN_SECTION_KEYS: dict[str, frozenset[str]] = {
    "general": frozenset(
        {
            "timezone",
            "owner",
            "nasdaq_must_be_positive",
            "nasdaq_must_be_above_open",
            "nasdaq_symbol",
            "rsi_30d_enabled",
            "rsi_30d_min",
            "options_only",
            "history_max_bars",
            "hide_legacy_main_pnl",
            "summary_delay_seconds",
            "early_finalize_on_complete",
            "early_finalize_min_delay_seconds",
            "early_finalize_quorum_pct",
            "early_finalize_primary_only",
        }
    ),
    "symbols": frozenset({"target_symbols"}),
    "market_signal_providers": frozenset(
        {f"{p.lower()}.enabled" for p in _KNOWN_PROVIDERS} | {"priority"}
    ),
    "alpaca_api": frozenset({"environment", "timeout_seconds", "credentials", "feed"}),
    "alpaca": frozenset({"environment", "timeout_seconds", "credentials", "feed"}),
    "tradier": frozenset({"tradier_token", "tradier_account_id"}),
    "twelvedata_api": frozenset({"twelvedata_api_key"}),
    "logging": frozenset({"log_file", "log_level"}),
    "llm_configuration": frozenset({"model_name", "ip_address"}),
    "tastytrade_api": frozenset(
        {
            "transaction_env",
            "account_number",
            "prod_account_number",
            "sandbox_account_number",
            "prod_client_id",
            "prod_client_secret",
            "prod_refresh_token",
            "sandbox_client_id",
            "sandbox_client_secret",
            "sandbox_refresh_token",
        }
    ),
    "option_trading": frozenset(
        {
            "optionchainprovider",
            "transactionprovider",
            "chain_cooldown_seconds",
            "chain_pacing_seconds",
            "chain_429_backoff_seconds",
            "chain_include_greeks",
            "chain_max_strikes",
            "pre_entry_lookback_minutes",
            "position_poll_seconds",
            "open_position_poll_seconds",
            "history_max_bars",
        }
    ),
    "option_history": frozenset(
        {"history_max_bars", "pre_entry_lookback_minutes", "position_poll_seconds"}
    ),
    "kinematics": frozenset(
        {
            "smooth_method",
            "smooth_period",
            "rsi_overbought",
            "rsi_oversold",
            "rsi_warmup_sessions",
            "rsi_session",
            "summary_delay_seconds",
            "early_finalize_on_complete",
            "early_finalize_min_delay_seconds",
            "early_finalize_quorum_pct",
            "early_finalize_primary_only",
            "history_max_bars",
        }
    ),
    "option_buyer": frozenset(
        {
            "enabled",
            "dry_run",
            "paper",
            "rsi_low",
            "rsi_high",
            "qty",
            "order_type",
            "cooldown_minutes",
            "max_open_contracts",
            "max_contract_age_seconds",
            "fetch_if_missing",
            "allow_duplicate_underlying",
            "require_projection_alignment",
            "require_right_match",
            "require_positive_velocity",
            "oversold_lookback_minutes",
            "bounce_rsi_max",
            "max_spread_pct",
            "limit_aggression",
            "max_buys_per_minute",
            "max_single_trade_dollars",
            "invest_buffer_withhold_pct",
            "allowed_forecasts",
            "entry_mode",
            "entry_window_start_et",
            "entry_window_end_et",
            "contract_selection_mode",
            "contract_target_delta",
            "contract_delta_min",
            "contract_delta_max",
            "contract_min_open_interest",
            "contract_min_volume",
            "contract_budget_stepdown",
            "limit_order_cancel_seconds",
            "buy_eval_cadence",
            "buy_eval_15s_confirm_ticks",
        }
    ),
    "sqqq_buyer": frozenset(
        {
            "enabled",
            "enable",
            "tracking_symbol",
            "purchase_symbol",
        }
    ),
    "option_seller": frozenset(
        {
            "enabled",
            "dry_run",
            "paper",
            "options_only",
            "rsi_high",
            "qty",
            "close_full_position",
            "order_type",
            "cooldown_minutes",
            "min_hold_minutes",
            "require_projection_alignment",
            "allowed_forecasts",
            "limit_discount_pct",
            "stop_loss_limit_discount_pct",
            "stop_loss_force_market",
            "profit_target_enabled",
            "profit_target_pct",
            "take_profit_require_profit",
            "take_profit_min_pnl_pct",
            "trailing_stop_enabled",
            "trailing_activation_pct",
            "trailing_drawdown_pct",
            "trailing_require_negative_velocity",
            "stop_loss_enabled",
            "stop_loss_pct",
            "stop_loss_consecutive_minutes",
            "stop_loss_require_kinematics",
            "stop_loss_hard_pct",
            "open_position_capture_mode",
            "dynamic_rules_mode",
            "dynamic_ratchet_tiers",
            "dynamic_breakeven_activation_pct",
            "dynamic_vol_adapt_enabled",
            "dynamic_min_samples",
            "eod_flatten_enabled",
            "eod_flatten_time_et",
            "eod_flatten_force_market",
            "eod_flatten_min_profit_hold_pct",
            "limit_order_cancel_seconds",
            "fast_pnl_exit_enabled",
            "stagnant_exit_enabled",
            "stagnant_exit_minutes",
            "stagnant_exit_min_pnl_pct",
            "stagnant_exit_max_pnl_pct",
            "stagnant_exit_require_nonpositive_velocity",
            "peak_profit_calls_only",
        }
    ),
    "chart_capture": frozenset(
        {
            "enabled",
            "output_dir",
            "history_bars",
            "width",
            "height",
            "only_updated",
            "write_latest",
            "stale_after_seconds",
        }
    ),
    "dashboard": frozenset(
        {
            "host",
            "port",
            "ssl_enabled",
            "ssl_mode",
            "ssl_cert",
            "ssl_key",
            "ssl_auto_self_signed",
            "auth_enabled",
            "password",
            "session_ttl_hours",
            "inactivity_timeout_minutes",
            "session_inactivity_minutes",
            "strike_analyzer_enabled",
            "findbest",
            "findbest_enabled",
            "analyze_day",
            "analyze_day_enabled",
        }
    ),
    "webhook": frozenset({"host", "port", "token"}),
    "financialmodelingprep_api": frozenset({"api_key"}),
    "ngrok": frozenset({"token"}),
    "risk_management": frozenset({"max_contracts_per_order", "target_underlyings"}),
}


def _scan_ini_positions_and_syntax(
    raw_text: str,
    display_text: Optional[str] = None,
) -> tuple[dict, dict, list[dict]]:
    """Index INI section headers and key/value spans while detecting raw structural errors."""
    raw_lines = raw_text.splitlines()
    disp_lines = display_text.splitlines() if isinstance(display_text, str) else raw_lines

    sec_positions: dict[str, list[dict]] = {}
    key_positions: dict[tuple[str, str], list[dict]] = {}
    syntax_errors: list[dict] = []

    current_section_l = ""
    current_section_raw = ""
    seen_sections: dict[str, int] = {}

    for idx, raw_body in enumerate(raw_lines, start=1):
        disp_body = disp_lines[idx - 1] if idx - 1 < len(disp_lines) else raw_body
        stripped = raw_body.strip()
        if not stripped or stripped[0] in {";", "#"}:
            continue

        sec_match = _INI_SECTION_RE.match(raw_body)
        if sec_match:
            sec_raw = sec_match.group(1).strip()
            sec_l = sec_raw.lower()
            current_section_l = sec_l
            current_section_raw = sec_raw
            disp_stripped = disp_body.strip()
            open_col = disp_body.find("[")
            close_col = disp_body.find("]", max(0, open_col))
            entry = {
                "line": idx,
                "section": sec_raw,
                "section_l": sec_l,
                "raw_line": disp_body,
                "val_start_col": open_col if open_col >= 0 else 0,
                "val_end_col": (close_col + 1) if close_col >= 0 else len(disp_stripped),
            }
            sec_positions.setdefault(sec_l, []).append(entry)
            if sec_l in seen_sections:
                syntax_errors.append(
                    {
                        "section": sec_raw,
                        "key": "",
                        "line": idx,
                        "value": f"[{sec_raw}]",
                        "value_start_col": entry["val_start_col"],
                        "value_end_col": entry["val_end_col"],
                        "reason": f"Duplicate section [{sec_raw}] (first declared on line {seen_sections[sec_l]}).",
                        "raw_line": disp_body,
                    }
                )
            else:
                seen_sections[sec_l] = idx
            continue

        if stripped.startswith("["):
            syntax_errors.append(
                {
                    "section": "_syntax",
                    "key": "",
                    "line": idx,
                    "value": stripped[:80],
                    "value_start_col": disp_body.find("["),
                    "value_end_col": len(disp_body.rstrip()),
                    "reason": "Malformed section header (expected '[section_name]').",
                    "raw_line": disp_body,
                }
            )
            continue

        if not current_section_l:
            if _INI_DECORATIVE_BANNER_RE.match(stripped):
                continue
            syntax_errors.append(
                {
                    "section": "_preamble",
                    "key": "",
                    "line": idx,
                    "value": stripped[:80],
                    "value_start_col": 0,
                    "value_end_col": len(disp_body.rstrip()),
                    "reason": "Line appears before any [section] header; comment it out with ';' or move it inside a section.",
                    "raw_line": disp_body,
                }
            )
            continue

        if "=" not in raw_body:
            if _INI_DECORATIVE_BANNER_RE.match(stripped):
                continue
            syntax_errors.append(
                {
                    "section": current_section_raw or current_section_l,
                    "key": "",
                    "line": idx,
                    "value": stripped[:80],
                    "value_start_col": len(disp_body) - len(disp_body.lstrip()),
                    "value_end_col": len(disp_body.rstrip()),
                    "reason": "Expected 'key = value' syntax or a ';' / '#' comment prefix.",
                    "raw_line": disp_body,
                }
            )
            continue

        key_part, _val_part = raw_body.split("=", 1)
        key_name = key_part.strip()
        key_l = key_name.lower()
        if not key_name:
            syntax_errors.append(
                {
                    "section": current_section_raw or current_section_l,
                    "key": "",
                    "line": idx,
                    "value": stripped[:80],
                    "value_start_col": 0,
                    "value_end_col": len(disp_body.rstrip()),
                    "reason": "Missing option key name before '='.",
                    "raw_line": disp_body,
                }
            )
            continue

        if "=" in disp_body:
            d_key_part, d_val_part = disp_body.split("=", 1)
            dlws, d_val_core, _dtc = _split_ini_value_and_comment(d_val_part)
            v_start = len(d_key_part) + 1 + len(dlws)
            v_end = v_start + len(d_val_core)
            if _is_secret_ini_key(current_section_l, key_l) and not display_text:
                safe_val = REDACTED_SENTINEL if d_val_core.strip() else ""
            else:
                safe_val = d_val_core
        else:
            v_start = 0
            v_end = len(disp_body.rstrip())
            safe_val = stripped

        entry = {
            "line": idx,
            "section": current_section_raw or current_section_l,
            "section_l": current_section_l,
            "key": key_name,
            "key_l": key_l,
            "raw_line": (
                f"{key_name} = {safe_val}"
                if (_is_secret_ini_key(current_section_l, key_l) and not display_text)
                else disp_body
            ),
            "val_core": safe_val,
            "val_start_col": v_start,
            "val_end_col": v_end,
        }
        prev_entries = key_positions.setdefault((current_section_l, key_l), [])
        if prev_entries:
            syntax_errors.append(
                {
                    "section": current_section_raw or current_section_l,
                    "key": key_name,
                    "line": idx,
                    "value": safe_val[:80],
                    "value_start_col": v_start,
                    "value_end_col": v_end,
                    "reason": f"Duplicate key '{key_name}' in [{current_section_raw or current_section_l}] (first defined on line {prev_entries[0]['line']}).",
                    "raw_line": entry["raw_line"],
                }
            )
        prev_entries.append(entry)

    return sec_positions, key_positions, syntax_errors


def validate_parms_ini_text(
    raw_text: str,
    source_label: str = "parms.ini",
    display_text: Optional[str] = None,
    check_credentials: bool = True,
) -> None:
    """Run an isolated dry-run validation of every section's syntax, types, enums,
    ranges, cross-field constraints, and provider credentials without mutating live
    runtime globals. Raises ``ParmsValidationError`` with exact locations & reasons.
    """
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ParmsValidationError(
            [
                {
                    "section": "_file",
                    "key": "",
                    "line": 1,
                    "value": "",
                    "value_start_col": 0,
                    "value_end_col": 0,
                    "reason": "parms.ini content cannot be empty.",
                    "raw_line": "",
                }
            ]
        )

    raw_bytes = raw_text.encode("utf-8")
    if len(raw_bytes) > MAX_PARMS_INI_BYTES:
        raise ParmsValidationError(
            [
                {
                    "section": "_file",
                    "key": "",
                    "line": 1,
                    "value": f"{len(raw_bytes)} bytes",
                    "value_start_col": 0,
                    "value_end_col": 0,
                    "reason": f"parms.ini exceeds maximum allowed size ({MAX_PARMS_INI_BYTES} bytes).",
                    "raw_line": "",
                }
            ]
        )

    sec_positions, key_positions, structural_errors = _scan_ini_positions_and_syntax(
        raw_text, display_text=display_text
    )
    if structural_errors:
        raise ParmsValidationError(structural_errors)

    cleaned = _sanitize_ini_orphan_lines(
        raw_text, source_label=source_label, log_warnings=False
    )
    cfg = configparser.ConfigParser(interpolation=None, strict=True)
    try:
        cfg.read_string(cleaned)
    except configparser.Error as exc:
        err_line = getattr(exc, "lineno", None)
        raise ParmsValidationError(
            [
                {
                    "section": "_syntax",
                    "key": "",
                    "line": int(err_line) if err_line else 1,
                    "value": "",
                    "value_start_col": 0,
                    "value_end_col": 0,
                    "reason": f"Invalid INI syntax: {exc}",
                    "raw_line": "",
                }
            ]
        ) from exc

    errors: list[dict] = []

    def add_error(section_l: str, key_l: str, reason: str, value_override: Optional[str] = None) -> None:
        sec_key = str(section_l or "").lower()
        k_low = str(key_l or "").lower()
        pos_list = key_positions.get((sec_key, k_low)) if k_low else None
        if pos_list:
            p = pos_list[0]
            val_preview = (
                value_override
                if value_override is not None
                else p.get("val_core", "")
            )
            if _is_secret_ini_key(sec_key, k_low) and not display_text and val_preview:
                val_preview = REDACTED_SENTINEL
            errors.append(
                {
                    "section": p.get("section") or sec_key,
                    "key": p.get("key") or key_l,
                    "line": p.get("line"),
                    "value": str(val_preview)[:120],
                    "value_start_col": p.get("val_start_col"),
                    "value_end_col": p.get("val_end_col"),
                    "reason": reason,
                    "raw_line": p.get("raw_line", ""),
                }
            )
            return
        sec_list = sec_positions.get(sec_key)
        if sec_list:
            s = sec_list[0]
            errors.append(
                {
                    "section": s.get("section") or sec_key,
                    "key": key_l,
                    "line": s.get("line"),
                    "value": str(value_override or "")[:120],
                    "value_start_col": s.get("val_start_col"),
                    "value_end_col": s.get("val_end_col"),
                    "reason": reason,
                    "raw_line": s.get("raw_line", ""),
                }
            )
            return
        errors.append(
            {
                "section": section_l,
                "key": key_l,
                "line": 1,
                "value": str(value_override or "")[:120],
                "value_start_col": 0,
                "value_end_col": 0,
                "reason": reason,
                "raw_line": "",
            }
        )

    # Check unknown sections & unknown keys inside known sections
    for sec_name in cfg.sections():
        sec_l = sec_name.lower()
        if sec_l not in _KNOWN_SECTION_KEYS:
            matches = difflib.get_close_matches(sec_l, sorted(_KNOWN_SECTION_KEYS), n=2, cutoff=0.55)
            hint = f" Did you mean [{matches[0]}]?" if matches else ""
            add_error(sec_l, "", f"Unknown configuration section [{sec_name}].{hint}", f"[{sec_name}]")
            continue
        allowed_keys = _KNOWN_SECTION_KEYS[sec_l]
        for opt in cfg.options(sec_name):
            opt_l = opt.lower()
            if sec_l == "logging" and opt_l.endswith(".level"):
                continue
            if opt_l not in allowed_keys:
                matches = difflib.get_close_matches(opt_l, sorted(allowed_keys), n=2, cutoff=0.55)
                hint = f" Did you mean '{matches[0]}'?" if matches else ""
                if sec_l == "market_signal_providers" and opt_l.endswith(".enabled"):
                    reason = (
                        f"Unknown provider flag '{opt}' in [market_signal_providers]; "
                        f"expected <PROVIDER>.enabled for {sorted(_KNOWN_PROVIDERS)}."
                    )
                else:
                    reason = f"Unknown key '{opt}' in [{sec_name}].{hint}"
                add_error(sec_l, opt_l, reason)

    if not cfg.has_section("market_signal_providers"):
        add_error("market_signal_providers", "", "Missing required [market_signal_providers] section.")

    # Helper typed validators reading cfg cleanly (empty value permitted when env/default fallback applies unless allow_empty=False)
    def read_clean(sec_l: str, key_l: str) -> Optional[str]:
        if not cfg.has_section(sec_l):
            return None
        for actual_sec in cfg.sections():
            if actual_sec.lower() == sec_l:
                if not cfg.has_option(actual_sec, key_l):
                    return None
                return _strip_ini_value(cfg.get(actual_sec, key_l, fallback=""))
        return None

    def check_bool(sec_l: str, key_l: str, default: Optional[bool] = None) -> Optional[bool]:
        raw = read_clean(sec_l, key_l)
        if raw is None or raw == "":
            return default
        low = str(raw).strip().lower()
        if low in {"1", "true", "yes"}:
            return True
        if low in {"0", "false", "no"}:
            return False
        add_error(sec_l, key_l, f"Must be a boolean (true or false; got {raw!r}).")
        return None

    def check_int(
        sec_l: str,
        key_l: str,
        default: Optional[int] = None,
        min_v: Optional[int] = None,
        max_v: Optional[int] = None,
        allow_zero: bool = False,
    ) -> Optional[int]:
        raw = read_clean(sec_l, key_l)
        if raw is None or raw == "":
            return default
        try:
            # Reject float strings like '1.5' for integer keys
            val = int(str(raw).strip(), 10)
        except (TypeError, ValueError):
            add_error(sec_l, key_l, f"Must be a whole integer (got {raw!r}).")
            return None
        if allow_zero and val == 0:
            return 0
        if min_v is not None and val < min_v:
            bound = f"0 or between {min_v} and {max_v}" if (allow_zero and max_v is not None) else (
                f"between {min_v} and {max_v}" if max_v is not None else f">= {min_v}"
            )
            add_error(sec_l, key_l, f"Integer must be {bound} (got {val}).")
            return None
        if max_v is not None and val > max_v:
            bound = f"0 or between {min_v} and {max_v}" if (allow_zero and min_v is not None) else f"between {min_v} and {max_v}"
            add_error(sec_l, key_l, f"Integer must be {bound} (got {val}).")
            return None
        return val

    def check_float(
        sec_l: str,
        key_l: str,
        default: Optional[float] = None,
        min_v: Optional[float] = None,
        max_v: Optional[float] = None,
        max_excl: Optional[float] = None,
    ) -> Optional[float]:
        raw = read_clean(sec_l, key_l)
        if raw is None or raw == "":
            return default
        try:
            val = float(str(raw).strip())
        except (TypeError, ValueError):
            add_error(sec_l, key_l, f"Must be a finite number (got {raw!r}).")
            return None
        if not math.isfinite(val):
            add_error(sec_l, key_l, f"Must be a finite number (got {raw!r}).")
            return None
        if min_v is not None and val < min_v:
            msg = f"between {min_v} and {max_v}" if max_v is not None else f">= {min_v}"
            add_error(sec_l, key_l, f"Number must be {msg} (got {val}).")
            return None
        if max_v is not None and val > max_v:
            msg = f"between {min_v} and {max_v}" if min_v is not None else f"<= {max_v}"
            add_error(sec_l, key_l, f"Number must be {msg} (got {val}).")
            return None
        if max_excl is not None and val >= max_excl:
            add_error(sec_l, key_l, f"Number must be < {max_excl} (got {val}).")
            return None
        return val

    def check_enum(
        sec_l: str,
        key_l: str,
        valid_values: set[str] | frozenset[str] | tuple[str, ...],
        aliases: Optional[dict[str, str]] = None,
        default: Optional[str] = None,
    ) -> Optional[str]:
        raw = read_clean(sec_l, key_l)
        if raw is None or raw == "":
            return default
        low = str(raw).strip().lower()
        if aliases and low in aliases:
            low = aliases[low]
        if low not in valid_values:
            add_error(
                sec_l,
                key_l,
                f"Invalid value {raw!r}; expected one of: {', '.join(sorted(valid_values))}.",
            )
            return None
        return low

    def check_nonempty_str(sec_l: str, key_l: str) -> Optional[str]:
        raw = read_clean(sec_l, key_l)
        if raw is None:
            return None
        if not str(raw).strip():
            add_error(sec_l, key_l, f"'{key_l}' cannot be empty when specified.")
            return None
        return str(raw).strip()

    def check_hhmm(sec_l: str, key_l: str, required_nonempty: bool = False) -> Optional[int]:
        raw = read_clean(sec_l, key_l)
        if raw is None or str(raw).strip() == "":
            if required_nonempty and raw is not None:
                add_error(sec_l, key_l, "Time cannot be blank; expected HH:MM in 24h US/Eastern (e.g. 15:45).")
            return None
        mins = _parse_et_clock_minutes(str(raw).strip())
        if mins is None:
            add_error(sec_l, key_l, f"Invalid time {raw!r}; expected HH:MM (00:00–23:59 US/Eastern).")
            return None
        return mins

    def check_forecasts(sec_l: str, key_l: str) -> None:
        raw = read_clean(sec_l, key_l)
        if raw is None:
            return
        parts = [p.strip().lower() for p in str(raw).split(",") if p.strip()]
        if not parts:
            add_error(
                sec_l,
                key_l,
                f"Must contain at least one forecast name from: {', '.join(sorted(_VALID_FORECAST_NAMES))}.",
            )
            return
        bad = [p for p in parts if p not in _VALID_FORECAST_NAMES]
        if bad:
            add_error(
                sec_l,
                key_l,
                f"Unknown forecast name(s): {', '.join(bad)}. Valid values: {', '.join(sorted(_VALID_FORECAST_NAMES))}.",
            )

    # 1. [general]
    tz_raw = read_clean("general", "timezone")
    if tz_raw is not None:
        if not str(tz_raw).strip():
            add_error("general", "timezone", "Timezone cannot be empty (e.g. PST, EST, America/New_York).")
        else:
            canonical_tz = _TIMEZONE_ALIASES.get(str(tz_raw).strip().upper(), str(tz_raw).strip())
            try:
                ZoneInfo(canonical_tz)
            except Exception:
                add_error(
                    "general",
                    "timezone",
                    f"Unknown timezone {tz_raw!r}; use a valid IANA name (e.g. America/New_York) or PST/EST/CST/MST/UTC.",
                )
    check_bool("general", "nasdaq_must_be_positive", False)
    check_bool("general", "nasdaq_must_be_above_open", False)
    nasdaq_sym = read_clean("general", "nasdaq_symbol")
    if nasdaq_sym is not None:
        ns_clean = str(nasdaq_sym).strip()
        if not ns_clean or not _TICKER_RE.match(ns_clean):
            add_error("general", "nasdaq_symbol", f"Invalid ticker symbol {nasdaq_sym!r}.")
    check_bool("general", "rsi_30d_enabled", False)
    check_float("general", "rsi_30d_min", 30.0, min_v=0.0, max_v=100.0)
    check_bool("general", "options_only", True)
    check_int("general", "history_max_bars", 2400, min_v=60)
    check_bool("general", "hide_legacy_main_pnl", True)
    check_float("general", "summary_delay_seconds", None, min_v=0.0, max_v=3600.0)
    check_bool("general", "early_finalize_on_complete", None)
    check_float("general", "early_finalize_min_delay_seconds", None, min_v=0.0, max_v=3600.0)
    check_float("general", "early_finalize_quorum_pct", None, min_v=1.0, max_v=100.0)
    check_bool("general", "early_finalize_primary_only", None)

    # 2. [market_signal_providers]
    selected_dry: list[str] = []
    if cfg.has_section("market_signal_providers"):
        for prov in _KNOWN_PROVIDERS:
            opt = f"{prov}.enabled"
            if cfg.has_option("market_signal_providers", opt):
                raw_flag = cfg.get("market_signal_providers", opt, fallback=None)
                try:
                    if parse_provider_enabled(raw_flag, prov):
                        selected_dry.append(prov)
                except ValueError as exc:
                    add_error("market_signal_providers", opt.lower(), str(exc))
        if not selected_dry:
            add_error(
                "market_signal_providers",
                "",
                "At least one signal provider (<PROVIDER>.enabled = true) must be enabled.",
            )
        prio_raw = read_clean("market_signal_providers", "priority")
        if prio_raw is not None:
            try:
                _parse_provider_priority(prio_raw)
            except ValueError as exc:
                add_error("market_signal_providers", "priority", str(exc))

    # 3. JsonIniParser-parsed sections ([symbols], [alpaca_api], [tradier], [twelvedata_api], [logging], [llm_configuration])
    sanitized_json_ini = _sanitize_parms_for_json_ini(raw_text)
    tmp_path = None
    jp_data: dict[str, dict] = {}
    symbols_dry: list[str] = []
    credentials_dict: dict = {}
    tradier_token_ini = ""
    twelvedata_key_ini = ""
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            prefix=".parms_validate_",
            suffix=".ini",
            encoding="utf-8",
            delete=False,
        ) as tmp_file:
            tmp_file.write(sanitized_json_ini)
            tmp_path = tmp_file.name

        jp = JsonIniParser(tmp_path)
        jp.load()
        jp_data = jp.data if isinstance(jp.data, dict) else {}

        # [symbols] target_symbols
        sym_sec = jp_data.get("symbols") or {}
        if "target_symbols" not in sym_sec:
            add_error("symbols", "target_symbols", "Missing required [symbols] target_symbols option.")
        else:
            raw_syms = sym_sec.get("target_symbols")
            if isinstance(raw_syms, str):
                cand_syms = [s.strip().upper() for s in raw_syms.split(",") if s.strip()]
                bad_syms = [s for s in cand_syms if not _TICKER_RE.match(s)]
                if bad_syms:
                    add_error("symbols", "target_symbols", f"Invalid symbol(s): {', '.join(bad_syms)}.")
                elif not cand_syms:
                    add_error("symbols", "target_symbols", "target_symbols must contain at least one symbol.")
                else:
                    symbols_dry = list(dict.fromkeys(cand_syms))
            elif isinstance(raw_syms, (list, tuple)):
                if not raw_syms:
                    add_error("symbols", "target_symbols", "target_symbols must contain at least one symbol.")
                elif any(not isinstance(s, str) or not s.strip() for s in raw_syms):
                    add_error("symbols", "target_symbols", "All target_symbols array entries must be non-empty strings.")
                else:
                    bad_syms = [s.strip() for s in raw_syms if not _TICKER_RE.match(s.strip())]
                    if bad_syms:
                        add_error("symbols", "target_symbols", f"Invalid symbol(s): {', '.join(bad_syms)}.")
                    else:
                        symbols_dry = list(dict.fromkeys(s.strip().upper() for s in raw_syms))
            else:
                add_error("symbols", "target_symbols", 'Must be a JSON string array (e.g. ["AAPL", "MSFT"]) or comma-separated string.')

        # [alpaca_api] JSON fields
        alp_sec = jp_data.get("alpaca_api") or jp_data.get("alpaca") or {}
        alp_sec_name = "alpaca_api" if "alpaca_api" in jp_data else "alpaca"
        if "environment" in alp_sec:
            env_v = alp_sec.get("environment")
            if not isinstance(env_v, str) or env_v.strip().lower() not in {"paper", "live"}:
                add_error(alp_sec_name, "environment", f'Must be "paper" or "live" (got {env_v!r}).')
        if "timeout_seconds" in alp_sec:
            t_v = alp_sec.get("timeout_seconds")
            if isinstance(t_v, bool) or not isinstance(t_v, (int, float)) or not math.isfinite(float(t_v)) or float(t_v) <= 0 or float(t_v) > 300:
                add_error(alp_sec_name, "timeout_seconds", f"Must be a number between 1 and 300 (got {t_v!r}).")
        if "credentials" in alp_sec:
            cred_v = alp_sec.get("credentials")
            if not isinstance(cred_v, dict):
                add_error(alp_sec_name, "credentials", 'Must be a JSON object like {"api_key": "...", "secret_key": "..."}.')
            else:
                credentials_dict = cred_v
                for ck in ("api_key", "secret_key"):
                    if ck in cred_v and cred_v[ck] is not None and not isinstance(cred_v[ck], str):
                        add_error(alp_sec_name, "credentials", f"JSON field '{ck}' must be a string.")
                if "paper" in cred_v and not isinstance(cred_v["paper"], bool):
                    add_error(alp_sec_name, "credentials", "JSON field 'paper' must be a JSON boolean (true or false).")

        # [tradier] & [twelvedata_api]
        trad_sec = jp_data.get("tradier") or {}
        if "tradier_token" in trad_sec:
            tt_v = trad_sec.get("tradier_token")
            if not isinstance(tt_v, str):
                add_error("tradier", "tradier_token", 'Must be a double-quoted JSON string (e.g. "" or "your_token").')
            else:
                tradier_token_ini = tt_v
        td_sec = jp_data.get("twelvedata_api") or {}
        if "twelvedata_api_key" in td_sec:
            td_v = td_sec.get("twelvedata_api_key")
            if not isinstance(td_v, str):
                add_error("twelvedata_api", "twelvedata_api_key", 'Must be a double-quoted JSON string (e.g. "" or "your_key").')
            else:
                twelvedata_key_ini = td_v

        # [logging]
        log_sec = jp_data.get("logging") or {}
        if "log_file" in log_sec:
            lf_v = log_sec.get("log_file")
            if not isinstance(lf_v, str) or not lf_v.strip():
                add_error("logging", "log_file", 'Must be a non-empty JSON string path (e.g. "jboa.log").')
        for lk, lv in log_sec.items():
            if lk.lower() == "log_level" or lk.lower().endswith(".level"):
                if not isinstance(lv, str) or lv.strip().upper() not in _VALID_LOG_LEVELS:
                    add_error("logging", lk, f'Must be one of {sorted(_VALID_LOG_LEVELS)} as a double-quoted JSON string (got {lv!r}).')

        # [llm_configuration]
        llm_sec = jp_data.get("llm_configuration") or {}
        if "ip_address" in llm_sec and llm_sec.get("ip_address") is not None:
            if not isinstance(llm_sec.get("ip_address"), str):
                add_error("llm_configuration", "ip_address", 'Must be a double-quoted JSON string (e.g. "192.168.0.178").')
    except ParmsValidationError:
        raise
    except Exception as exc:
        # JsonIniParser reports "Line N: Value for 'key' is not valid JSON..."
        msg = str(exc)
        m_line = re.search(r"Line\s+(\d+)\s*:\s*(?:Value for '([^']+)')?", msg)
        err_line = int(m_line.group(1)) if m_line else None
        err_key = (m_line.group(2) or "").strip() if m_line else ""
        matched_pos = None
        if err_line:
            for (_sk, _kl), p_list in key_positions.items():
                for p in p_list:
                    if p.get("line") == err_line:
                        matched_pos = p
                        break
                if matched_pos:
                    break
        if matched_pos is not None:
            safe_val = (
                REDACTED_SENTINEL
                if (_is_secret_ini_key(matched_pos["section_l"], matched_pos["key_l"]) and not display_text)
                else matched_pos["val_core"]
            )
            errors.append(
                {
                    "section": matched_pos["section"],
                    "key": matched_pos["key"],
                    "line": matched_pos["line"],
                    "value": str(safe_val)[:120],
                    "value_start_col": matched_pos["val_start_col"],
                    "value_end_col": matched_pos["val_end_col"],
                    "reason": msg,
                    "raw_line": matched_pos["raw_line"],
                }
            )
        else:
            errors.append(
                {
                    "section": "_json_ini",
                    "key": err_key,
                    "line": err_line or 1,
                    "value": "",
                    "value_start_col": 0,
                    "value_end_col": 0,
                    "reason": msg,
                    "raw_line": "",
                }
            )
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    # [alpaca_api] / [alpaca] feed
    feed_sec = "alpaca_api" if cfg.has_option("alpaca_api", "feed") else "alpaca"
    check_enum(feed_sec, "feed", {"iex", "sip"}, default="iex")

    # 4. [tastytrade_api]
    tt_env = check_enum(
        "tastytrade_api",
        "transaction_env",
        {"sandbox", "prod"},
        aliases={"live": "prod"},
        default="sandbox",
    ) or "sandbox"

    # 5. [option_trading] & legacy [option_history]
    opt_chain_prov = check_enum(
        "option_trading", "optionchainprovider", {"alpaca", "tastytrade"}, default="alpaca"
    )
    opt_tx_prov = check_enum(
        "option_trading", "transactionprovider", {"alpaca", "tastytrade"}, default="alpaca"
    )
    check_int("option_trading", "chain_cooldown_seconds", 0, min_v=0)
    check_float("option_trading", "chain_pacing_seconds", 0.20, min_v=0.0)
    check_float("option_trading", "chain_429_backoff_seconds", 20.0, min_v=5.0)
    check_bool("option_trading", "chain_include_greeks", True)
    check_int("option_trading", "chain_max_strikes", 24, min_v=10, max_v=80)
    check_int("option_trading", "pre_entry_lookback_minutes", 390, min_v=0)
    check_int("option_trading", "position_poll_seconds", 15, min_v=5, max_v=60)
    check_int("option_trading", "open_position_poll_seconds", 5, min_v=2, max_v=60, allow_zero=True)
    check_int("option_trading", "history_max_bars", None, min_v=60)
    check_int("option_history", "history_max_bars", None, min_v=60)
    check_int("option_history", "pre_entry_lookback_minutes", None, min_v=0)
    check_int("option_history", "position_poll_seconds", None, min_v=5, max_v=60)

    # 6. [kinematics]
    check_enum("kinematics", "smooth_method", {"hma", "ema", "none"}, default="hma")
    check_int("kinematics", "smooth_period", 14, min_v=2)
    rsi_ob = check_float("kinematics", "rsi_overbought", 70.0, min_v=0.0, max_v=100.0)
    rsi_os = check_float("kinematics", "rsi_oversold", 30.0, min_v=0.0, max_v=100.0)
    if rsi_ob is not None and rsi_os is not None and rsi_os >= rsi_ob:
        add_error(
            "kinematics",
            "rsi_oversold",
            f"rsi_oversold ({rsi_os}) must be strictly less than rsi_overbought ({rsi_ob}).",
        )
    check_int("kinematics", "rsi_warmup_sessions", 5, min_v=0)
    check_enum(
        "kinematics",
        "rsi_session",
        {"extended", "regular"},
        aliases={"eth": "extended", "ext": "extended", "all": "extended", "rth": "regular", "reg": "regular"},
        default="extended",
    )
    check_float("kinematics", "summary_delay_seconds", 45.0, min_v=0.0, max_v=3600.0)
    check_bool("kinematics", "early_finalize_on_complete", False)
    check_float("kinematics", "early_finalize_min_delay_seconds", 2.0, min_v=0.0, max_v=3600.0)
    check_float("kinematics", "early_finalize_quorum_pct", 80.0, min_v=1.0, max_v=100.0)
    check_bool("kinematics", "early_finalize_primary_only", True)
    check_int("kinematics", "history_max_bars", None, min_v=60)

    # 7. [option_buyer]
    check_bool("option_buyer", "enabled", True)
    check_bool("option_buyer", "dry_run", True)
    check_bool("option_buyer", "paper", True)
    buy_rsi_low = check_float("option_buyer", "rsi_low", 35.0, min_v=0.0, max_v=100.0)
    buy_rsi_high = check_float("option_buyer", "rsi_high", 65.0, min_v=0.0, max_v=100.0)
    check_int("option_buyer", "qty", 1, min_v=1)
    check_enum("option_buyer", "order_type", {"limit", "market"}, default="limit")
    check_int("option_buyer", "cooldown_minutes", 15, min_v=0)
    check_int("option_buyer", "max_open_contracts", 5, min_v=1)
    check_int("option_buyer", "max_contract_age_seconds", 180, min_v=30)
    check_bool("option_buyer", "fetch_if_missing", True)
    check_bool("option_buyer", "allow_duplicate_underlying", False)
    check_bool("option_buyer", "require_projection_alignment", True)
    check_bool("option_buyer", "require_right_match", True)
    check_bool("option_buyer", "require_positive_velocity", True)
    check_int("option_buyer", "oversold_lookback_minutes", 3, min_v=0)
    bounce_max = check_float("option_buyer", "bounce_rsi_max", 45.0, min_v=0.0, max_v=100.0)
    if (
        cfg.has_option("option_buyer", "bounce_rsi_max")
        and buy_rsi_low is not None
        and bounce_max is not None
        and bounce_max < buy_rsi_low
    ):
        add_error(
            "option_buyer",
            "bounce_rsi_max",
            f"bounce_rsi_max ({bounce_max}) should be >= rsi_low ({buy_rsi_low}).",
        )
    check_float("option_buyer", "max_spread_pct", 5.0, min_v=0.0)
    check_float("option_buyer", "limit_aggression", 0.25, min_v=0.0, max_v=1.0)
    check_int("option_buyer", "max_buys_per_minute", 1, min_v=0)
    check_float("option_buyer", "max_single_trade_dollars", 8000.0, min_v=0.0)
    check_float("option_buyer", "invest_buffer_withhold_pct", 10.0, min_v=0.0, max_v=100.0)
    check_forecasts("option_buyer", "allowed_forecasts")
    check_enum("option_buyer", "entry_mode", _cfg.VALID_OPTION_BUY_ENTRY_MODES, default="kinematics_forecast")
    win_start = check_hhmm("option_buyer", "entry_window_start_et", required_nonempty=False)
    win_end = check_hhmm("option_buyer", "entry_window_end_et", required_nonempty=False)
    if win_start is not None and win_end is not None and win_start >= win_end:
        add_error(
            "option_buyer",
            "entry_window_end_et",
            "entry_window_end_et must be strictly after entry_window_start_et.",
        )
    check_enum(
        "option_buyer",
        "contract_selection_mode",
        _cfg.VALID_OPTION_BUY_CONTRACT_SELECTION_MODES,
        default="plus2_otm",
    )
    check_float("option_buyer", "contract_target_delta", 0.55, min_v=0.05, max_v=0.95)
    d_min = check_float("option_buyer", "contract_delta_min", 0.45, min_v=0.0, max_v=1.0)
    d_max = check_float("option_buyer", "contract_delta_max", 0.70, min_v=0.0, max_v=1.0)
    if d_min is not None and d_max is not None and d_min > d_max:
        add_error(
            "option_buyer",
            "contract_delta_min",
            f"contract_delta_min ({d_min}) must be <= contract_delta_max ({d_max}).",
        )
    check_int("option_buyer", "contract_min_open_interest", 0, min_v=0)
    check_int("option_buyer", "contract_min_volume", 0, min_v=0)
    check_bool("option_buyer", "contract_budget_stepdown", True)
    check_int("option_buyer", "limit_order_cancel_seconds", 0, min_v=0)
    check_enum(
        "option_buyer",
        "buy_eval_cadence",
        _cfg.VALID_OPTION_BUY_EVAL_CADENCES,
        default="15s_log_only",
    )
    check_int("option_buyer", "buy_eval_15s_confirm_ticks", 2, min_v=1)

    # 7b. [sqqq_buyer]
    if cfg.has_option("sqqq_buyer", "enabled"):
        check_bool("sqqq_buyer", "enabled", True)
    elif cfg.has_option("sqqq_buyer", "enable"):
        check_bool("sqqq_buyer", "enable", True)
    else:
        check_bool("sqqq_buyer", "enabled", True)
    sqqq_trk_sym = read_clean("sqqq_buyer", "tracking_symbol")
    if sqqq_trk_sym is not None:
        sqqq_trk_clean = str(sqqq_trk_sym).strip()
        if not sqqq_trk_clean or not _TICKER_RE.match(sqqq_trk_clean):
            add_error("sqqq_buyer", "tracking_symbol", f"Invalid ticker symbol {sqqq_trk_sym!r}.")
    sqqq_pur_sym = read_clean("sqqq_buyer", "purchase_symbol")
    if sqqq_pur_sym is not None:
        sqqq_pur_clean = str(sqqq_pur_sym).strip()
        if not sqqq_pur_clean or not _TICKER_RE.match(sqqq_pur_clean):
            add_error("sqqq_buyer", "purchase_symbol", f"Invalid ticker symbol {sqqq_pur_sym!r}.")

    # 8. [option_seller]
    check_bool("option_seller", "enabled", True)
    check_bool("option_seller", "dry_run", True)
    check_bool("option_seller", "paper", True)
    check_bool("option_seller", "options_only", True)
    sell_rsi_high = check_float("option_seller", "rsi_high", buy_rsi_high or 65.0, min_v=0.0, max_v=100.0)
    effective_rsi_high = sell_rsi_high if cfg.has_option("option_seller", "rsi_high") else buy_rsi_high
    if buy_rsi_low is not None and effective_rsi_high is not None and buy_rsi_low >= effective_rsi_high:
        target_sec = "option_seller" if cfg.has_option("option_seller", "rsi_high") else "option_buyer"
        add_error(
            target_sec,
            "rsi_high",
            f"rsi_high ({effective_rsi_high}) must be strictly greater than [option_buyer] rsi_low ({buy_rsi_low}).",
        )
    check_int("option_seller", "qty", 1, min_v=1)
    check_bool("option_seller", "close_full_position", True)
    check_enum("option_seller", "order_type", {"limit", "market"}, default="limit")
    check_int("option_seller", "cooldown_minutes", 15, min_v=0)
    check_int("option_seller", "min_hold_minutes", 5, min_v=0)
    check_bool("option_seller", "require_projection_alignment", True)
    check_forecasts("option_seller", "allowed_forecasts")
    check_float("option_seller", "limit_discount_pct", 0.5, min_v=0.0, max_excl=100.0)
    check_float("option_seller", "stop_loss_limit_discount_pct", 3.0, min_v=0.0, max_excl=100.0)
    check_bool("option_seller", "stop_loss_force_market", False)
    check_bool("option_seller", "profit_target_enabled", True)
    check_float("option_seller", "profit_target_pct", 25.0, min_v=0.0)
    check_bool("option_seller", "take_profit_require_profit", True)
    check_float("option_seller", "take_profit_min_pnl_pct", 0.0)
    check_bool("option_seller", "trailing_stop_enabled", True)
    check_float("option_seller", "trailing_activation_pct", 10.0, min_v=0.0)
    check_float("option_seller", "trailing_drawdown_pct", 5.0, min_v=0.0)
    check_bool("option_seller", "trailing_require_negative_velocity", True)
    check_bool("option_seller", "stop_loss_enabled", True)
    check_float("option_seller", "stop_loss_pct", 10.0, min_v=0.0)
    check_int("option_seller", "stop_loss_consecutive_minutes", 5, min_v=1)
    check_bool("option_seller", "stop_loss_require_kinematics", True)
    check_float("option_seller", "stop_loss_hard_pct", 25.0, min_v=0.0)

    raw_open_cap = read_clean("option_seller", "open_position_capture_mode")
    if raw_open_cap is not None and raw_open_cap != "":
        if _cfg._normalize_open_position_capture_mode(raw_open_cap) is None:
            add_error(
                "option_seller",
                "open_position_capture_mode",
                f"Invalid value {raw_open_cap!r}; expected one of: {', '.join(sorted(_cfg.VALID_OPTION_SELL_OPEN_POSITION_CAPTURE_MODES))}.",
            )

    raw_dyn_mode = read_clean("option_seller", "dynamic_rules_mode")
    if raw_dyn_mode is not None and raw_dyn_mode != "":
        if _cfg._normalize_dynamic_rules_mode(raw_dyn_mode) is None:
            add_error(
                "option_seller",
                "dynamic_rules_mode",
                f"Invalid value {raw_dyn_mode!r}; expected one of: {', '.join(sorted(_cfg.VALID_OPTION_SELL_DYNAMIC_RULES_MODES))}.",
            )

    raw_ratchet = read_clean("option_seller", "dynamic_ratchet_tiers")
    if raw_ratchet is not None:
        r_txt = str(raw_ratchet).strip()
        if not r_txt:
            add_error("option_seller", "dynamic_ratchet_tiers", "Expected 'peak:drawdown,...' pairs (e.g. 5:4.0,10:3.0,20:2.0).")
        else:
            seen_peaks: set[float] = set()
            for tok in r_txt.split(","):
                part = tok.strip()
                if not part or ":" not in part:
                    add_error("option_seller", "dynamic_ratchet_tiers", f"Invalid tier {part!r}; expected 'peak_pct:drawdown_pct' (e.g. 5:4.0).")
                    break
                p_s, d_s = part.split(":", 1)
                try:
                    pk_v = float(p_s.strip())
                    dd_v = float(d_s.strip())
                except (TypeError, ValueError):
                    add_error("option_seller", "dynamic_ratchet_tiers", f"Non-numeric tier {part!r}; expected 'peak_pct:drawdown_pct'.")
                    break
                if not (math.isfinite(pk_v) and math.isfinite(dd_v) and pk_v > 0 and dd_v > 0):
                    add_error("option_seller", "dynamic_ratchet_tiers", f"Tier {part!r} values must both be finite numbers > 0.")
                    break
                pk_round = round(pk_v, 2)
                if pk_round in seen_peaks:
                    add_error("option_seller", "dynamic_ratchet_tiers", f"Duplicate peak threshold {pk_round} in dynamic_ratchet_tiers.")
                    break
                seen_peaks.add(pk_round)

    check_float("option_seller", "dynamic_breakeven_activation_pct", 8.0, min_v=0.0)
    check_bool("option_seller", "dynamic_vol_adapt_enabled", True)
    check_int("option_seller", "dynamic_min_samples", 3, min_v=2)
    check_bool("option_seller", "eod_flatten_enabled", False)
    check_hhmm("option_seller", "eod_flatten_time_et", required_nonempty=True)
    check_bool("option_seller", "eod_flatten_force_market", True)
    check_float("option_seller", "eod_flatten_min_profit_hold_pct", 0.0, min_v=0.0)
    check_int("option_seller", "limit_order_cancel_seconds", 0, min_v=0)
    check_bool("option_seller", "fast_pnl_exit_enabled", True)
    check_bool("option_seller", "stagnant_exit_enabled", False)
    check_int("option_seller", "stagnant_exit_minutes", 60, min_v=5)
    stag_min = check_float("option_seller", "stagnant_exit_min_pnl_pct", -3.0)
    stag_max = check_float("option_seller", "stagnant_exit_max_pnl_pct", 3.0)
    if stag_min is not None and stag_max is not None and stag_min > stag_max:
        add_error(
            "option_seller",
            "stagnant_exit_min_pnl_pct",
            f"stagnant_exit_min_pnl_pct ({stag_min}) must be <= stagnant_exit_max_pnl_pct ({stag_max}).",
        )
    check_bool("option_seller", "stagnant_exit_require_nonpositive_velocity", True)

    # 9. [chart_capture]
    check_bool("chart_capture", "enabled", True)
    check_nonempty_str("chart_capture", "output_dir")
    check_int("chart_capture", "history_bars", 20, min_v=5, max_v=120)
    check_int("chart_capture", "width", 1440, min_v=960, max_v=2560)
    check_int("chart_capture", "height", 860, min_v=620, max_v=1600)
    check_bool("chart_capture", "only_updated", True)
    check_bool("chart_capture", "write_latest", True)
    check_int("chart_capture", "stale_after_seconds", 180, min_v=0)

    # 10. [dashboard]
    check_nonempty_str("dashboard", "host")
    dash_port = check_int("dashboard", "port", 5001, min_v=1, max_v=65535)
    dash_ssl_on = check_bool("dashboard", "ssl_enabled", True)
    dash_ssl_mode = check_enum("dashboard", "ssl_mode", {"auto", "https", "http"}, default="auto")
    if dash_ssl_on and dash_ssl_mode in {"auto", "https"}:
        ssl_cert = read_clean("dashboard", "ssl_cert")
        ssl_key = read_clean("dashboard", "ssl_key")
        if ssl_cert is not None and not str(ssl_cert).strip():
            add_error("dashboard", "ssl_cert", "ssl_cert cannot be empty when TLS is enabled.")
        if ssl_key is not None and not str(ssl_key).strip():
            add_error("dashboard", "ssl_key", "ssl_key cannot be empty when TLS is enabled.")
    check_bool("dashboard", "ssl_auto_self_signed", True)
    check_bool("dashboard", "auth_enabled", True)
    check_int("dashboard", "session_ttl_hours", 24, min_v=1)
    check_int("dashboard", "inactivity_timeout_minutes", 15, min_v=0)
    check_int("dashboard", "session_inactivity_minutes", 15, min_v=0)
    check_bool("dashboard", "strike_analyzer_enabled", False)
    check_bool("dashboard", "findbest", False)
    check_bool("dashboard", "findbest_enabled", False)
    check_bool("dashboard", "analyze_day", False)
    check_bool("dashboard", "analyze_day_enabled", False)

    # 11. [webhook]
    wh_host = check_nonempty_str("webhook", "host") or "127.0.0.1"
    wh_port = check_int("webhook", "port", 5000, min_v=1, max_v=65535)
    if dash_port is not None and wh_port is not None and dash_port == wh_port:
        add_error(
            "webhook",
            "port",
            f"[webhook] port ({wh_port}) conflicts with [dashboard] port ({dash_port}).",
        )
    wh_token_ini = read_clean("webhook", "token") or ""
    wh_token_eff = wh_token_ini or os.getenv("WEBHOOK_TOKEN", "").strip()
    if (
        "TRADINGVIEW" in selected_dry
        and wh_host.lower() not in {"127.0.0.1", "localhost", "::1"}
        and not wh_token_eff
    ):
        add_error(
            "webhook",
            "token",
            f"Non-loopback webhook host ({wh_host}) requires a non-empty [webhook] token when TRADINGVIEW.enabled = true.",
        )

    # 12. Provider & Broker Credentials Dry-Run Parity (matching load_settings without mutating runtime state)
    if check_credentials and not errors:
        alp_key = str((credentials_dict.get("api_key") if isinstance(credentials_dict, dict) else "") or os.getenv("ALPACA_API_KEY", "")).strip()
        alp_sec_val = str((credentials_dict.get("secret_key") if isinstance(credentials_dict, dict) else "") or os.getenv("ALPACA_SECRET_KEY", "")).strip()

        eff_tradier_tok = str(os.getenv("TRADIER_TOKEN", "") or tradier_token_ini or (credentials_dict.get("tradier_token") if isinstance(credentials_dict, dict) else "") or "").strip()
        eff_td_key = str(os.getenv("TWELVEDATA_API_KEY", "") or twelvedata_key_ini or "").strip()

        tt_keys: dict[str, str] = {}
        for dest_k, ini_opt, env_opt in (
            ("prod_client_secret", "prod_client_secret", "TASTYTRADE_PROD_CLIENT_SECRET"),
            ("prod_refresh_token", "prod_refresh_token", "TASTYTRADE_PROD_REFRESH_TOKEN"),
            ("sandbox_client_secret", "sandbox_client_secret", "TASTYTRADE_SANDBOX_CLIENT_SECRET"),
            ("sandbox_refresh_token", "sandbox_refresh_token", "TASTYTRADE_SANDBOX_REFRESH_TOKEN"),
        ):
            raw_tt_v = read_clean("tastytrade_api", ini_opt)
            val_tt = raw_tt_v if (raw_tt_v is not None and raw_tt_v != "") else os.getenv(env_opt, "")
            tt_keys[dest_k] = _cfg._clean_credential_value(val_tt)

        if "ALPACA" in selected_dry and (not alp_key or not alp_sec_val):
            add_error(
                "alpaca_api" if cfg.has_section("alpaca_api") else "market_signal_providers",
                "credentials" if cfg.has_section("alpaca_api") else "alpaca.enabled",
                "Missing Alpaca API credentials ([alpaca_api] credentials.api_key / secret_key or env ALPACA_API_KEY / ALPACA_SECRET_KEY) required while ALPACA.enabled = true.",
            )
        if "TRADIER" in selected_dry and not eff_tradier_tok:
            add_error(
                "tradier" if cfg.has_section("tradier") else "market_signal_providers",
                "tradier_token" if cfg.has_section("tradier") else "tradier.enabled",
                "Missing [tradier] tradier_token (or env TRADIER_TOKEN) required while TRADIER.enabled = true.",
            )
        if "TWELVEDATA" in selected_dry and not eff_td_key:
            add_error(
                "twelvedata_api" if cfg.has_section("twelvedata_api") else "market_signal_providers",
                "twelvedata_api_key" if cfg.has_section("twelvedata_api") else "twelvedata.enabled",
                "Missing [twelvedata_api] twelvedata_api_key (or env TWELVEDATA_API_KEY) required while TWELVEDATA.enabled = true.",
            )
        if "TASTYTRADE" in selected_dry and (not tt_keys["prod_client_secret"] or not tt_keys["prod_refresh_token"]):
            add_error(
                "tastytrade_api",
                "prod_client_secret" if not tt_keys["prod_client_secret"] else "prod_refresh_token",
                "Missing Tastytrade Prod credentials ([tastytrade_api] prod_client_secret & prod_refresh_token) required while TASTYTRADE.enabled = true.",
            )
        if opt_chain_prov == "tastytrade" and (not tt_keys["prod_client_secret"] or not tt_keys["prod_refresh_token"]):
            add_error(
                "tastytrade_api",
                "prod_client_secret" if not tt_keys["prod_client_secret"] else "prod_refresh_token",
                "Missing Tastytrade Prod credentials required for [option_trading] optionchainprovider = tastytrade.",
            )
        if opt_tx_prov == "tastytrade":
            if tt_env == "sandbox":
                if not tt_keys["sandbox_client_secret"] or not tt_keys["sandbox_refresh_token"]:
                    add_error(
                        "tastytrade_api",
                        "sandbox_client_secret" if not tt_keys["sandbox_client_secret"] else "sandbox_refresh_token",
                        "Missing Tastytrade Sandbox credentials required for [option_trading] transactionprovider = tastytrade with transaction_env = sandbox.",
                    )
                if not tt_keys["prod_client_secret"] or not tt_keys["prod_refresh_token"]:
                    add_error(
                        "tastytrade_api",
                        "prod_client_secret" if not tt_keys["prod_client_secret"] else "prod_refresh_token",
                        "Missing Tastytrade Prod credentials required for option pricing with transactionprovider = tastytrade.",
                    )
            else:
                if not tt_keys["prod_client_secret"] or not tt_keys["prod_refresh_token"]:
                    add_error(
                        "tastytrade_api",
                        "prod_client_secret" if not tt_keys["prod_client_secret"] else "prod_refresh_token",
                        f"Missing Tastytrade Prod credentials required for transactionprovider = tastytrade with transaction_env = {tt_env}.",
                    )

    if errors:
        raise ParmsValidationError(errors)


def read_redacted_parms_ini(ini_path=None) -> dict:
    """Read the configured ``parms.ini`` safely with all non-empty secrets redacted."""
    cfg_path = (
        Path(ini_path).expanduser()
        if ini_path is not None
        else _cfg.resolve_parms_ini_path()
    )
    with _PARMS_FILE_IO_LOCK:
        if not cfg_path.is_file():
            raise FileNotFoundError(f"Configuration file not found: {cfg_path}")
        raw_bytes = cfg_path.read_bytes()
        st = cfg_path.stat()
    raw_text = raw_bytes.decode("utf-8-sig")
    redacted_text, sections, redacted_count = redact_parms_ini_text(raw_text)
    return {
        "path": str(cfg_path),
        "filename": cfg_path.name,
        "sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "size_bytes": len(raw_bytes),
        "mtime_utc": datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat(),
        "redacted_key_count": redacted_count,
        "sections": sections,
        "content": redacted_text,
    }


def save_parms_ini_with_secret_preservation(
    edited_text: str,
    ini_path=None,
    check_credentials: bool = True,
) -> dict:
    """Merge unchanged redacted secrets with disk state, dry-run validate, and atomically write."""
    if not isinstance(edited_text, str):
        raise ParmsValidationError(
            [
                {
                    "section": "_file",
                    "key": "",
                    "line": 1,
                    "value": "",
                    "value_start_col": 0,
                    "value_end_col": 0,
                    "reason": "Missing parms.ini text content.",
                    "raw_line": "",
                }
            ]
        )

    cfg_path = (
        Path(ini_path).expanduser()
        if ini_path is not None
        else _cfg.resolve_parms_ini_path()
    )
    with _PARMS_FILE_IO_LOCK:
        if not cfg_path.is_file():
            raise FileNotFoundError(f"Configuration file not found: {cfg_path}")
        orig_bytes = cfg_path.read_bytes()
        has_bom = orig_bytes.startswith(b"\xef\xbb\xbf")
        orig_text = orig_bytes.decode("utf-8-sig")
        orig_mode = cfg_path.stat().st_mode & 0o777

        merged_text = merge_redacted_parms_ini_text(edited_text, orig_text)
        if not merged_text.endswith("\n"):
            merged_text += "\r\n" if "\r\n" in orig_text else "\n"
        validate_parms_ini_text(
            merged_text,
            source_label=str(cfg_path),
            display_text=edited_text,
            check_credentials=check_credentials,
        )

        new_bytes = (b"\xef\xbb\xbf" if has_bom else b"") + merged_text.encode("utf-8")
        changed_on_disk = new_bytes != orig_bytes
        if changed_on_disk:
            write_bytes_atomic_or_inplace(
                cfg_path,
                new_bytes,
                temp_prefix=".parms_edit_",
                mode=orig_mode or 0o644,
            )

        st = cfg_path.stat()
        redacted_text, sections, redacted_count = redact_parms_ini_text(merged_text)
        return {
            "path": str(cfg_path),
            "filename": cfg_path.name,
            "sha256": hashlib.sha256(new_bytes).hexdigest(),
            "size_bytes": len(new_bytes),
            "mtime_utc": datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat(),
            "wrote_file": changed_on_disk,
            "redacted_key_count": redacted_count,
            "sections": sections,
            "content": redacted_text,
        }


class ParmsWatcher:
    """Async background task watching the configured ``parms.ini`` file for changes."""

    def __init__(
        self,
        coordinator=None,
        ini_path=None,
        poll_interval_seconds: float = 2.0,
    ):
        self.provider = "PARMS_WATCHER"
        self.coordinator = coordinator
        self.poll_interval_seconds = max(0.5, float(poll_interval_seconds or 2.0))
        self.config_path = (
            Path(ini_path).expanduser()
            if ini_path is not None
            else _cfg.resolve_parms_ini_path()
        )
        self._state_lock = threading.RLock()
        self._wake_event: Optional[asyncio.Event] = None
        self._event_loop: Optional[asyncio.AbstractEventLoop] = None

        self.baseline_sha256: Optional[str] = None
        self.baseline_mtime_ns: Optional[int] = None
        self.baseline_size: Optional[int] = None
        self.baseline_captured_utc: Optional[str] = None

        self.current_sha256: Optional[str] = None
        self.current_mtime_ns: Optional[int] = None
        self.current_mtime_utc: Optional[str] = None
        self.current_size: Optional[int] = None
        self.exists: bool = False
        self.changed: bool = False
        self.changed_detected_utc: Optional[str] = None
        self.change_source: Optional[str] = None
        self.last_check_utc: Optional[str] = None
        self.last_status: str = "initializing"
        self.last_error_detail: Optional[str] = None
        self.restarting: bool = False

        self.capture_baseline()

    def _stat_and_hash(self) -> tuple[bool, Optional[str], Optional[int], Optional[int], Optional[str]]:
        if not self.config_path.is_file():
            return False, None, None, None, None
        st = self.config_path.stat()
        mtime_ns = getattr(st, "st_mtime_ns", int(st.st_mtime * 1_000_000_000))
        size = int(st.st_size)
        raw_bytes = self.config_path.read_bytes()
        sha = hashlib.sha256(raw_bytes).hexdigest()
        mtime_utc = datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat()
        return True, sha, mtime_ns, size, mtime_utc

    def capture_baseline(self) -> None:
        """Record the startup baseline digest/stat of the configured ``parms.ini``."""
        now_iso = datetime.now(UTC).isoformat()
        try:
            exists, sha, mtime_ns, size, mtime_utc = self._stat_and_hash()
            with self._state_lock:
                self.exists = exists
                self.baseline_sha256 = sha
                self.baseline_mtime_ns = mtime_ns
                self.baseline_size = size
                self.baseline_captured_utc = now_iso
                self.current_sha256 = sha
                self.current_mtime_ns = mtime_ns
                self.current_mtime_utc = mtime_utc
                self.current_size = size
                self.changed = False
                self.changed_detected_utc = None
                self.change_source = None
                self.last_check_utc = now_iso
                self.last_error_detail = None
                self.last_status = "in_sync" if exists else "missing"
        except Exception as exc:
            with self._state_lock:
                self.last_check_utc = now_iso
                self.last_status = "error"
                self.last_error_detail = f"{type(exc).__name__}: {exc}"

    def check_now(self, source: Optional[str] = None, force: bool = False) -> dict:
        """Check ``config_path`` immediately against startup baseline and update state."""
        now_iso = datetime.now(UTC).isoformat()
        try:
            if not self.config_path.is_file():
                with self._state_lock:
                    was_changed = self.changed
                    self.exists = False
                    self.current_sha256 = None
                    self.current_mtime_ns = None
                    self.current_mtime_utc = None
                    self.current_size = None
                    self.last_check_utc = now_iso
                    self.last_error_detail = None
                    if self.baseline_sha256 is not None:
                        self.changed = True
                        if not was_changed:
                            self.changed_detected_utc = now_iso
                        self.change_source = source or self.change_source or "external"
                        self.last_status = "missing_changed"
                    else:
                        self.changed = False
                        self.changed_detected_utc = None
                        self.change_source = None
                        self.last_status = "missing"
                return self.get_status()

            st = self.config_path.stat()
            mtime_ns = getattr(st, "st_mtime_ns", int(st.st_mtime * 1_000_000_000))
            size = int(st.st_size)

            stat_unchanged = False
            with self._state_lock:
                stat_unchanged = (
                    not force
                    and self.exists
                    and self.current_mtime_ns == mtime_ns
                    and self.current_size == size
                )
                if stat_unchanged:
                    self.last_check_utc = now_iso
            if stat_unchanged:
                return self.get_status()

            raw_bytes = self.config_path.read_bytes()
            sha = hashlib.sha256(raw_bytes).hexdigest()
            mtime_utc = datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat()

            log_changed = None
            log_reverted = False
            with self._state_lock:
                prev_changed = self.changed
                prev_sha = self.current_sha256
                self.exists = True
                self.current_sha256 = sha
                self.current_mtime_ns = mtime_ns
                self.current_mtime_utc = mtime_utc
                self.current_size = size
                self.last_check_utc = now_iso
                self.last_error_detail = None

                is_changed = sha != self.baseline_sha256
                self.changed = is_changed
                if is_changed:
                    self.last_status = "changed"
                    if (not prev_changed) or (sha != prev_sha):
                        self.changed_detected_utc = now_iso
                        self.change_source = source or "external"
                        log_changed = (sha, self.change_source)
                    elif source:
                        self.change_source = source
                else:
                    self.last_status = "in_sync"
                    self.changed_detected_utc = None
                    self.change_source = None
                    if prev_changed:
                        log_reverted = True

            if log_changed is not None:
                logging.info(
                    "PARMS_INI_CHANGED path=%s source=%s baseline_sha=%s current_sha=%s",
                    self.config_path,
                    log_changed[1],
                    (self.baseline_sha256 or "")[:12],
                    log_changed[0][:12],
                )
            elif log_reverted:
                logging.info(
                    "PARMS_INI_REVERTED_TO_BASELINE path=%s sha=%s",
                    self.config_path,
                    sha[:12],
                )
        except Exception as exc:
            with self._state_lock:
                self.last_check_utc = now_iso
                self.last_status = "error"
                self.last_error_detail = f"{type(exc).__name__}: {exc}"
        return self.get_status()

    def mark_restarting(self, value: bool = True) -> None:
        with self._state_lock:
            self.restarting = bool(value)

    def notify_wake(self) -> None:
        if self._wake_event is None or self._event_loop is None:
            return
        try:
            if not self._event_loop.is_closed():
                self._event_loop.call_soon_threadsafe(self._wake_event.set)
        except Exception:
            pass

    def get_status(self) -> dict:
        with self._state_lock:
            return {
                "status": self.last_status,
                "changed": bool(self.changed),
                "exists": bool(self.exists),
                "path": str(self.config_path),
                "filename": self.config_path.name,
                "baseline_sha256": self.baseline_sha256,
                "baseline_captured_utc": self.baseline_captured_utc,
                "current_sha256": self.current_sha256,
                "current_mtime_utc": self.current_mtime_utc,
                "current_size": self.current_size,
                "changed_detected_utc": self.changed_detected_utc,
                "change_source": self.change_source,
                "last_check_utc": self.last_check_utc,
                "poll_interval_seconds": self.poll_interval_seconds,
                "restarting": bool(self.restarting),
                "last_error_detail": self.last_error_detail,
            }

    async def run(self):
        self._event_loop = asyncio.get_running_loop()
        self._wake_event = asyncio.Event()
        logging.info(
            "PARMS_WATCHER_START path=%s baseline_sha=%s poll_interval=%.1fs",
            self.config_path,
            (self.baseline_sha256 or "")[:12],
            self.poll_interval_seconds,
        )
        try:
            while True:
                try:
                    await asyncio.to_thread(self.check_now)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logging.warning(
                        "PARMS_WATCHER_CHECK_ERROR error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )
                try:
                    await asyncio.wait_for(
                        self._wake_event.wait(), timeout=self.poll_interval_seconds
                    )
                    self._wake_event.clear()
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            with self._state_lock:
                self.last_status = "stopped"
            raise


__all__ = [
    "MAX_PARMS_INI_BYTES",
    "ParmsValidationError",
    "ParmsWatcher",
    "REDACTED_SENTINEL",
    "merge_redacted_parms_ini_text",
    "read_redacted_parms_ini",
    "redact_parms_ini_text",
    "save_parms_ini_with_secret_preservation",
    "validate_parms_ini_text",
]
