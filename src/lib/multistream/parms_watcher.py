"""Background ``parms.ini`` change watcher and secret-redacting INI editor helpers.

Watches the active ``parms.ini`` file for external or dashboard-driven edits
against the startup baseline SHA-256 digest, exposes status metadata for the
dashboard header indicator, and provides atomic secret-preserving read/write
operations for the dashboard ``Edit parms.ini`` modal.
"""

from __future__ import annotations

import asyncio
import configparser
import hashlib
import json
import logging
import os
import tempfile
import threading
from datetime import datetime
from pathlib import Path
from typing import Optional

from lib.utils import JsonIniParser

from lib.multistream import config as _cfg
from lib.multistream.ini_parser import (
    _INI_SECTION_RE,
    _parse_provider_priority,
    _sanitize_ini_orphan_lines,
    _sanitize_parms_for_json_ini,
    _strip_ini_value,
    parse_provider_enabled,
)
from lib.multistream.parms_snapshots import _is_secret_ini_key
from lib.multistream.time_utils import UTC

REDACTED_SENTINEL = "<REDACTED>"
MAX_PARMS_INI_BYTES = 262144  # 256 KB upper bound for safety

_PARMS_FILE_IO_LOCK = threading.Lock()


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
                raise ValueError(
                    f"Line {line_no} ([{current_section}] {key_name}): "
                    f"No previous secret exists on disk for '{REDACTED_SENTINEL}'."
                )
            restored = orig_rec["orig_val_core"]
            out_lines.append(
                f"{key_part}={leading_ws}{restored}{trailing_comment}{nl}"
            )
            continue

        if sub_stripped.startswith("{"):
            try:
                sub_dict = json.loads(sub_stripped)
            except Exception as exc:
                raise ValueError(
                    f"Line {line_no} ([{current_section}] {key_name}): "
                    f"Invalid JSON object literal ({exc})."
                ) from exc
            if not isinstance(sub_dict, dict):
                raise ValueError(
                    f"Line {line_no} ([{current_section}] {key_name}): "
                    f"Expected JSON object literal."
                )
            orig_dict = orig_rec.get("orig_dict") if orig_rec else None
            for sk, sv in list(sub_dict.items()):
                if sv == REDACTED_SENTINEL:
                    if isinstance(orig_dict, dict) and sk in orig_dict:
                        sub_dict[sk] = orig_dict[sk]
                    else:
                        raise ValueError(
                            f"Line {line_no} ([{current_section}] {key_name}.{sk}): "
                            f"No previous secret exists on disk for '{REDACTED_SENTINEL}'."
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
            raise ValueError(
                f"Line {line_no} ([{current_section}] {key_name}): "
                f"Replace the full '{REDACTED_SENTINEL}' marker rather than embedding it inside a new value."
            )

        out_lines.append(line)

    return "".join(out_lines)


def validate_parms_ini_text(raw_text: str, source_label: str = "parms.ini") -> None:
    """Validate merged INI syntax, provider flags, and JsonIniParser-parsed sections."""
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ValueError("parms.ini content cannot be empty.")

    raw_bytes = raw_text.encode("utf-8")
    if len(raw_bytes) > MAX_PARMS_INI_BYTES:
        raise ValueError(
            f"parms.ini exceeds maximum allowed size ({MAX_PARMS_INI_BYTES} bytes)."
        )

    cleaned = _sanitize_ini_orphan_lines(
        raw_text, source_label=source_label, log_warnings=False
    )
    cfg = configparser.ConfigParser(interpolation=None, strict=True)
    try:
        cfg.read_string(cleaned)
    except configparser.Error as exc:
        raise ValueError(f"Invalid INI syntax: {exc}") from exc

    if not cfg.has_section("market_signal_providers"):
        raise ValueError("Missing required [market_signal_providers] section.")

    known_providers = {
        "TRADINGVIEW",
        "ALPACA",
        "TASTYTRADE",
        "TRADIER",
        "TWELVEDATA",
        "YAHOOFINANCE",
    }
    recognized = {f"{p}.enabled".lower() for p in known_providers}
    for option in cfg.options("market_signal_providers"):
        opt_l = option.lower()
        if opt_l.endswith(".enabled"):
            if opt_l not in recognized:
                raise ValueError(
                    f"Unknown provider flag in [market_signal_providers]: {option}"
                )
            parse_provider_enabled(
                cfg.get("market_signal_providers", option, fallback=None),
                option.split(".", 1)[0].upper(),
            )
        elif opt_l == "priority":
            _parse_provider_priority(
                _strip_ini_value(
                    cfg.get("market_signal_providers", option, fallback="")
                )
            )

    if cfg.has_option("option_buyer", "buy_eval_cadence"):
        cad_raw = str(
            _strip_ini_value(
                cfg.get("option_buyer", "buy_eval_cadence", fallback="") or ""
            )
        ).lower()
        if cad_raw and cad_raw not in _cfg.VALID_OPTION_BUY_EVAL_CADENCES:
            raise ValueError(
                f"Invalid [option_buyer] buy_eval_cadence={cad_raw!r}; "
                f"expected one of {sorted(_cfg.VALID_OPTION_BUY_EVAL_CADENCES)}"
            )

    sanitized_json_ini = _sanitize_parms_for_json_ini(raw_text)
    tmp_path = None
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
        jp.load_globals()
        raw_syms = jp.get("symbols", "target_symbols")
        if isinstance(raw_syms, str):
            syms = [s.strip().upper() for s in raw_syms.split(",") if s.strip()]
        elif isinstance(raw_syms, (list, tuple)):
            if any(not isinstance(s, str) or not s.strip() for s in raw_syms):
                raise ValueError("[symbols] target_symbols entries must be non-empty strings.")
            syms = [s.strip().upper() for s in raw_syms]
        else:
            raise ValueError("[symbols] target_symbols must be a JSON array or comma string.")
        if not syms:
            raise ValueError("[symbols] target_symbols must contain at least one symbol.")
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(
            f"Invalid JSON literal in [symbols]/[alpaca_api]/[tradier]/[twelvedata_api]/[logging]/[llm_configuration]: {exc}"
        ) from exc
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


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


def save_parms_ini_with_secret_preservation(edited_text: str, ini_path=None) -> dict:
    """Merge unchanged redacted secrets with disk state, validate, and atomically write."""
    if not isinstance(edited_text, str):
        raise ValueError("Missing parms.ini text content.")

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
        validate_parms_ini_text(merged_text, source_label=str(cfg_path))

        new_bytes = (b"\xef\xbb\xbf" if has_bom else b"") + merged_text.encode("utf-8")
        changed_on_disk = new_bytes != orig_bytes
        if changed_on_disk:
            tmp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="wb",
                    prefix=".parms_edit_",
                    suffix=".ini",
                    dir=str(cfg_path.parent),
                    delete=False,
                ) as tmp_file:
                    tmp_file.write(new_bytes)
                    tmp_path = Path(tmp_file.name)
                try:
                    os.chmod(tmp_path, orig_mode or 0o644)
                except OSError:
                    pass
                os.replace(tmp_path, cfg_path)
            finally:
                if tmp_path is not None and tmp_path.exists():
                    try:
                        tmp_path.unlink()
                    except OSError:
                        pass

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
    "ParmsWatcher",
    "REDACTED_SENTINEL",
    "merge_redacted_parms_ini_text",
    "read_redacted_parms_ini",
    "redact_parms_ini_text",
    "save_parms_ini_with_secret_preservation",
    "validate_parms_ini_text",
]
