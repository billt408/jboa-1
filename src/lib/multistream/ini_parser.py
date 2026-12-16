"""Tolerant INI parsing, sanitization, comment stripping, and typed readers for JBOA-RSI.

Extracted from ``lib.multistream.config`` so INI sanitization, orphan-line recovery,
and typed option readers can be maintained and unit-tested independently of the
global runtime configuration state.
"""

from __future__ import annotations

import configparser
import errno
import json
import logging
import os
import re
import tempfile
from pathlib import Path

DEFAULT_PROVIDER_PRIORITY: tuple[str, ...] = (
    "TRADINGVIEW",
    "ALPACA",
    "TASTYTRADE",
    "TRADIER",
    "TWELVEDATA",
    "YAHOOFINANCE",
)
_KNOWN_PROVIDERS = frozenset(DEFAULT_PROVIDER_PRIORITY)

_INI_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*(?:[;#].*)?$")
_INI_DECORATIVE_BANNER_RE = re.compile(r"^[=\-*~]{4,}$")
_INI_FEATURE_SECTIONS = frozenset(
    {
        "general",
        "market_signal_providers",
        "kinematics",
        "option_history",  # legacy fallback section (consolidated into [option_trading] in v0.1.30)
        "option_trading",
        "option_buyer",
        "sqqq_buyer",
        "option_seller",
        "chart_capture",
        "dashboard",
        "webhook",
        "tastytrade_api",
    }
)


def load_tradier_token(config, credentials):
    value = os.getenv("TRADIER_TOKEN", "")
    source = "environment:TRADIER_TOKEN"

    if not isinstance(value, str) or not value.strip():
        try:
            value = config.get("tradier", "tradier_token")
        except Exception:
            value = ""

        source = "configuration:tradier.tradier_token"

    if not isinstance(value, str) or not value.strip():
        value = credentials.get("tradier_token", "")
        source = "configuration:CREDENTIALS.tradier_token"

    if not isinstance(value, str) or not value.strip():
        raise ValueError("No Tradier token configured")

    token = value.strip()

    if token.lower().startswith("bearer "):
        token = token[7:].strip()

    if token.startswith(("'", '"')) or token.endswith(("'", '"')):
        raise ValueError(
            "Tradier token contains surrounding quotes. Remove literal quotes."
        )

    if not token or any(character.isspace() for character in token):
        raise ValueError("Tradier token is empty or contains whitespace")

    logging.info(
        "Tradier credential loaded source=%s token_present=true",
        source,
    )

    return token


def _strip_inline_ini_comment(value):
    """Strip inline ';' or '#' comments outside single/double quotes."""
    if not isinstance(value, str):
        return value
    in_quote = None
    escaped = False
    for idx, ch in enumerate(value):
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
            return value[:idx].strip()
    return value.strip()


def _strip_trailing_json_comment(raw_val):
    """Strip inline INI comments following a complete single-line JSON literal."""
    stripped = raw_val.strip()
    if not stripped:
        return raw_val
    try:
        _, end_idx = json.JSONDecoder().raw_decode(stripped)
    except Exception:
        return raw_val
    trailing = stripped[end_idx:].lstrip()
    if not trailing:
        return stripped
    if trailing[0] in {";", "#"}:
        return stripped[:end_idx]
    return raw_val


def _sanitize_ini_orphan_lines(raw_text, source_label="parms.ini", log_warnings=True):
    """Comment out stray non-comment preamble lines before the first [section] header
    and uncommented decorative divider lines (e.g. '======' or '------') inside sections,
    preserving 1:1 line numbering.

    If the file contains no [section] headers at all, returns raw_text unchanged so
    configparser still raises MissingSectionHeaderError for genuinely invalid files.
    """
    lines = raw_text.splitlines(keepends=True)
    if not any(_INI_SECTION_RE.match(l.rstrip("\r\n")) for l in lines):
        return raw_text

    out_lines = []
    seen_section = False
    orphan_preamble = []
    orphan_banners = []

    for line_no, line in enumerate(lines, start=1):
        newline = "\n" if line.endswith("\n") else ""
        body = line[:-1] if newline else line
        if body.endswith("\r"):
            body = body[:-1]
            newline = "\r\n" if newline else "\r"
        stripped = body.strip()

        if _INI_SECTION_RE.match(body):
            seen_section = True
            out_lines.append(line)
            continue

        if not stripped or stripped[0] in {";", "#"}:
            out_lines.append(line)
            continue

        if not seen_section:
            orphan_preamble.append((line_no, stripped[:80]))
            out_lines.append(f"; {body}{newline}")
            continue

        if _INI_DECORATIVE_BANNER_RE.match(stripped):
            orphan_banners.append((line_no, stripped[:80]))
            out_lines.append(f"; {body}{newline}")
            continue

        out_lines.append(line)

    if log_warnings:
        if orphan_preamble:
            logging.warning(
                "CONFIG_INI_ORPHAN_PREAMBLE_IGNORED source=%s count=%d first_line=%d preview=%r",
                source_label,
                len(orphan_preamble),
                orphan_preamble[0][0],
                orphan_preamble[0][1],
            )
        if orphan_banners:
            logging.warning(
                "CONFIG_INI_DECORATIVE_BANNER_IGNORED source=%s count=%d first_line=%d preview=%r",
                source_label,
                len(orphan_banners),
                orphan_banners[0][0],
                orphan_banners[0][1],
            )

    return "".join(out_lines)


def _sanitize_parms_for_json_ini(raw_text):
    """Prepare parms.ini text for JsonIniParser without altering line numbers.

    Sections read directly via configparser ([market_signal_providers], [kinematics],
    [option_buyer], [option_seller]) support standard INI inline comments and
    unquoted strings, which would otherwise raise JSONDecodeError inside
    lib.utils.JsonIniParser. Replacing option lines in those sections with
    comment lines and stripping trailing INI comments after JSON literals lets
    JsonIniParser load [symbols], CREDENTIALS, [tradier], and [twelvedata_api]
    while preserving 1:1 line numbering.
    """
    raw_text = _sanitize_ini_orphan_lines(raw_text, log_warnings=False)
    out_lines = []
    current_section = ""
    in_feature_section = False
    for line in raw_text.splitlines(keepends=True):
        newline = "\n" if line.endswith("\n") else ""
        body = line[:-1] if newline else line
        if body.endswith("\r"):
            body = body[:-1]
            newline = "\r\n" if newline else "\r"
        stripped = body.strip()
        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            current_section = sec_match.group(1).strip().lower()
            in_feature_section = current_section in _INI_FEATURE_SECTIONS
            out_lines.append(f"[{sec_match.group(1).strip()}]{newline}")
            continue
        if not stripped or stripped[0] in {";", "#"}:
            out_lines.append(line)
            continue
        if in_feature_section:
            out_lines.append(f"; ini-feature-option{newline}")
            continue
        if "=" in body:
            key_part, val_part = body.split("=", 1)
            if (
                current_section in {"alpaca_api", "alpaca"}
                and key_part.strip().lower() == "feed"
            ):
                out_lines.append(f"; ini-feature-option{newline}")
                continue
            cleaned_val = _strip_trailing_json_comment(val_part)
            out_lines.append(f"{key_part.rstrip()} = {cleaned_val}{newline}")
            continue
        out_lines.append(line)
    return "".join(out_lines)


def _parse_ini_text_tolerant(raw_text, source_label="parms.ini"):
    """Parse INI text with standard semantics; comment out orphan preamble or
    uncommented decorative banner lines and on duplicate keys/sections log a
    warning and re-parse with strict=False so the last definition wins instead
    of crashing startup."""
    cleaned_text = _sanitize_ini_orphan_lines(
        raw_text, source_label=source_label, log_warnings=True
    )
    cfg = configparser.ConfigParser(interpolation=None, strict=True)
    try:
        cfg.read_string(cleaned_text)
        return cfg
    except (configparser.DuplicateOptionError, configparser.DuplicateSectionError) as exc:
        logging.warning(
            "CONFIG_INI_DUPLICATE_IGNORED source=%s detail=%s action=using_last_value",
            source_label,
            exc,
        )
        cfg_relaxed = configparser.ConfigParser(interpolation=None, strict=False)
        cfg_relaxed.read_string(cleaned_text)
        return cfg_relaxed


def parse_provider_enabled(value, provider):
    """Only explicit true enables a provider; quoted true/false are supported."""
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if not isinstance(value, str):
        raise ValueError(
            f"[market_signal_providers] {provider}.enabled must be True or False"
        )
    flag = _strip_inline_ini_comment(value)
    if len(flag) >= 2 and flag[0] == flag[-1] and flag[0] in {"'", '"'}:
        flag = flag[1:-1].strip()
    flag = flag.casefold()
    if flag == "true":
        return True
    if flag == "false":
        return False
    raise ValueError(
        f"[market_signal_providers] {provider}.enabled must be True or False; got {value!r}"
    )


def _strip_ini_value(value):
    if not isinstance(value, str):
        return value
    cleaned = _strip_inline_ini_comment(value)
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
        cleaned = cleaned[1:-1].strip()
    return cleaned


def _ini_str(cfg, section, option, env_name, default):
    if cfg.has_option(section, option):
        raw = _strip_ini_value(cfg.get(section, option, fallback=""))
        if raw != "":
            return str(raw)
    return os.getenv(env_name, default)


def _ini_bool(cfg, section, option, env_name, default):
    if cfg.has_option(section, option):
        raw = (
            str(_strip_ini_value(cfg.get(section, option, fallback=""))).strip().lower()
        )
        if raw != "":
            if raw in {"1", "true", "yes"}:
                return True
            if raw in {"0", "false", "no"}:
                return False
            raise ValueError(f"[{section}] {option} must be true/false; got {raw!r}")
    env_raw = os.getenv(env_name, "")
    env_clean = str(env_raw).strip().lower() if env_raw is not None else ""
    if env_clean == "":
        return bool(default)
    return env_clean in {"1", "true", "yes"}


def _ini_int(cfg, section, option, env_name, default, minimum=None):
    if cfg.has_option(section, option):
        raw = _strip_ini_value(cfg.get(section, option, fallback=""))
        val = int(raw)
    else:
        val = int(os.getenv(env_name, str(default)))
    return max(minimum, val) if minimum is not None else val


def _ini_float(cfg, section, option, env_name, default, minimum=None):
    if cfg.has_option(section, option):
        raw = _strip_ini_value(cfg.get(section, option, fallback=""))
        val = float(raw)
    else:
        val = float(os.getenv(env_name, str(default)))
    return max(minimum, val) if minimum is not None else val


def _parse_provider_priority(raw_value):
    """Parse comma-separated [market_signal_providers] priority list and append unspecified known providers."""
    if not raw_value or not str(raw_value).strip():
        return DEFAULT_PROVIDER_PRIORITY
    ordered = []
    seen = set()
    for part in str(raw_value).split(","):
        name = part.strip().upper()
        if not name:
            continue
        if name not in _KNOWN_PROVIDERS:
            raise ValueError(
                f"Unknown provider in [market_signal_providers] priority: {name!r}; "
                f"expected one of {sorted(_KNOWN_PROVIDERS)}"
            )
        if name not in seen:
            ordered.append(name)
            seen.add(name)
    for fallback in DEFAULT_PROVIDER_PRIORITY:
        if fallback not in seen:
            ordered.append(fallback)
            seen.add(fallback)
    return tuple(ordered)


def update_chart_capture_ini_file(enabled, cfg_path: Path, explicit_path: bool = False) -> bool:
    """Atomically rewrite ``[chart_capture] enabled = true/false`` in ``cfg_path``.

    Preserves all comments, blank lines, line endings, BOM, and JSON-formatted sections.
    """
    target_val = "true" if bool(enabled) else "false"
    if not cfg_path.is_file():
        if not explicit_path:
            logging.warning(
                "CHART_CAPTURE_INI_SKIPPED reason=missing_file path=%s", cfg_path
            )
            return False
        cfg_path.parent.mkdir(parents=True, exist_ok=True)
        cfg_path.write_text(
            f"[chart_capture]\nenabled = {target_val}\n", encoding="utf-8"
        )
        return True

    raw_bytes = cfg_path.read_bytes()
    has_bom = raw_bytes.startswith(b"\xef\xbb\xbf")
    raw_text = raw_bytes.decode("utf-8-sig")
    default_nl = "\r\n" if "\r\n" in raw_text else "\n"

    lines = raw_text.splitlines(keepends=True)
    out_lines = []
    in_chart_capture = False
    found_section = False
    updated_option = False

    for line in lines:
        nl = "\r\n" if line.endswith("\r\n") else ("\n" if line.endswith("\n") else "")
        body = line[: -len(nl)] if nl else line
        sec_match = _INI_SECTION_RE.match(body)
        if sec_match:
            sec_name = sec_match.group(1).strip().lower()
            if in_chart_capture and not updated_option:
                out_lines.append(f"enabled = {target_val}{nl or default_nl}")
                updated_option = True
            in_chart_capture = sec_name == "chart_capture"
            if in_chart_capture:
                found_section = True
            out_lines.append(line)
            continue

        if (
            in_chart_capture
            and "=" in body
            and not body.lstrip().startswith((";", "#"))
        ):
            key_part = body.split("=", 1)[0]
            if key_part.strip().lower() == "enabled":
                if not updated_option:
                    indent = key_part[: len(key_part) - len(key_part.lstrip())]
                    out_lines.append(
                        f"{indent}enabled = {target_val}{nl or default_nl}"
                    )
                    updated_option = True
                continue

        out_lines.append(line)

    if in_chart_capture and not updated_option:
        if out_lines and not out_lines[-1].endswith(("\n", "\r")):
            out_lines[-1] = out_lines[-1] + default_nl
        out_lines.append(f"enabled = {target_val}{default_nl}")
        updated_option = True

    if not found_section:
        if out_lines and not out_lines[-1].endswith(("\n", "\r")):
            out_lines[-1] = out_lines[-1] + default_nl
        if out_lines and out_lines[-1].strip():
            out_lines.append(default_nl)
        out_lines.append(f"[chart_capture]{default_nl}")
        out_lines.append(f"enabled = {target_val}{default_nl}")

    new_text = "".join(out_lines)
    new_bytes = (b"\xef\xbb\xbf" if has_bom else b"") + new_text.encode("utf-8")
    try:
        orig_mode = cfg_path.stat().st_mode & 0o777
    except OSError:
        orig_mode = None
    write_bytes_atomic_or_inplace(
        cfg_path,
        new_bytes,
        temp_prefix=".parms_cc_",
        mode=orig_mode or 0o644,
    )

    logging.info("CHART_CAPTURE_INI_UPDATED path=%s enabled=%s", cfg_path, target_val)
    return True


def write_bytes_atomic_or_inplace(
    cfg_path: Path,
    new_bytes: bytes,
    *,
    temp_prefix: str = ".parms_tmp_",
    mode: int | None = None,
) -> str:
    """Atomically write ``new_bytes`` to ``cfg_path``, falling back to in-place write on bind-mount EBUSY.

    Single-file container bind mounts (e.g. Docker Desktop / Podman on Windows mounting
    ``parms.ini`` into Linux) cannot replace the mountpoint inode via ``os.replace()`` and
    fail with ``errno.EBUSY`` (or ``EROFS``/``EACCES`` if the parent directory is read-only).
    In those cases, overwrite the existing file descriptor in-place so the host file updates
    cleanly without changing its inode/mountpoint.
    """
    cfg_path = Path(cfg_path)
    tmp_path = None
    try:
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                prefix=temp_prefix,
                suffix=".ini",
                dir=str(cfg_path.parent),
                delete=False,
            ) as tmp_file:
                tmp_file.write(new_bytes)
                tmp_file.flush()
                try:
                    os.fsync(tmp_file.fileno())
                except OSError:
                    pass
                tmp_path = Path(tmp_file.name)
            if mode:
                try:
                    os.chmod(tmp_path, mode)
                except OSError:
                    pass
            os.replace(tmp_path, cfg_path)
            return "atomic_replace"
        except OSError as exc:
            if exc.errno not in {errno.EBUSY, errno.EXDEV, errno.EPERM, errno.EACCES, errno.EROFS}:
                raise
            if not cfg_path.is_file():
                raise
            with open(cfg_path, "r+b") as fh:
                fh.seek(0)
                fh.write(new_bytes)
                fh.truncate()
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            return "in_place"
    finally:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


__all__ = [
    "DEFAULT_PROVIDER_PRIORITY",
    "_KNOWN_PROVIDERS",
    "_INI_SECTION_RE",
    "_INI_DECORATIVE_BANNER_RE",
    "_INI_FEATURE_SECTIONS",
    "load_tradier_token",
    "_strip_inline_ini_comment",
    "_strip_trailing_json_comment",
    "_sanitize_ini_orphan_lines",
    "_sanitize_parms_for_json_ini",
    "_parse_ini_text_tolerant",
    "parse_provider_enabled",
    "_strip_ini_value",
    "_ini_str",
    "_ini_bool",
    "_ini_int",
    "_ini_float",
    "_parse_provider_priority",
    "update_chart_capture_ini_file",
    "write_bytes_atomic_or_inplace",
]
