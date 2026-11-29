#!/usr/bin/env python3
"""Create a comment-free, redacted copy (<filename>.redacted) of a JBOA-RSI parms.ini file.

Strips all full-line and inline INI comments and replaces all API keys, tokens,
passwords, SSL keys, account numbers, and JSON credential values with "***" so
the resulting file can be safely shared, archived, or compared.

Examples:
    python3 redact_parms.py /home/billt/jboa-1/src/lib/parms.ini
    python3 redact_parms.py /home/jboa/lib/parms.ini
    python3 redact_parms.py lib/parms.ini -o /tmp/parms_shareable.ini
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import textwrap
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Set, Tuple

# Secret detection rules aligned with lib/multistream/config.py and compare_parms.py
SECRET_INI_KEY_SUBSTRINGS: Tuple[str, ...] = (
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

CREDENTIAL_INI_SECTIONS: frozenset[str] = frozenset(
    {
        "alpaca_api",
        "tradier",
        "twelvedata_api",
        "tastytrade_api",
        "llm_configuration",
        "credentials",
        "dashboard",
        "webhook",
    }
)

CREDENTIAL_SECTION_SECRET_KEYS: frozenset[str] = frozenset(
    {
        "key",
        "api",
        "username",
        "user",
        "email",
        "login",
        "account",
        "acct",
        "secret",
    }
)

REDACTED_MARKER = "***"
_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*(?:[;#].*)?$")


def is_secret_ini_key(section: str, key: str) -> bool:
    """Return True if an INI (section, key) may hold API keys, tokens, or secrets."""
    sec_l = str(section or "").strip().lower()
    key_l = str(key or "").strip().lower()
    if any(tok in key_l for tok in SECRET_INI_KEY_SUBSTRINGS):
        return True
    if sec_l in CREDENTIAL_INI_SECTIONS and key_l in CREDENTIAL_SECTION_SECRET_KEYS:
        return True
    if sec_l in CREDENTIAL_INI_SECTIONS and (
        key_l.endswith("_key") or key_l.endswith("_user") or key_l.endswith("_secret")
    ):
        return True
    return False


def strip_inline_ini_comment(value: str) -> str:
    """Strip inline ';' or '#' comments outside single/double quotes."""
    if not isinstance(value, str):
        return ""
    in_quote: Optional[str] = None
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


def _redact_json_object_if_applicable(
    cleaned_value: str, *, force_all_fields: bool = False
) -> Optional[Tuple[str, bool]]:
    """If cleaned_value is a JSON dict containing secret fields (or force_all_fields),
    return (redacted_json_str, did_redact); otherwise return None."""
    stripped = (cleaned_value or "").strip()
    if not stripped.startswith("{"):
        return None
    try:
        parsed = json.loads(stripped)
    except Exception:
        return None
    if not isinstance(parsed, dict):
        return None

    did_redact = False
    redacted_obj: Dict[str, object] = {}
    for k, v in parsed.items():
        kl = str(k or "").strip().lower()
        is_sec_field = (
            force_all_fields
            or any(tok in kl for tok in SECRET_INI_KEY_SUBSTRINGS)
            or kl in CREDENTIAL_SECTION_SECRET_KEYS
            or kl.endswith("_key")
            or kl.endswith("_secret")
        )
        if is_sec_field:
            redacted_obj[str(k)] = REDACTED_MARKER
            did_redact = True
        else:
            redacted_obj[str(k)] = v

    if not did_redact:
        return None
    return json.dumps(redacted_obj), True


def _format_redacted_scalar(cleaned_value: str) -> str:
    """Return '\"***\"' for JSON-quoted strings or '***' for plain INI values."""
    s = (cleaned_value or "").strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return f'"{REDACTED_MARKER}"'
    return REDACTED_MARKER


def redact_parms_text(
    raw_text: str,
    *,
    extra_redact_keys: Optional[Set[Tuple[str, str]]] = None,
) -> Tuple[str, int, int]:
    """Strip comments and redact API keys/secrets from parms.ini content.

    Returns:
        (redacted_text, kept_keys_count, redacted_keys_count)
    """
    extra_keys_l = {
        (s.strip().lower(), k.strip().lower())
        for s, k in (extra_redact_keys or set())
    }

    # Parse into ordered sections -> ordered (key, cleaned_value) preserving section/key order
    section_order: List[str] = []
    section_display: Dict[str, str] = {}
    section_entries: Dict[str, List[Tuple[str, str, str]]] = {}
    # Each entry: (key_lower, key_orig, cleaned_val)

    current_sec_orig: Optional[str] = None
    current_sec_l: Optional[str] = None

    for raw_line in raw_text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith(";") or stripped.startswith("#"):
            continue

        sec_match = _SECTION_RE.match(raw_line)
        if sec_match:
            sec_orig = sec_match.group(1).strip()
            sec_l = sec_orig.lower()
            current_sec_orig = sec_orig
            current_sec_l = sec_l
            if sec_l not in section_entries:
                section_order.append(sec_l)
                section_display[sec_l] = sec_orig
                section_entries[sec_l] = []
            continue

        # Handle indented multi-line continuation lines
        if (
            raw_line[0] in {" ", "\t"}
            and "=" not in raw_line
            and current_sec_l is not None
            and section_entries.get(current_sec_l)
        ):
            cont = strip_inline_ini_comment(stripped)
            if cont:
                prev_kl, prev_k, prev_v = section_entries[current_sec_l][-1]
                section_entries[current_sec_l][-1] = (
                    prev_kl,
                    prev_k,
                    f"{prev_v} {cont}".strip(),
                )
            continue

        if "=" in raw_line:
            key_part, val_part = raw_line.split("=", 1)
        elif ":" in raw_line:
            key_part, val_part = raw_line.split(":", 1)
        else:
            continue

        key_orig = key_part.strip()
        if not key_orig:
            continue
        key_l = key_orig.lower()
        cleaned_val = strip_inline_ini_comment(val_part)

        if current_sec_l is None:
            current_sec_orig = "DEFAULT"
            current_sec_l = "default"
            if current_sec_l not in section_entries:
                section_order.append(current_sec_l)
                section_display[current_sec_l] = current_sec_orig
                section_entries[current_sec_l] = []

        # Replace duplicate key in-place within the same section (last value wins)
        entries_list = section_entries[current_sec_l]
        replaced = False
        for idx, (existing_kl, _, _) in enumerate(entries_list):
            if existing_kl == key_l:
                entries_list[idx] = (key_l, key_orig, cleaned_val)
                replaced = True
                break
        if not replaced:
            entries_list.append((key_l, key_orig, cleaned_val))

    out_lines: List[str] = []
    kept_keys = 0
    redacted_keys = 0

    for sec_idx, sec_l in enumerate(section_order):
        entries_list = section_entries[sec_l]
        if sec_idx > 0:
            out_lines.append("")
        out_lines.append(f"[{section_display[sec_l]}]")

        for key_l, key_orig, cleaned_val in entries_list:
            kept_keys += 1
            force_redact = is_secret_ini_key(sec_l, key_l) or (
                (sec_l, key_l) in extra_keys_l
            )

            json_redacted = _redact_json_object_if_applicable(
                cleaned_val, force_all_fields=force_redact
            )
            if json_redacted is not None:
                final_val, _ = json_redacted
                redacted_keys += 1
            elif force_redact:
                final_val = _format_redacted_scalar(cleaned_val)
                redacted_keys += 1
            else:
                final_val = cleaned_val

            if final_val != "":
                out_lines.append(f"{key_orig} = {final_val}")
            else:
                out_lines.append(f"{key_orig} =")

    return ("\n".join(out_lines) + "\n") if out_lines else "", kept_keys, redacted_keys


def _parse_extra_keys(raw_specs: Sequence[str]) -> Set[Tuple[str, str]]:
    parsed: Set[Tuple[str, str]] = set()
    for spec in raw_specs:
        cleaned = (spec or "").strip()
        if "." not in cleaned:
            raise ValueError(
                f"Invalid --redact-key value {spec!r}; expected SECTION.KEY (e.g. general.owner)"
            )
        sec, key = cleaned.split(".", 1)
        sec, key = sec.strip(), key.strip()
        if not sec or not key:
            raise ValueError(f"Invalid --redact-key value {spec!r}; expected SECTION.KEY")
        parsed.add((sec.lower(), key.lower()))
    return parsed


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="redact_parms.py",
        description=(
            "Read a parms.ini file, strip all comments, redact API keys and secrets to '***', "
            "and write the result to <filename>.redacted."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent(
            """\
            Examples:
              python3 redact_parms.py /home/billt/jboa-1/src/lib/parms.ini
              python3 redact_parms.py /home/jboa/lib/parms.ini
              python3 redact_parms.py lib/parms.ini --redact-key general.owner
              python3 redact_parms.py lib/parms.ini -o /tmp/shareable_parms.ini
            """
        ),
    )
    parser.add_argument(
        "input_file",
        help="Path to the source parms.ini file",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=None,
        help="Optional custom output path (default: <input_file>.redacted)",
    )
    parser.add_argument(
        "--redact-key",
        action="append",
        default=[],
        metavar="SECTION.KEY",
        help="Additional SECTION.KEY to redact to '***' (repeatable, e.g. general.owner)",
    )
    parser.add_argument(
        "--stdout",
        action="store_true",
        help="Print redacted INI to stdout instead of writing a file",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    in_path = Path(args.input_file).expanduser()
    if not in_path.is_file():
        print(f"Error: input file not found or is not a file: {in_path}", file=sys.stderr)
        return 2

    try:
        extra_keys = _parse_extra_keys(args.redact_key)
        raw_text = in_path.read_text(encoding="utf-8", errors="replace")
        redacted_text, kept_keys, redacted_keys = redact_parms_text(
            raw_text, extra_redact_keys=extra_keys
        )
    except Exception as exc:
        print(f"Error redacting {in_path}: {exc}", file=sys.stderr)
        return 2

    if args.stdout:
        sys.stdout.write(redacted_text)
        return 0

    out_path = (
        Path(args.output).expanduser()
        if args.output
        else Path(f"{in_path}.redacted")
    )
    try:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(redacted_text, encoding="utf-8")
    except OSError as exc:
        print(f"Error writing {out_path}: {exc}", file=sys.stderr)
        return 2

    print(
        f"Wrote redacted INI: {out_path} "
        f"({kept_keys} parameter(s) kept, {redacted_keys} secret/API key(s) redacted to '***', comments stripped)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
