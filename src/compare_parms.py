#!/usr/bin/env python3
"""Compare two JBOA-RSI parms.ini files with clean formatting.

Ignores full-line and inline comments, blank lines, and API keys / tokens /
passwords / account credentials so operators can safely inspect configuration
differences between instances (e.g., billt vs. jboa) or backups.

Examples:
    python3 compare_parms.py /home/billt/jboa-1/src/lib/parms.ini /home/jboa/lib/parms.ini
    python3 compare_parms.py --dual
    python3 compare_parms.py lib/parms.ini lib/parms.ini.20261129_093000 --section option_buyer
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

# Keep secret detection aligned with lib/multistream/config.py so credentials
# and private keys are never compared or printed.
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

DEFAULT_DUAL_PATH_A = "/home/billt/jboa-1/src/lib/parms.ini"
DEFAULT_DUAL_PATH_B = "/home/jboa/lib/parms.ini"

_SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*(?:[;#].*)?$")


@dataclass(frozen=True)
class ParsedEntry:
    section: str
    key: str
    raw_value: str
    norm_value: str
    line_no: int


@dataclass(frozen=True)
class DiffItem:
    section: str
    key: str
    status: str  # "CHANGED" | "ONLY_IN_A" | "ONLY_IN_B" | "SAME"
    val_a: Optional[str]
    val_b: Optional[str]
    line_a: Optional[int]
    line_b: Optional[int]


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


def _value_contains_secret_json_fields(value: str) -> bool:
    """Return True if a JSON object literal contains secret-like member keys."""
    stripped = (value or "").strip()
    if not stripped.startswith("{"):
        return False
    try:
        parsed = json.loads(stripped)
    except Exception:
        return False
    if not isinstance(parsed, dict):
        return False
    for k in parsed.keys():
        kl = str(k or "").strip().lower()
        if any(tok in kl for tok in SECRET_INI_KEY_SUBSTRINGS) or kl in CREDENTIAL_SECTION_SECRET_KEYS:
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


def normalize_value(value: str, *, raw_mode: bool = False) -> str:
    """Normalize an INI value for comparison (canonical JSON, booleans, whitespace)."""
    cleaned = value.strip()
    if raw_mode or not cleaned:
        return cleaned

    # Canonicalize JSON literals (lists, dicts, quoted strings used by JsonIniParser)
    if cleaned[0] in {'"', "[", "{"}:
        try:
            parsed = json.loads(cleaned)
            return json.dumps(parsed, sort_keys=True, separators=(", ", ": "))
        except Exception:
            pass

    # Normalize standard INI booleans
    lower = cleaned.lower()
    if lower in {"true", "false"}:
        return lower

    return cleaned


def format_display_value(value: Optional[str]) -> str:
    """Format a value for readable table display."""
    if value is None:
        return "<missing>"
    if value == "":
        return "<empty>"
    return value


def parse_parms_ini(
    path: Path, *, raw_mode: bool = False
) -> Tuple[Dict[str, str], Dict[Tuple[str, str], ParsedEntry]]:
    """Parse a parms.ini file, stripping comments while keeping original casing.

    Returns:
        (section_display_map, entries_map)
        where section_display_map maps section_lower -> original section name,
        and entries_map maps (section_lower, key_lower) -> ParsedEntry.
    """
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        raise RuntimeError(f"Unable to read {path}: {exc}") from exc

    sections: Dict[str, str] = {}
    entries: Dict[Tuple[str, str], ParsedEntry] = {}

    current_sec_orig = "DEFAULT"
    current_sec_l = "default"
    last_entry_key: Optional[Tuple[str, str]] = None

    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith(";") or stripped.startswith("#"):
            continue

        sec_match = _SECTION_RE.match(raw_line)
        if sec_match:
            current_sec_orig = sec_match.group(1).strip()
            current_sec_l = current_sec_orig.lower()
            sections.setdefault(current_sec_l, current_sec_orig)
            last_entry_key = None
            continue

        # Handle indented multi-line continuation (standard INI convention)
        if raw_line[0] in {" ", "\t"} and "=" not in raw_line and last_entry_key is not None:
            prev = entries[last_entry_key]
            cont = strip_inline_ini_comment(stripped)
            if cont:
                combined_raw = f"{prev.raw_value} {cont}".strip()
                entries[last_entry_key] = ParsedEntry(
                    section=prev.section,
                    key=prev.key,
                    raw_value=combined_raw,
                    norm_value=normalize_value(combined_raw, raw_mode=raw_mode),
                    line_no=prev.line_no,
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
        sections.setdefault(current_sec_l, current_sec_orig)

        cleaned_val = strip_inline_ini_comment(val_part)
        norm_val = normalize_value(cleaned_val, raw_mode=raw_mode)
        entry_id = (current_sec_l, key_l)
        entries[entry_id] = ParsedEntry(
            section=sections[current_sec_l],
            key=key_orig,
            raw_value=cleaned_val,
            norm_value=norm_val,
            line_no=line_no,
        )
        last_entry_key = entry_id

    return sections, entries


def compare_ini_files(
    path_a: Path,
    path_b: Path,
    *,
    raw_mode: bool = False,
    only_sections: Optional[Set[str]] = None,
    ignore_sections: Optional[Set[str]] = None,
    ignore_keys: Optional[Set[Tuple[str, str]]] = None,
) -> Tuple[List[DiffItem], int, int]:
    """Compare two parsed INI files while excluding comments and secrets.

    Returns (items, total_non_secret_keys, ignored_secret_keys).
    """
    secs_a, entries_a = parse_parms_ini(path_a, raw_mode=raw_mode)
    secs_b, entries_b = parse_parms_ini(path_b, raw_mode=raw_mode)

    ignore_secs_l = {s.strip().lower() for s in (ignore_sections or set()) if s.strip()}
    only_secs_l = {s.strip().lower() for s in (only_sections or set()) if s.strip()}
    ignore_keys_l = {(s.strip().lower(), k.strip().lower()) for s, k in (ignore_keys or set())}

    # Preserve natural section order from file A, then any extra sections from file B
    ordered_sections: List[str] = list(secs_a.keys())
    for sec_l in secs_b.keys():
        if sec_l not in secs_a:
            ordered_sections.append(sec_l)

    items: List[DiffItem] = []
    ignored_secrets = 0
    total_compared = 0

    for sec_l in ordered_sections:
        if only_secs_l and sec_l not in only_secs_l:
            continue
        if sec_l in ignore_secs_l:
            continue

        sec_display = secs_a.get(sec_l) or secs_b.get(sec_l) or sec_l

        # Collect keys in file A order, then any extra keys in file B order
        sec_keys: List[str] = [k for (s, k) in entries_a.keys() if s == sec_l]
        seen_keys = set(sec_keys)
        for s, k in entries_b.keys():
            if s == sec_l and k not in seen_keys:
                sec_keys.append(k)
                seen_keys.add(k)

        for key_l in sec_keys:
            if (sec_l, key_l) in ignore_keys_l:
                continue

            ea = entries_a.get((sec_l, key_l))
            eb = entries_b.get((sec_l, key_l))

            if (
                is_secret_ini_key(sec_l, key_l)
                or (ea is not None and _value_contains_secret_json_fields(ea.raw_value))
                or (eb is not None and _value_contains_secret_json_fields(eb.raw_value))
            ):
                ignored_secrets += 1
                continue

            total_compared += 1
            key_display = ea.key if ea is not None else eb.key  # type: ignore[union-attr]

            if ea is None and eb is not None:
                items.append(
                    DiffItem(
                        section=sec_display,
                        key=key_display,
                        status="ONLY_IN_B",
                        val_a=None,
                        val_b=eb.norm_value,
                        line_a=None,
                        line_b=eb.line_no,
                    )
                )
            elif eb is None and ea is not None:
                items.append(
                    DiffItem(
                        section=sec_display,
                        key=key_display,
                        status="ONLY_IN_A",
                        val_a=ea.norm_value,
                        val_b=None,
                        line_a=ea.line_no,
                        line_b=None,
                    )
                )
            elif ea is not None and eb is not None:
                status = "SAME" if ea.norm_value == eb.norm_value else "CHANGED"
                items.append(
                    DiffItem(
                        section=sec_display,
                        key=key_display,
                        status=status,
                        val_a=ea.norm_value,
                        val_b=eb.norm_value,
                        line_a=ea.line_no,
                        line_b=eb.line_no,
                    )
                )

    return items, total_compared, ignored_secrets


class _Ansi:
    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled

    def wrap(self, text: str, code: str) -> str:
        if not self.enabled:
            return text
        return f"\033[{code}m{text}\033[0m"

    def bold(self, text: str) -> str:
        return self.wrap(text, "1")

    def dim(self, text: str) -> str:
        return self.wrap(text, "2")

    def cyan(self, text: str) -> str:
        return self.wrap(text, "1;36")

    def yellow(self, text: str) -> str:
        return self.wrap(text, "1;33")

    def red(self, text: str) -> str:
        return self.wrap(text, "1;31")

    def green(self, text: str) -> str:
        return self.wrap(text, "1;32")


def _wrap_cell(text: str, width: int) -> List[str]:
    if width <= 4:
        return [text]
    lines = textwrap.wrap(
        text,
        width=width,
        break_long_words=True,
        break_on_hyphens=False,
    )
    return lines if lines else [""]


def render_table(
    path_a: Path,
    path_b: Path,
    items: Sequence[DiffItem],
    *,
    total_compared: int,
    ignored_secrets: int,
    show_same: bool = False,
    use_color: bool = True,
    max_width: Optional[int] = None,
) -> str:
    """Render a clean, grouped, terminal-friendly side-by-side comparison report."""
    ansi = _Ansi(use_color)

    term_width = max_width or shutil.get_terminal_size((120, 40)).columns
    term_width = max(84, min(180, term_width))

    visible = [it for it in items if show_same or it.status != "SAME"]
    changed_cnt = sum(1 for it in items if it.status == "CHANGED")
    only_a_cnt = sum(1 for it in items if it.status == "ONLY_IN_A")
    only_b_cnt = sum(1 for it in items if it.status == "ONLY_IN_B")
    same_cnt = sum(1 for it in items if it.status == "SAME")
    diff_cnt = changed_cnt + only_a_cnt + only_b_cnt

    out: List[str] = []
    rule = "=" * term_width
    thin = "-" * term_width

    out.append(ansi.bold(rule))
    out.append(ansi.bold(" JBOA-RSI parms.ini Comparison (Comments, API Keys & Secrets Ignored)"))
    out.append(ansi.bold(rule))
    out.append(f"  File A : {path_a}")
    out.append(f"  File B : {path_b}")
    out.append(
        f"  Summary: {diff_cnt} difference(s) "
        f"({changed_cnt} changed, {only_a_cnt} only in A, {only_b_cnt} only in B) | "
        f"{same_cnt} identical | {total_compared} compared | "
        f"{ignored_secrets} secret/credential key(s) ignored"
    )
    out.append(thin)

    if not visible:
        out.append("")
        out.append(
            ansi.green(
                "  No non-secret configuration differences found between File A and File B."
            )
        )
        out.append("")
        out.append(ansi.bold(rule))
        return "\n".join(out)

    # Calculate column widths
    status_w = 9
    key_w = max(20, min(34, max(len(it.key) for it in visible) + 1))
    # Layout: "  " + status + " | " + key + " | " + val_a + " | " + val_b
    overhead = 2 + status_w + 3 + key_w + 3 + 3
    val_w = max(18, (term_width - overhead) // 2)

    header_a_lines = _wrap_cell(str(path_a), val_w)
    header_b_lines = _wrap_cell(str(path_b), val_w)
    header_height = max(len(header_a_lines), len(header_b_lines))
    for r in range(header_height):
        st_hdr = "STATUS" if r == 0 else ""
        k_hdr = "PARAMETER" if r == 0 else ""
        a_hdr = header_a_lines[r] if r < len(header_a_lines) else ""
        b_hdr = header_b_lines[r] if r < len(header_b_lines) else ""
        header = (
            f"  {st_hdr:<{status_w}} | {k_hdr:<{key_w}} | "
            f"{a_hdr:<{val_w}} | {b_hdr:<{val_w}}"
        )
        out.append(ansi.bold(header))
    out.append(thin)

    # Group visible items by section in original order
    grouped: Dict[str, List[DiffItem]] = {}
    for it in visible:
        grouped.setdefault(it.section, []).append(it)

    for sec_idx, (section, sec_items) in enumerate(grouped.items()):
        if sec_idx > 0:
            out.append(ansi.dim(thin))
        sec_diff_cnt = sum(1 for it in sec_items if it.status != "SAME")
        out.append(
            ansi.cyan(f"[{section}]")
            + ansi.dim(f"  ({sec_diff_cnt} diff{'s' if sec_diff_cnt != 1 else ''})")
        )

        for it in sec_items:
            if it.status == "CHANGED":
                badge_raw = "~ CHANGED"
                badge = ansi.yellow(f"{badge_raw:<{status_w}}")
            elif it.status == "ONLY_IN_A":
                badge_raw = "- ONLY A"
                badge = ansi.red(f"{badge_raw:<{status_w}}")
            elif it.status == "ONLY_IN_B":
                badge_raw = "+ ONLY B"
                badge = ansi.green(f"{badge_raw:<{status_w}}")
            else:
                badge_raw = "= SAME"
                badge = ansi.dim(f"{badge_raw:<{status_w}}")

            key_lines = _wrap_cell(it.key, key_w)
            va_lines = _wrap_cell(format_display_value(it.val_a), val_w)
            vb_lines = _wrap_cell(format_display_value(it.val_b), val_w)
            row_height = max(len(key_lines), len(va_lines), len(vb_lines))

            for r in range(row_height):
                st_cell = badge if r == 0 else (" " * status_w)
                k_cell = key_lines[r] if r < len(key_lines) else ""
                a_cell = va_lines[r] if r < len(va_lines) else ""
                b_cell = vb_lines[r] if r < len(vb_lines) else ""

                a_fmt = f"{a_cell:<{val_w}}"
                b_fmt = f"{b_cell:<{val_w}}"
                if it.status == "ONLY_IN_A":
                    a_fmt = ansi.red(a_fmt)
                    b_fmt = ansi.dim(b_fmt)
                elif it.status == "ONLY_IN_B":
                    a_fmt = ansi.dim(a_fmt)
                    b_fmt = ansi.green(b_fmt)
                elif it.status == "CHANGED":
                    a_fmt = ansi.yellow(a_fmt)
                    b_fmt = ansi.green(b_fmt)
                else:
                    a_fmt = ansi.dim(a_fmt)
                    b_fmt = ansi.dim(b_fmt)

                out.append(f"  {st_cell} | {k_cell:<{key_w}} | {a_fmt} | {b_fmt}")

    out.append(ansi.bold(rule))
    return "\n".join(out)


def render_json(
    path_a: Path,
    path_b: Path,
    items: Sequence[DiffItem],
    *,
    total_compared: int,
    ignored_secrets: int,
    show_same: bool = False,
) -> str:
    """Render structured JSON comparison output (zero secrets included)."""
    visible = [it for it in items if show_same or it.status != "SAME"]
    payload: Dict[str, Any] = {
        "file_a": str(path_a),
        "file_b": str(path_b),
        "summary": {
            "total_compared": total_compared,
            "ignored_secret_keys": ignored_secrets,
            "differences": sum(1 for it in items if it.status != "SAME"),
            "changed": sum(1 for it in items if it.status == "CHANGED"),
            "only_in_a": sum(1 for it in items if it.status == "ONLY_IN_A"),
            "only_in_b": sum(1 for it in items if it.status == "ONLY_IN_B"),
            "identical": sum(1 for it in items if it.status == "SAME"),
        },
        "items": [
            {
                "section": it.section,
                "key": it.key,
                "status": it.status,
                "value_a": it.val_a,
                "value_b": it.val_b,
                "line_a": it.line_a,
                "line_b": it.line_b,
            }
            for it in visible
        ],
    }
    return json.dumps(payload, indent=2)


def _parse_ignore_keys(raw_specs: Sequence[str]) -> Set[Tuple[str, str]]:
    parsed: Set[Tuple[str, str]] = set()
    for spec in raw_specs:
        cleaned = (spec or "").strip()
        if "." not in cleaned:
            raise ValueError(
                f"Invalid --ignore-key value {spec!r}; expected SECTION.KEY (e.g. dashboard.port)"
            )
        sec, key = cleaned.split(".", 1)
        sec, key = sec.strip(), key.strip()
        if not sec or not key:
            raise ValueError(f"Invalid --ignore-key value {spec!r}; expected SECTION.KEY")
        parsed.add((sec.lower(), key.lower()))
    return parsed


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="compare_parms.py",
        description=(
            "Compare two JBOA-RSI parms.ini files and display differences clearly, "
            "ignoring comments, API keys, tokens, passwords, and account credentials."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent(
            f"""\
            Exit codes:
              0  Files have no non-secret configuration differences
              1  One or more non-secret differences were found
              2  Input or file-reading error

            Examples:
              python3 compare_parms.py {DEFAULT_DUAL_PATH_A} {DEFAULT_DUAL_PATH_B}
              python3 compare_parms.py --dual --ignore-key dashboard.port --ignore-key webhook.port
              python3 compare_parms.py lib/parms.ini lib/parms.ini.bak --section option_buyer --section option_seller
            """
        ),
    )
    parser.add_argument("file_a", nargs="?", help="Path to first parms.ini file (File A)")
    parser.add_argument("file_b", nargs="?", help="Path to second parms.ini file (File B)")
    parser.add_argument(
        "--dual",
        action="store_true",
        help=f"Shortcut to compare Instance 1 ({DEFAULT_DUAL_PATH_A}) vs Instance 2 ({DEFAULT_DUAL_PATH_B})",
    )
    parser.add_argument(
        "--section",
        action="append",
        default=[],
        metavar="NAME",
        help="Only compare the specified section(s) (repeatable, case-insensitive)",
    )
    parser.add_argument(
        "--ignore-section",
        action="append",
        default=[],
        metavar="NAME",
        help="Exclude an entire section from comparison (repeatable, case-insensitive)",
    )
    parser.add_argument(
        "--ignore-key",
        action="append",
        default=[],
        metavar="SECTION.KEY",
        help="Exclude a specific SECTION.KEY from comparison (repeatable, e.g. general.owner)",
    )
    parser.add_argument(
        "--show-same",
        action="store_true",
        help="Also display identical non-secret parameters in the report",
    )
    parser.add_argument(
        "--raw",
        action="store_true",
        help="Compare exact raw values (after stripping comments) without JSON/boolean normalization",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Output comparison results as structured JSON",
    )
    parser.add_argument(
        "--no-color",
        action="store_true",
        help="Disable ANSI color output",
    )
    parser.add_argument(
        "--width",
        type=int,
        default=None,
        help="Override table width in characters (default: auto-detect terminal width)",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.dual:
        raw_a = args.file_a or DEFAULT_DUAL_PATH_A
        raw_b = args.file_b or DEFAULT_DUAL_PATH_B
    else:
        if not args.file_a or not args.file_b:
            parser.print_usage(sys.stderr)
            print(
                "Error: specify two parms.ini file paths, or pass --dual to compare "
                f"{DEFAULT_DUAL_PATH_A} and {DEFAULT_DUAL_PATH_B}.",
                file=sys.stderr,
            )
            return 2
        raw_a, raw_b = args.file_a, args.file_b

    path_a = Path(raw_a).expanduser()
    path_b = Path(raw_b).expanduser()

    for label, p in (("File A", path_a), ("File B", path_b)):
        if not p.is_file():
            print(f"Error: {label} not found or is not a file: {p}", file=sys.stderr)
            return 2

    try:
        ignore_keys = _parse_ignore_keys(args.ignore_key)
        items, total_compared, ignored_secrets = compare_ini_files(
            path_a,
            path_b,
            raw_mode=args.raw,
            only_sections=set(args.section) if args.section else None,
            ignore_sections=set(args.ignore_section) if args.ignore_section else None,
            ignore_keys=ignore_keys,
        )
    except Exception as exc:
        print(f"Error comparing files: {exc}", file=sys.stderr)
        return 2

    if args.as_json:
        print(
            render_json(
                path_a,
                path_b,
                items,
                total_compared=total_compared,
                ignored_secrets=ignored_secrets,
                show_same=args.show_same,
            )
        )
    else:
        use_color = (not args.no_color) and sys.stdout.isatty() and not os.getenv("NO_COLOR")
        print(
            render_table(
                path_a,
                path_b,
                items,
                total_compared=total_compared,
                ignored_secrets=ignored_secrets,
                show_same=args.show_same,
                use_color=use_color,
                max_width=args.width,
            )
        )

    has_diffs = any(it.status != "SAME" for it in items)
    return 1 if has_diffs else 0


if __name__ == "__main__":
    sys.exit(main())
