"""Standalone configuration and default path resolution for findthewinners."""

from __future__ import annotations

import configparser
import os
import re
from pathlib import Path

__all__ = [
    "_resolve_default_paths",
    "_strip_ini_value",
    "load_standalone_config",
]


def _strip_ini_value(raw: str) -> str:
    txt = str(raw or "").strip()
    if not txt:
        return ""
    if (txt.startswith('"') and txt.endswith('"')) or (
        txt.startswith("'") and txt.endswith("'")
    ):
        if len(txt) >= 2:
            return txt[1:-1].strip()
    for sep in (" #", " ;", "\t#", "\t;"):
        if sep in txt:
            txt = txt.split(sep, 1)[0].strip()
    return txt


def load_standalone_config(
    ini_path: Path | None, show_input_files: bool = True
) -> dict:
    """Load display timezone and Alpaca/Tastytrade credentials from parms.ini + environment."""
    cfg_out = {
        "ini_path": str(ini_path) if ini_path else None,
        "display_timezone": os.getenv("DISPLAY_TIMEZONE", "PST").strip() or "PST",
        "alpaca_key": os.getenv("ALPACA_API_KEY", "").strip(),
        "alpaca_secret": os.getenv("ALPACA_SECRET_KEY", "").strip(),
        "alpaca_paper": os.getenv("ALPACA_PAPER", "true").strip().lower()
        in {"1", "true", "yes"},
        "option_chain_provider": os.getenv("OPTION_CHAIN_PROVIDER", "").strip().lower(),
        "tastytrade_prod_client_id": os.getenv("TASTYTRADE_PROD_CLIENT_ID", "").strip(),
        "tastytrade_prod_client_secret": os.getenv(
            "TASTYTRADE_PROD_CLIENT_SECRET", ""
        ).strip(),
        "tastytrade_prod_refresh_token": os.getenv(
            "TASTYTRADE_PROD_REFRESH_TOKEN", ""
        ).strip(),
        "tastytrade_prod_base_url": os.getenv(
            "TASTYTRADE_PROD_BASE_URL", "https://api.tastyworks.com"
        )
        .strip()
        .rstrip("/"),
    }

    if ini_path is None or not ini_path.is_file():
        if show_input_files:
            if ini_path is not None:
                print(
                    f"[INPUT ini] {ini_path} (not found; using environment/defaults)",
                    flush=True,
                )
            else:
                print(
                    "[INPUT ini] (none found; using environment/defaults)",
                    flush=True,
                )
        return cfg_out

    if show_input_files:
        print(f"[INPUT ini] {ini_path}", flush=True)
    raw_text = ini_path.read_text(encoding="utf-8-sig", errors="replace")
    parser = configparser.ConfigParser(interpolation=None, strict=False)
    try:
        parser.read_string(raw_text)
    except Exception:
        parser = None

    if parser is not None:
        for sec in ("general", "display", "feature_toggles"):
            if parser.has_option(sec, "timezone"):
                val = _strip_ini_value(parser.get(sec, "timezone", fallback=""))
                if val:
                    cfg_out["display_timezone"] = val
                    break
        if parser.has_option("option_buyer", "paper"):
            raw_paper = _strip_ini_value(
                parser.get("option_buyer", "paper", fallback="true")
            ).lower()
            cfg_out["alpaca_paper"] = raw_paper in {"1", "true", "yes"}

        if parser.has_option("option_trading", "optionchainprovider"):
            val = _strip_ini_value(
                parser.get("option_trading", "optionchainprovider", fallback="")
            ).lower()
            if val in {"alpaca", "tastytrade"}:
                cfg_out["option_chain_provider"] = val
        elif not cfg_out["option_chain_provider"] and parser.has_section(
            "market_signal_providers"
        ):
            tt_raw = _strip_ini_value(
                parser.get(
                    "market_signal_providers", "TASTYTRADE.enabled", fallback="false"
                )
            ).lower()
            alp_raw = _strip_ini_value(
                parser.get(
                    "market_signal_providers", "ALPACA.enabled", fallback="false"
                )
            ).lower()
            if tt_raw in {"1", "true", "yes"} and alp_raw not in {"1", "true", "yes"}:
                cfg_out["option_chain_provider"] = "tastytrade"

        for sec in ("CREDENTIALS", "credentials", "alpaca_api", "alpaca"):
            if parser.has_section(sec):
                for key_opt in ("api_key", "alpaca_key", "key_id"):
                    if not cfg_out["alpaca_key"] and parser.has_option(sec, key_opt):
                        cfg_out["alpaca_key"] = _strip_ini_value(
                            parser.get(sec, key_opt, fallback="")
                        )
                for sec_opt in ("secret_key", "alpaca_secret"):
                    if not cfg_out["alpaca_secret"] and parser.has_option(sec, sec_opt):
                        cfg_out["alpaca_secret"] = _strip_ini_value(
                            parser.get(sec, sec_opt, fallback="")
                        )

        if parser.has_section("tastytrade_api"):
            for opt_name, target_key in (
                ("prod_client_id", "tastytrade_prod_client_id"),
                ("prod_client_secret", "tastytrade_prod_client_secret"),
                ("prod_refresh_token", "tastytrade_prod_refresh_token"),
            ):
                if not cfg_out[target_key] and parser.has_option(
                    "tastytrade_api", opt_name
                ):
                    cfg_out[target_key] = _strip_ini_value(
                        parser.get("tastytrade_api", opt_name, fallback="")
                    )

    # Fallback: scan JSON-style CREDENTIALS block if configparser didn't populate keys
    if not cfg_out["alpaca_key"] or not cfg_out["alpaca_secret"]:
        for key_name, target in (
            ("api_key", "alpaca_key"),
            ("secret_key", "alpaca_secret"),
        ):
            if cfg_out[target]:
                continue
            m = re.search(
                rf'["\']?{key_name}["\']?\s*[:=]\s*["\']([^"\']+)["\']',
                raw_text,
            )
            if m:
                cfg_out[target] = m.group(1).strip()

    return cfg_out


def _resolve_default_paths(
    logs_dir_arg: str | None,
    ini_arg: str | None,
    *,
    script_dir: Path | None = None,
) -> tuple[Path, Path | None]:
    base_dir = (
        script_dir.resolve()
        if script_dir is not None
        else Path(__file__).resolve().parents[2]
    )
    cwd = Path.cwd()

    ini_path = None
    if ini_arg:
        ini_path = Path(ini_arg).expanduser().resolve()
    else:
        for cand in (
            cwd / "lib" / "parms.ini",
            base_dir / "lib" / "parms.ini",
            cwd / "parms.ini",
            base_dir / "parms.ini",
        ):
            if cand.is_file():
                ini_path = cand
                break

    if logs_dir_arg:
        log_root = Path(logs_dir_arg).expanduser().resolve()
    else:
        log_root = (
            (cwd / "logs")
            if (cwd / "logs").exists()
            else (base_dir / "logs")
        )
    return log_root, ini_path
