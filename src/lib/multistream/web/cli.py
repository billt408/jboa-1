"""CLI argument dispatcher, running-engine HTTP control client, and interactive TTY CLI.

Extracted from ``lib/multistream/web/admin_server.py`` with zero changes to
command-line arguments, chart-capture IPC, or TTY interactive commands.
"""

import argparse
import json
import logging
import ssl
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path

from lib.multistream.config import (
    _read_chart_capture_ini_enabled,
    _read_dashboard_password_from_ini,
    _read_dashboard_port_from_ini,
    get_default_parms_ini_path,
    set_cli_ini_path,
    update_chart_capture_ini,
)

__all__ = [
    "_call_running_chart_capture_cli",
    "handle_cli_command",
    "set_cli_runtime",
    "start_tty_cli_thread",
]

_PROVIDER_REGISTRY = {}


def set_cli_runtime(*, provider_registry=None) -> None:
    """Register runtime provider registry for the interactive TTY CLI."""
    global _PROVIDER_REGISTRY
    if provider_registry is not None:
        _PROVIDER_REGISTRY = provider_registry


def _get_provider_registry() -> dict:
    return _PROVIDER_REGISTRY if isinstance(_PROVIDER_REGISTRY, dict) else {}


def _call_running_chart_capture_cli(
    action, port=None, timeout=2.0, ini_path=None
):
    eff_port = (
        int(port)
        if port is not None
        else _read_dashboard_port_from_ini(ini_path=ini_path)
    )
    dash_pwd = _read_dashboard_password_from_ini(ini_path=ini_path)
    last_exc = None
    for scheme in ("http", "https"):
        url = f"{scheme}://127.0.0.1:{eff_port}/cli/chart-capture"
        ctx = ssl._create_unverified_context() if scheme == "https" else None
        try:
            headers = {}
            if dash_pwd:
                headers["X-Dashboard-Password"] = dash_pwd
            if action == "status":
                req = urllib.request.Request(url, headers=headers, method="GET")
            else:
                body = json.dumps({"action": action}).encode("utf-8")
                headers["Content-Type"] = "application/json"
                req = urllib.request.Request(
                    url,
                    data=body,
                    headers=headers,
                    method="POST",
                )
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as exc:
            last_exc = exc
            continue
        except Exception as exc:
            last_exc = exc
            continue
    if last_exc is not None and not isinstance(last_exc, urllib.error.URLError):
        return {"status": "error", "message": str(last_exc)}
    return None


def handle_cli_command(argv=None):
    """Handle CLI commands like `chart-capture start|stop|status` or `--chart-capture ...`.

    Returns an integer exit code if a one-shot CLI command was handled, or None to
    proceed with starting the full async engine.
    """
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if not raw_args:
        return None

    parser = argparse.ArgumentParser(
        prog=Path(sys.argv[0]).name if sys.argv and sys.argv[0] else "multiStreamRSI.py",
        description="Multi-Stream RSI & Price Kinematics Engine",
    )
    parser.add_argument(
        "--chart-capture",
        choices=["start", "stop", "status"],
        help="Start, stop, or inspect the 1-minute PNG chart capture thread (updates lib/parms.ini).",
    )
    parser.add_argument(
        "--ini",
        default=None,
        help="Optional path to parms.ini (defaults to lib/parms.ini next to the script).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Running Admin/CLI HTTP port for live thread signaling (defaults to [dashboard] port in lib/parms.ini or 5001).",
    )
    subparsers = parser.add_subparsers(dest="subcommand")
    cc_parser = subparsers.add_parser(
        "chart-capture",
        help="Manage the 1-minute PNG chart capture thread & lib/parms.ini setting.",
    )
    cc_parser.add_argument("action", choices=["start", "stop", "status"])
    cc_parser.add_argument(
        "--ini", dest="sub_ini", default=None, help="Optional path to parms.ini."
    )
    cc_parser.add_argument("--port", dest="sub_port", type=int, default=None)

    args = parser.parse_args(raw_args)
    ini_path = getattr(args, "sub_ini", None) or args.ini
    if ini_path:
        set_cli_ini_path(ini_path)

    action = (
        args.action
        if getattr(args, "subcommand", None) == "chart-capture"
        else args.chart_capture
    )
    if not action:
        return None

    port = (
        getattr(args, "sub_port", None)
        or args.port
        or _read_dashboard_port_from_ini(ini_path=ini_path)
    )

    if action in {"start", "stop"}:
        target_enabled = action == "start"
        ini_updated = update_chart_capture_ini(target_enabled, ini_path=ini_path)
        live_res = _call_running_chart_capture_cli(action, port=port, ini_path=ini_path)
        out = {
            "status": "ok",
            "action": action,
            "ini_path": str(
                Path(ini_path) if ini_path else get_default_parms_ini_path()
            ),
            "ini_updated": ini_updated,
            "chart_capture_enabled": target_enabled,
            "live_engine_updated": bool(live_res and live_res.get("status") == "ok"),
            "live_response": live_res,
        }
        print(json.dumps(out, indent=2))
        return 0

    ini_enabled = _read_chart_capture_ini_enabled(ini_path=ini_path)
    live_res = _call_running_chart_capture_cli("status", port=port, ini_path=ini_path)
    out = {
        "status": "ok",
        "action": "status",
        "ini_path": str(Path(ini_path) if ini_path else get_default_parms_ini_path()),
        "ini_enabled": ini_enabled,
        "live_engine_running": bool(live_res and live_res.get("status") == "ok"),
        "live_chart_capture": (live_res or {}).get("chart_capture"),
    }
    print(json.dumps(out, indent=2))
    return 0


def start_tty_cli_thread(coordinator, chart_capture, provider_registry=None) -> bool:
    """Start interactive TTY stdin CLI daemon thread when attached to a real terminal."""
    try:
        is_tty = bool(sys.stdin and sys.stdin.isatty())
    except Exception:
        is_tty = False
    if not is_tty:
        return False

    reg = (
        provider_registry
        if isinstance(provider_registry, dict)
        else _get_provider_registry()
    )

    def _tty_cli_reader():
        logging.info(
            "TTY_CLI_READY commands: 'chart-capture start|stop|status', 'status', 'help'"
        )
        while True:
            try:
                line = sys.stdin.readline()
            except Exception:
                break
            if not line:
                break
            cmd = line.strip().lower()
            if not cmd:
                continue
            if cmd in {"chart-capture start", "chart_capture start", "cc start"}:
                res = chart_capture.start_capture(persist_ini=True)
                print(f"[CLI] Chart capture STARTED: {json.dumps(res)}", flush=True)
            elif cmd in {"chart-capture stop", "chart_capture stop", "cc stop"}:
                res = chart_capture.stop_capture(persist_ini=True)
                print(f"[CLI] Chart capture STOPPED: {json.dumps(res)}", flush=True)
            elif cmd in {
                "chart-capture status",
                "chart_capture status",
                "cc status",
            }:
                print(
                    f"[CLI] Chart capture STATUS: {json.dumps(chart_capture.get_status())}",
                    flush=True,
                )
            elif cmd == "status":
                tv_entry = reg.get("TRADINGVIEW", {})
                tv_r = tv_entry.get("router")
                print(
                    json.dumps(
                        {
                            "connected": coordinator.connected,
                            "chart_capture": chart_capture.get_status(),
                            "tradingview": (
                                tv_r.get_stats()
                                if tv_r and hasattr(tv_r, "get_stats")
                                else None
                            ),
                        },
                        indent=2,
                    ),
                    flush=True,
                )
            elif cmd in {"help", "?"}:
                print(
                    "[CLI] Commands: chart-capture start | chart-capture stop | chart-capture status | status",
                    flush=True,
                )
            else:
                print(f"[CLI] Unknown command: {cmd!r} (type 'help')", flush=True)

    threading.Thread(target=_tty_cli_reader, name="TTY-CLI", daemon=True).start()
    return True
