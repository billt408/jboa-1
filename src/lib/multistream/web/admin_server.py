"""Operational Flask dashboard, adaptive HTTPS/TLS server, and CLI chart-capture control.

Extracted from multiStreamRSI.py (Step 9 — Analytics & Web Server).
All mutable INI/env settings are read dynamically through ``lib.multistream.config``.
"""

import argparse
import asyncio
import base64
import errno
import hashlib
import hmac
import ipaddress
import json
import logging
import math
import os
import re
import secrets
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

from lib.multistream import config as _cfg
from lib.multistream.analytics import (
    _parse_option_log_bound_epoch,
    analyze_buy_side,
    analyze_day_ratchet,
    analyze_day_trades,
    analyze_findbest_contract,
    analyze_option_chain_strikes,
    build_kinematics_snapshot_data,
    build_symbol_kinematics_history,
    display_today_start_epoch,
    read_latest_buy_decisions_by_symbol,
    read_option_analysis_logs,
    read_option_trade_log_details,
)
from lib.multistream.config import (
    _PARMS_SNAPSHOT_ID_RE,
    _get_app_base_dir,
    _list_parms_snapshots,
    _load_parms_snapshot_by_id,
    _provider_priority_order,
    _read_chart_capture_ini_enabled,
    _read_dashboard_password_from_ini,
    _read_dashboard_port_from_ini,
    get_default_parms_ini_path,
    set_cli_ini_path,
    update_chart_capture_ini,
)
from lib.multistream.indicators import classify_kinematic_regime
from lib.multistream.parms_watcher import (
    ParmsValidationError,
    read_redacted_parms_ini,
    save_parms_ini_with_secret_preservation,
)
from lib.multistream.time_utils import (
    MARKET_TZ,
    MINUTE,
    UTC,
    display_tz_abbr,
    extended_session,
    regular_session,
    session_bounds,
)

from lib.multistream.web.cli import (
    _call_running_chart_capture_cli,
    handle_cli_command,
    set_cli_runtime,
    start_tty_cli_thread,
)
from lib.multistream.web.tls_auth import (
    AdminTlsAuthMixin,
    get_lan_ip,
)

__all__ = [
    "AdminCliProvider",
    "AdminTlsAuthMixin",
    "DASHBOARD_HTML_TEMPLATE",
    "LOGIN_HTML_TEMPLATE",
    "_DOCS_MAX_FILE_BYTES",
    "_DOCS_PREFERRED_ORDER",
    "_INSTANCE_OWNER_THEMES",
    "_build_instance_owner_template_vars",
    "_call_running_chart_capture_cli",
    "_resolve_docs_catalog",
    "get_lan_ip",
    "handle_cli_command",
    "set_web_runtime",
    "start_tty_cli_thread",
]

_RUN_ID = "unknown"
_PROVIDER_REGISTRY = {}
_RUN_PROVIDER_ISOLATED = None
_REQUEST_RESTART_FN = None


def set_web_runtime(
    *,
    run_id=None,
    provider_registry=None,
    run_provider_isolated_fn=None,
    request_restart_fn=None,
) -> None:
    """Register runtime hooks from multiStreamRSI.py into the admin web server."""
    global _RUN_ID, _PROVIDER_REGISTRY, _RUN_PROVIDER_ISOLATED, _REQUEST_RESTART_FN
    if run_id is not None:
        _RUN_ID = str(run_id)
    if provider_registry is not None:
        _PROVIDER_REGISTRY = provider_registry
        set_cli_runtime(provider_registry=provider_registry)
    if run_provider_isolated_fn is not None:
        _RUN_PROVIDER_ISOLATED = run_provider_isolated_fn
    if request_restart_fn is not None:
        _REQUEST_RESTART_FN = request_restart_fn


def _get_run_id() -> str:
    return _RUN_ID


def _sanitize_json_payload(value):
    """Recursively replace non-finite floats with None so jsonify never emits NaN/Infinity."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _sanitize_json_payload(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_json_payload(v) for v in value]
    return value


def _get_provider_registry() -> dict:
    return _PROVIDER_REGISTRY if isinstance(_PROVIDER_REGISTRY, dict) else {}


def _run_provider_isolated(router, coordinator):
    if callable(_RUN_PROVIDER_ISOLATED):
        return _RUN_PROVIDER_ISOLATED(router, coordinator)
    raise RuntimeError("run_provider_isolated runtime hook has not been registered")


def _request_graceful_restart(reason: str = "dashboard_restart") -> tuple[bool, str]:
    if callable(_REQUEST_RESTART_FN):
        ok = bool(_REQUEST_RESTART_FN(reason=reason))
        return ok, ("Graceful restart initiated." if ok else "Graceful restart already in progress or unavailable.")
    return False, "Graceful restart hook is not available in this runtime."


_INSTANCE_OWNER_THEMES = (
    {
        "stripe": "from-blue-500 via-sky-400 to-indigo-500",
        "header_badge": "bg-blue-500/15 text-blue-200 border-blue-400/40 shadow-sm shadow-blue-500/10",
        "panel_chip": "bg-blue-500/10 text-blue-300 border-blue-500/30",
        "dot": "bg-blue-400",
    },
    {
        "stripe": "from-amber-500 via-yellow-400 to-orange-500",
        "header_badge": "bg-amber-500/15 text-amber-200 border-amber-400/40 shadow-sm shadow-amber-500/10",
        "panel_chip": "bg-amber-500/10 text-amber-300 border-amber-500/30",
        "dot": "bg-amber-400",
    },
    {
        "stripe": "from-emerald-500 via-teal-400 to-emerald-600",
        "header_badge": "bg-emerald-500/15 text-emerald-200 border-emerald-400/40 shadow-sm shadow-emerald-500/10",
        "panel_chip": "bg-emerald-500/10 text-emerald-300 border-emerald-500/30",
        "dot": "bg-emerald-400",
    },
    {
        "stripe": "from-fuchsia-500 via-purple-400 to-indigo-500",
        "header_badge": "bg-fuchsia-500/15 text-fuchsia-200 border-fuchsia-400/40 shadow-sm shadow-fuchsia-500/10",
        "panel_chip": "bg-fuchsia-500/10 text-fuchsia-300 border-fuchsia-500/30",
        "dot": "bg-fuchsia-400",
    },
    {
        "stripe": "from-violet-500 via-indigo-400 to-blue-500",
        "header_badge": "bg-violet-500/15 text-violet-200 border-violet-400/40 shadow-sm shadow-violet-500/10",
        "panel_chip": "bg-violet-500/10 text-violet-300 border-violet-500/30",
        "dot": "bg-violet-400",
    },
    {
        "stripe": "from-sky-500 via-blue-400 to-indigo-500",
        "header_badge": "bg-sky-500/15 text-sky-200 border-sky-400/40 shadow-sm shadow-sky-500/10",
        "panel_chip": "bg-sky-500/10 text-sky-300 border-sky-500/30",
        "dot": "bg-sky-400",
    },
)


def _build_instance_owner_template_vars(owner, transaction_provider=""):
    """Build HTML-escaped, color-accented '<owner> - <transactionprovider>' UI fragments."""
    import html as _html

    clean_owner = str(owner or "").strip()
    clean_provider = str(transaction_provider or "").strip()
    parts = [p for p in (clean_owner, clean_provider) if p]
    if not parts:
        return {
            "__INSTANCE_OWNER_TITLE_PREFIX__": "",
            "__INSTANCE_OWNER_STRIPE_HTML__": "",
            "__INSTANCE_OWNER_HEADER_BADGE_HTML__": "",
            "__INSTANCE_OWNER_LOGIN_BADGE_HTML__": "",
            "__INSTANCE_OWNER_PANEL_TAG_HTML__": "",
        }
    label = " - ".join(parts)
    escaped = _html.escape(label, quote=True)
    digest = hashlib.sha256(label.lower().encode("utf-8")).digest()
    theme = _INSTANCE_OWNER_THEMES[digest[0] % len(_INSTANCE_OWNER_THEMES)]
    stripe_html = f'<div class="h-1 w-full bg-gradient-to-r {theme["stripe"]}"></div>'
    header_badge_html = (
        f'<span id="instanceOwnerHeaderBadge" '
        f'class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-md text-[11px] font-semibold border {theme["header_badge"]}" '
        f'title="Instance owner ([general] owner) &amp; transaction provider ([option_trading] transactionprovider)">'
        f'<span class="w-1.5 h-1.5 rounded-full {theme["dot"]} shrink-0"></span>'
        f'<span class="mono font-bold">{escaped}</span>'
        f"</span>"
    )
    login_badge_html = (
        f'<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[10px] font-semibold border {theme["header_badge"]} shrink-0" '
        f'title="Instance owner &amp; transaction provider">'
        f'<span class="w-1.5 h-1.5 rounded-full {theme["dot"]}"></span>'
        f'<span class="mono font-bold">{escaped}</span>'
        f"</span>"
    )
    panel_tag_html = (
        f'<span class="inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold tracking-wide cursor-default select-none whitespace-nowrap shrink-0" '
        f'title="Startup config ([general] owner &amp; [option_trading] transactionprovider — fixed until restart)">'
        f'{escaped}'
        f"</span>"
    )
    return {
        "__INSTANCE_OWNER_TITLE_PREFIX__": f"[{escaped}] ",
        "__INSTANCE_OWNER_STRIPE_HTML__": stripe_html,
        "__INSTANCE_OWNER_HEADER_BADGE_HTML__": header_badge_html,
        "__INSTANCE_OWNER_LOGIN_BADGE_HTML__": login_badge_html,
        "__INSTANCE_OWNER_PANEL_TAG_HTML__": panel_tag_html,
    }


from lib.multistream.templates import (
    load_static_asset as _load_static_asset,
    load_template as _load_html_template,
)

LOGIN_HTML_TEMPLATE = _load_html_template("login.html", base_dir=_get_app_base_dir())
DASHBOARD_HTML_TEMPLATE = _load_html_template("dashboard.html", base_dir=_get_app_base_dir())


# DASHBOARD_HOST / DASHBOARD_PORT live in lib/multistream/config.py
# get_lan_ip is imported from lib/multistream/web/tls_auth.py


_DOCS_PREFERRED_ORDER = (
    "README.md",
    "docs/CHANGELOG.md",
    "docs/TRADING_ALGORITHMS_AND_RISK.md",
    "docs/OPTION_BUYER_GUIDE.md",
    "docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md",
    "docs/FRONTEND_DASHBOARD.md",
    "docs/UI_STYLE_GUIDE.md",
    "docs/DEPLOYMENT_AND_OPERATIONS.md",
    "docs/CONFIGURATION_AND_API_REFERENCE.md",
)
_DOCS_MAX_FILE_BYTES = 2 * 1024 * 1024


def _resolve_docs_catalog():
    """Discover allowlisted Markdown documentation files (README.md and docs/*.md,
    including docs/CHANGELOG.md) using strict root-directory path confinement."""
    candidates = []
    env_dir = os.getenv("DOCS_DIR", "").strip()
    if env_dir:
        candidates.append(Path(env_dir).expanduser())
    base_dir = _get_app_base_dir()
    candidates.append(base_dir)
    if base_dir.parent != base_dir:
        candidates.append(base_dir.parent)

    checked_paths = []
    chosen_root = None
    discovered = {}

    def _scan_root(root_dir, include_direct_md=False):
        found = {}
        try:
            root_resolved = root_dir.resolve()
        except Exception:
            return None, found
        if not root_resolved.is_dir():
            return root_resolved, found
        root_prefix = str(root_resolved) + os.sep

        # 1) Top-level README.md
        readme_p = root_resolved / "README.md"
        try:
            if readme_p.is_file():
                r_res = readme_p.resolve()
                if str(r_res).startswith(root_prefix) and r_res.suffix.lower() == ".md":
                    found["README.md"] = r_res
        except Exception:
            pass

        # 2) docs/*.md
        docs_sub = root_resolved / "docs"
        try:
            if docs_sub.is_dir():
                sub_res = docs_sub.resolve()
                sub_prefix = str(sub_res) + os.sep
                if str(sub_res).startswith(root_prefix):
                    for child in sorted(sub_res.iterdir(), key=lambda p: p.name.lower()):
                        if (
                            child.name.startswith(".")
                            or not child.is_file()
                            or child.suffix.lower() != ".md"
                        ):
                            continue
                        c_res = child.resolve()
                        if str(c_res).startswith(sub_prefix):
                            found[f"docs/{child.name}"] = c_res
        except Exception:
            pass

        # 3) If DOCS_DIR points directly to a folder of .md files, include them safely
        if include_direct_md and not found:
            try:
                for child in sorted(root_resolved.iterdir(), key=lambda p: p.name.lower()):
                    if (
                        child.name.startswith(".")
                        or not child.is_file()
                        or child.suffix.lower() != ".md"
                    ):
                        continue
                    c_res = child.resolve()
                    if str(c_res).startswith(root_prefix):
                        found[child.name] = c_res
            except Exception:
                pass
        return root_resolved, found

    for idx_c, cand in enumerate(candidates):
        r_res, found = _scan_root(cand, include_direct_md=bool(env_dir and idx_c == 0))
        if r_res is not None:
            checked_paths.append(str(r_res))
        if found:
            chosen_root = r_res
            discovered = found
            break

    if chosen_root is None:
        chosen_root = base_dir.resolve() if base_dir.exists() else base_dir

    order_index = {doc_id: idx for idx, doc_id in enumerate(_DOCS_PREFERRED_ORDER)}
    sorted_ids = sorted(
        discovered.keys(),
        key=lambda k: (order_index.get(k, 999), k.lower()),
    )

    items = []
    by_id = {}
    for doc_id in sorted_ids:
        fpath = discovered[doc_id]
        try:
            st = fpath.stat()
            if st.st_size > _DOCS_MAX_FILE_BYTES:
                continue
            title = fpath.stem.replace("_", " ").title()
            with fpath.open("r", encoding="utf-8", errors="replace") as fh:
                for _ in range(25):
                    ln = fh.readline()
                    if not ln:
                        break
                    s_ln = ln.strip()
                    if s_ln.startswith("# "):
                        title = s_ln[2:].strip()
                        break
            meta = {
                "id": doc_id,
                "filename": fpath.name,
                "title": title,
                "size_bytes": int(st.st_size),
                "modified_utc": datetime.fromtimestamp(st.st_mtime, tz=UTC).isoformat(),
            }
            items.append(meta)
            by_id[doc_id] = (fpath, meta)
        except Exception as exc:
            logging.warning("DOCS_CATALOG_SKIP file=%s detail=%s", doc_id, exc)

    return {
        "docs_root": str(chosen_root),
        "search_paths": checked_paths,
        "items": items,
        "by_id": by_id,
    }


class AdminCliProvider(AdminTlsAuthMixin):
    def __init__(self, coordinator, host=None, port=None):
        import threading
        from collections import defaultdict

        self.coordinator = coordinator
        self.host = host or _cfg.DASHBOARD_HOST
        self.port = int(port or _cfg.DASHBOARD_PORT)
        self._auth_cookie_name = f"{self._AUTH_COOKIE_NAME}_{self.port}"
        self.loop = asyncio.get_running_loop()
        self.stop = threading.Event()
        self.server = None
        self.thread = None
        self._auth_signing_key = secrets.token_bytes(32)
        self._auth_lock = threading.Lock()
        self._auth_failures = defaultdict(list)
        self._active_sessions = {}
        self._live_auth_enabled = bool(_cfg.DASHBOARD_AUTH_ENABLED)
        self._live_auth_password = str(_cfg.DASHBOARD_PASSWORD or "")
        self._live_auth_fingerprint = self._compute_password_fingerprint(
            self._live_auth_password
        )
        self._live_auth_cache = None
        self.app = self.create_app()

    def create_app(self):
        from flask import Flask, request, jsonify, redirect, make_response

        app = Flask("admin_cli_interface", static_folder=None)
        app.config["MAX_CONTENT_LENGTH"] = 262144

        def _verify_same_origin_mutation_request(req):
            expected_host = (
                (req.headers.get("X-Forwarded-Host") or req.headers.get("Host") or "")
                .split(",")[0]
                .strip()
                .lower()
            )
            origin_hdr = (req.headers.get("Origin") or "").strip()
            xhr_hdr = (req.headers.get("X-Requested-With") or "").strip()
            if origin_hdr:
                try:
                    parsed_origin = urllib.parse.urlparse(origin_hdr)
                    origin_host = (parsed_origin.netloc or "").strip().lower()
                except Exception:
                    origin_host = ""
                if not expected_host or origin_host != expected_host:
                    return (
                        jsonify(status="error", message="Cross-origin mutation request blocked."),
                        403,
                    )
            elif not xhr_hdr:
                return (
                    jsonify(status="error", message="Missing same-origin verification header."),
                    403,
                )
            return None

        @app.errorhandler(413)
        def payload_too_large(_err):
            return (
                jsonify(
                    status="error",
                    message="Request payload exceeds maximum allowed size (256 KB).",
                ),
                413,
            )

        def _render_login_html(
            next_url="/", error_msg="", notice_msg="", status_code=200
        ):
            import html as _html

            safe_next = self._safe_next_url(next_url)
            err_cls = "" if error_msg else "hidden"
            notice_cls = "" if notice_msg else "hidden"
            owner_vars = _build_instance_owner_template_vars(
                _cfg.INSTANCE_OWNER, _cfg.OPTION_TRANSACTION_PROVIDER
            )
            page = (
                LOGIN_HTML_TEMPLATE.replace("__RUN_ID__", _html.escape(str(_get_run_id())))
                .replace("__APP_VERSION__", _html.escape(str(_cfg.APP_VERSION)))
                .replace("__DISPLAY_TZ_LABEL__", _html.escape(str(display_tz_abbr())))
                .replace("__NEXT_URL__", _html.escape(safe_next, quote=True))
                .replace("__NOTICE_CLASS__", notice_cls)
                .replace("__INITIAL_NOTICE__", _html.escape(str(notice_msg or "")))
                .replace("__ERROR_CLASS__", err_cls)
                .replace("__INITIAL_ERROR__", _html.escape(str(error_msg or "")))
            )
            for _k, _v in owner_vars.items():
                page = page.replace(_k, _v)
            resp = make_response(page, status_code)
            resp.headers["Content-Type"] = "text/html; charset=utf-8"
            resp.headers["Cache-Control"] = (
                "no-store, no-cache, must-revalidate, max-age=0"
            )
            return resp

        @app.before_request
        def _enforce_dashboard_auth():
            if not self._is_auth_active():
                return None
            if request.path in {"/login", "/auth/login", "/auth/logout"}:
                return None
            if request.path == "/favicon.ico":
                return "", 204
            touch = self._request_counts_as_user_activity(request)
            ok, reason = self._authenticate_request_detail(
                request, touch_activity=touch
            )
            if ok:
                return None
            if (
                request.path.startswith("/api/")
                or request.path.startswith("/cli/")
                or request.path.startswith("/static/")
                or request.path == "/auth/heartbeat"
            ):
                resp = make_response(
                    jsonify(
                        status="error",
                        auth_required=True,
                        reason=reason or "auth_required",
                        message=(
                            "Session closed due to inactivity."
                            if reason == "inactivity_timeout"
                            else (
                                "Dashboard password changed in parms.ini. Please sign in with the new password."
                                if reason == "password_changed"
                                else "Authentication required"
                            )
                        ),
                    ),
                    401,
                )
                # Do NOT call resp.delete_cookie() on 401 API/CLI responses: concurrent or
                # stale background-tab polls would otherwise emit Set-Cookie Max-Age=0 and
                # wipe a freshly issued valid session cookie after login/restart.
                resp.headers["Cache-Control"] = "no-store"
                resp.headers["X-Content-Type-Options"] = "nosniff"
                return resp
            raw_next = request.full_path.rstrip("?")
            safe_next = self._safe_next_url(raw_next)
            params = []
            if reason == "inactivity_timeout":
                params.append("reason=idle")
            elif reason == "password_changed":
                params.append("reason=password_changed")
            if safe_next != "/":
                params.append(f"next={urllib.parse.quote(safe_next, safe='/')}")
            target = f"/login?{'&'.join(params)}" if params else "/login"
            resp = make_response(redirect(target, code=302))
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.get("/login")
        def login_page():
            safe_next = self._safe_next_url(request.args.get("next", "/"))
            if not self._is_auth_active(force_reload=True) or self._is_request_authenticated(
                request, touch_activity=False
            ):
                return redirect(safe_next, code=302)
            notice_msg = ""
            login_reason = str(request.args.get("reason") or "").strip().lower()
            if login_reason == "idle":
                mins = int(_cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)
                if mins > 0:
                    notice_msg = f"Session closed after {mins} minute{'s' if mins != 1 else ''} of inactivity. Enter your password to continue."
                else:
                    notice_msg = "Session closed due to inactivity. Enter your password to continue."
            elif login_reason == "password_changed":
                notice_msg = "Dashboard password changed in parms.ini. Enter the new password to continue."
            return _render_login_html(next_url=safe_next, notice_msg=notice_msg)

        @app.post("/auth/login")
        def auth_login():
            wants_json = (
                request.is_json
                or "application/json" in (request.headers.get("Accept") or "").lower()
            )
            payload = request.get_json(silent=True) if request.is_json else None
            if isinstance(payload, dict):
                candidate = str(payload.get("password") or "")
                raw_next = payload.get("next") or request.args.get("next") or "/"
            else:
                candidate = str(request.form.get("password") or "")
                raw_next = request.form.get("next") or request.args.get("next") or "/"
            safe_next = self._safe_next_url(raw_next)

            if not self._is_auth_active(force_reload=True):
                if wants_json:
                    return jsonify(status="ok", redirect=safe_next), 200
                return redirect(safe_next, code=302)

            rate_key = self._client_rate_key(request)
            allowed, retry_after = self._check_auth_rate_limit(rate_key)
            if not allowed:
                msg = f"Too many failed attempts. Try again in {retry_after}s."
                if wants_json:
                    return jsonify(status="error", message=msg), 429
                return _render_login_html(
                    next_url=safe_next, error_msg=msg, status_code=429
                )

            if not self._verify_password(candidate, force_reload=True):
                self._record_auth_failure(rate_key)
                logging.warning("DASHBOARD_AUTH_FAILED client=%s", rate_key)
                msg = "Invalid password. Check [dashboard] password in parms.ini."
                if wants_json:
                    return jsonify(status="error", message=msg), 401
                return _render_login_html(
                    next_url=safe_next, error_msg=msg, status_code=401
                )

            self._clear_auth_failures(rate_key)
            logging.info("DASHBOARD_AUTH_SUCCESS client=%s", rate_key)
            token = self._issue_auth_token()
            ttl_seconds = max(3600, int(_cfg.DASHBOARD_SESSION_TTL_HOURS or 24) * 3600)
            is_https = bool(
                request.is_secure
                or request.headers.get("X-Forwarded-Proto", "").strip().lower()
                == "https"
            )
            if wants_json:
                resp = make_response(jsonify(status="ok", redirect=safe_next), 200)
            else:
                resp = make_response(redirect(safe_next, code=302))
            resp.set_cookie(
                self._auth_cookie_name,
                token,
                max_age=ttl_seconds,
                httponly=True,
                samesite="Lax",
                secure=is_https,
                path="/",
            )
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.post("/auth/heartbeat")
        def auth_heartbeat():
            resp = make_response(
                jsonify(
                    status="ok",
                    inactivity_timeout_minutes=int(
                        _cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0
                    ),
                ),
                200,
            )
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.route("/auth/logout", methods=["GET", "POST"])
        def auth_logout():
            self._revoke_auth_token(request.cookies.get(self._auth_cookie_name))
            wants_json = (
                request.method == "POST"
                or "application/json" in (request.headers.get("Accept") or "").lower()
            )
            if wants_json:
                resp = make_response(jsonify(status="ok", redirect="/login"), 200)
            else:
                resp = make_response(redirect("/login", code=302))
            resp.delete_cookie(self._auth_cookie_name, path="/")
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.route("/", methods=["GET"])
        @app.route("/dashboard", methods=["GET"])
        @app.route("/kinematics", methods=["GET"])
        def index():
            owner_vars = _build_instance_owner_template_vars(
                _cfg.INSTANCE_OWNER, _cfg.OPTION_TRANSACTION_PROVIDER
            )
            html = (
                DASHBOARD_HTML_TEMPLATE.replace("__RUN_ID__", _get_run_id())
                .replace("__APP_VERSION__", _cfg.APP_VERSION)
                .replace("__DISPLAY_TZ_LABEL__", display_tz_abbr())
                .replace("__DISPLAY_TZ_IANA__", _cfg.DISPLAY_TZ_IANA)
                .replace(
                    "__DASHBOARD_AUTH_ENABLED__",
                    "true" if self._is_auth_active() else "false",
                )
                .replace(
                    "__DASHBOARD_INACTIVITY_MINUTES__",
                    str(int(_cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)),
                )
                .replace(
                    "__STRIKE_ANALYZER_ENABLED__",
                    "true" if _cfg.STRIKE_ANALYZER_ENABLED else "false",
                )
                .replace(
                    "__FINDBEST_ENABLED__",
                    "true" if _cfg.FINDBEST_ENABLED else "false",
                )
                .replace(
                    "__ANALYZE_DAY_ENABLED__",
                    "true" if _cfg.ANALYZE_DAY_ENABLED else "false",
                )
                .replace(
                    "__HIDE_LEGACY_MAIN_PNL__",
                    "true" if _cfg.HIDE_LEGACY_MAIN_PNL else "false",
                )
                .replace(
                    "__RSI_30D_ENABLED__",
                    "true" if _cfg.RSI_30D_ENABLED else "false",
                )
                .replace(
                    "__RSI_30D_MIN__",
                    f"{float(_cfg.RSI_30D_MIN):.1f}",
                )
                .replace(
                    "__NASDAQ_MUST_BE_POSITIVE__",
                    "true" if _cfg.NASDAQ_MUST_BE_POSITIVE else "false",
                )
                .replace(
                    "__NASDAQ_MUST_BE_ABOVE_OPEN__",
                    "true" if _cfg.NASDAQ_MUST_BE_ABOVE_OPEN else "false",
                )
                .replace(
                    "__NASDAQ_SYMBOL__",
                    str(_cfg.NASDAQ_SYMBOL or "QQQ"),
                )
                .replace(
                    "__OPTION_BUY_RSI_LOW__",
                    f"{float(_cfg.OPTION_CHAIN_RSI_LOW):.2f}",
                )
                .replace(
                    "__SQQQ_BUYER_ENABLED__",
                    "true" if getattr(_cfg, "SQQQ_BUY_ENABLED", False) else "false",
                )
                .replace(
                    "__SQQQ_BUYER_TRACKING_SYMBOL__",
                    str(getattr(_cfg, "SQQQ_BUY_TRACKING_SYMBOL", "QQQ") or "QQQ"),
                )
                .replace(
                    "__SQQQ_BUYER_PURCHASE_SYMBOL__",
                    str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ"),
                )
            )
            for _k, _v in owner_vars.items():
                html = html.replace(_k, _v)
            headers = {"Content-Type": "text/html; charset=utf-8"}
            if self._is_auth_active():
                headers["Cache-Control"] = "no-store"
            return html, 200, headers

        @app.get("/static/<path:filename>")
        def serve_dashboard_static(filename):
            try:
                content, content_type = _load_static_asset(
                    filename, base_dir=_get_app_base_dir()
                )
            except (ValueError, FileNotFoundError):
                return (
                    "",
                    404,
                    {
                        "Cache-Control": "no-store",
                        "X-Content-Type-Options": "nosniff",
                    },
                )
            except Exception as exc:
                logging.error("DASHBOARD_STATIC_SERVE_ERR file=%r err=%s", filename, exc)
                return (
                    "",
                    500,
                    {
                        "Cache-Control": "no-store",
                        "X-Content-Type-Options": "nosniff",
                    },
                )
            headers = {
                "Content-Type": content_type,
                "X-Content-Type-Options": "nosniff",
                "Cache-Control": (
                    "private, no-cache" if self._is_auth_active() else "no-cache"
                ),
            }
            return content, 200, headers

        def _safe_cand_float(val):
            if val is None or isinstance(val, bool):
                return None
            try:
                f = float(val)
                return f if math.isfinite(f) else None
            except (TypeError, ValueError):
                return None

        def _pick_buy_router_for_symbol(sym: str):
            reg = _get_provider_registry()
            ob_router = (reg.get("OPTION_BUYER") or {}).get("router")
            sq_router = (reg.get("SQQQ_BUYER") or {}).get("router")
            sq_sym = (
                str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                .strip()
                .upper()
            )
            if (
                bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False))
                and sq_sym
                and str(sym or "").strip().upper() == sq_sym
            ):
                return sq_router or ob_router
            return ob_router or sq_router

        def _read_merged_latest_buy_decisions(cand_syms=None, start_epoch=None):
            today_start_ep = display_today_start_epoch()
            today_start_ms = int(round(today_start_ep * 1000.0))
            eff_start_ep = today_start_ep
            if start_epoch is not None:
                try:
                    se = float(start_epoch)
                    if math.isfinite(se) and se > 0.0:
                        eff_start_ep = min(se, today_start_ep)
                except (TypeError, ValueError):
                    eff_start_ep = today_start_ep

            sqqq_enabled = bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False))
            sqqq_pur_sym = (
                str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                .strip()
                .upper()
                or "SQQQ"
            )

            payload = {
                "provider": str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().upper() or "ALPACA",
                "start_epoch": eff_start_ep,
                "today_start_ms": today_start_ms,
                "buyer_log_files": [],
                "entries": {},
            }
            try:
                disk_res = read_latest_buy_decisions_by_symbol(
                    symbols=cand_syms,
                    start_epoch=eff_start_ep,
                )
                if isinstance(disk_res, dict):
                    payload.update(disk_res)
                    disk_entries = dict(disk_res.get("entries") or {})
                    if sqqq_enabled and sqqq_pur_sym and sqqq_pur_sym in disk_entries:
                        rec_src = str(
                            (disk_entries.get(sqqq_pur_sym) or {}).get("buyer_source") or ""
                        ).strip().upper()
                        if rec_src != "SQQQ_BUYER":
                            disk_entries.pop(sqqq_pur_sym, None)
                    payload["entries"] = disk_entries
            except Exception as disk_exc:
                logging.warning("CANDIDATE_BUY_LOG_DISK_READ_ERR err=%s", disk_exc)

            try:
                reg = _get_provider_registry()
                merged = dict(payload.get("entries") or {})
                for router_key in ("OPTION_BUYER", "SQQQ_BUYER"):
                    ob = (reg.get(router_key) or {}).get("router")
                    if ob is not None and hasattr(ob, "get_latest_buy_decisions_snapshot"):
                        mem_entries = ob.get_latest_buy_decisions_snapshot(
                            symbols=cand_syms,
                            start_epoch=eff_start_ep,
                        )
                        for sym, mem_rec in (mem_entries or {}).items():
                            sym_u = str(sym or "").strip().upper()
                            if (
                                sqqq_enabled
                                and sqqq_pur_sym
                                and router_key == "OPTION_BUYER"
                                and sym_u == sqqq_pur_sym
                            ):
                                continue
                            cur = merged.get(sym)
                            mem_ep = int(mem_rec.get("timestamp_epoch_ms") or 0)
                            cur_ep = int(cur.get("timestamp_epoch_ms") or 0) if isinstance(cur, dict) else -1
                            if cur is None or (mem_ep, 1) >= (cur_ep, 0):
                                merged[sym] = mem_rec
                payload["entries"] = merged
            except Exception as mem_exc:
                logging.warning("CANDIDATE_BUY_LOG_MEM_READ_ERR err=%s", mem_exc)

            payload["today_start_ms"] = today_start_ms
            return payload

        @app.get("/api/kinematics")
        def get_kinematics():
            try:
                try:
                    raw_limit = request.args.get("history_limit", "20")
                    hist_limit = max(2, min(_cfg.KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
                except (TypeError, ValueError):
                    hist_limit = 20
                inc_live = str(request.args.get("include_live_ticks") or "").strip().lower() in {
                    "1", "true", "yes", "on", "5s"
                }
                inc_cand_logs = str(request.args.get("include_candidate_logs") or "").strip().lower() in {
                    "1", "true", "yes", "on"
                }
                snap = build_kinematics_snapshot_data(
                    self.coordinator,
                    history_limit=hist_limit,
                    include_live_ticks=inc_live,
                )
                try:
                    snap["today_start_ms"] = int(round(display_today_start_epoch() * 1000.0))
                except Exception:
                    snap["today_start_ms"] = int(time.time() * 1000.0)
                if inc_cand_logs:
                    if not (snap.get("market_status") or {}).get("is_regular_open"):
                        snap["latest_buy_decisions"] = {}
                    else:
                        rsi_low = float(_cfg.OPTION_CHAIN_RSI_LOW)
                        sqqq_enabled = bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False))
                        sqqq_pur_sym = (
                            str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                            .strip()
                            .upper()
                            or "SQQQ"
                        )
                        sqqq_cand_allowed = False
                        if sqqq_enabled:
                            sq_trk = (
                                getattr(self.coordinator, "sqqq_tracker", None)
                                or getattr(self.coordinator, "nasdaq_tracker", None)
                            )
                            if sq_trk is not None and hasattr(sq_trk, "evaluate_negative_buy_gate"):
                                try:
                                    sq_ok, _sq_reason, _sq_snap = sq_trk.evaluate_negative_buy_gate()
                                    sqqq_cand_allowed = bool(sq_ok)
                                except Exception:
                                    sqqq_cand_allowed = False
                            elif isinstance(snap.get("sqqq_tracking_market"), dict):
                                sq_mkt = snap["sqqq_tracking_market"]
                                sq_diff = _safe_cand_float(sq_mkt.get("diff"))
                                sqqq_cand_allowed = (
                                    sq_mkt.get("prev_close") is not None
                                    and sq_mkt.get("current_price") is not None
                                    and sq_diff is not None
                                    and sq_diff < 0.0
                                )
                        cand_syms = set()
                        for row in (snap.get("consolidated_symbols") or []):
                            r_val = _safe_cand_float(row.get("rsi"))
                            sym_u = str(row.get("symbol") or "").strip().upper()
                            if r_val is not None and r_val <= rsi_low and sym_u:
                                if sqqq_enabled and sym_u == sqqq_pur_sym and not sqqq_cand_allowed:
                                    continue
                                cand_syms.add(sym_u)
                        for row in (snap.get("instruments") or []):
                            r_val = _safe_cand_float(row.get("rsi"))
                            sym_u = str(row.get("symbol") or "").strip().upper()
                            if r_val is not None and r_val <= rsi_low and sym_u:
                                if sqqq_enabled and sym_u == sqqq_pur_sym and not sqqq_cand_allowed:
                                    continue
                                cand_syms.add(sym_u)
                        try:
                            cand_start_epoch = _parse_option_log_bound_epoch(
                                raw_ms=request.args.get("cand_start_ms"),
                                raw_iso=request.args.get("cand_start"),
                                is_stop=False,
                            )
                            buy_res = _read_merged_latest_buy_decisions(
                                cand_syms=cand_syms,
                                start_epoch=cand_start_epoch,
                            )
                            snap["latest_buy_decisions"] = buy_res.get("entries") or {}
                        except Exception as cand_exc:
                            logging.warning("CANDIDATE_BUY_LOG_KINEMATICS_ERR err=%s", cand_exc)
                            snap["latest_buy_decisions"] = {}
                safe_payload = _sanitize_json_payload({"status": "ok", "run_id": _get_run_id(), **snap})
                resp = make_response(jsonify(**safe_payload), 200)
                resp.headers["Cache-Control"] = "no-store"
                return resp
            except Exception as exc:
                logging.exception("API_KINEMATICS_ERR detail=%s", exc)
                resp = make_response(
                    jsonify(
                        status="error",
                        message=f"Kinematics snapshot error ({type(exc).__name__}): {exc}",
                    ),
                    500,
                )
                resp.headers["Cache-Control"] = "no-store"
                return resp

        @app.get("/api/kinematics/history")
        def get_kinematics_symbol_history():
            try:
                symbol = str(request.args.get("symbol") or "").strip().upper()
                if not symbol:
                    return jsonify(status="error", message="Missing symbol parameter"), 400
                try:
                    raw_limit = request.args.get("limit", str(_cfg.KINEMATICS_HISTORY_MAX_BARS))
                    hist_limit = max(2, min(_cfg.KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
                except (TypeError, ValueError):
                    hist_limit = _cfg.KINEMATICS_HISTORY_MAX_BARS
                inc_live = str(request.args.get("include_live_ticks") or "").strip().lower() in {
                    "1", "true", "yes", "on", "5s"
                }
                payload = build_symbol_kinematics_history(
                    self.coordinator,
                    symbol,
                    history_limit=hist_limit,
                    include_live_ticks=inc_live,
                )
                safe_payload = _sanitize_json_payload({"status": "ok", "run_id": _get_run_id(), **payload})
                resp = make_response(jsonify(**safe_payload), 200)
                resp.headers["Cache-Control"] = "no-store"
                return resp
            except Exception as exc:
                logging.exception("API_KINEMATICS_HISTORY_ERR detail=%s", exc)
                resp = make_response(
                    jsonify(
                        status="error",
                        message=f"Kinematics history error ({type(exc).__name__}): {exc}",
                    ),
                    500,
                )
                resp.headers["Cache-Control"] = "no-store"
                return resp

        @app.get("/api/visualize-buy")
        def get_visualize_buy():
            try:
                from lib.multistream.analytics.visualize_buy import (
                    build_visualize_buy_payload,
                )

                sqqq_mode = str(request.args.get("mode") or "").strip().lower() in {
                    "sqqq", "sqqq_buyer"
                }
                symbol = str(request.args.get("symbol") or "").strip().upper()
                if sqqq_mode and not symbol:
                    symbol = (
                        str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                        .strip()
                        .upper()
                        or "SQQQ"
                    )
                if not symbol:
                    return jsonify(status="error", message="Missing symbol parameter"), 400
                try:
                    raw_limit = request.args.get("limit", "240")
                    hist_limit = max(2, min(_cfg.KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
                except (TypeError, ValueError):
                    hist_limit = 240
                inc_live = str(request.args.get("include_live_ticks") or "").strip().lower() in {
                    "1", "true", "yes", "on", "5s"
                }
                target_date = str(request.args.get("date") or "").strip() or None
                dates_only = str(request.args.get("dates_only") or "").strip().lower() in {
                    "1", "true", "yes", "on"
                }
                reg = _get_provider_registry()
                ob = (
                    ((reg.get("SQQQ_BUYER") or {}).get("router") or _pick_buy_router_for_symbol(symbol))
                    if sqqq_mode
                    else _pick_buy_router_for_symbol(symbol)
                )
                pm = (reg.get("POSITIONS_MONITOR") or {}).get("router")
                payload = build_visualize_buy_payload(
                    self.coordinator,
                    symbol,
                    history_limit=hist_limit,
                    include_live_ticks=inc_live,
                    option_buyer=ob,
                    position_monitor=pm,
                    target_date=target_date,
                    dates_only=dates_only,
                    sqqq_mode=sqqq_mode,
                )
                return jsonify(status="ok", run_id=_get_run_id(), **payload), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/visualize-sqqq")
        def get_visualize_sqqq():
            try:
                from lib.multistream.analytics.visualize_buy import (
                    build_visualize_sqqq_payload,
                )

                default_sqqq = (
                    str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                    .strip()
                    .upper()
                    or "SQQQ"
                )
                symbol = str(request.args.get("symbol") or default_sqqq).strip().upper() or default_sqqq
                try:
                    raw_limit = request.args.get("limit", "240")
                    hist_limit = max(2, min(_cfg.KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
                except (TypeError, ValueError):
                    hist_limit = 240
                inc_live = str(request.args.get("include_live_ticks") or "").strip().lower() in {
                    "1", "true", "yes", "on", "5s"
                }
                target_date = str(request.args.get("date") or "").strip() or None
                dates_only = str(request.args.get("dates_only") or "").strip().lower() in {
                    "1", "true", "yes", "on"
                }
                reg = _get_provider_registry()
                ob = (reg.get("SQQQ_BUYER") or {}).get("router") or _pick_buy_router_for_symbol(symbol)
                pm = (reg.get("POSITIONS_MONITOR") or {}).get("router")
                payload = build_visualize_sqqq_payload(
                    self.coordinator,
                    symbol,
                    history_limit=hist_limit,
                    include_live_ticks=inc_live,
                    option_buyer=ob,
                    position_monitor=pm,
                    target_date=target_date,
                    dates_only=dates_only,
                )
                return jsonify(status="ok", run_id=_get_run_id(), **payload), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/minute-summaries")
        def get_minute_summaries():
            path = _cfg.LOG_ROOT / f"minute-summary-{_get_run_id()}.jsonl"
            if not path.exists():
                return jsonify(status="ok", summaries=[]), 200
            try:
                with open(path, "r", encoding="utf-8") as f:
                    lines = [line.strip() for line in f if line.strip()]
                records = []
                for line in lines[-30:]:
                    try:
                        records.append(json.loads(line))
                    except Exception:
                        continue
                return jsonify(status="ok", summaries=records), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/option-history")
        def get_option_history():
            if not hasattr(self.coordinator, "option_history"):
                resp = make_response(
                    jsonify(
                        status="error", message="Option history tracker unavailable"
                    ),
                    503,
                )
                resp.headers["Cache-Control"] = "no-store"
                return resp
            try:
                snap = _sanitize_json_payload(
                    self.coordinator.option_history.get_snapshot()
                )
                resp = make_response(jsonify(status="ok", **snap), 200)
                resp.headers["Cache-Control"] = "no-store"
                return resp
            except Exception as exc:
                logging.exception("OPTION_HISTORY_API_ERROR detail=%s", exc)
                resp = make_response(
                    jsonify(status="error", message=str(exc)),
                    500,
                )
                resp.headers["Cache-Control"] = "no-store"
                return resp

        @app.get("/api/option-logs")
        def get_option_logs():
            try:
                raw_limit = request.args.get("limit", "500")
                parsed_limit = int(raw_limit)
                limit = (
                    500 if parsed_limit <= 0 else max(1, min(5000, parsed_limit))
                )
            except (TypeError, ValueError):
                limit = 500
            try:
                raw_offset = request.args.get("offset", "0")
                offset = max(0, int(raw_offset))
            except (TypeError, ValueError):
                offset = 0
            try:
                raw_per_file = request.args.get("limit_per_file", "50000")
                limit_per_file = max(1000, min(200000, int(raw_per_file)))
            except (TypeError, ValueError):
                limit_per_file = 50000

            stream_filter = (
                request.args.get("stream")
                or request.args.get("side")
                or "all"
            )
            decision_filter = request.args.get("decision") or "all"
            search_query = (
                request.args.get("q")
                or request.args.get("search")
                or request.args.get("symbol")
                or ""
            )
            exact_symbol = request.args.get("exact_symbol") or ""
            start_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("start_ms"),
                raw_iso=request.args.get("start"),
                is_stop=False,
            )
            stop_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("stop_ms"),
                raw_iso=request.args.get("stop"),
                is_stop=True,
            )

            payload = read_option_analysis_logs(
                limit_per_file=limit_per_file,
                max_total_entries=limit,
                stream_filter=stream_filter,
                decision_filter=decision_filter,
                search_query=search_query,
                start_epoch=start_epoch,
                stop_epoch=stop_epoch,
                offset=offset,
                exact_symbol=exact_symbol,
            )
            return (
                jsonify(
                    status="ok",
                    run_id=_get_run_id(),
                    filters={
                        "stream": str(stream_filter).strip() or "all",
                        "decision": str(decision_filter).strip() or "all",
                        "q": str(search_query).strip(),
                        "exact_symbol": str(exact_symbol).strip().upper(),
                        "start_ms": (
                            int(round(start_epoch * 1000.0))
                            if start_epoch is not None
                            else None
                        ),
                        "stop_ms": (
                            int(round(stop_epoch * 1000.0))
                            if stop_epoch is not None
                            else None
                        ),
                        "limit": limit,
                        "offset": offset,
                        "limit_per_file": limit_per_file,
                    },
                    **payload,
                ),
                200,
            )

        @app.get("/api/option-logs/latest-buy")
        def get_latest_buy_decisions_by_symbol():
            raw_syms = str(request.args.get("symbols") or "").strip()
            syms = (
                [s.strip().upper() for s in raw_syms.split(",") if s.strip()]
                if raw_syms
                else None
            )
            start_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("start_ms"),
                raw_iso=request.args.get("start"),
                is_stop=False,
            )
            try:
                payload = _read_merged_latest_buy_decisions(
                    cand_syms=syms,
                    start_epoch=start_epoch,
                )
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500
            return jsonify(status="ok", run_id=_get_run_id(), **payload), 200

        @app.get("/api/option-log-details")
        def get_option_log_details():
            sym = (request.args.get("symbol") or "").strip().upper()
            contract = (request.args.get("contract") or "").strip().upper()
            buy_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("buy_ms"),
                raw_iso=request.args.get("buy_utc"),
                is_stop=False,
            )
            sell_epoch = _parse_option_log_bound_epoch(
                raw_ms=request.args.get("sell_ms"),
                raw_iso=request.args.get("sell_utc"),
                is_stop=False,
            )
            try:
                ctx = max(1, min(20, int(request.args.get("context", "3"))))
            except (TypeError, ValueError):
                ctx = 3

            payload = read_option_trade_log_details(
                symbol=sym,
                contract=contract,
                buy_epoch=buy_epoch,
                sell_epoch=sell_epoch,
                context=ctx,
            )
            return jsonify(status="ok", run_id=_get_run_id(), **payload), 200

        @app.get("/api/strike-analysis")
        def get_strike_analysis():
            if not _cfg.STRIKE_ANALYZER_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Strike Analyzer is disabled ([dashboard] strike_analyzer_enabled=false)",
                    ),
                    403,
                )
            symbol_q = str(request.args.get("symbol") or "").strip().upper()
            try:
                limit_q = max(1, min(100, int(request.args.get("limit", "25"))))
            except (TypeError, ValueError):
                limit_q = 25
            force_q = str(request.args.get("force") or "").strip().lower() in {"1", "true", "yes"}
            try:
                result = analyze_option_chain_strikes(
                    coordinator=self.coordinator,
                    symbol_filter=symbol_q,
                    limit=limit_q,
                    force_refresh=force_q,
                )
                return jsonify(status="ok", run_id=_get_run_id(), **result), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/findbest")
        def get_findbest_analysis():
            if not _cfg.FINDBEST_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Find Best is disabled ([dashboard] findbest=false)",
                    ),
                    403,
                )
            try:
                raw_open = str(request.args.get("is_open") or "").strip().lower()
                result = analyze_findbest_contract(
                    coordinator=self.coordinator,
                    trade_id=str(request.args.get("trade_id") or "").strip(),
                    contract=str(request.args.get("contract") or "").strip().upper(),
                    underlying=str(request.args.get("underlying") or "").strip().upper(),
                    buy_utc=str(request.args.get("buy_utc") or "").strip(),
                    sell_utc=str(request.args.get("sell_utc") or "").strip(),
                    entry_price=request.args.get("entry_price"),
                    exit_price=request.args.get("exit_price"),
                    qty=request.args.get("qty"),
                    is_open=(raw_open in {"1", "true", "yes"}),
                )
                return jsonify(status="ok", run_id=_get_run_id(), **result), 200
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/analyze-day")
        def get_analyze_day():
            if not _cfg.ANALYZE_DAY_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Analyze Day is disabled ([dashboard] analyze_day=false)",
                    ),
                    403,
                )
            try:
                raw_date = str(request.args.get("date") or "").strip()
                raw_from = str(
                    request.args.get("from") or request.args.get("from_date") or ""
                ).strip()
                raw_to = str(
                    request.args.get("to") or request.args.get("to_date") or ""
                ).strip()
                list_only = str(request.args.get("list_dates") or "").strip().lower() in {
                    "1",
                    "true",
                    "yes",
                }
                raw_parms = request.args.get("parms")
                raw_min_kept = request.args.get("min_kept_pct")
                min_kept_v = float(raw_min_kept) if raw_min_kept not in (None, "") else 40.0
                raw_obj = str(request.args.get("objective") or "total_pnl").strip().lower()
                result = analyze_day_trades(
                    coordinator=self.coordinator,
                    date_str=raw_date,
                    from_date_str=raw_from,
                    to_date_str=raw_to,
                    list_dates_only=list_only,
                    selected_parms=raw_parms,
                    min_kept_pct=min_kept_v,
                    objective=raw_obj,
                )
                return jsonify(status="ok", run_id=_get_run_id(), **result), 200
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/analyze-ratchet")
        def get_analyze_ratchet():
            if not _cfg.ANALYZE_DAY_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Analyze Day is disabled ([dashboard] analyze_day=false)",
                    ),
                    403,
                )
            try:
                raw_date = str(request.args.get("date") or "").strip()
                raw_from = str(
                    request.args.get("from") or request.args.get("from_date") or ""
                ).strip()
                raw_to = str(
                    request.args.get("to") or request.args.get("to_date") or ""
                ).strip()
                raw_scope = str(request.args.get("scope") or "trades_only").strip().lower()
                if raw_scope not in {"trades_only", "all_contract_data"}:
                    raise ValueError(
                        f"Invalid scope {raw_scope!r}; expected 'trades_only' or 'all_contract_data'."
                    )
                result = analyze_day_ratchet(
                    coordinator=self.coordinator,
                    date_str=raw_date,
                    from_date_str=raw_from,
                    to_date_str=raw_to,
                    scope=raw_scope,
                )
                return jsonify(status="ok", run_id=_get_run_id(), **result), 200
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/analyze-buy")
        def get_analyze_buy():
            if not _cfg.ANALYZE_DAY_ENABLED:
                return (
                    jsonify(
                        status="error",
                        message="Analyze Day is disabled ([dashboard] analyze_day=false)",
                    ),
                    403,
                )
            try:
                raw_date = str(request.args.get("date") or "").strip()
                raw_from = str(
                    request.args.get("from") or request.args.get("from_date") or ""
                ).strip()
                raw_to = str(
                    request.args.get("to") or request.args.get("to_date") or ""
                ).strip()
                result = analyze_buy_side(
                    coordinator=self.coordinator,
                    date_str=raw_date,
                    from_date_str=raw_from,
                    to_date_str=raw_to,
                )
                return jsonify(status="ok", run_id=_get_run_id(), **result), 200
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.get("/api/parms-snapshot")
        def get_parms_snapshot():
            try:
                req_id = str(request.args.get("id") or "").strip().lower()
                if not req_id:
                    return (
                        jsonify(
                            status="ok",
                            run_id=_get_run_id(),
                            active_snapshot_id=_cfg._ACTIVE_PARMS_SNAPSHOT_ID,
                            snapshots=_list_parms_snapshots(limit=50),
                        ),
                        200,
                    )
                if not _PARMS_SNAPSHOT_ID_RE.fullmatch(req_id):
                    return jsonify(status="error", message="Invalid snapshot id format."), 400
                snap = _load_parms_snapshot_by_id(req_id)
                if snap is None:
                    return jsonify(status="error", message=f"Snapshot {req_id} not found."), 404
                return jsonify(status="ok", run_id=_get_run_id(), snapshot=snap), 200
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500

        @app.route("/api/parms/ini", methods=["GET", "POST"])
        def parms_ini_editor():
            pw_entry = _get_provider_registry().get("PARMS_WATCHER", {})
            pw = pw_entry.get("router")
            if request.method == "GET":
                try:
                    data = read_redacted_parms_ini()
                    watcher_status = (
                        pw.check_now()
                        if pw is not None and hasattr(pw, "check_now")
                        else (pw.get_status() if pw is not None and hasattr(pw, "get_status") else None)
                    )
                    resp = make_response(
                        jsonify(
                            status="ok",
                            run_id=_get_run_id(),
                            watcher=watcher_status,
                            **data,
                        ),
                        200,
                    )
                    resp.headers["Cache-Control"] = "no-store"
                    return resp
                except FileNotFoundError as exc:
                    return jsonify(status="error", message=str(exc)), 404
                except Exception as exc:
                    logging.warning(
                        "PARMS_INI_GET_ERROR error_type=%s detail=%s",
                        type(exc).__name__,
                        exc,
                    )
                    return jsonify(status="error", message=f"Failed to load parms.ini: {exc}"), 500

            csrf_err = _verify_same_origin_mutation_request(request)
            if csrf_err is not None:
                return csrf_err

            payload = request.get_json(force=True, silent=True)
            if not isinstance(payload, dict) or not isinstance(payload.get("content"), str):
                return jsonify(status="error", message="Invalid JSON body; expected string 'content'."), 400

            try:
                saved = save_parms_ini_with_secret_preservation(payload["content"])
                if saved.get("wrote_file"):
                    self._refresh_live_auth_credentials(force_reload=True)
                watcher_status = None
                if pw is not None and hasattr(pw, "check_now"):
                    watcher_status = pw.check_now(source="dashboard_editor", force=True)
                    if hasattr(pw, "notify_wake"):
                        pw.notify_wake()
                logging.info(
                    "PARMS_INI_SAVED_VIA_DASHBOARD path=%s wrote=%s sha=%s",
                    saved.get("path"),
                    saved.get("wrote_file"),
                    str(saved.get("sha256") or "")[:12],
                )
                msg = (
                    f"Saved changes to {saved.get('filename') or 'parms.ini'} (unchanged secrets retained)."
                    if saved.get("wrote_file")
                    else "No changes detected compared to disk."
                )
                resp = make_response(
                    jsonify(
                        status="ok",
                        run_id=_get_run_id(),
                        watcher=watcher_status,
                        message=msg,
                        **saved,
                    ),
                    200,
                )
                resp.headers["Cache-Control"] = "no-store"
                return resp
            except FileNotFoundError as exc:
                return jsonify(status="error", message=str(exc)), 404
            except ParmsValidationError as exc:
                return (
                    jsonify(
                        status="error",
                        message=str(exc),
                        errors=exc.errors,
                    ),
                    400,
                )
            except ValueError as exc:
                return jsonify(status="error", message=str(exc)), 400
            except Exception as exc:
                logging.warning(
                    "PARMS_INI_SAVE_ERROR error_type=%s detail=%s",
                    type(exc).__name__,
                    exc,
                )
                return jsonify(status="error", message=f"Failed to save parms.ini: {exc}"), 500

        @app.get("/api/docs")
        def get_project_docs():
            try:
                catalog = _resolve_docs_catalog()
                req_file = str(request.args.get("file") or "").strip()
                if not req_file:
                    return (
                        jsonify(
                            status="ok",
                            docs_root=catalog["docs_root"],
                            search_paths=catalog["search_paths"],
                            files=catalog["items"],
                        ),
                        200,
                    )
                # Strict allowlist lookup only (blocks path traversal and non-.md reads)
                clean_key = req_file.replace("\\", "/").lstrip("./")
                match_entry = catalog["by_id"].get(clean_key)
                if match_entry is None:
                    # Case-insensitive exact match against allowlisted IDs only
                    low = clean_key.lower()
                    for k, v in catalog["by_id"].items():
                        if k.lower() == low:
                            match_entry = v
                            break
                if match_entry is None:
                    return (
                        jsonify(
                            status="error",
                            message="Documentation file not found",
                            docs_root=catalog["docs_root"],
                            files=catalog["items"],
                        ),
                        404,
                    )
                fpath, meta = match_entry
                root_prefix = str(Path(catalog["docs_root"]).resolve()) + os.sep
                resolved = fpath.resolve()
                if (
                    not resolved.is_file()
                    or resolved.suffix.lower() != ".md"
                    or not str(resolved).startswith(root_prefix)
                ):
                    return jsonify(status="error", message="Invalid documentation path"), 403
                content = resolved.read_text(encoding="utf-8", errors="replace")
                return (
                    jsonify(
                        status="ok",
                        docs_root=catalog["docs_root"],
                        file=meta,
                        content=content,
                        files=catalog["items"],
                    ),
                    200,
                )
            except Exception as exc:
                logging.warning("DOCS_API_ERROR error_type=%s detail=%s", type(exc).__name__, exc)
                return jsonify(status="error", message="Failed to load documentation"), 500

        @app.post("/api/option-history/refresh")
        def refresh_option_history():
            if not hasattr(self.coordinator, "option_history"):
                return (
                    jsonify(
                        status="error", message="Option history tracker unavailable"
                    ),
                    503,
                )
            pm_entry = _get_provider_registry().get("POSITIONS_MONITOR", {})
            pm = pm_entry.get("router")
            ob_entry = _get_provider_registry().get("OPTION_BUYER", {})
            ob = ob_entry.get("router")
            sb_entry = _get_provider_registry().get("SQQQ_BUYER", {})
            sb = sb_entry.get("router")
            os_entry = _get_provider_registry().get("OPTION_SELLER", {})
            osel = os_entry.get("router")
            t_client = (
                (pm.client if pm and pm.client else None)
                or (ob.client if ob and ob.client else None)
                or (sb.client if sb and sb.client else None)
                or (osel.client if osel and osel.client else None)
            )
            o_client = (
                (ob.option_data_client if ob else None)
                or (sb.option_data_client if sb else None)
                or (osel.option_data_client if osel else None)
            )
            s_client = osel.stock_data_client if osel else None
            future = asyncio.run_coroutine_threadsafe(
                asyncio.to_thread(
                    self.coordinator.option_history.startup_backfill,
                    t_client,
                    o_client,
                    s_client,
                ),
                self.loop,
            )
            try:
                future.result(timeout=20.0)
            except Exception as exc:
                return jsonify(status="error", message=str(exc)), 500
            try:
                snap = _sanitize_json_payload(
                    self.coordinator.option_history.get_snapshot()
                )
                resp = make_response(jsonify(status="ok", **snap), 200)
                resp.headers["Cache-Control"] = "no-store"
                return resp
            except Exception as exc:
                logging.exception("OPTION_HISTORY_REFRESH_SNAPSHOT_ERROR detail=%s", exc)
                resp = make_response(jsonify(status="error", message=str(exc)), 500)
                resp.headers["Cache-Control"] = "no-store"
                return resp

        @app.post("/api/option-orders/panic-sell")
        def panic_sell_option_contract():
            # CSRF guard for cookie-authenticated POST: verify same-origin or explicit XHR header
            expected_host = (
                (request.headers.get("X-Forwarded-Host") or request.headers.get("Host") or "")
                .split(",")[0]
                .strip()
                .lower()
            )
            origin_hdr = (request.headers.get("Origin") or "").strip()
            xhr_hdr = (request.headers.get("X-Requested-With") or "").strip()
            if origin_hdr:
                try:
                    parsed_origin = urllib.parse.urlparse(origin_hdr)
                    origin_host = (parsed_origin.netloc or "").strip().lower()
                except Exception:
                    origin_host = ""
                if not expected_host or origin_host != expected_host:
                    return jsonify(status="error", message="Cross-origin panic-sell request blocked."), 403
            elif not xhr_hdr:
                return jsonify(status="error", message="Missing same-origin verification header."), 403

            payload = request.get_json(force=True, silent=True)
            if not isinstance(payload, dict):
                return jsonify(status="error", message="Invalid JSON request body."), 400
            contract = str(payload.get("contract") or "").strip().upper()
            if not contract or not re.match(r"^[A-Z0-9._-]{1,32}$", contract):
                return jsonify(status="error", message="Valid contract symbol is required."), 400

            os_entry = _get_provider_registry().get("OPTION_SELLER", {})
            osel = os_entry.get("router")
            if osel is None or not hasattr(osel, "panic_sell_contract"):
                return (
                    jsonify(status="error", message="OptionSeller service is not available."),
                    503,
                )

            future = asyncio.run_coroutine_threadsafe(
                osel.panic_sell_contract(contract),
                self.loop,
            )
            try:
                _ok, code, body = future.result(timeout=25.0)
                return jsonify(**body), int(code)
            except Exception as exc:
                logging.warning(
                    "PANIC_SELL_ENDPOINT_ERROR contract=%s error_type=%s detail=%s",
                    contract,
                    type(exc).__name__,
                    exc,
                )
                return (
                    jsonify(
                        status="error",
                        message=f"Panic market sell failed: {str(exc)[:160]}",
                    ),
                    500,
                )

        @app.get("/api/option-orders/buy-now/preview")
        def preview_buy_option_contract():
            symbol = str(request.args.get("symbol") or "").strip().upper()
            if not symbol or not re.match(r"^[A-Z0-9._-]{1,16}$", symbol):
                return jsonify(status="error", message="Valid underlying symbol is required."), 400
            right = str(request.args.get("right") or "CALL").strip().upper()
            if right not in {"CALL", "PUT"}:
                return jsonify(status="error", message="Option right must be CALL or PUT."), 400
            raw_qty = request.args.get("qty", "1")
            try:
                qty_val = float(raw_qty)
            except (TypeError, ValueError):
                qty_val = 1.0
            qty_int = (
                int(qty_val)
                if (math.isfinite(qty_val) and qty_val >= 1)
                else 1
            )
            qty_int = min(10000, max(1, qty_int))

            raw_order_type = request.args.get("order_type")
            order_type = None
            if raw_order_type is not None and str(raw_order_type).strip():
                order_type = str(raw_order_type).strip().lower()
                if order_type not in {"limit", "market"}:
                    return jsonify(status="error", message="Order type must be limit or market."), 400

            raw_contract = str(request.args.get("contract") or "").strip().upper()
            preferred_contract = None
            if raw_contract:
                if not re.match(r"^[A-Z0-9._-]{1,32}$", raw_contract):
                    return jsonify(status="error", message="Invalid option contract symbol."), 400
                preferred_contract = raw_contract

            raw_sel_mode = request.args.get("contract_selection_mode")
            sel_mode = None
            if raw_sel_mode is not None and str(raw_sel_mode).strip():
                sel_mode = str(raw_sel_mode).strip().lower()
                if sel_mode not in _cfg.VALID_OPTION_BUY_CONTRACT_SELECTION_MODES:
                    return (
                        jsonify(
                            status="error",
                            message=(
                                f"Invalid contract_selection_mode '{raw_sel_mode}'. Valid values: "
                                + ", ".join(_cfg.ORDERED_OPTION_BUY_CONTRACT_SELECTION_MODES)
                            ),
                        ),
                        400,
                    )

            ob = _pick_buy_router_for_symbol(symbol)
            if ob is None or not hasattr(ob, "preview_manual_buy_contract"):
                return (
                    jsonify(status="error", message="OptionBuyer service is not available."),
                    503,
                )

            future = asyncio.run_coroutine_threadsafe(
                ob.preview_manual_buy_contract(
                    symbol,
                    qty=qty_int,
                    right=right,
                    order_type=order_type,
                    preferred_contract=preferred_contract,
                    contract_selection_mode=sel_mode,
                ),
                self.loop,
            )
            try:
                _ok, code, body = future.result(timeout=25.0)
                return jsonify(**body), int(code)
            except Exception as exc:
                logging.warning(
                    "MANUAL_BUY_PREVIEW_ERROR symbol=%s right=%s qty=%d error_type=%s detail=%s",
                    symbol,
                    right,
                    qty_int,
                    type(exc).__name__,
                    exc,
                )
                return (
                    jsonify(
                        status="error",
                        message=f"Buy Now preview failed: {str(exc)[:160]}",
                    ),
                    500,
                )

        @app.post("/api/option-orders/buy-now")
        def manual_buy_option_contract():
            expected_host = (
                (request.headers.get("X-Forwarded-Host") or request.headers.get("Host") or "")
                .split(",")[0]
                .strip()
                .lower()
            )
            origin_hdr = (request.headers.get("Origin") or "").strip()
            xhr_hdr = (request.headers.get("X-Requested-With") or "").strip()
            if origin_hdr:
                try:
                    parsed_origin = urllib.parse.urlparse(origin_hdr)
                    origin_host = (parsed_origin.netloc or "").strip().lower()
                except Exception:
                    origin_host = ""
                if not expected_host or origin_host != expected_host:
                    return jsonify(status="error", message="Cross-origin buy-now request blocked."), 403
            elif not xhr_hdr:
                return jsonify(status="error", message="Missing same-origin verification header."), 403

            payload = request.get_json(force=True, silent=True)
            if not isinstance(payload, dict):
                return jsonify(status="error", message="Invalid JSON request body."), 400
            symbol = str(payload.get("symbol") or "").strip().upper()
            if not symbol or not re.match(r"^[A-Z0-9._-]{1,16}$", symbol):
                return jsonify(status="error", message="Valid underlying symbol is required."), 400
            right = str(payload.get("right") or "CALL").strip().upper()
            if right not in {"CALL", "PUT"}:
                return jsonify(status="error", message="Option right must be CALL or PUT."), 400
            raw_qty = payload.get("qty")
            if isinstance(raw_qty, bool):
                return jsonify(status="error", message="Quantity must be a whole integer >= 1."), 400
            try:
                qty_val = float(raw_qty)
            except (TypeError, ValueError):
                return jsonify(status="error", message="Quantity must be a whole integer >= 1."), 400
            if not math.isfinite(qty_val) or qty_val < 1 or qty_val != int(qty_val):
                return jsonify(status="error", message="Quantity must be a whole integer >= 1."), 400
            qty_int = int(qty_val)
            if qty_int > 10000:
                return jsonify(status="error", message="Quantity exceeds safety limit (max 10,000 contracts)."), 400

            raw_order_type = payload.get("order_type")
            order_type = None
            if raw_order_type is not None:
                order_type = str(raw_order_type).strip().lower()
                if order_type not in {"limit", "market"}:
                    return jsonify(status="error", message="Order type must be limit or market."), 400

            raw_limit_price = payload.get("limit_price")
            limit_price = None
            if raw_limit_price is not None and str(raw_limit_price).strip() != "":
                if isinstance(raw_limit_price, bool):
                    return jsonify(status="error", message="Limit price must be a positive dollar amount."), 400
                try:
                    lp_val = float(raw_limit_price)
                except (TypeError, ValueError):
                    return jsonify(status="error", message="Limit price must be a positive dollar amount."), 400
                if not math.isfinite(lp_val) or lp_val <= 0 or lp_val > 100000.0:
                    return jsonify(status="error", message="Limit price must be between $0.01 and $100,000.00."), 400
                limit_price = round(max(0.01, lp_val), 2)

            raw_contract = payload.get("contract")
            contract = None
            if raw_contract is not None and str(raw_contract).strip():
                contract = str(raw_contract).strip().upper()
                if not re.match(r"^[A-Z0-9._-]{1,32}$", contract):
                    return jsonify(status="error", message="Invalid option contract symbol."), 400

            raw_sel_mode = payload.get("contract_selection_mode")
            sel_mode = None
            if raw_sel_mode is not None and str(raw_sel_mode).strip():
                sel_mode = str(raw_sel_mode).strip().lower()
                if sel_mode not in _cfg.VALID_OPTION_BUY_CONTRACT_SELECTION_MODES:
                    return (
                        jsonify(
                            status="error",
                            message=(
                                f"Invalid contract_selection_mode '{raw_sel_mode}'. Valid values: "
                                + ", ".join(_cfg.ORDERED_OPTION_BUY_CONTRACT_SELECTION_MODES)
                            ),
                        ),
                        400,
                    )

            ob = _pick_buy_router_for_symbol(symbol)
            if ob is None or not hasattr(ob, "manual_buy_contract"):
                return (
                    jsonify(status="error", message="OptionBuyer service is not available."),
                    503,
                )

            future = asyncio.run_coroutine_threadsafe(
                ob.manual_buy_contract(
                    symbol,
                    qty_int,
                    right=right,
                    order_type=order_type,
                    limit_price=limit_price,
                    contract=contract,
                    contract_selection_mode=sel_mode,
                ),
                self.loop,
            )
            try:
                _ok, code, body = future.result(timeout=30.0)
                return jsonify(**body), int(code)
            except Exception as exc:
                logging.warning(
                    "MANUAL_BUY_ENDPOINT_ERROR symbol=%s right=%s qty=%d error_type=%s detail=%s",
                    symbol,
                    right,
                    qty_int,
                    type(exc).__name__,
                    exc,
                )
                return (
                    jsonify(
                        status="error",
                        message=f"Buy Now order failed: {str(exc)[:160]}",
                    ),
                    500,
                )

        @app.route("/cli/status", methods=["GET", "POST"])
        def get_status():
            pm_entry = _get_provider_registry().get("POSITIONS_MONITOR", {})
            pm = pm_entry.get("router")
            ob_entry = _get_provider_registry().get("OPTION_BUYER", {})
            ob = ob_entry.get("router")
            sb_entry = _get_provider_registry().get("SQQQ_BUYER", {})
            sb = sb_entry.get("router")
            os_entry = _get_provider_registry().get("OPTION_SELLER", {})
            osel = os_entry.get("router")

            pm_enabled = bool(pm and getattr(pm, "client", None) is not None)
            pm_active_cadence = (
                getattr(
                    pm,
                    "active_poll_interval_seconds",
                    getattr(
                        pm, "poll_interval_seconds", _cfg.OPTION_POSITION_POLL_SECONDS
                    ),
                )
                if pm
                else _cfg.OPTION_POSITION_POLL_SECONDS
            )
            pm_next_poll = getattr(pm, "next_poll_utc", None) if pm else None
            if pm_enabled and not pm_next_poll and hasattr(pm, "_next_poll_target_utc"):
                try:
                    pm_next_poll = pm._next_poll_target_utc(
                        datetime.now(UTC), pm_active_cadence
                    ).isoformat()
                except Exception:
                    pm_next_poll = None

            position_monitor_report = {
                "provider": (
                    pm.transaction_provider if pm else _cfg.OPTION_TRANSACTION_PROVIDER
                ),
                "enabled": pm_enabled,
                "status": pm.last_status if pm else "not_loaded",
                "last_error_detail": (
                    getattr(pm, "last_error_detail", None) if pm else None
                ),
                "last_poll_utc": pm.last_poll_utc if pm else None,
                "poll_count": getattr(pm, "poll_count", 0) if pm else 0,
                "last_poll_duration_ms": (
                    getattr(pm, "last_poll_duration_ms", None) if pm else None
                ),
                "poll_interval_seconds": (
                    getattr(pm, "poll_interval_seconds", _cfg.OPTION_POSITION_POLL_SECONDS)
                    if pm
                    else _cfg.OPTION_POSITION_POLL_SECONDS
                ),
                "open_poll_interval_seconds": int(
                    _cfg.OPTION_OPEN_POSITION_POLL_SECONDS or 0
                ),
                "active_poll_interval_seconds": pm_active_cadence,
                "fast_poll_active": (
                    bool(getattr(pm, "fast_poll_active", False)) if pm else False
                ),
                "next_poll_utc": pm_next_poll,
                "active_equity_positions": pm.equity_count if pm else 0,
                "active_option_positions": pm.option_count if pm else 0,
                "active_total_positions": pm.position_count if pm else 0,
                "account": (
                    dict(pm.account_snapshot)
                    if (pm and isinstance(getattr(pm, "account_snapshot", None), dict))
                    else None
                ),
            }
            sqqq_pur_sym = (
                str(getattr(_cfg, "SQQQ_BUY_PURCHASE_SYMBOL", "SQQQ") or "SQQQ")
                .strip()
                .upper()
                or "SQQQ"
            )
            sqqq_track_sym = (
                str(getattr(_cfg, "SQQQ_BUY_TRACKING_SYMBOL", "QQQ") or "QQQ")
                .strip()
                .upper()
                or "QQQ"
            )
            buyer_hist_summary = (
                self.coordinator.option_history.get_buyer_summary(
                    exclude_symbols=(
                        {sqqq_pur_sym}
                        if bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False))
                        else None
                    )
                )
                if hasattr(self.coordinator, "option_history")
                else {}
            )
            sqqq_hist_summary = (
                self.coordinator.option_history.get_buyer_summary(
                    include_symbols={sqqq_pur_sym}
                )
                if hasattr(self.coordinator, "option_history")
                else {}
            )
            ob_last_utc = ob.last_order_utc if ob else None
            ob_last_contract = ob.last_order_contract if ob else None
            ob_last_reason = ob.last_order_reason if ob else None
            b_hist_last_utc = buyer_hist_summary.get("last_buy_utc")
            b_hist_last_contract = buyer_hist_summary.get("last_buy_contract")
            b_hist_last_reason = buyer_hist_summary.get("last_buy_reason")
            eff_buy_utc = ob_last_utc
            eff_buy_contract = ob_last_contract
            eff_buy_reason = ob_last_reason
            if b_hist_last_contract:
                if not eff_buy_contract:
                    eff_buy_utc = b_hist_last_utc
                    eff_buy_contract = b_hist_last_contract
                    eff_buy_reason = b_hist_last_reason or eff_buy_reason
                elif b_hist_last_utc and eff_buy_utc:
                    try:
                        b_hist_dt = datetime.fromisoformat(
                            str(b_hist_last_utc).strip().replace("Z", "+00:00")
                        )
                        ob_dt = datetime.fromisoformat(
                            str(eff_buy_utc).strip().replace("Z", "+00:00")
                        )
                        if b_hist_dt.tzinfo is None:
                            b_hist_dt = b_hist_dt.replace(tzinfo=UTC)
                        if ob_dt.tzinfo is None:
                            ob_dt = ob_dt.replace(tzinfo=UTC)
                        if b_hist_dt >= ob_dt:
                            eff_buy_utc = b_hist_last_utc
                            eff_buy_contract = b_hist_last_contract
                            eff_buy_reason = b_hist_last_reason or eff_buy_reason
                    except Exception:
                        pass

            option_buyer_report = {
                "status": ob.last_status if ob else "not_loaded",
                "mode": ob.mode if ob else "disabled",
                "dry_run": bool(_cfg.OPTION_BUY_DRY_RUN),
                "qty": int(_cfg.OPTION_BUY_QTY or 1),
                "order_type": str(_cfg.OPTION_BUY_ORDER_TYPE or "limit").strip().lower(),
                "limit_aggression": float(_cfg.OPTION_BUY_LIMIT_AGGRESSION),
                "limit_order_cancel_seconds": int(
                    _cfg.OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS or 0
                ),
                "buy_eval_cadence": str(_cfg.OPTION_BUY_EVAL_CADENCE or "15s_log_only"),
                "buy_eval_15s_confirm_ticks": int(
                    _cfg.OPTION_BUY_EVAL_15S_CONFIRM_TICKS or 2
                ),
                "max_spread_pct": float(_cfg.OPTION_BUY_MAX_SPREAD_PCT or 0.0),
                "max_open_contracts": int(_cfg.OPTION_BUY_MAX_OPEN_CONTRACTS or 0),
                "orders_submitted": ob.orders_submitted if ob else 0,
                "dry_run_orders": ob.dry_run_orders if ob else 0,
                "last_order_utc": eff_buy_utc,
                "last_order_contract": eff_buy_contract,
                "last_order_reason": eff_buy_reason,
                "last_error_detail": (
                    getattr(ob, "last_error_detail", None) if ob else None
                ),
                "cached_contracts": len(self.coordinator.option_chain_cache),
                "oversold_lookback_minutes": _cfg.OPTION_BUY_OVERSOLD_LOOKBACK_MINUTES,
                "bounce_rsi_max": _cfg.OPTION_BUY_BOUNCE_RSI_MAX,
                "max_single_trade_dollars": _cfg.OPTION_BUY_MAX_SINGLE_TRADE_DOLLARS,
                "invest_buffer_withhold_pct": _cfg.OPTION_BUY_INVEST_BUFFER_WITHHOLD_PCT,
                "entry_mode": _cfg.OPTION_BUY_ENTRY_MODE,
                "contract_selection_mode": _cfg.OPTION_BUY_CONTRACT_SELECTION_MODE,
                "valid_contract_selection_modes": list(
                    _cfg.ORDERED_OPTION_BUY_CONTRACT_SELECTION_MODES
                ),
                "contract_target_delta": _cfg.OPTION_BUY_CONTRACT_TARGET_DELTA,
                "contract_delta_min": _cfg.OPTION_BUY_CONTRACT_DELTA_MIN,
                "contract_delta_max": _cfg.OPTION_BUY_CONTRACT_DELTA_MAX,
                "contract_min_open_interest": _cfg.OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
                "contract_min_volume": _cfg.OPTION_BUY_CONTRACT_MIN_VOLUME,
                "contract_budget_stepdown": _cfg.OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
                "entry_window_start_et": _cfg.OPTION_BUY_ENTRY_WINDOW_START_ET,
                "entry_window_end_et": _cfg.OPTION_BUY_ENTRY_WINDOW_END_ET,
                "nasdaq_must_be_positive": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
                "nasdaq_must_be_above_open": bool(_cfg.NASDAQ_MUST_BE_ABOVE_OPEN),
                "nasdaq_symbol": str(_cfg.NASDAQ_SYMBOL or "QQQ"),
                "rsi_30d_enabled": bool(_cfg.RSI_30D_ENABLED),
                "rsi_30d_min": float(_cfg.RSI_30D_MIN),
                "history_summary": buyer_hist_summary,
            }
            sb_last_utc = sb.last_order_utc if sb else None
            sb_last_contract = sb.last_order_contract if sb else None
            sb_last_reason = sb.last_order_reason if sb else None
            s_hist_last_utc = sqqq_hist_summary.get("last_buy_utc")
            s_hist_last_contract = sqqq_hist_summary.get("last_buy_contract")
            s_hist_last_reason = sqqq_hist_summary.get("last_buy_reason")
            eff_sb_utc = sb_last_utc
            eff_sb_contract = sb_last_contract
            eff_sb_reason = sb_last_reason
            if s_hist_last_contract:
                if not eff_sb_contract:
                    eff_sb_utc = s_hist_last_utc
                    eff_sb_contract = s_hist_last_contract
                    eff_sb_reason = s_hist_last_reason or eff_sb_reason
                elif s_hist_last_utc and eff_sb_utc:
                    try:
                        s_hist_dt = datetime.fromisoformat(
                            str(s_hist_last_utc).strip().replace("Z", "+00:00")
                        )
                        sb_dt = datetime.fromisoformat(
                            str(eff_sb_utc).strip().replace("Z", "+00:00")
                        )
                        if s_hist_dt.tzinfo is None:
                            s_hist_dt = s_hist_dt.replace(tzinfo=UTC)
                        if sb_dt.tzinfo is None:
                            sb_dt = sb_dt.replace(tzinfo=UTC)
                        if s_hist_dt >= sb_dt:
                            eff_sb_utc = s_hist_last_utc
                            eff_sb_contract = s_hist_last_contract
                            eff_sb_reason = s_hist_last_reason or eff_sb_reason
                    except Exception:
                        pass

            sqqq_trk = (
                getattr(self.coordinator, "sqqq_tracker", None)
                or getattr(self.coordinator, "nasdaq_tracker", None)
            )
            sqqq_tracking_market = (
                sqqq_trk.get_status() if sqqq_trk is not None else None
            )
            sqqq_buyer_report = {
                "enabled": bool(getattr(_cfg, "SQQQ_BUY_ENABLED", False)),
                "status": sb.last_status if sb else "not_loaded",
                "mode": sb.mode if sb else "disabled",
                "dry_run": bool(_cfg.OPTION_BUY_DRY_RUN),
                "tracking_symbol": sqqq_track_sym,
                "purchase_symbol": sqqq_pur_sym,
                "qty": int(_cfg.OPTION_BUY_QTY or 1),
                "order_type": str(_cfg.OPTION_BUY_ORDER_TYPE or "limit").strip().lower(),
                "buy_eval_cadence": str(_cfg.OPTION_BUY_EVAL_CADENCE or "15s_log_only"),
                "max_open_contracts": int(_cfg.OPTION_BUY_MAX_OPEN_CONTRACTS or 0),
                "orders_submitted": sb.orders_submitted if sb else 0,
                "dry_run_orders": sb.dry_run_orders if sb else 0,
                "last_order_utc": eff_sb_utc,
                "last_order_contract": eff_sb_contract,
                "last_order_reason": eff_sb_reason,
                "last_error_detail": (
                    getattr(sb, "last_error_detail", None) if sb else None
                ),
                "last_eval_minute_utc": (
                    getattr(sb, "last_eval_minute_utc", None) if sb else None
                ),
                "nasdaq_gate_mode": "sqqq_inverse",
                "ignore_above_open": True,
                "tracking_market": sqqq_tracking_market,
                "history_summary": sqqq_hist_summary,
            }
            seller_hist_summary = (
                self.coordinator.option_history.get_seller_summary()
                if hasattr(self.coordinator, "option_history")
                else {}
            )
            osel_last_utc = osel.last_order_utc if osel else None
            osel_last_contract = osel.last_order_contract if osel else None
            osel_last_reason = osel.last_order_reason if osel else None
            hist_last_utc = seller_hist_summary.get("last_sell_utc")
            hist_last_contract = seller_hist_summary.get("last_sell_contract")
            hist_last_reason = seller_hist_summary.get("last_sell_reason")
            eff_sell_utc = osel_last_utc
            eff_sell_contract = osel_last_contract
            eff_sell_reason = osel_last_reason
            if hist_last_contract:
                if not eff_sell_contract:
                    eff_sell_utc = hist_last_utc
                    eff_sell_contract = hist_last_contract
                    eff_sell_reason = hist_last_reason or eff_sell_reason
                elif hist_last_utc and eff_sell_utc:
                    try:
                        hist_dt = datetime.fromisoformat(str(hist_last_utc).strip().replace("Z", "+00:00"))
                        osel_dt = datetime.fromisoformat(str(eff_sell_utc).strip().replace("Z", "+00:00"))
                        if hist_dt.tzinfo is None:
                            hist_dt = hist_dt.replace(tzinfo=UTC)
                        if osel_dt.tzinfo is None:
                            osel_dt = osel_dt.replace(tzinfo=UTC)
                        if hist_dt >= osel_dt:
                            eff_sell_utc = hist_last_utc
                            eff_sell_contract = hist_last_contract
                            eff_sell_reason = hist_last_reason or eff_sell_reason
                    except Exception:
                        pass

            option_seller_report = {
                "status": osel.last_status if osel else "not_loaded",
                "mode": osel.mode if osel else "disabled",
                "orders_submitted": osel.orders_submitted if osel else 0,
                "dry_run_orders": osel.dry_run_orders if osel else 0,
                "profit_target_orders": osel.profit_target_orders if osel else 0,
                "trailing_stop_orders": osel.trailing_stop_orders if osel else 0,
                "stop_loss_orders": osel.stop_loss_orders if osel else 0,
                "take_profit_require_profit": _cfg.OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT,
                "take_profit_min_pnl_pct": _cfg.OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT,
                "open_position_capture_mode": _cfg.OPTION_SELL_OPEN_POSITION_CAPTURE_MODE,
                "open_capture_count": osel.open_capture_count if osel else 0,
                "open_capture_errors": osel.open_capture_errors if osel else 0,
                "last_open_capture_utc": osel.last_open_capture_utc if osel else None,
                "dynamic_rules_mode": _cfg.OPTION_SELL_DYNAMIC_RULES_MODE,
                "dynamic_ratchet_tiers": _cfg.OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW,
                "dynamic_breakeven_activation_pct": _cfg.OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT,
                "dynamic_vol_adapt_enabled": _cfg.OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED,
                "dynamic_min_samples": _cfg.OPTION_SELL_DYNAMIC_MIN_SAMPLES,
                "dynamic_shadow_alerts": getattr(osel, "dynamic_shadow_alerts", 0) if osel else 0,
                "dynamic_action_orders": getattr(osel, "dynamic_action_orders", 0) if osel else 0,
                "exit_rules_config": {
                    "parms_snapshot_id": _cfg._ACTIVE_PARMS_SNAPSHOT_ID,
                    "profit_target_enabled": bool(_cfg.OPTION_SELL_PROFIT_TARGET_ENABLED),
                    "profit_target_pct": round(float(_cfg.OPTION_SELL_PROFIT_TARGET_PCT), 2),
                    "rsi_high": round(float(_cfg.OPTION_CHAIN_RSI_HIGH), 2),
                    "allowed_forecasts": sorted(list(_cfg.OPTION_SELL_ALLOWED_FORECASTS or ())),
                    "require_projection_alignment": bool(_cfg.OPTION_SELL_REQUIRE_PROJECTION_ALIGNMENT),
                    "take_profit_require_profit": bool(_cfg.OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT),
                    "take_profit_min_pnl_pct": round(float(_cfg.OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT), 2),
                    "trailing_stop_enabled": bool(_cfg.OPTION_SELL_TRAILING_STOP_ENABLED),
                    "trailing_activation_pct": round(float(_cfg.OPTION_SELL_TRAILING_ACTIVATION_PCT), 2),
                    "trailing_drawdown_pct": round(float(_cfg.OPTION_SELL_TRAILING_DRAWDOWN_PCT), 2),
                    "trailing_require_negative_velocity": bool(_cfg.OPTION_SELL_TRAILING_REQUIRE_NEGATIVE_VELOCITY),
                    "dynamic_rules_mode": str(_cfg.OPTION_SELL_DYNAMIC_RULES_MODE or "off"),
                    "dynamic_ratchet_tiers": str(_cfg.OPTION_SELL_DYNAMIC_RATCHET_TIERS_RAW or ""),
                    "dynamic_ratchet_tiers_parsed": [
                        [round(float(pk), 2), round(float(dd), 2)]
                        for pk, dd in (_cfg.OPTION_SELL_DYNAMIC_RATCHET_TIERS or ())
                    ],
                    "dynamic_breakeven_activation_pct": round(float(_cfg.OPTION_SELL_DYNAMIC_BREAKEVEN_ACTIVATION_PCT), 2),
                    "dynamic_breakeven_floor_pct": 0.5,
                    "dynamic_min_drawdown_floor_pct": 1.5,
                    "dynamic_vol_adapt_enabled": bool(_cfg.OPTION_SELL_DYNAMIC_VOL_ADAPT_ENABLED),
                    "dynamic_min_samples": int(_cfg.OPTION_SELL_DYNAMIC_MIN_SAMPLES),
                    "stop_loss_enabled": bool(_cfg.OPTION_SELL_STOP_LOSS_ENABLED),
                    "stop_loss_pct": round(float(_cfg.OPTION_SELL_STOP_LOSS_PCT), 2),
                    "stop_loss_consecutive_minutes": int(_cfg.OPTION_SELL_STOP_LOSS_CONSECUTIVE_MINUTES),
                    "stop_loss_require_kinematics": bool(_cfg.OPTION_SELL_STOP_LOSS_REQUIRE_KINEMATICS),
                    "stop_loss_hard_pct": round(float(_cfg.OPTION_SELL_STOP_LOSS_HARD_PCT), 2),
                    "stop_loss_force_market": bool(_cfg.OPTION_SELL_STOP_LOSS_FORCE_MARKET),
                    "min_hold_minutes": int(_cfg.OPTION_SELL_MIN_HOLD_MINUTES),
                    "stagnant_exit_enabled": bool(_cfg.OPTION_SELL_STAGNANT_EXIT_ENABLED),
                    "stagnant_exit_minutes": int(_cfg.OPTION_SELL_STAGNANT_EXIT_MINUTES),
                    "stagnant_exit_min_pnl_pct": round(float(_cfg.OPTION_SELL_STAGNANT_EXIT_MIN_PNL_PCT), 2),
                    "stagnant_exit_max_pnl_pct": round(float(_cfg.OPTION_SELL_STAGNANT_EXIT_MAX_PNL_PCT), 2),
                    "stagnant_exit_require_nonpositive_velocity": bool(_cfg.OPTION_SELL_STAGNANT_EXIT_REQUIRE_NONPOSITIVE_VELOCITY),
                    "eod_flatten_enabled": bool(_cfg.OPTION_SELL_EOD_FLATTEN_ENABLED),
                    "eod_flatten_time_et": str(_cfg.OPTION_SELL_EOD_FLATTEN_TIME_ET or "15:45"),
                    "eod_flatten_force_market": bool(_cfg.OPTION_SELL_EOD_FLATTEN_FORCE_MARKET),
                    "eod_flatten_min_profit_hold_pct": round(float(_cfg.OPTION_SELL_EOD_FLATTEN_MIN_PROFIT_HOLD_PCT), 2),
                    "fast_pnl_exit_enabled": bool(_cfg.OPTION_SELL_FAST_PNL_EXIT_ENABLED),
                },
                "dynamic_rules_by_symbol": (
                    lambda active_syms: {
                        sym: dict(st)
                        for sym, st in (
                            getattr(osel, "dynamic_rules_state_by_symbol", {}) if osel else {}
                        ).items()
                        if active_syms is None or sym in active_syms
                    }
                )(
                    (
                        osel._extract_active_long_symbols(
                            self.coordinator._shared_positions_cache[1]
                        )
                        if (
                            osel is not None
                            and hasattr(osel, "_extract_active_long_symbols")
                            and isinstance(
                                getattr(self.coordinator, "_shared_positions_cache", None),
                                tuple,
                            )
                            and len(self.coordinator._shared_positions_cache) == 2
                        )
                        else (
                            set()
                            if (
                                pm is not None
                                and getattr(pm, "poll_count", 0) > 0
                                and (
                                    (pm.option_count == 0)
                                    if _cfg.OPTIONS_ONLY
                                    else (pm.position_count == 0)
                                )
                            )
                            else None
                        )
                    )
                ),
                "stop_loss_watches": {
                    sym: {
                        "streak": st.get("streak", 0),
                        "pnl_pct": (
                            round(st["last_pnl_pct"], 2)
                            if st.get("last_pnl_pct") is not None
                            else None
                        ),
                        "minute_utc": st.get("last_minute_key"),
                    }
                    for sym, st in (
                        osel.stop_loss_state_by_symbol if osel else {}
                    ).items()
                    if st.get("streak", 0) > 0
                    and (
                        not (
                            pm is not None
                            and getattr(pm, "poll_count", 0) > 0
                            and (
                                (pm.option_count == 0)
                                if _cfg.OPTIONS_ONLY
                                else (pm.position_count == 0)
                            )
                        )
                    )
                },
                "peak_profit_watches": {
                    sym: {
                        "peak_pnl_pct": round(st["peak_pnl_pct"], 2),
                        "last_pnl_pct": round(st["last_pnl_pct"], 2),
                        "drawdown_pct": round(st.get("drawdown_pct", 0.0), 2),
                    }
                    for sym, st in (
                        osel.peak_profit_state_by_symbol if osel else {}
                    ).items()
                    if st.get("peak_pnl_pct", 0.0) > 0
                    and (
                        not (
                            pm is not None
                            and getattr(pm, "poll_count", 0) > 0
                            and (
                                (pm.option_count == 0)
                                if _cfg.OPTIONS_ONLY
                                else (pm.position_count == 0)
                            )
                        )
                    )
                },
                "last_order_utc": eff_sell_utc,
                "last_order_contract": eff_sell_contract,
                "last_order_reason": eff_sell_reason,
                "last_error_detail": (
                    getattr(osel, "last_error_detail", None) if osel else None
                ),
                "positions_checked": osel.last_positions_checked if osel else 0,
                "history_summary": seller_hist_summary,
            }
            latest_kinematics = {}
            kin_items = []
            kin_map = getattr(self.coordinator, "kinematics_history", None) or {}
            if isinstance(kin_map, dict):
                for _attempt in range(4):
                    try:
                        kin_items = list(kin_map.items())
                        break
                    except RuntimeError:
                        kin_items = []
            for (provider, symbol), hist in kin_items:
                if hist:
                    latest = hist[-1]
                    reg = latest.get("regime")
                    if not reg or reg == "neutral":
                        reg = classify_kinematic_regime(
                            latest.get("rsi_velocity"),
                            latest.get("rsi_acceleration"),
                            latest.get("price_velocity"),
                            latest.get("price_acceleration"),
                        )
                    latest_kinematics.setdefault(provider, {})[symbol] = {
                        "close": latest.get("close"),
                        "rsi": latest.get("rsi"),
                        "rsi_30d": latest.get("rsi_30d"),
                        "price_velocity": latest.get("price_velocity"),
                        "price_velocity_pct": latest.get("price_velocity_pct"),
                        "price_acceleration": latest.get("price_acceleration"),
                        "rsi_velocity": latest.get("rsi_velocity"),
                        "rsi_acceleration": latest.get("rsi_acceleration"),
                        "momentum_3m_pct": latest.get("momentum_3m_pct"),
                        "ema_slope": latest.get("ema_slope"),
                        "regime": reg,
                        "timestamp": latest.get("timestamp"),
                    }

            cc_entry = _get_provider_registry().get("CHART_CAPTURE", {})
            cc = cc_entry.get("router")
            chart_capture_report = (
                cc.get_status()
                if cc is not None and hasattr(cc, "get_status")
                else {
                    "status": cc.last_status if cc else "not_loaded",
                    "enabled": cc.enabled if cc else False,
                    "thread_alive": False,
                    "thread_name": None,
                    "ini_enabled": _read_chart_capture_ini_enabled(),
                    "output_dir": str(cc.output_dir) if cc else _cfg.CHART_CAPTURE_DIR,
                    "captures_total": cc.captures_total if cc else 0,
                    "last_capture_utc": cc.last_capture_utc if cc else None,
                    "last_capture_symbol_count": (
                        cc.last_capture_symbol_count if cc else 0
                    ),
                }
            )

            tv_entry = _get_provider_registry().get("TRADINGVIEW", {})
            tv = tv_entry.get("router")
            tv_report = (
                tv.get_stats() if tv is not None and hasattr(tv, "get_stats") else None
            )

            pw_entry = _get_provider_registry().get("PARMS_WATCHER", {})
            pw = pw_entry.get("router")
            if pw is not None and hasattr(pw, "get_status"):
                parms_watcher_report = pw.get_status()
            else:
                cfg_p = _cfg.resolve_parms_ini_path()
                parms_watcher_report = {
                    "status": "not_loaded",
                    "changed": False,
                    "exists": cfg_p.is_file(),
                    "path": str(cfg_p),
                    "filename": cfg_p.name,
                    "restarting": False,
                }

            status_report = {
                "app_version": _cfg.APP_VERSION,
                "run_id": _get_run_id(),
                "instance_owner": _cfg.INSTANCE_OWNER,
                "history_max_bars": _cfg.HISTORY_MAX_BARS,
                "display_timezone": {
                    "setting": _cfg.DISPLAY_TIMEZONE_SETTING,
                    "iana": _cfg.DISPLAY_TZ_IANA,
                    "abbr": display_tz_abbr(),
                },
                "option_trading": {
                    "optionchainprovider": _cfg.OPTION_CHAIN_PROVIDER,
                    "transactionprovider": _cfg.OPTION_TRANSACTION_PROVIDER,
                    "tastytrade_transaction_env": _cfg.TASTYTRADE_TRANSACTION_ENV,
                    "chain_cooldown_seconds": _cfg.OPTION_CHAIN_RSI_COOLDOWN_SECONDS,
                    "chain_pacing_seconds": _cfg.OPTION_CHAIN_PACING_SECONDS,
                    "chain_include_greeks": _cfg.OPTION_CHAIN_INCLUDE_GREEKS,
                    "history_max_bars": _cfg.OPTION_HISTORY_MAX_BARS,
                    "pre_entry_lookback_minutes": _cfg.OPTION_HISTORY_PRE_ENTRY_MINUTES,
                    "position_poll_seconds": _cfg.OPTION_POSITION_POLL_SECONDS,
                    "open_position_poll_seconds": _cfg.OPTION_OPEN_POSITION_POLL_SECONDS,
                },
                "dashboard_server": {
                    "host": self.host,
                    "port": int(self.port),
                    "analyze_day_enabled": bool(_cfg.ANALYZE_DAY_ENABLED),
                    "hide_legacy_main_pnl": bool(_cfg.HIDE_LEGACY_MAIN_PNL),
                },
                "webhook_server": {
                    "host": _cfg.WEBHOOK_HOST,
                    "port": int(_cfg.WEBHOOK_PORT),
                },
                "provider_priority": list(_provider_priority_order()),
                "dashboard_ssl": {
                    "enabled": bool(_cfg.DASHBOARD_SSL_ENABLED),
                    "mode": _cfg.DASHBOARD_SSL_MODE,
                    "active": bool(getattr(self, "ssl_active", False)),
                    "cert_path": getattr(self, "ssl_cert_path", None),
                },
                "dashboard_auth": {
                    "enabled": self._is_auth_active(),
                    "cookie_name": self._auth_cookie_name,
                    "session_ttl_hours": _cfg.DASHBOARD_SESSION_TTL_HOURS,
                    "inactivity_timeout_minutes": _cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES,
                },
                "connected_providers": self.coordinator.connected,
                "tracked_instruments": self.coordinator.symbols,
                "unique_symbols_count": len(self.coordinator.symbols),
                "total_stream_feeds": len(self.coordinator.kinematics_history),
                "next_due_minute_utc": self.coordinator.next_minute.isoformat(),
                "next_bar_close_utc": (self.coordinator.next_minute + MINUTE).isoformat(),
                "next_finalize_utc": (
                    self.coordinator.next_minute + MINUTE + self.coordinator.delay
                ).isoformat(),
                "summary_delay_seconds": float(self.coordinator.delay.total_seconds()),
                "early_finalize_on_complete": bool(
                    self.coordinator.early_finalize_on_complete
                ),
                "early_finalize_min_delay_seconds": float(
                    self.coordinator.early_finalize_min_delay.total_seconds()
                ),
                "early_finalize_quorum_pct": float(
                    getattr(self.coordinator, "early_finalize_quorum_pct", 100.0)
                ),
                "early_finalize_primary_only": bool(
                    getattr(self.coordinator, "early_finalize_primary_only", True)
                ),
                "early_finalized_count": int(self.coordinator.early_finalized_count),
                "last_finalize_latency_seconds": self.coordinator.last_finalize_latency_seconds,
                "server_time_utc": datetime.now(UTC).isoformat(),
                "market_status": {
                    "is_regular_open": bool(regular_session(datetime.now(UTC))),
                    "is_extended_open": bool(extended_session(datetime.now(UTC))),
                    "is_trading_day": session_bounds(datetime.now(UTC).astimezone(MARKET_TZ).date()) is not None,
                    "session_mode": str(_cfg.RSI_SESSION_MODE or "regular"),
                },
                "pending_queue_size": len(self.coordinator.pending),
                "loaded_providers": [
                    k
                    for k in _get_provider_registry().keys()
                    if k
                    not in {
                        "POSITIONS_MONITOR",
                        "OPTION_BUYER",
                        "SQQQ_BUYER",
                        "OPTION_SELLER",
                        "CHART_CAPTURE",
                        "OPTION_CHAIN_COLLECTOR",
                        "NASDAQ_TRACKER",
                        "SQQQ_NASDAQ_TRACKER",
                        "PARMS_WATCHER",
                    }
                ],
                "options_only": _cfg.OPTIONS_ONLY,
                "position_monitor": position_monitor_report,
                "option_buyer": option_buyer_report,
                "sqqq_buyer": sqqq_buyer_report,
                "option_seller": option_seller_report,
                "chart_capture": chart_capture_report,
                "tradingview_webhook": tv_report,
                "parms_watcher": parms_watcher_report,
                "nasdaq_market": (
                    self.coordinator.nasdaq_tracker.get_status()
                    if getattr(self.coordinator, "nasdaq_tracker", None) is not None
                    else None
                ),
                "sqqq_tracking_market": sqqq_tracking_market,
                "rsi_30d": (
                    self.coordinator.daily_rsi30_tracker.get_status()
                    if getattr(self.coordinator, "daily_rsi30_tracker", None) is not None
                    else None
                ),
                "latest_kinematics": latest_kinematics,
            }
            return jsonify(status="ok", metrics=_sanitize_json_payload(status_report)), 200

        @app.route("/cli/chart-capture", methods=["GET", "POST"])
        def control_chart_capture():
            cc_entry = _get_provider_registry().get("CHART_CAPTURE", {})
            cc = cc_entry.get("router")
            if cc is None:
                return (
                    jsonify(
                        status="error", message="CHART_CAPTURE manager is not loaded"
                    ),
                    503,
                )

            if request.method == "GET":
                return jsonify(status="ok", chart_capture=cc.get_status()), 200

            payload = request.get_json(force=True, silent=True) or {}
            action = str(payload.get("action") or "status").strip().lower()
            if action == "toggle":
                action = "stop" if cc.enabled else "start"

            if action == "status":
                return jsonify(status="ok", chart_capture=cc.get_status()), 200
            if action not in {"start", "stop"}:
                return (
                    jsonify(
                        status="error",
                        message="action must be 'start', 'stop', 'toggle', or 'status'",
                    ),
                    400,
                )

            def apply_action():
                if action == "start":
                    return cc.start_capture(persist_ini=True)
                return cc.stop_capture(persist_ini=True)

            future = asyncio.run_coroutine_threadsafe(
                asyncio.to_thread(apply_action), self.loop
            )
            result = future.result(timeout=10.0)
            return (
                jsonify(
                    status="ok",
                    action=action,
                    message=f"Chart capture thread {'started' if action == 'start' else 'stopped'} and lib/parms.ini updated.",
                    chart_capture=result,
                ),
                200,
            )

        @app.post("/cli/finalize")
        def force_finalize():
            def run_finalize():
                return self.coordinator.finalize_due()

            future = asyncio.run_coroutine_threadsafe(
                asyncio.to_thread(run_finalize), self.loop
            )
            emitted = future.result(timeout=5.0)
            return (
                jsonify(
                    status="ok", message=f"Flush complete. Emitted {emitted} summaries."
                ),
                200,
            )

        @app.post("/cli/inject")
        def inject_bar():
            payload = request.get_json(force=True, silent=True) or {}
            provider = payload.get("provider")
            symbol = payload.get("symbol")
            price = payload.get("price")
            raw_time = payload.get("timestamp") or datetime.now(UTC).isoformat()

            if not provider or not symbol or price is None:
                return jsonify(status="error", message="Missing parameters"), 400

            try:
                target_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))

                def process_submission():
                    return self.coordinator.submit(
                        provider=provider,
                        symbol=symbol,
                        timestamp=target_time,
                        close=price,
                        source="CLI_MANUAL_INJECT",
                        kind="bar",
                    )

                future = asyncio.run_coroutine_threadsafe(
                    asyncio.to_thread(process_submission), self.loop
                )
                accepted = future.result(timeout=5.0)
                return (
                    jsonify(status="ok", processed=True, summary_accepted=accepted),
                    200,
                )
            except Exception as e:
                return jsonify(status="error", message=str(e)), 400

        # --- NEW: Reconnect endpoint ---
        @app.post("/cli/reconnect")
        def reconnect_provider():
            payload = request.get_json(force=True, silent=True) or {}
            provider = (payload.get("provider") or "").upper()

            if provider not in _get_provider_registry():
                return (
                    jsonify(
                        status="error",
                        message=f"Provider '{provider}' is not configured or enabled.",
                    ),
                    400,
                )

            async def trigger_reconnect():
                entry = _get_provider_registry()[provider]
                old_task = entry["task"]
                router = entry["router"]

                # Cancel running task loop gracefully
                if old_task and not old_task.done():
                    old_task.cancel()
                    try:
                        await old_task
                    except asyncio.CancelledError:
                        pass

                # Reset connection state in case it was stuck on True
                self.coordinator.set_connected(provider, False)

                # Spawn clean instance run loop inside our main event loop
                new_task = asyncio.create_task(
                    _run_provider_isolated(router, self.coordinator), name=provider
                )
                entry["task"] = new_task
                return True

            future = asyncio.run_coroutine_threadsafe(trigger_reconnect(), self.loop)
            future.result(
                timeout=10.0
            )  # Blocks thread cleanly until replacement task is mounted

            return (
                jsonify(
                    status="ok",
                    message=f"Reconnection cycle triggered for provider: {provider}",
                ),
                200,
            )

        @app.post("/cli/restart")
        def trigger_graceful_restart():
            csrf_err = _verify_same_origin_mutation_request(request)
            if csrf_err is not None:
                return csrf_err

            payload = request.get_json(force=True, silent=True) or {}
            raw_reason = str(
                (payload.get("reason") if isinstance(payload, dict) else None)
                or "dashboard_restart"
            ).strip()
            clean_reason = re.sub(r"[^a-zA-Z0-9_.-]+", "_", raw_reason).strip("_")[:48] or "dashboard_restart"

            pw_entry = _get_provider_registry().get("PARMS_WATCHER", {})
            pw = pw_entry.get("router")
            ok, detail = _request_graceful_restart(reason=clean_reason)
            if not ok:
                return jsonify(status="error", message=detail), 503

            if pw is not None and hasattr(pw, "mark_restarting"):
                pw.mark_restarting(True)

            resp = make_response(
                jsonify(
                    status="ok",
                    restarting=True,
                    previous_run_id=_get_run_id(),
                    reason=clean_reason,
                    message=f"Graceful restart initiated ({clean_reason}); reloading configured parms.ini...",
                ),
                200,
            )
            resp.headers["Cache-Control"] = "no-store"
            return resp

        return app

    def serve(self):
        while not self.stop.is_set():
            self.server.handle_request()
        self.server.server_close()

    async def run(self):
        import threading
        from werkzeug.serving import ThreadedWSGIServer, WSGIRequestHandler

        _is_benign = self._is_benign_disconnect_error

        class BoundedRequestHandler(WSGIRequestHandler):
            def setup(self):
                super().setup()
                self.connection.settimeout(5.0)

            def run_wsgi(self):
                try:
                    return super().run_wsgi()
                except Exception as exc:
                    if _is_benign(exc):
                        self.close_connection = True
                        return
                    raise

            def make_environ(self):
                env = super().make_environ()
                if isinstance(self.connection, ssl.SSLSocket):
                    env["wsgi.url_scheme"] = "https"
                return env

        lan_ip = get_lan_ip()
        ssl_ctx = self._ensure_dashboard_ssl_context(lan_ip=lan_ip)
        ssl_mode = str(_cfg.DASHBOARD_SSL_MODE or "auto").strip().lower()
        AdaptiveServer = self.build_adaptive_server_class(ThreadedWSGIServer)

        try:
            self.server = AdaptiveServer(
                self.host,
                self.port,
                self.app,
                handler=BoundedRequestHandler,
                ssl_context=ssl_ctx,
                ssl_mode=ssl_mode,
            )
        except TypeError:
            self.server = AdaptiveServer(
                self.host,
                self.port,
                self.app,
                BoundedRequestHandler,
                ssl_context=ssl_ctx,
                ssl_mode=ssl_mode,
            )
        self.server.request_queue_size = 64
        self.server.timeout = 0.5
        self.thread = threading.Thread(
            target=self.serve, name="CLI-Admin-Server", daemon=True
        )
        self.thread.start()

        logging.info(
            "=================================================================="
        )
        logging.info(
            "RSI & Kinematics Web Dashboard Ready (ssl=%s mode=%s):",
            self.ssl_active,
            ssl_mode,
        )
        if self.ssl_active:
            logging.info("  -> Local Machine (HTTPS): https://127.0.0.1:%d/", self.port)
        if (not self.ssl_active) or ssl_mode != "https":
            logging.info("  -> Local Machine (HTTP):  http://127.0.0.1:%d/", self.port)
        if self.host == "0.0.0.0":
            if lan_ip and lan_ip != "127.0.0.1":
                if self.ssl_active:
                    logging.info(
                        "  -> Subnet / LAN (HTTPS):  https://%s:%d/ (self-signed SAN cert)",
                        lan_ip,
                        self.port,
                    )
                if (not self.ssl_active) or ssl_mode != "https":
                    logging.info(
                        "  -> Subnet / LAN (HTTP):   http://%s:%d/ (accessible from other machines)",
                        lan_ip,
                        self.port,
                    )
            else:
                proto = "https" if self.ssl_active else "http"
                logging.info(
                    "  -> Subnet / LAN:    %s://<HOST_IP>:%d/ (bound to 0.0.0.0)",
                    proto,
                    self.port,
                )
        else:
            proto = "https" if self.ssl_active else "http"
            logging.info(
                "  -> Bound Host:      %s://%s:%d/", proto, self.host, self.port
            )
        logging.info(
            "=================================================================="
        )
        try:
            while not self.stop.is_set():
                await asyncio.sleep(1.0)
        finally:
            self.stop.set()
            await asyncio.to_thread(self.thread.join, 2.5)
            if self.server is not None and self.thread is not None and self.thread.is_alive():
                try:
                    self.server.server_close()
                except Exception:
                    pass

