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
    analyze_day_trades,
    analyze_findbest_contract,
    analyze_option_chain_strikes,
    build_kinematics_snapshot_data,
    build_symbol_kinematics_history,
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
from lib.multistream.time_utils import (
    MINUTE,
    UTC,
    display_tz_abbr,
)

__all__ = [
    "AdminCliProvider",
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


def set_web_runtime(
    *,
    run_id=None,
    provider_registry=None,
    run_provider_isolated_fn=None,
) -> None:
    """Register runtime hooks from multiStreamRSI.py into the admin web server."""
    global _RUN_ID, _PROVIDER_REGISTRY, _RUN_PROVIDER_ISOLATED
    if run_id is not None:
        _RUN_ID = str(run_id)
    if provider_registry is not None:
        _PROVIDER_REGISTRY = provider_registry
    if run_provider_isolated_fn is not None:
        _RUN_PROVIDER_ISOLATED = run_provider_isolated_fn


def _get_run_id() -> str:
    return _RUN_ID


def _get_provider_registry() -> dict:
    return _PROVIDER_REGISTRY if isinstance(_PROVIDER_REGISTRY, dict) else {}


def _run_provider_isolated(router, coordinator):
    if callable(_RUN_PROVIDER_ISOLATED):
        return _RUN_PROVIDER_ISOLATED(router, coordinator)
    raise RuntimeError("run_provider_isolated runtime hook has not been registered")


_INSTANCE_OWNER_THEMES = (
    {
        "stripe": "from-cyan-500 via-sky-400 to-indigo-500",
        "header_badge": "bg-cyan-500/15 text-cyan-200 border-cyan-400/40 shadow-sm shadow-cyan-500/10",
        "panel_chip": "bg-cyan-500/10 text-cyan-300 border-cyan-500/30",
        "dot": "bg-cyan-400",
    },
    {
        "stripe": "from-amber-500 via-yellow-400 to-orange-500",
        "header_badge": "bg-amber-500/15 text-amber-200 border-amber-400/40 shadow-sm shadow-amber-500/10",
        "panel_chip": "bg-amber-500/10 text-amber-300 border-amber-500/30",
        "dot": "bg-amber-400",
    },
    {
        "stripe": "from-emerald-500 via-teal-400 to-cyan-500",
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
        "stripe": "from-sky-500 via-blue-400 to-cyan-500",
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
        f'<span class="inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[10px] font-medium normal-case tracking-normal border {theme["panel_chip"]} shrink-0" '
        f'title="Instance owner &amp; transaction provider">'
        f'<span class="w-1.5 h-1.5 rounded-full {theme["dot"]} shrink-0"></span>'
        f'<span class="mono font-semibold">{escaped}</span>'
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

def get_lan_ip():
    """Detect LAN IP of current machine for subnet/remote browser access."""
    import socket

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(0.2)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


_DOCS_PREFERRED_ORDER = (
    "README.md",
    "docs/CHANGELOG.md",
    "docs/TRADING_ALGORITHMS_AND_RISK.md",
    "docs/OPTION_BUYER_GUIDE.md",
    "docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md",
    "docs/FRONTEND_DASHBOARD.md",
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


class AdminCliProvider:
    _AUTH_COOKIE_NAME = "msi_dashboard_auth"
    _AUTH_MAX_FAILURES = 10
    _AUTH_LOCKOUT_SECONDS = 60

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
        self.app = self.create_app()

    @staticmethod
    def _is_auth_active():
        return bool(_cfg.DASHBOARD_AUTH_ENABLED and _cfg.DASHBOARD_PASSWORD)

    @staticmethod
    def _inactivity_timeout_seconds():
        try:
            mins = int(_cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)
        except (TypeError, ValueError):
            mins = 0
        return max(0, mins) * 60

    @staticmethod
    def _password_fingerprint():
        return hashlib.sha256(str(_cfg.DASHBOARD_PASSWORD).encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _safe_next_url(raw_next):
        candidate = str(raw_next or "/").strip()
        if (
            not candidate
            or not candidate.startswith("/")
            or candidate.startswith("//")
            or candidate.startswith("/\\")
            or candidate.startswith("/login")
            or candidate.startswith("/auth/")
        ):
            return "/"
        return candidate

    def _verify_password(self, candidate):
        if not self._is_auth_active():
            return True
        if not isinstance(candidate, str) or not candidate:
            return False
        return hmac.compare_digest(candidate, str(_cfg.DASHBOARD_PASSWORD))

    def _prune_sessions_locked(self, now: float):
        max_ttl = max(3600, int(_cfg.DASHBOARD_SESSION_TTL_HOURS or 24) * 3600)
        idle_sec = self._inactivity_timeout_seconds()
        expired = []
        for sid, meta in self._active_sessions.items():
            if (now - meta.get("created_at", now)) >= max_ttl:
                expired.append(sid)
            elif idle_sec > 0 and (now - meta.get("last_active", now)) >= idle_sec:
                expired.append(sid)
        for sid in expired:
            self._active_sessions.pop(sid, None)

    def _issue_auth_token(self):
        now = time.time()
        ttl = max(3600, int(_cfg.DASHBOARD_SESSION_TTL_HOURS or 24) * 3600)
        sid = secrets.token_hex(12)
        payload = {
            "iat": int(now),
            "exp": int(now) + ttl,
            "pwd": self._password_fingerprint(),
            "nonce": sid,
        }
        with self._auth_lock:
            self._prune_sessions_locked(now)
            self._active_sessions[sid] = {"created_at": now, "last_active": now}
        payload_b64 = base64.urlsafe_b64encode(
            json.dumps(payload, separators=(",", ":")).encode("utf-8")
        ).decode("ascii")
        sig = hmac.new(
            self._auth_signing_key, payload_b64.encode("ascii"), hashlib.sha256
        ).hexdigest()
        return f"{payload_b64}.{sig}"

    def _revoke_auth_token(self, token):
        if not token or not isinstance(token, str) or "." not in token:
            return
        try:
            payload_b64, _ = token.split(".", 1)
            padded = payload_b64 + "=" * (-len(payload_b64) % 4)
            payload = json.loads(
                base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
            )
            sid = str(payload.get("nonce") or "")
            if sid:
                with self._auth_lock:
                    self._active_sessions.pop(sid, None)
        except Exception:
            pass

    def _validate_auth_token(self, token, touch_activity=False):
        """Return (ok: bool, reason: str|None)."""
        if not token or not isinstance(token, str) or "." not in token:
            return False, "missing_token"
        try:
            payload_b64, sig = token.split(".", 1)
            expected_sig = hmac.new(
                self._auth_signing_key, payload_b64.encode("ascii"), hashlib.sha256
            ).hexdigest()
            if not hmac.compare_digest(sig, expected_sig):
                return False, "invalid_token"
            padded = payload_b64 + "=" * (-len(payload_b64) % 4)
            payload = json.loads(
                base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
            )
            now = time.time()
            if float(payload.get("exp", 0)) <= now:
                return False, "session_expired"
            if not hmac.compare_digest(
                str(payload.get("pwd", "")), self._password_fingerprint()
            ):
                return False, "password_changed"

            sid = str(payload.get("nonce") or "")
            idle_sec = self._inactivity_timeout_seconds()
            with self._auth_lock:
                self._prune_sessions_locked(now)
                sess = self._active_sessions.get(sid)
                if sess is None:
                    # Also handle case where session timed out or user signed out
                    if idle_sec > 0:
                        return False, "inactivity_timeout"
                    return False, "session_revoked"
                if idle_sec > 0 and (now - sess.get("last_active", now)) >= idle_sec:
                    self._active_sessions.pop(sid, None)
                    return False, "inactivity_timeout"
                if touch_activity:
                    sess["last_active"] = now
            return True, None
        except Exception:
            return False, "invalid_token"

    def _verify_auth_token(self, token, touch_activity=False):
        ok, _ = self._validate_auth_token(token, touch_activity=touch_activity)
        return ok

    def _client_rate_key(self, req):
        xff = req.headers.get("X-Forwarded-For", "")
        if xff:
            first = xff.split(",")[0].strip()
            if first:
                return first
        return req.remote_addr or "unknown"

    def _check_auth_rate_limit(self, key):
        now = time.time()
        cutoff = now - self._AUTH_LOCKOUT_SECONDS
        with self._auth_lock:
            recent = [t for t in self._auth_failures.get(key, []) if t > cutoff]
            self._auth_failures[key] = recent
            if len(recent) >= self._AUTH_MAX_FAILURES:
                retry_after = max(
                    1, int(math.ceil(recent[0] + self._AUTH_LOCKOUT_SECONDS - now))
                )
                return False, retry_after
        return True, 0

    def _record_auth_failure(self, key):
        now = time.time()
        cutoff = now - self._AUTH_LOCKOUT_SECONDS
        with self._auth_lock:
            recent = [t for t in self._auth_failures.get(key, []) if t > cutoff]
            recent.append(now)
            self._auth_failures[key] = recent

    def _clear_auth_failures(self, key):
        with self._auth_lock:
            self._auth_failures.pop(key, None)

    @staticmethod
    def _request_counts_as_user_activity(req):
        path = getattr(req, "path", "") or ""
        method = (getattr(req, "method", "GET") or "GET").upper()
        if path == "/auth/heartbeat":
            return True
        if path in {"/", "/dashboard", "/kinematics"} and method == "GET":
            return True
        if method == "POST" and path in {
            "/cli/inject",
            "/cli/finalize",
            "/cli/reconnect",
            "/cli/chart-capture",
            "/api/option-history/refresh",
        }:
            return True
        return False

    def _authenticate_request_detail(self, req, touch_activity=False):
        """Return (ok: bool, reason: str|None)."""
        if not self._is_auth_active():
            return True, None
        hdr_pwd = req.headers.get("X-Dashboard-Password")
        if hdr_pwd and self._verify_password(hdr_pwd):
            return True, None
        token = req.cookies.get(self._auth_cookie_name)
        return self._validate_auth_token(token, touch_activity=touch_activity)

    def _is_request_authenticated(self, req, touch_activity=False):
        ok, _ = self._authenticate_request_detail(req, touch_activity=touch_activity)
        return ok

    def create_app(self):
        from flask import Flask, request, jsonify, redirect, make_response

        app = Flask("admin_cli_interface", static_folder=None)
        app.config["MAX_CONTENT_LENGTH"] = 16384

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
                            else "Authentication required"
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
            if safe_next != "/":
                params.append(f"next={urllib.parse.quote(safe_next, safe='/')}")
            target = f"/login?{'&'.join(params)}" if params else "/login"
            resp = make_response(redirect(target, code=302))
            resp.headers["Cache-Control"] = "no-store"
            return resp

        @app.get("/login")
        def login_page():
            safe_next = self._safe_next_url(request.args.get("next", "/"))
            if not self._is_auth_active() or self._is_request_authenticated(
                request, touch_activity=False
            ):
                return redirect(safe_next, code=302)
            notice_msg = ""
            if str(request.args.get("reason") or "").strip().lower() == "idle":
                mins = int(_cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)
                if mins > 0:
                    notice_msg = f"Session closed after {mins} minute{'s' if mins != 1 else ''} of inactivity. Enter your password to continue."
                else:
                    notice_msg = "Session closed due to inactivity. Enter your password to continue."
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

            if not self._is_auth_active():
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

            if not self._verify_password(candidate):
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
                    "__NASDAQ_SYMBOL__",
                    str(_cfg.NASDAQ_SYMBOL or "QQQ"),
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

        @app.get("/api/kinematics")
        def get_kinematics():
            try:
                raw_limit = request.args.get("history_limit", "20")
                hist_limit = max(2, min(_cfg.KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
            except (TypeError, ValueError):
                hist_limit = 20
            snap = build_kinematics_snapshot_data(
                self.coordinator, history_limit=hist_limit
            )
            return jsonify(status="ok", run_id=_get_run_id(), **snap), 200

        @app.get("/api/kinematics/history")
        def get_kinematics_symbol_history():
            symbol = str(request.args.get("symbol") or "").strip().upper()
            if not symbol:
                return jsonify(status="error", message="Missing symbol parameter"), 400
            try:
                raw_limit = request.args.get("limit", str(_cfg.KINEMATICS_HISTORY_MAX_BARS))
                hist_limit = max(2, min(_cfg.KINEMATICS_HISTORY_MAX_BARS, int(raw_limit)))
            except (TypeError, ValueError):
                hist_limit = _cfg.KINEMATICS_HISTORY_MAX_BARS
            payload = build_symbol_kinematics_history(
                self.coordinator, symbol, history_limit=hist_limit
            )
            return jsonify(status="ok", run_id=_get_run_id(), **payload), 200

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
                return (
                    jsonify(
                        status="error", message="Option history tracker unavailable"
                    ),
                    503,
                )
            return (
                jsonify(status="ok", **self.coordinator.option_history.get_snapshot()),
                200,
            )

        @app.get("/api/option-logs")
        def get_option_logs():
            try:
                raw_limit = request.args.get("limit", "40000")
                parsed_limit = int(raw_limit)
                limit = (
                    0 if parsed_limit <= 0 else max(20, min(100000, parsed_limit))
                )
            except (TypeError, ValueError):
                limit = 40000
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
            )
            return (
                jsonify(
                    status="ok",
                    run_id=_get_run_id(),
                    filters={
                        "stream": str(stream_filter).strip() or "all",
                        "decision": str(decision_filter).strip() or "all",
                        "q": str(search_query).strip(),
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
                        "limit_per_file": limit_per_file,
                    },
                    **payload,
                ),
                200,
            )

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
                result = analyze_day_trades(
                    coordinator=self.coordinator,
                    date_str=raw_date,
                    from_date_str=raw_from,
                    to_date_str=raw_to,
                    list_dates_only=list_only,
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
            os_entry = _get_provider_registry().get("OPTION_SELLER", {})
            osel = os_entry.get("router")
            t_client = (
                (pm.client if pm and pm.client else None)
                or (ob.client if ob and ob.client else None)
                or (osel.client if osel and osel.client else None)
            )
            o_client = (ob.option_data_client if ob else None) or (
                osel.option_data_client if osel else None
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
            return (
                jsonify(status="ok", **self.coordinator.option_history.get_snapshot()),
                200,
            )

        @app.route("/cli/status", methods=["GET", "POST"])
        def get_status():
            pm_entry = _get_provider_registry().get("POSITIONS_MONITOR", {})
            pm = pm_entry.get("router")
            ob_entry = _get_provider_registry().get("OPTION_BUYER", {})
            ob = ob_entry.get("router")
            os_entry = _get_provider_registry().get("OPTION_SELLER", {})
            osel = os_entry.get("router")

            position_monitor_report = {
                "provider": (
                    pm.transaction_provider if pm else _cfg.OPTION_TRANSACTION_PROVIDER
                ),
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
                "active_equity_positions": pm.equity_count if pm else 0,
                "active_option_positions": pm.option_count if pm else 0,
                "active_total_positions": pm.position_count if pm else 0,
                "account": (
                    dict(pm.account_snapshot)
                    if (pm and isinstance(getattr(pm, "account_snapshot", None), dict))
                    else None
                ),
            }
            option_buyer_report = {
                "status": ob.last_status if ob else "not_loaded",
                "mode": ob.mode if ob else "disabled",
                "orders_submitted": ob.orders_submitted if ob else 0,
                "dry_run_orders": ob.dry_run_orders if ob else 0,
                "last_order_utc": ob.last_order_utc if ob else None,
                "last_order_contract": ob.last_order_contract if ob else None,
                "last_order_reason": ob.last_order_reason if ob else None,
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
                "contract_target_delta": _cfg.OPTION_BUY_CONTRACT_TARGET_DELTA,
                "contract_delta_min": _cfg.OPTION_BUY_CONTRACT_DELTA_MIN,
                "contract_delta_max": _cfg.OPTION_BUY_CONTRACT_DELTA_MAX,
                "contract_min_open_interest": _cfg.OPTION_BUY_CONTRACT_MIN_OPEN_INTEREST,
                "contract_min_volume": _cfg.OPTION_BUY_CONTRACT_MIN_VOLUME,
                "contract_budget_stepdown": _cfg.OPTION_BUY_CONTRACT_BUDGET_STEPDOWN,
                "entry_window_start_et": _cfg.OPTION_BUY_ENTRY_WINDOW_START_ET,
                "entry_window_end_et": _cfg.OPTION_BUY_ENTRY_WINDOW_END_ET,
                "nasdaq_must_be_positive": bool(_cfg.NASDAQ_MUST_BE_POSITIVE),
                "nasdaq_symbol": str(_cfg.NASDAQ_SYMBOL or "QQQ"),
                "rsi_30d_enabled": bool(_cfg.RSI_30D_ENABLED),
                "rsi_30d_min": float(_cfg.RSI_30D_MIN),
                "history_summary": (
                    self.coordinator.option_history.get_buyer_summary()
                    if hasattr(self.coordinator, "option_history")
                    else {}
                ),
            }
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
                "dynamic_rules_by_symbol": {
                    sym: dict(st)
                    for sym, st in (
                        getattr(osel, "dynamic_rules_state_by_symbol", {}) if osel else {}
                    ).items()
                },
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
                },
                "last_order_utc": osel.last_order_utc if osel else None,
                "last_order_contract": osel.last_order_contract if osel else None,
                "last_order_reason": osel.last_order_reason if osel else None,
                "last_error_detail": (
                    getattr(osel, "last_error_detail", None) if osel else None
                ),
                "positions_checked": osel.last_positions_checked if osel else 0,
                "history_summary": (
                    self.coordinator.option_history.get_seller_summary()
                    if hasattr(self.coordinator, "option_history")
                    else {}
                ),
            }
            latest_kinematics = {}
            for (provider, symbol), hist in self.coordinator.kinematics_history.items():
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
                },
                "dashboard_server": {
                    "host": self.host,
                    "port": int(self.port),
                    "analyze_day_enabled": bool(_cfg.ANALYZE_DAY_ENABLED),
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
                "early_finalized_count": int(self.coordinator.early_finalized_count),
                "last_finalize_latency_seconds": self.coordinator.last_finalize_latency_seconds,
                "server_time_utc": datetime.now(UTC).isoformat(),
                "pending_queue_size": len(self.coordinator.pending),
                "loaded_providers": [
                    k
                    for k in _get_provider_registry().keys()
                    if k
                    not in {
                        "POSITIONS_MONITOR",
                        "OPTION_BUYER",
                        "OPTION_SELLER",
                        "CHART_CAPTURE",
                        "OPTION_CHAIN_COLLECTOR",
                        "NASDAQ_TRACKER",
                    }
                ],
                "options_only": _cfg.OPTIONS_ONLY,
                "position_monitor": position_monitor_report,
                "option_buyer": option_buyer_report,
                "option_seller": option_seller_report,
                "chart_capture": chart_capture_report,
                "tradingview_webhook": tv_report,
                "nasdaq_market": (
                    self.coordinator.nasdaq_tracker.get_status()
                    if getattr(self.coordinator, "nasdaq_tracker", None) is not None
                    else None
                ),
                "rsi_30d": (
                    self.coordinator.daily_rsi30_tracker.get_status()
                    if getattr(self.coordinator, "daily_rsi30_tracker", None) is not None
                    else None
                ),
                "latest_kinematics": latest_kinematics,
            }
            return jsonify(status="ok", metrics=status_report), 200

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

        return app

    def _generate_self_signed_cert(
        self, cert_path: Path, key_path: Path, lan_ip: str = None
    ):
        cert_path.parent.mkdir(parents=True, exist_ok=True)
        key_path.parent.mkdir(parents=True, exist_ok=True)

        san_hosts = ["localhost", socket.gethostname()]
        san_ips = ["127.0.0.1", "::1"]
        for cand in (self.host, lan_ip):
            if not cand or cand in {"0.0.0.0", "::"}:
                continue
            try:
                ipaddress.ip_address(cand)
                if cand not in san_ips:
                    san_ips.append(cand)
            except ValueError:
                if cand not in san_hosts:
                    san_hosts.append(cand)

        try:
            from cryptography import x509
            from cryptography.hazmat.primitives import hashes, serialization
            from cryptography.hazmat.primitives.asymmetric import rsa
            from cryptography.x509.oid import NameOID

            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            now = datetime.now(UTC)
            subject = issuer = x509.Name(
                [
                    x509.NameAttribute(
                        NameOID.COMMON_NAME,
                        str(san_ips[-1] if san_ips else "localhost"),
                    )
                ]
            )
            alt_names = [x509.DNSName(h) for h in san_hosts if h]
            for ip_s in san_ips:
                alt_names.append(x509.IPAddress(ipaddress.ip_address(ip_s)))
            cert = (
                x509.CertificateBuilder()
                .subject_name(subject)
                .issuer_name(issuer)
                .public_key(key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now - timedelta(days=1))
                .not_valid_after(now + timedelta(days=825))
                .add_extension(x509.SubjectAlternativeName(alt_names), critical=False)
                .add_extension(
                    x509.BasicConstraints(ca=False, path_length=None), critical=True
                )
                .sign(key, hashes.SHA256())
            )
            key_path.write_bytes(
                key.private_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PrivateFormat.TraditionalOpenSSL,
                    encryption_algorithm=serialization.NoEncryption(),
                )
            )
            cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
            return True
        except ImportError:
            pass

        san_entries = [f"DNS:{h}" for h in san_hosts if h] + [
            f"IP:{i}" for i in san_ips if i
        ]
        cn = san_ips[-1] if san_ips else "localhost"
        cmd = [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key_path),
            "-out",
            str(cert_path),
            "-days",
            "825",
            "-subj",
            f"/CN={cn}",
            "-addext",
            f"subjectAltName={','.join(san_entries)}",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if res.returncode != 0:
            raise RuntimeError(
                f"openssl req failed: {(res.stderr or res.stdout or '').strip()}"
            )
        return True

    def _ensure_dashboard_ssl_context(self, lan_ip: str = None):
        mode = str(_cfg.DASHBOARD_SSL_MODE or "auto").strip().lower()
        if not _cfg.DASHBOARD_SSL_ENABLED or mode == "http":
            self.ssl_active = False
            self.ssl_cert_path = None
            return None

        base_dir = _get_app_base_dir()
        raw_cert = Path(_cfg.DASHBOARD_SSL_CERT or "certs/dashboard.crt")
        raw_key = Path(_cfg.DASHBOARD_SSL_KEY or "certs/dashboard.key")
        cert_path = raw_cert if raw_cert.is_absolute() else (base_dir / raw_cert)
        key_path = raw_key if raw_key.is_absolute() else (base_dir / raw_key)

        try:
            if not (cert_path.exists() and key_path.exists()):
                if not _cfg.DASHBOARD_SSL_AUTO_SELF_SIGNED:
                    raise FileNotFoundError(
                        f"Dashboard SSL enabled (mode={mode}) but cert/key not found: {cert_path}, {key_path}"
                    )
                self._generate_self_signed_cert(cert_path, key_path, lan_ip=lan_ip)
                logging.info(
                    "DASHBOARD_SSL_SELF_SIGNED_GENERATED cert=%s key=%s",
                    cert_path,
                    key_path,
                )

            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
            self.ssl_active = True
            self.ssl_cert_path = str(cert_path)
            return ctx
        except Exception as exc:
            self.ssl_active = False
            self.ssl_cert_path = None
            if mode == "https":
                raise
            logging.warning(
                "DASHBOARD_SSL_INIT_FALLBACK_HTTP mode=%s detail=%s",
                mode,
                exc,
            )
            return None

    @staticmethod
    def _is_benign_disconnect_error(exc):
        if isinstance(
            exc,
            (
                BrokenPipeError,
                ConnectionResetError,
                ConnectionAbortedError,
                TimeoutError,
                socket.timeout,
            ),
        ):
            return True
        if isinstance(exc, ssl.SSLError):
            msg = str(exc).upper()
            if (
                "UNEXPECTED_EOF_WHILE_READING" in msg
                or "EOF OCCURRED" in msg
                or "BAD_RECORD_MAC" in msg
                or "TLSV1_ALERT_UNKNOWN_CA" in msg
                or "SSLV3_ALERT_CERTIFICATE_UNKNOWN" in msg
                or "HANDSHAKE_FAILURE" in msg
            ):
                return True
        if isinstance(exc, OSError) and getattr(exc, "errno", None) in {
            errno.EPIPE,
            errno.ECONNRESET,
            errno.ECONNABORTED,
            errno.ETIMEDOUT,
        }:
            return True
        return False

    @staticmethod
    def build_adaptive_server_class(base_server_cls):
        _is_benign = AdminCliProvider._is_benign_disconnect_error

        class AdaptiveSSLThreadedWSGIServer(base_server_cls):
            multithread = True
            daemon_threads = True

            def __init__(
                self,
                *args,
                ssl_context=None,
                ssl_mode="auto",
                **kwargs,
            ):
                self._adaptive_ssl_context = ssl_context
                self._adaptive_ssl_mode = str(ssl_mode or "auto").strip().lower()
                super().__init__(*args, **kwargs)

            def handle_error(self, request, client_address):
                _, exc, _ = sys.exc_info()
                if exc is not None and _is_benign(exc):
                    return
                super().handle_error(request, client_address)

            def process_request_thread(self, request, client_address):
                active_sock = request
                if self._adaptive_ssl_context is not None:
                    try:
                        request.settimeout(5.0)
                        first_byte = request.recv(1, socket.MSG_PEEK)
                        if not first_byte:
                            self.shutdown_request(request)
                            return
                        if first_byte == b"\x16":
                            active_sock = self._adaptive_ssl_context.wrap_socket(
                                request, server_side=True
                            )
                        elif self._adaptive_ssl_mode == "https":
                            try:
                                request.sendall(
                                    b"HTTP/1.1 426 Upgrade Required\r\n"
                                    b"Connection: close\r\n"
                                    b"Content-Type: text/plain\r\n\r\n"
                                    b"HTTPS/TLS required on this port.\n"
                                )
                            except OSError:
                                pass
                            self.shutdown_request(request)
                            return
                    except (ssl.SSLError, OSError):
                        self.shutdown_request(request)
                        return
                try:
                    self.finish_request(active_sock, client_address)
                except Exception as exc:
                    if not _is_benign(exc):
                        self.handle_error(active_sock, client_address)
                finally:
                    self.shutdown_request(active_sock)

        return AdaptiveSSLThreadedWSGIServer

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
            await asyncio.to_thread(self.thread.join, 2.0)


def _call_running_chart_capture_cli(
    action, port=None, timeout=2.0, ini_path=None
):
    import urllib.error
    import urllib.request

    eff_port = int(port) if port is not None else _read_dashboard_port_from_ini(ini_path=ini_path)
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

    reg = provider_registry if isinstance(provider_registry, dict) else _get_provider_registry()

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

