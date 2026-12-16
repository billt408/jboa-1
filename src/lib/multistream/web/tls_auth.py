"""Adaptive HTTP/HTTPS TLS server utilities and dashboard session authentication.

Extracted from ``lib/multistream/web/admin_server.py`` with zero changes to
password verification, session token HMAC/TTL/inactivity enforcement,
rate limiting, self-signed certificate generation, or adaptive TLS peeking.
"""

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
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

from lib.multistream import config as _cfg
from lib.multistream.config import _get_app_base_dir
from lib.multistream.time_utils import UTC

__all__ = [
    "AdminTlsAuthMixin",
    "get_lan_ip",
]


def get_lan_ip():
    """Detect LAN IP of current machine for subnet/remote browser access."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(0.2)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


class AdminTlsAuthMixin:
    """Session auth, rate limiting, and adaptive HTTP/HTTPS TLS mixin for AdminCliProvider."""

    _AUTH_COOKIE_NAME = "msi_dashboard_auth"
    _AUTH_MAX_FAILURES = 10
    _AUTH_LOCKOUT_SECONDS = 60

    @staticmethod
    def _compute_password_fingerprint(password):
        pwd = str(password or "")
        if not pwd:
            return ""
        return hashlib.sha256(pwd.encode("utf-8")).hexdigest()[:16]

    def _ensure_live_auth_state_locked(self):
        if not hasattr(self, "_live_auth_enabled"):
            self._live_auth_enabled = bool(_cfg.DASHBOARD_AUTH_ENABLED)
        if not hasattr(self, "_live_auth_password"):
            self._live_auth_password = str(_cfg.DASHBOARD_PASSWORD or "")
        if not hasattr(self, "_live_auth_fingerprint"):
            self._live_auth_fingerprint = self._compute_password_fingerprint(
                self._live_auth_password
            )
        if not hasattr(self, "_live_auth_cache"):
            self._live_auth_cache = None

    def _refresh_live_auth_credentials(self, force_reload=False):
        lock = getattr(self, "_auth_lock", None)
        if lock is None:
            import threading

            lock = threading.Lock()
            self._auth_lock = lock

        with lock:
            self._ensure_live_auth_state_locked()
            cfg_path = _cfg.resolve_parms_ini_path()
            cfg_path_str = str(cfg_path)
            stat_key = None
            try:
                if cfg_path.is_file():
                    st = cfg_path.stat()
                    stat_key = (int(st.st_mtime_ns), int(st.st_size))
            except OSError:
                stat_key = None

            now_mono = time.monotonic()
            cached = self._live_auth_cache
            if (
                not force_reload
                and cached is not None
                and cached[0] == cfg_path_str
                and cached[1] == stat_key
                and (now_mono - cached[2]) < 2.0
            ):
                return bool(cached[3]), str(cached[4])

            prev_enabled = bool(self._live_auth_enabled)
            prev_pwd = str(self._live_auth_password or "")
            prev_active = bool(prev_enabled and prev_pwd)
            prev_fp = str(self._live_auth_fingerprint or "")

            try:
                new_enabled, new_pwd = _cfg._read_dashboard_auth_config_from_ini(
                    ini_path=cfg_path, raise_on_error=True
                )
            except Exception as exc:
                logging.warning(
                    "DASHBOARD_AUTH_INI_RELOAD_FAILED path=%s error_type=%s detail=%s action=retain_previous",
                    cfg_path,
                    type(exc).__name__,
                    exc,
                )
                self._live_auth_cache = (
                    cfg_path_str,
                    stat_key,
                    now_mono,
                    prev_enabled,
                    prev_pwd,
                )
                return prev_enabled, prev_pwd

            new_enabled = bool(new_enabled)
            new_pwd = str(new_pwd or "")
            new_active = bool(new_enabled and new_pwd)
            new_fp = self._compute_password_fingerprint(new_pwd)

            pwd_changed = new_fp != prev_fp
            auth_disabled = prev_active and not new_active
            if pwd_changed or auth_disabled:
                sessions = getattr(self, "_active_sessions", None)
                invalidated_count = len(sessions) if isinstance(sessions, dict) else 0
                if isinstance(sessions, dict):
                    sessions.clear()
                failures = getattr(self, "_auth_failures", None)
                if pwd_changed and hasattr(failures, "clear"):
                    failures.clear()
                logging.info(
                    "DASHBOARD_AUTH_CREDENTIALS_RELOADED auth_active=%s password_changed=%s sessions_invalidated=%d",
                    new_active,
                    pwd_changed,
                    invalidated_count,
                )

            self._live_auth_enabled = new_enabled
            self._live_auth_password = new_pwd
            self._live_auth_fingerprint = new_fp
            self._live_auth_cache = (
                cfg_path_str,
                stat_key,
                now_mono,
                new_enabled,
                new_pwd,
            )

            if (
                _cfg.DASHBOARD_AUTH_ENABLED != new_enabled
                or _cfg.DASHBOARD_PASSWORD != new_pwd
            ):
                _cfg.DASHBOARD_AUTH_ENABLED = new_enabled
                _cfg.DASHBOARD_PASSWORD = new_pwd
                _cfg.sync_config_mirrors()

            return new_enabled, new_pwd

    def _is_auth_active(self, force_reload=False):
        auth_enabled, password = self._refresh_live_auth_credentials(
            force_reload=force_reload
        )
        return bool(auth_enabled and password)

    @staticmethod
    def _inactivity_timeout_seconds():
        try:
            mins = int(_cfg.DASHBOARD_INACTIVITY_TIMEOUT_MINUTES or 0)
        except (TypeError, ValueError):
            mins = 0
        return max(0, mins) * 60

    def _password_fingerprint(self, force_reload=False):
        _auth_enabled, password = self._refresh_live_auth_credentials(
            force_reload=force_reload
        )
        return self._compute_password_fingerprint(password)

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

    def _verify_password(self, candidate, force_reload=True):
        auth_enabled, password = self._refresh_live_auth_credentials(
            force_reload=force_reload
        )
        if not (auth_enabled and password):
            return True
        if not isinstance(candidate, str) or not candidate:
            return False
        return hmac.compare_digest(candidate, str(password))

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
            "/cli/restart",
            "/api/parms/ini",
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

    def _generate_self_signed_cert(
        self, cert_path: Path, key_path: Path, lan_ip: str = None
    ):
        cert_path.parent.mkdir(parents=True, exist_ok=True)
        key_path.parent.mkdir(parents=True, exist_ok=True)

        san_hosts = ["localhost"]
        try:
            hn = str(socket.gethostname() or "").strip()
            if hn and hn not in san_hosts:
                san_hosts.append(hn)
        except Exception:
            pass
        san_ips = ["127.0.0.1", "::1"]
        for cand in (self.host, lan_ip):
            cand_s = str(cand or "").strip()
            if not cand_s or cand_s in {"0.0.0.0", "::"}:
                continue
            try:
                ipaddress.ip_address(cand_s)
                if cand_s not in san_ips:
                    san_ips.append(cand_s)
            except ValueError:
                if cand_s not in san_hosts:
                    san_hosts.append(cand_s)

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
            alt_names = []
            for h in san_hosts:
                if not h:
                    continue
                try:
                    alt_names.append(x509.DNSName(h))
                except Exception:
                    pass
            for ip_s in san_ips:
                alt_names.append(x509.IPAddress(ipaddress.ip_address(ip_s)))
            builder = (
                x509.CertificateBuilder()
                .subject_name(subject)
                .issuer_name(issuer)
                .public_key(key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now - timedelta(days=1))
                .not_valid_after(now + timedelta(days=825))
                .add_extension(
                    x509.BasicConstraints(ca=False, path_length=None), critical=True
                )
            )
            if alt_names:
                builder = builder.add_extension(
                    x509.SubjectAlternativeName(alt_names), critical=False
                )
            cert = builder.sign(key, hashes.SHA256())
            key_path.write_bytes(
                key.private_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PrivateFormat.TraditionalOpenSSL,
                    encryption_algorithm=serialization.NoEncryption(),
                )
            )
            cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
            try:
                os.chmod(key_path, 0o600)
            except OSError:
                pass
            return True
        except ImportError:
            pass

        san_entries = [f"DNS:{h}" for h in san_hosts if h] + [
            f"IP:{i}" for i in san_ips if i
        ]
        cn = san_ips[-1] if san_ips else "localhost"
        base_cmd = [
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
        ]
        cmd = base_cmd + (
            ["-addext", f"subjectAltName={','.join(san_entries)}"]
            if san_entries
            else []
        )
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if res.returncode != 0 and san_entries:
            res = subprocess.run(base_cmd, capture_output=True, text=True, timeout=15)
        if res.returncode != 0:
            raise RuntimeError(
                f"openssl req failed: {(res.stderr or res.stdout or '').strip()}"
            )
        try:
            os.chmod(key_path, 0o600)
        except OSError:
            pass
        return True

    @staticmethod
    def _build_tls_server_context(cert_path: Path, key_path: Path) -> ssl.SSLContext:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        try:
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        except Exception:
            pass
        ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
        return ctx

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
        auto_gen = bool(_cfg.DASHBOARD_SSL_AUTO_SELF_SIGNED)

        try:
            has_pair = (
                cert_path.is_file()
                and key_path.is_file()
                and cert_path.stat().st_size > 0
                and key_path.stat().st_size > 0
            )
            if has_pair:
                try:
                    ctx = self._build_tls_server_context(cert_path, key_path)
                    self.ssl_active = True
                    self.ssl_cert_path = str(cert_path)
                    return ctx
                except Exception as load_exc:
                    if not auto_gen:
                        raise
                    logging.warning(
                        "DASHBOARD_SSL_REGENERATING_INVALID_CERT cert=%s key=%s detail=%s",
                        cert_path,
                        key_path,
                        load_exc,
                    )

            if not auto_gen:
                raise FileNotFoundError(
                    f"Dashboard SSL enabled (mode={mode}) but cert/key not found: {cert_path}, {key_path}"
                )

            try:
                self._generate_self_signed_cert(cert_path, key_path, lan_ip=lan_ip)
                ctx = self._build_tls_server_context(cert_path, key_path)
                logging.info(
                    "DASHBOARD_SSL_SELF_SIGNED_GENERATED cert=%s key=%s",
                    cert_path,
                    key_path,
                )
                self.ssl_active = True
                self.ssl_cert_path = str(cert_path)
                return ctx
            except Exception as primary_exc:
                tmp_dir = Path(tempfile.gettempdir()) / "jboa_dashboard_certs"
                tmp_cert = tmp_dir / f"dashboard_{int(self.port)}.crt"
                tmp_key = tmp_dir / f"dashboard_{int(self.port)}.key"
                logging.warning(
                    "DASHBOARD_SSL_PRIMARY_CERT_WRITE_FAILED cert=%s detail=%s; falling back to %s",
                    cert_path,
                    primary_exc,
                    tmp_cert,
                )
                self._generate_self_signed_cert(tmp_cert, tmp_key, lan_ip=lan_ip)
                ctx = self._build_tls_server_context(tmp_cert, tmp_key)
                self.ssl_active = True
                self.ssl_cert_path = str(tmp_cert)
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
        _is_benign = AdminTlsAuthMixin._is_benign_disconnect_error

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
