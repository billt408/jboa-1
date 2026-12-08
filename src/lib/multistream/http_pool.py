"""Thread-safe persistent HTTP keep-alive transport helper for JBOA-RSI.

Reuses warm TCP/TLS connections across broker REST calls (Tastytrade, Alpaca
market data, Alpaca portfolio history) instead of opening a brand-new socket
and TLS handshake per request via ``urllib.request.urlopen``.

Backend preference:
  1. ``requests.Session`` with ``HTTPAdapter(pool_connections=16, pool_maxsize=32)``
  2. ``urllib3.PoolManager`` (if installed without ``requests``)
  3. ``urllib.request.urlopen`` fallback (zero external dependency fallback)
"""

from __future__ import annotations

import threading
import urllib.error
import urllib.request

try:
    import requests as _requests
    from requests.adapters import HTTPAdapter as _HTTPAdapter
except Exception:  # pragma: no cover - minimal stdlib environment
    _requests = None
    _HTTPAdapter = None

try:
    import urllib3 as _urllib3
except Exception:  # pragma: no cover - minimal stdlib environment
    _urllib3 = None

__all__ = [
    "HttpStatusError",
    "get_http_transport_name",
    "http_request_bytes",
    "reset_http_session",
]

_POOL_LOCK = threading.Lock()
_THREAD_LOCAL = threading.local()
_URLLIB3_POOL = None


class HttpStatusError(RuntimeError):
    """HTTP >= 400 error exposing ``code``, ``headers``, ``read()``, and ``body_text()``."""

    def __init__(self, code: int, headers=None, body: bytes = b"", url: str = ""):
        self.code = int(code)
        self.headers = dict(headers or {})
        self._body = bytes(body or b"")
        self.url = str(url or "")
        super().__init__(f"HTTP {self.code} for {self.url}")

    def read(self) -> bytes:
        return self._body

    def body_text(self, max_chars: int = 500) -> str:
        try:
            txt = self._body.decode("utf-8", errors="replace")
        except Exception:
            txt = ""
        if max_chars is not None and max_chars > 0:
            return txt[: int(max_chars)]
        return txt


def _get_requests_session():
    if _requests is None:
        return None
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = _requests.Session()
        if _HTTPAdapter is not None:
            adapter = _HTTPAdapter(pool_connections=16, pool_maxsize=32)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
        _THREAD_LOCAL.session = sess
    return sess


def reset_http_session() -> None:
    """Close and discard the current thread's keep-alive HTTP session."""
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is not None:
        _THREAD_LOCAL.session = None
        try:
            sess.close()
        except Exception:
            pass
    if _URLLIB3_POOL is not None:
        try:
            _URLLIB3_POOL.clear()
        except Exception:
            pass


def _get_urllib3_pool():
    global _URLLIB3_POOL
    if _urllib3 is None:
        return None
    if _URLLIB3_POOL is None:
        with _POOL_LOCK:
            if _URLLIB3_POOL is None:
                _URLLIB3_POOL = _urllib3.PoolManager(num_pools=16, maxsize=32)
    return _URLLIB3_POOL


def get_http_transport_name() -> str:
    """Return active pooled HTTP transport name for startup diagnostics."""
    if _requests is not None:
        return "requests_keepalive"
    if _urllib3 is not None:
        return "urllib3_keepalive"
    return "urllib_fallback"


def http_request_bytes(
    method: str,
    url: str,
    *,
    headers: dict | None = None,
    data: bytes | None = None,
    body: bytes | None = None,
    timeout: float = 20.0,
) -> tuple[int, bytes, dict]:
    """Execute an HTTP request reusing thread-local keep-alive connections where available.

    Returns ``(status_code, response_body_bytes, response_headers_dict)``.
    Raises :class:`HttpStatusError` when the server responds with HTTP >= 400.
    """
    method_u = str(method or "GET").strip().upper()
    hdrs = dict(headers or {})
    payload = body if body is not None else data
    timeout_f = max(1.0, float(timeout or 20.0))

    sess = _get_requests_session()
    if sess is not None:
        try:
            resp = sess.request(
                method_u,
                url,
                headers=hdrs,
                data=payload,
                timeout=timeout_f,
            )
        except Exception:
            reset_http_session()
            raise
        raw_bytes = resp.content or b""
        resp_hdrs = dict(resp.headers or {})
        if resp.status_code >= 400:
            raise HttpStatusError(resp.status_code, resp_hdrs, raw_bytes, url)
        return int(resp.status_code), raw_bytes, resp_hdrs

    pool = _get_urllib3_pool()
    if pool is not None:
        resp = pool.request(
            method_u,
            url,
            headers=hdrs,
            body=payload,
            timeout=timeout_f,
            retries=False,
        )
        raw_bytes = resp.data or b""
        resp_hdrs = dict(resp.headers or {})
        if resp.status >= 400:
            raise HttpStatusError(resp.status, resp_hdrs, raw_bytes, url)
        return int(resp.status), raw_bytes, resp_hdrs

    req = urllib.request.Request(url, data=payload, method=method_u, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout_f) as resp:
            raw_bytes = resp.read()
            resp_hdrs = dict(resp.headers.items()) if resp.headers is not None else {}
            status = getattr(resp, "status", None) or resp.getcode() or 200
            return int(status), raw_bytes, resp_hdrs
    except urllib.error.HTTPError as exc:
        err_bytes = exc.read()
        err_hdrs = dict(exc.headers.items()) if getattr(exc, "headers", None) is not None else {}
        raise HttpStatusError(exc.code, err_hdrs, err_bytes, url) from exc
