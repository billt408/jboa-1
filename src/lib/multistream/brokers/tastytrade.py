"""Tastytrade synchronous REST/DXLink client and pruned option-chain fetcher.

Extracted from ``multiStreamRSI.py`` (Refactor Step 5) with zero trading,
routing, or credential-handling changes.
"""

import asyncio
import base64
import http.client
import json
import logging
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from types import SimpleNamespace

import aiohttp

from lib.multistream import config as _cfg
from lib.multistream.config import (
    TASTYTRADE_PROD_BASE_URL,
    TASTYTRADE_SANDBOX_BASE_URL,
    TASTYTRADE_USER_AGENT,
)
from lib.multistream.http_pool import HttpStatusError, http_request_bytes, reset_http_session
from lib.multistream.occ_utils import (
    OPTION_CONTRACT_SYMBOL_RE,
    _from_tastytrade_occ,
    _is_option_contract_symbol,
    _opt_safe_float,
    _parse_occ_contract,
    _three_fridays_away,
    _to_dxlink_option_symbol,
    _to_tastytrade_occ,
)
from lib.multistream.time_utils import (
    MARKET_TZ,
    UTC,
    as_utc,
    format_display_ts,
    minute_utc,
)

__all__ = [
    "TastytradeClient",
    "get_pruned_option_chain_tastytrade",
]


class TastytradeClient:
    """Synchronous thread-safe Tastytrade REST client with strict env routing.

    - Market data & quote lookups ALWAYS execute against Prod (`prod_base_url`).
    - Account balances, positions, orders, and dry-runs ALWAYS execute against
      the configured `transaction_env` (`sandbox` -> `sandbox_base_url` or
      `prod` -> `prod_base_url`), with NO fallback between environments or brokers.
    """

    @staticmethod
    def _clean_credential(value):
        """Strip quotes, accidental Bearer prefix, and internal line-breaks/whitespace from OAuth credentials."""
        txt = str(value or "").strip()
        if len(txt) >= 2 and txt[0] == txt[-1] and txt[0] in {"'", '"'}:
            txt = txt[1:-1].strip()
        if txt.lower().startswith("bearer "):
            txt = txt[7:].strip()
        return re.sub(r"\s+", "", txt)

    @staticmethod
    def _decode_jwt_claims_unverified(token):
        """Decode public unverified JWT payload claims (iss/aud/exp/env) for safe error diagnostics only."""
        parts = str(token or "").split(".")
        if len(parts) != 3 or not parts[1]:
            return None
        try:
            b64 = parts[1]
            pad = "=" * ((4 - len(b64) % 4) % 4)
            raw = base64.urlsafe_b64decode((b64 + pad).encode("ascii")).decode("utf-8")
            obj = json.loads(raw)
            return obj if isinstance(obj, dict) else None
        except Exception:
            return None

    def _diagnose_token_exchange_error(self, env, err_txt):
        """Return a safe, non-secret diagnostic hint when Tastytrade rejects /oauth/token."""
        low = str(err_txt or "").lower()
        if "invalid_grant" not in low and "invalid jwt" not in low and "invalid_client" not in low:
            return ""
        cfg = self._creds.get(env) or {}
        other_env = "prod" if env == "sandbox" else "sandbox"
        other_cfg = self._creds.get(other_env) or {}
        refresh = cfg.get("refresh_token") or ""
        other_refresh = other_cfg.get("refresh_token") or ""
        if refresh and other_refresh and refresh == other_refresh:
            return (
                f" | Hint: {env}_refresh_token is identical to {other_env}_refresh_token — "
                f"Sandbox and Prod require separate OAuth apps/grants (or set [tastytrade_api] transaction_env = prod)."
            )
        parts = refresh.split(".")
        if len(parts) != 3:
            return (
                f" | Hint: [tastytrade_api] {env}_refresh_token is not a 3-part JWT "
                f"(parts={len(parts)}, len={len(refresh)}) — paste the {env} OAuth Personal Grant refresh_token "
                f"(not a client_secret, placeholder, or legacy token)."
            )
        claims = self._decode_jwt_claims_unverified(refresh)
        if isinstance(claims, dict):
            exp = claims.get("exp")
            if isinstance(exp, (int, float)) and exp > 0 and exp < time.time():
                exp_iso = datetime.fromtimestamp(exp, tz=UTC).strftime("%Y-%m-%d %H:%M UTC")
                return (
                    f" | Hint: {env}_refresh_token JWT expired at {exp_iso} — "
                    f"create a fresh {env} OAuth grant (and make sure you didn't paste a 15m access_token)."
                )
            iss = str(claims.get("iss") or claims.get("aud") or "").strip().lower()
            if iss:
                is_cert_iss = ("cert" in iss) or ("sandbox" in iss)
                if env == "sandbox" and not is_cert_iss and ("tasty" in iss):
                    return (
                        f" | Hint: JWT issuer ({iss}) is Prod, not Sandbox — "
                        f"generate a Sandbox grant in Tastytrade Cert/Sandbox or set [tastytrade_api] transaction_env = prod."
                    )
                if env == "prod" and is_cert_iss:
                    return (
                        f" | Hint: JWT issuer ({iss}) is Sandbox/Cert, not Prod — "
                        f"generate a Prod grant or set [tastytrade_api] transaction_env = sandbox."
                    )
        return (
            f" | Hint: verify [tastytrade_api] {env}_refresh_token and {env}_client_secret "
            f"were created in Tastytrade's {env} OAuth portal (not {other_env}) and were not revoked/regenerated."
        )

    def __init__(
        self,
        *,
        prod_client_id="",
        prod_client_secret="",
        prod_refresh_token="",
        sandbox_client_id="",
        sandbox_client_secret="",
        sandbox_refresh_token="",
        transaction_env="sandbox",
        account_number="",
        prod_account_number="",
        sandbox_account_number="",
        prod_base_url=None,
        sandbox_base_url=None,
    ):
        env_norm = str(transaction_env or "sandbox").strip().lower()
        if env_norm == "live":
            env_norm = "prod"
        if env_norm not in {"sandbox", "prod"}:
            raise ValueError(
                f"Tastytrade transaction_env must be 'sandbox', 'live', or 'prod'; got {transaction_env!r}"
            )
        self.transaction_env = env_norm
        self.prod_base_url = (prod_base_url or TASTYTRADE_PROD_BASE_URL).rstrip("/")
        self.sandbox_base_url = (
            sandbox_base_url or TASTYTRADE_SANDBOX_BASE_URL
        ).rstrip("/")
        self._creds = {
            "prod": {
                "client_id": self._clean_credential(prod_client_id),
                "client_secret": self._clean_credential(prod_client_secret),
                "refresh_token": self._clean_credential(prod_refresh_token),
            },
            "sandbox": {
                "client_id": self._clean_credential(sandbox_client_id),
                "client_secret": self._clean_credential(sandbox_client_secret),
                "refresh_token": self._clean_credential(sandbox_refresh_token),
            },
        }
        explicit_acct = str(account_number or "").strip()
        if not explicit_acct:
            explicit_acct = (
                str(sandbox_account_number or "").strip()
                if self.transaction_env == "sandbox"
                else str(prod_account_number or "").strip()
            )
        self._configured_account_number = explicit_acct
        self._account_number = explicit_acct
        self._tokens = {"prod": None, "sandbox": None}
        self._token_refresh_locks = {
            "prod": threading.Lock(),
            "sandbox": threading.Lock(),
        }
        self._refreshing_envs = set()
        self._nested_chain_cache = {}
        self._quote_token_cache = None
        self._lock = threading.RLock()

    @property
    def env(self):
        """Alias for transaction_env ('sandbox' or 'prod')."""
        return self.transaction_env

    def has_env_credentials(self, env):
        cfg = self._creds.get(env, {})
        return bool(cfg.get("client_secret") and cfg.get("refresh_token"))

    def _base_url(self, env):
        return self.prod_base_url if env == "prod" else self.sandbox_base_url

    def _exchange_access_token_http(self, env):
        """Perform HTTP POST /oauth/token outside self._lock and store the refreshed token."""
        with self._lock:
            cfg = dict(self._creds.get(env) or {})
        secret = cfg.get("client_secret") or ""
        refresh = cfg.get("refresh_token") or ""
        cid = cfg.get("client_id") or ""
        if not secret or not refresh:
            raise RuntimeError(
                f"Missing Tastytrade {env} OAuth credentials (client_secret/refresh_token)"
            )

        token_url = f"{self._base_url(env)}/oauth/token"
        form_payload = {
            "grant_type": "refresh_token",
            "refresh_token": refresh,
            "client_secret": secret,
        }
        if cid:
            form_payload["client_id"] = cid
        body_bytes = json.dumps(form_payload).encode("utf-8")
        req_headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": TASTYTRADE_USER_AGENT,
        }
        try:
            _, resp_bytes, _ = http_request_bytes(
                "POST",
                token_url,
                headers=req_headers,
                data=body_bytes,
                timeout=15.0,
            )
            raw = json.loads(resp_bytes.decode("utf-8"))
        except HttpStatusError as exc:
            err_txt = exc.body_text(300)
            hint = self._diagnose_token_exchange_error(env, err_txt)
            raise RuntimeError(
                f"Tastytrade {env} token exchange HTTP {exc.code}: {err_txt}{hint}"
            ) from exc

        access_token = raw.get("access_token")
        if not access_token:
            raise RuntimeError(
                f"Tastytrade {env} token exchange returned no access_token"
            )
        expires_in = float(raw.get("expires_in") or 900)
        now_mono = time.monotonic()
        hard_ttl = max(60.0, expires_in - 60.0)
        soft_ttl = max(30.0, min(hard_ttl - 30.0, expires_in * 0.80))
        with self._lock:
            self._tokens[env] = {
                "access_token": access_token,
                "expires_at": now_mono + hard_ttl,
                "refresh_after": now_mono + soft_ttl,
            }
        return access_token

    def _trigger_proactive_token_refresh(self, env):
        """Spawn a non-blocking background thread to renew the OAuth token before expiry."""
        with self._lock:
            if env in self._refreshing_envs:
                return
            self._refreshing_envs.add(env)

        def _bg_worker():
            env_lock = self._token_refresh_locks.setdefault(env, threading.Lock())
            try:
                with env_lock:
                    self._exchange_access_token_http(env)
            except Exception as exc:
                logging.warning(
                    "TASTYTRADE_PROACTIVE_TOKEN_REFRESH_WARN env=%s error_type=%s detail=%s",
                    env,
                    type(exc).__name__,
                    exc,
                )
            finally:
                with self._lock:
                    self._refreshing_envs.discard(env)

        threading.Thread(
            target=_bg_worker,
            name=f"tt-oauth-refresh-{env}",
            daemon=True,
        ).start()

    def _get_access_token(self, env, force_refresh=False):
        with self._lock:
            cached = self._tokens.get(env)
            now_mono = time.monotonic()
            if (
                not force_refresh
                and cached is not None
                and cached.get("access_token")
                and now_mono < cached.get("expires_at", 0.0)
            ):
                tok = cached["access_token"]
                needs_proactive = now_mono >= cached.get("refresh_after", 0.0)
                if needs_proactive:
                    self._trigger_proactive_token_refresh(env)
                return tok

        env_lock = self._token_refresh_locks.setdefault(env, threading.Lock())
        with env_lock:
            if not force_refresh:
                with self._lock:
                    cached = self._tokens.get(env)
                    if (
                        cached is not None
                        and cached.get("access_token")
                        and time.monotonic() < cached.get("expires_at", 0.0)
                    ):
                        return cached["access_token"]
            return self._exchange_access_token_http(env)

    def _request_json(
        self,
        method,
        path,
        payload=None,
        env="prod",
        query=None,
        retry_on_401=True,
        max_429_retries=2,
        max_transient_retries=1,
    ):
        url = f"{self._base_url(env)}{path}"
        if query:
            if isinstance(query, str):
                qstr = query
            else:
                qstr = urllib.parse.urlencode(query, doseq=True)
            if qstr:
                url = f"{url}{'&' if '?' in url else '?'}{qstr}"

        method_upper = str(method).upper()
        data_bytes = (
            json.dumps(payload).encode("utf-8") if payload is not None else None
        )
        max_429 = max(0, int(max_429_retries)) if method_upper == "GET" else 0
        max_transient = (
            max(0, int(max_transient_retries)) if method_upper == "GET" else 0
        )
        rate_429_count = 0
        transient_count = 0
        while True:
            token = self._get_access_token(env, force_refresh=False)
            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "User-Agent": TASTYTRADE_USER_AGENT,
            }
            if data_bytes is not None:
                headers["Content-Type"] = "application/json"

            # Fail fast at 15s on initial retryable GET (catches wedged keep-alive sockets);
            # grant 25s on retry with a clean socket so slow mega-chains still succeed.
            if method_upper == "GET" and max_transient > 0:
                req_timeout = 15.0 if transient_count == 0 else 25.0
            else:
                req_timeout = 20.0

            try:
                _, resp_bytes, _ = http_request_bytes(
                    method_upper,
                    url,
                    headers=headers,
                    data=data_bytes,
                    timeout=req_timeout,
                )
                raw_txt = resp_bytes.decode("utf-8")
                return json.loads(raw_txt) if raw_txt.strip() else {}
            except HttpStatusError as exc:
                err_body = exc.body_text(500)
                if exc.code == 401 and retry_on_401:
                    self._get_access_token(env, force_refresh=True)
                    return self._request_json(
                        method,
                        path,
                        payload=payload,
                        env=env,
                        query=query,
                        retry_on_401=False,
                        max_429_retries=max_429_retries,
                        max_transient_retries=max_transient_retries,
                    )
                if exc.code == 429 and method_upper == "GET" and rate_429_count < max_429:
                    retry_after_hdr = None
                    if isinstance(exc.headers, dict):
                        for hk, hv in exc.headers.items():
                            if str(hk).lower() == "retry-after":
                                retry_after_hdr = hv
                                break
                    elif getattr(exc, "headers", None) is not None:
                        retry_after_hdr = exc.headers.get("Retry-After")
                    sleep_s = None
                    if retry_after_hdr:
                        try:
                            sleep_s = min(10.0, max(0.5, float(str(retry_after_hdr).strip())))
                        except (TypeError, ValueError):
                            sleep_s = None
                    if sleep_s is None:
                        sleep_s = min(10.0, 1.5 * (2 ** rate_429_count))
                    rate_429_count += 1
                    logging.warning(
                        "TASTYTRADE_HTTP_429_BACKOFF env=%s path=%s attempt=%d sleep_s=%.2f",
                        env,
                        path,
                        rate_429_count,
                        sleep_s,
                    )
                    time.sleep(sleep_s)
                    continue
                raise RuntimeError(
                    f"Tastytrade {env} {method} {path} HTTP {exc.code}: {err_body}"
                ) from exc
            except (TimeoutError, OSError, urllib.error.URLError, http.client.HTTPException) as exc:
                reset_http_session()
                if method_upper == "GET" and transient_count < max_transient:
                    transient_count += 1
                    logging.warning(
                        "TASTYTRADE_HTTP_TRANSIENT_RETRY env=%s path=%s attempt=%d timeout=%.1f error_type=%s detail=%s",
                        env,
                        path,
                        transient_count,
                        req_timeout,
                        type(exc).__name__,
                        exc,
                    )
                    time.sleep(0.25)
                    continue
                raise

    @staticmethod
    def _extract_items(resp):
        if not isinstance(resp, dict):
            return []
        data = resp.get("data", resp)
        if isinstance(data, dict):
            if isinstance(data.get("items"), list):
                return data["items"]
            if data and (
                "symbol" in data or "account-number" in data or "account" in data
            ):
                return [data]
        elif isinstance(data, list):
            return data
        return []

    @staticmethod
    def _parse_quote_item(item):
        if not isinstance(item, dict):
            return None
        raw_sym = str(item.get("symbol") or "").strip()
        sym = _from_tastytrade_occ(raw_sym).upper() if raw_sym else ""
        bid = _opt_safe_float(
            (
                item.get("bid")
                if item.get("bid") is not None
                else (
                    item.get("bid-price")
                    if item.get("bid-price") is not None
                    else item.get("bid_price")
                )
            ),
            None,
        )
        ask = _opt_safe_float(
            (
                item.get("ask")
                if item.get("ask") is not None
                else (
                    item.get("ask-price")
                    if item.get("ask-price") is not None
                    else item.get("ask_price")
                )
            ),
            None,
        )
        mid = _opt_safe_float(item.get("mid"), None)
        mark = _opt_safe_float(item.get("mark"), None)
        last = _opt_safe_float(
            (
                item.get("last")
                if item.get("last") is not None
                else item.get("last-price")
            ),
            None,
        )
        if (
            mid is None
            and bid is not None
            and ask is not None
            and bid > 0
            and ask >= bid
        ):
            mid = round((bid + ask) / 2.0, 4)
        return SimpleNamespace(
            symbol=sym,
            raw_symbol=raw_sym,
            bid_price=bid,
            ask_price=ask,
            bid=bid,
            ask=ask,
            mid_price=mid,
            mark_price=mark,
            last_price=last,
            raw=item,
        )

    def get_quotes_batch(self, symbols, is_option=None):
        """Fetch live quotes from Tastytrade Prod `/market-data/by-type` (always Prod)."""
        results = {}
        clean_syms = [
            str(s or "").strip().upper()
            for s in (symbols or [])
            if str(s or "").strip()
        ]
        if not clean_syms:
            return results

        opt_syms = []
        eq_syms = []
        for s in dict.fromkeys(clean_syms):
            is_opt = (
                _is_option_contract_symbol(s) if is_option is None else bool(is_option)
            )
            if is_opt:
                opt_syms.append(_to_tastytrade_occ(s))
            else:
                eq_syms.append(s)

        for param_name, group in (("equity-option", opt_syms), ("equity", eq_syms)):
            for i in range(0, len(group), 80):
                chunk = group[i : i + 80]
                encoded_vals = ",".join(urllib.parse.quote(v, safe="") for v in chunk)
                resp = self._request_json(
                    "GET",
                    "/market-data/by-type",
                    env="prod",
                    query=f"{param_name}={encoded_vals}",
                )
                for item in self._extract_items(resp):
                    parsed = self._parse_quote_item(item)
                    if parsed and parsed.symbol:
                        results[parsed.symbol] = parsed
        return results

    def get_quote(self, symbol, is_option=None):
        """Fetch live Prod quote for a single equity or option contract."""
        sym = _from_tastytrade_occ(symbol).upper()
        quotes = self.get_quotes_batch([sym], is_option=is_option)
        return quotes.get(sym)

    def get_stock_snapshot(self, req_or_symbol):
        """Compatibility wrapper returning `{sym: SimpleNamespace(latest_quote=...)}` from Prod."""
        raw = getattr(req_or_symbol, "symbol_or_symbols", req_or_symbol)
        syms = list(raw) if isinstance(raw, (list, tuple, set)) else [raw]
        quotes = self.get_quotes_batch(syms, is_option=False)
        return {s: SimpleNamespace(latest_quote=q) for s, q in quotes.items()}

    def get_option_chain_nested(self, underlying, force_refresh=False, cache_ttl_seconds=3600.0):
        """Fetch nested option chain for underlying from Tastytrade Prod with per-session caching."""
        sym = str(underlying or "").strip().upper()
        if not sym:
            raise ValueError("Underlying symbol is required")
        today_key = datetime.now(MARKET_TZ).date().isoformat()
        now_mono = time.monotonic()
        stale_same_day = None
        if cache_ttl_seconds > 0:
            with self._lock:
                cached = self._nested_chain_cache.get(sym)
                if (
                    cached is not None
                    and cached.get("date") == today_key
                    and isinstance(cached.get("data"), dict)
                    and (cached["data"].get("expirations") or [])
                ):
                    if not force_refresh and now_mono < cached.get("expires_at", 0.0):
                        return cached["data"]
                    stale_same_day = cached["data"]

        encoded = urllib.parse.quote(sym, safe="")
        try:
            resp = self._request_json("GET", f"/option-chains/{encoded}/nested", env="prod")
        except Exception as exc:
            if stale_same_day is not None and not force_refresh:
                logging.warning(
                    "TASTYTRADE_NESTED_CHAIN_STALE_FALLBACK symbol=%s error_type=%s detail=%s",
                    sym,
                    type(exc).__name__,
                    exc,
                )
                return stale_same_day
            raise
        items = self._extract_items(resp)
        if items:
            result = items[0]
        else:
            data = resp.get("data", resp) if isinstance(resp, dict) else {}
            result = data if isinstance(data, dict) else {}

        if cache_ttl_seconds > 0 and isinstance(result, dict) and (result.get("expirations") or []):
            with self._lock:
                self._nested_chain_cache[sym] = {
                    "date": today_key,
                    "expires_at": time.monotonic() + float(cache_ttl_seconds),
                    "data": result,
                }
        return result

    def _get_quote_token(self, force_refresh=False):
        """Fetch & cache Prod DXLink quote token/URL via GET /api-quote-tokens."""
        with self._lock:
            now_mono = time.monotonic()
            if (
                not force_refresh
                and self._quote_token_cache is not None
                and now_mono < self._quote_token_cache.get("expires_at", 0.0)
            ):
                return (
                    self._quote_token_cache["dxlink_url"],
                    self._quote_token_cache["token"],
                )
        resp = self._request_json("GET", "/api-quote-tokens", env="prod")
        data = resp.get("data", resp) if isinstance(resp, dict) else {}
        if not isinstance(data, dict):
            raise RuntimeError("Tastytrade /api-quote-tokens invalid payload")
        token = str(data.get("token") or "").strip()
        dxlink_url = str(data.get("dxlink-url") or data.get("dxlink_url") or "").strip()
        if not token or not dxlink_url:
            raise RuntimeError("Tastytrade /api-quote-tokens missing dxlink-url or token")
        with self._lock:
            self._quote_token_cache = {
                "dxlink_url": dxlink_url,
                "token": token,
                "expires_at": time.monotonic() + 20 * 3600.0,
            }
        return dxlink_url, token

    @staticmethod
    def _parse_dxlink_greeks_payload(data, field_order):
        order = list(field_order or ("eventSymbol", "volatility", "delta", "gamma", "theta", "vega"))
        parsed = []

        def _extract_dict(obj):
            if not isinstance(obj, dict):
                return None
            sym = obj.get("eventSymbol") or obj.get("symbol")
            if not sym:
                return None
            return {
                "eventSymbol": str(sym).strip(),
                "delta": _opt_safe_float(obj.get("delta"), None),
                "gamma": _opt_safe_float(obj.get("gamma"), None),
                "theta": _opt_safe_float(obj.get("theta"), None),
                "vega": _opt_safe_float(obj.get("vega"), None),
                "iv": _opt_safe_float(obj.get("volatility"), None),
            }

        def _extract_row(row):
            if not isinstance(row, (list, tuple)) or len(row) < len(order):
                return None
            return _extract_dict({field: row[idx] for idx, field in enumerate(order)})

        if not isinstance(data, list):
            return parsed

        if data and all(isinstance(item, dict) for item in data):
            for item in data:
                if str(item.get("eventType") or "Greeks") == "Greeks":
                    rec = _extract_dict(item)
                    if rec:
                        parsed.append(rec)
            return parsed

        idx = 0
        n = len(data)
        while idx < n:
            head = data[idx]
            if isinstance(head, str):
                ev_name = head
                idx += 1
                while idx < n and not isinstance(data[idx], str):
                    chunk = data[idx]
                    idx += 1
                    if ev_name != "Greeks" or not isinstance(chunk, list) or not chunk:
                        continue
                    if isinstance(chunk[0], list):
                        for sub in chunk:
                            rec = _extract_row(sub)
                            if rec:
                                parsed.append(rec)
                    elif isinstance(chunk[0], dict):
                        for sub in chunk:
                            rec = _extract_dict(sub)
                            if rec:
                                parsed.append(rec)
                    else:
                        step = len(order)
                        if step > 0:
                            for pos in range(0, len(chunk) - step + 1, step):
                                rec = _extract_row(chunk[pos : pos + step])
                                if rec:
                                    parsed.append(rec)
                continue
            elif isinstance(head, dict):
                if str(head.get("eventType") or "Greeks") == "Greeks":
                    rec = _extract_dict(head)
                    if rec:
                        parsed.append(rec)
            idx += 1
        return parsed

    def get_option_greeks_batch(self, streamer_by_compact, timeout_seconds=1.8):
        """Best-effort DXLink snapshot for option Greeks (delta/gamma/theta/vega/iv).

        Returns dict keyed by compact OCC symbol; returns {} silently on errors/timeouts.
        """
        if not streamer_by_compact or not self.has_env_credentials("prod"):
            return {}
        compact_by_streamer = {}
        sub_syms = []
        for compact_sym, raw_stream in streamer_by_compact.items():
            c_u = str(compact_sym or "").strip().upper()
            s_u = str(raw_stream or "").strip() or _to_dxlink_option_symbol(c_u)
            if not c_u or not s_u:
                continue
            if s_u not in compact_by_streamer:
                sub_syms.append(s_u)
            compact_by_streamer[s_u] = c_u
            compact_by_streamer[s_u.upper()] = c_u
        if not sub_syms:
            return {}

        async def _async_fetch(dxlink_url, quote_token):
            results = {}
            field_order = ["eventSymbol", "volatility", "delta", "gamma", "theta", "vega"]
            deadline = time.monotonic() + max(0.5, float(timeout_seconds or 1.8))
            last_update = None
            timeout = aiohttp.ClientTimeout(total=max(1.0, float(timeout_seconds or 1.8) + 1.0))
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.ws_connect(
                    dxlink_url, heartbeat=20, max_msg_size=8 * 1024 * 1024
                ) as ws:
                    await ws.send_json(
                        {
                            "type": "SETUP",
                            "channel": 0,
                            "version": "0.1-DXF-JS/0.3.0",
                            "keepaliveTimeout": 60,
                            "acceptKeepaliveTimeout": 60,
                        }
                    )
                    channel_opened = False
                    while True:
                        now_m = time.monotonic()
                        remaining = deadline - now_m
                        if last_update is not None and results:
                            remaining = min(remaining, max(0.05, 0.35 - (now_m - last_update)))
                        if remaining <= 0 or len(results) >= len(sub_syms):
                            break
                        try:
                            msg = await ws.receive(timeout=remaining)
                        except asyncio.TimeoutError:
                            break
                        if msg.type in {aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR}:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        for line in msg.data.splitlines():
                            if not line.strip():
                                continue
                            try:
                                frame = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            if not isinstance(frame, dict):
                                continue
                            ftype = str(frame.get("type") or "").upper()
                            if ftype == "AUTH_STATE":
                                st = str(frame.get("state") or "").upper()
                                if st == "UNAUTHORIZED":
                                    await ws.send_json({"type": "AUTH", "channel": 0, "token": quote_token})
                                elif st == "AUTHORIZED" and not channel_opened:
                                    await ws.send_json(
                                        {
                                            "type": "CHANNEL_REQUEST",
                                            "channel": 1,
                                            "service": "FEED",
                                            "parameters": {"contract": "AUTO"},
                                        }
                                    )
                            elif ftype == "CHANNEL_OPENED" and frame.get("channel") == 1:
                                channel_opened = True
                                await ws.send_json(
                                    {
                                        "type": "FEED_SETUP",
                                        "channel": 1,
                                        "acceptAggregationPeriod": 0.0,
                                        "acceptDataFormat": "COMPACT",
                                        "acceptEventFields": {"Greeks": field_order},
                                    }
                                )
                                await ws.send_json(
                                    {
                                        "type": "FEED_SUBSCRIPTION",
                                        "channel": 1,
                                        "add": [{"type": "Greeks", "symbol": s} for s in sub_syms],
                                    }
                                )
                            elif ftype == "FEED_CONFIG" and frame.get("channel") == 1:
                                ev_fields = frame.get("eventFields") or {}
                                if isinstance(ev_fields, dict) and isinstance(ev_fields.get("Greeks"), list):
                                    field_order = list(ev_fields["Greeks"])
                            elif ftype == "FEED_DATA" and frame.get("channel") == 1:
                                recs = self._parse_dxlink_greeks_payload(frame.get("data"), field_order)
                                for rec in recs:
                                    esym = rec["eventSymbol"]
                                    c_occ = compact_by_streamer.get(esym) or compact_by_streamer.get(esym.upper())
                                    if not c_occ:
                                        continue
                                    prev = results.get(c_occ, {})
                                    merged = {
                                        "delta": rec["delta"] if rec["delta"] is not None else prev.get("delta"),
                                        "gamma": rec["gamma"] if rec["gamma"] is not None else prev.get("gamma"),
                                        "theta": rec["theta"] if rec["theta"] is not None else prev.get("theta"),
                                        "vega": rec["vega"] if rec["vega"] is not None else prev.get("vega"),
                                        "iv": rec["iv"] if rec["iv"] is not None else prev.get("iv"),
                                    }
                                    if any(v is not None for v in merged.values()):
                                        results[c_occ] = merged
                                        last_update = time.monotonic()
            return results

        try:
            dxlink_url, quote_token = self._get_quote_token()
            try:
                asyncio.get_running_loop()
                in_running_loop = True
            except RuntimeError:
                in_running_loop = False
            if in_running_loop:
                from concurrent.futures import ThreadPoolExecutor

                with ThreadPoolExecutor(max_workers=1) as pool:
                    return pool.submit(
                        lambda: asyncio.run(_async_fetch(dxlink_url, quote_token))
                    ).result(timeout=max(2.0, float(timeout_seconds or 1.8) + 1.5))
            return asyncio.run(_async_fetch(dxlink_url, quote_token))
        except Exception as exc:
            logging.debug("TASTYTRADE_DXLINK_GREEKS_SKIP detail=%s", exc)
            return {}

    @staticmethod
    def _parse_dxlink_candle_payload(data, field_order):
        """Parse DXLink COMPACT/FULL Candle FEED_DATA payloads into (eventSymbol, time, close, high, flags)."""
        order = list(field_order or ("eventSymbol", "time", "close", "high", "eventFlags"))
        results = []

        def _extract_dict(obj):
            if not isinstance(obj, dict):
                return None
            ev_sym = obj.get("eventSymbol") or obj.get("symbol")
            raw_time = obj.get("time")
            raw_close = obj.get("close")
            raw_high = obj.get("high")
            raw_flags = obj.get("eventFlags", 0)
            if ev_sym is None or raw_time is None:
                return None
            return (str(ev_sym), raw_time, raw_close, raw_high, raw_flags)

        def _extract_row(row_vals):
            if not isinstance(row_vals, (list, tuple)) or len(row_vals) < len(order):
                return None
            mapping = {field: row_vals[idx] for idx, field in enumerate(order)}
            return _extract_dict(mapping)

        if not isinstance(data, list):
            return results

        if data and all(isinstance(item, dict) for item in data):
            for item in data:
                if str(item.get("eventType") or "Candle") != "Candle":
                    continue
                parsed = _extract_dict(item)
                if parsed:
                    results.append(parsed)
            return results

        idx = 0
        n = len(data)
        while idx < n:
            head = data[idx]
            if isinstance(head, str):
                ev_name = head
                idx += 1
                while idx < n and not isinstance(data[idx], str):
                    chunk = data[idx]
                    idx += 1
                    if ev_name != "Candle" or not isinstance(chunk, list) or not chunk:
                        continue
                    if isinstance(chunk[0], list):
                        for sub in chunk:
                            parsed = _extract_row(sub)
                            if parsed:
                                results.append(parsed)
                    elif isinstance(chunk[0], dict):
                        for sub in chunk:
                            parsed = _extract_dict(sub)
                            if parsed:
                                results.append(parsed)
                    else:
                        step = len(order)
                        if step > 0:
                            for pos in range(0, len(chunk) - step + 1, step):
                                parsed = _extract_row(chunk[pos : pos + step])
                                if parsed:
                                    results.append(parsed)
                continue
            elif isinstance(head, dict):
                if str(head.get("eventType") or "Candle") == "Candle":
                    parsed = _extract_dict(head)
                    if parsed:
                        results.append(parsed)
            idx += 1
        return results

    def get_historical_bars_batch(
        self,
        symbol_ranges,
        is_option=False,
        idle_timeout=1.5,
        overall_timeout=15.0,
        chunk_size=15,
    ):
        """Fetch historical 1m bars via Tastytrade Prod DXLink Candle{=1m}.

        Args:
            symbol_ranges: dict mapping symbol (equity ticker or compact OCC option) -> (start_dt, end_dt).
            is_option: when True, converts OCC option symbols to dxFeed streamer symbols (.AAPL261218C250).
        Returns:
            dict {sym_upper: {minute_dt_utc: {"c": float, "h": float}}}
        """
        out = {
            str(sym or "").strip().upper(): {}
            for sym in (symbol_ranges or {}).keys()
            if str(sym or "").strip()
        }
        if not out or not self.has_env_credentials("prod"):
            return out

        normalized_items = []
        for raw_sym, rng in (symbol_ranges or {}).items():
            sym_u = str(raw_sym or "").strip().upper()
            if not sym_u or not isinstance(rng, (list, tuple)) or len(rng) != 2:
                continue
            try:
                s_min = minute_utc(as_utc(rng[0]))
                e_min = minute_utc(as_utc(rng[1]))
            except Exception:
                continue
            if e_min < s_min:
                e_min = s_min
            dx_sym = (
                _to_dxlink_option_symbol(sym_u)
                if (is_option or bool(OPTION_CONTRACT_SYMBOL_RE.match(sym_u)))
                else sym_u
            )
            normalized_items.append((sym_u, dx_sym, s_min, e_min))

        if not normalized_items:
            return out

        eff_chunk = max(1, int(chunk_size or 15))
        chunks = [
            normalized_items[i : i + eff_chunk]
            for i in range(0, len(normalized_items), eff_chunk)
        ]

        async def _fetch_chunk(dxlink_url, quote_token, chunk_items):
            dx_to_meta = {}
            sub_adds = []
            for sym_u, dx_sym, s_min, e_min in chunk_items:
                dx_key = dx_sym.upper()
                dx_to_meta[dx_key] = (sym_u, s_min, e_min)
                sub_adds.append(
                    {
                        "type": "Candle",
                        "symbol": f"{dx_sym}{{=1m}}",
                        "fromTime": int(s_min.timestamp() * 1000),
                    }
                )
            target_dx = set(dx_to_meta.keys())
            completed_dx = set()
            chunk_out = {sym_u: {} for sym_u, _, _, _ in chunk_items}
            field_order = ["eventSymbol", "time", "close", "high", "eventFlags"]
            deadline = time.monotonic() + max(2.0, float(overall_timeout or 15.0))
            last_activity = time.monotonic()
            timeout = aiohttp.ClientTimeout(
                total=max(5.0, float(overall_timeout or 15.0) + 3.0),
                connect=10,
            )
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.ws_connect(
                    dxlink_url, heartbeat=20, max_msg_size=16 * 1024 * 1024
                ) as ws:
                    await ws.send_json(
                        {
                            "type": "SETUP",
                            "channel": 0,
                            "version": "0.1-DXF-JS/0.3.0",
                            "keepaliveTimeout": 60,
                            "acceptKeepaliveTimeout": 60,
                        }
                    )
                    channel_opened = False
                    subscribed = False
                    while time.monotonic() < deadline:
                        wait_for = min(
                            float(idle_timeout or 1.5),
                            max(0.05, deadline - time.monotonic()),
                        )
                        try:
                            msg = await ws.receive(timeout=wait_for)
                        except asyncio.TimeoutError:
                            if (
                                subscribed
                                and (time.monotonic() - last_activity)
                                >= float(idle_timeout or 1.5)
                            ):
                                break
                            continue
                        if msg.type in {
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        }:
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        for line in msg.data.splitlines():
                            if not line.strip():
                                continue
                            try:
                                frame = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            if not isinstance(frame, dict):
                                continue
                            ftype = str(frame.get("type") or "").upper()
                            if ftype == "AUTH_STATE":
                                st = str(frame.get("state") or "").upper()
                                if st == "UNAUTHORIZED":
                                    await ws.send_json(
                                        {"type": "AUTH", "channel": 0, "token": quote_token}
                                    )
                                elif st == "AUTHORIZED" and not channel_opened:
                                    await ws.send_json(
                                        {
                                            "type": "CHANNEL_REQUEST",
                                            "channel": 1,
                                            "service": "FEED",
                                            "parameters": {"contract": "AUTO"},
                                        }
                                    )
                            elif ftype == "CHANNEL_OPENED" and frame.get("channel") == 1:
                                channel_opened = True
                                await ws.send_json(
                                    {
                                        "type": "FEED_SETUP",
                                        "channel": 1,
                                        "acceptAggregationPeriod": 0.0,
                                        "acceptDataFormat": "COMPACT",
                                        "acceptEventFields": {"Candle": field_order},
                                    }
                                )
                                await ws.send_json(
                                    {
                                        "type": "FEED_SUBSCRIPTION",
                                        "channel": 1,
                                        "add": sub_adds,
                                    }
                                )
                                subscribed = True
                                last_activity = time.monotonic()
                            elif ftype == "FEED_CONFIG" and frame.get("channel") == 1:
                                ev_fields = frame.get("eventFields") or {}
                                if isinstance(ev_fields, dict) and isinstance(
                                    ev_fields.get("Candle"), list
                                ):
                                    field_order = list(ev_fields["Candle"])
                            elif ftype == "ERROR":
                                err_msg = str(
                                    frame.get("message") or frame.get("error") or ""
                                )
                                if any(
                                    tok in err_msg.lower()
                                    for tok in ("token", "auth", "unauth")
                                ):
                                    with self._lock:
                                        self._quote_token_cache = None
                                raise RuntimeError(
                                    f"DXLink historical bars error: {err_msg[:120]}"
                                )
                            elif ftype == "FEED_DATA" and frame.get("channel") == 1:
                                last_activity = time.monotonic()
                                rows = self._parse_dxlink_candle_payload(
                                    frame.get("data"), field_order
                                )
                                for raw_sym, raw_time, raw_close, raw_high, raw_flags in rows:
                                    base_dx = (
                                        str(raw_sym or "").split("{", 1)[0].strip().upper()
                                    )
                                    meta = dx_to_meta.get(base_dx)
                                    if meta is None:
                                        continue
                                    sym_u, s_min, e_min = meta
                                    try:
                                        flags = (
                                            int(raw_flags or 0)
                                            if not isinstance(raw_flags, bool)
                                            else 0
                                        )
                                    except (TypeError, ValueError):
                                        flags = 0
                                    if not (flags & 0x02):
                                        close_p = _opt_safe_float(raw_close, None)
                                        high_p = _opt_safe_float(raw_high, None)
                                        epoch_ms = _opt_safe_float(raw_time, None)
                                        if (
                                            close_p is not None
                                            and close_p > 0
                                            and epoch_ms is not None
                                            and epoch_ms > 0
                                        ):
                                            try:
                                                mk = minute_utc(
                                                    datetime.fromtimestamp(
                                                        epoch_ms / 1000.0, UTC
                                                    )
                                                )
                                                if s_min <= mk <= e_min:
                                                    h_eff = (
                                                        high_p
                                                        if (
                                                            high_p is not None
                                                            and high_p >= close_p
                                                        )
                                                        else close_p
                                                    )
                                                    chunk_out[sym_u][mk] = {
                                                        "c": round(float(close_p), 4),
                                                        "h": round(float(h_eff), 4),
                                                    }
                                            except (ValueError, OverflowError, OSError):
                                                pass
                                    if flags & 0x18:
                                        completed_dx.add(base_dx)
                                if completed_dx >= target_dx:
                                    return chunk_out
            return chunk_out

        async def _fetch_all(dxlink_url, quote_token):
            merged = {k: {} for k in out.keys()}
            for chunk_items in chunks:
                part = await _fetch_chunk(dxlink_url, quote_token, chunk_items)
                for sym_u, bars_map in part.items():
                    merged.setdefault(sym_u, {}).update(bars_map)
            return merged

        def _run_sync(dxlink_url, quote_token):
            try:
                asyncio.get_running_loop()
                in_running_loop = True
            except RuntimeError:
                in_running_loop = False
            per_call_timeout = max(
                10.0, float(overall_timeout or 15.0) * len(chunks) + 5.0
            )
            if in_running_loop:
                from concurrent.futures import ThreadPoolExecutor

                with ThreadPoolExecutor(max_workers=1) as pool:
                    return pool.submit(
                        lambda: asyncio.run(_fetch_all(dxlink_url, quote_token))
                    ).result(timeout=per_call_timeout)
            return asyncio.run(_fetch_all(dxlink_url, quote_token))

        for attempt in range(2):
            try:
                dxlink_url, quote_token = self._get_quote_token(
                    force_refresh=(attempt > 0)
                )
                return _run_sync(dxlink_url, quote_token)
            except Exception as exc:
                if attempt == 0 and any(
                    tok in str(exc).lower() for tok in ("token", "auth", "unauth")
                ):
                    with self._lock:
                        self._quote_token_cache = None
                    continue
                logging.warning(
                    "TASTYTRADE_DXLINK_HISTORICAL_BARS_FAILED is_option=%s symbols=%d error_type=%s detail=%s",
                    bool(is_option),
                    len(normalized_items),
                    type(exc).__name__,
                    exc,
                )
                return out
        return out

    def get_account_number(self):
        with self._lock:
            if self._account_number:
                return self._account_number
            resp = self._request_json(
                "GET", "/customers/me/accounts", env=self.transaction_env
            )
            items = self._extract_items(resp)
            chosen = None
            for item in items:
                acct = (
                    item.get("account")
                    if isinstance(item.get("account"), dict)
                    else item
                )
                if not isinstance(acct, dict):
                    continue
                acct_num = str(acct.get("account-number") or "").strip()
                if not acct_num:
                    continue
                if bool(acct.get("is-closed")) or bool(acct.get("is-firm-error")):
                    continue
                chosen = acct_num
                break
            if not chosen and items:
                first = items[0]
                acct = (
                    first.get("account")
                    if isinstance(first.get("account"), dict)
                    else first
                )
                chosen = str((acct or {}).get("account-number") or "").strip()
            if not chosen:
                raise RuntimeError(
                    f"No active Tastytrade account found in {self.transaction_env} environment"
                )
            self._account_number = chosen
            return chosen

    def get_account(self):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        resp = self._request_json(
            "GET", f"/accounts/{encoded_acct}/balances", env=self.transaction_env
        )
        data = resp.get("data", resp) if isinstance(resp, dict) else {}
        if not isinstance(data, dict):
            data = {}
        equity = (
            _opt_safe_float(
                (
                    data.get("net-liquidating-value")
                    if data.get("net-liquidating-value") is not None
                    else data.get("equity-offering-margin-requirements")
                ),
                0.0,
            )
            or 0.0
        )
        cash = _opt_safe_float(data.get("cash-balance"), 0.0) or 0.0
        buying_power = (
            _opt_safe_float(
                (
                    data.get("derivative-buying-power")
                    if data.get("derivative-buying-power") is not None
                    else data.get("equity-buying-power")
                ),
                0.0,
            )
            or 0.0
        )
        long_deriv = _opt_safe_float(data.get("long-derivative-value"), 0.0) or 0.0
        long_eq = _opt_safe_float(data.get("long-equity-value"), 0.0) or 0.0
        long_mv = round(abs(long_deriv) + abs(long_eq), 2)
        short_deriv = _opt_safe_float(data.get("short-derivative-value"), 0.0) or 0.0
        short_eq = _opt_safe_float(data.get("short-equity-value"), 0.0) or 0.0
        short_mv = round(abs(short_deriv) + abs(short_eq), 2)
        options_bp = _opt_safe_float(data.get("derivative-buying-power"), None)
        equity_bp = _opt_safe_float(data.get("equity-buying-power"), None)
        cash_avail = _opt_safe_float(data.get("cash-available-to-withdraw"), None)
        realized_day_gain = _opt_safe_float(data.get("realized-day-gain"), None)
        if realized_day_gain is not None:
            rdg_eff = str(data.get("realized-day-gain-effect") or "").strip().lower()
            if rdg_eff == "debit" and realized_day_gain > 0:
                realized_day_gain = -realized_day_gain
        return SimpleNamespace(
            account_number=acct,
            equity=equity,
            cash=cash,
            buying_power=buying_power,
            options_buying_power=options_bp if options_bp is not None else buying_power,
            equity_buying_power=equity_bp if equity_bp is not None else buying_power,
            cash_available_to_withdraw=cash_avail,
            realized_day_gain=realized_day_gain,
            long_market_value=long_mv,
            short_market_value=short_mv,
            raw=data,
        )

    def get_all_positions(self):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        resp = self._request_json(
            "GET", f"/accounts/{encoded_acct}/positions", env=self.transaction_env
        )
        raw_items = self._extract_items(resp)
        parsed_positions = []
        opt_syms = []
        eq_syms = []

        for item in raw_items:
            if not isinstance(item, dict):
                continue
            raw_sym = str(item.get("symbol") or "").strip()
            sym = _from_tastytrade_occ(raw_sym).upper()
            if not sym:
                continue
            inst_type = str(item.get("instrument-type") or "").strip().lower()
            is_opt = ("option" in inst_type) or _is_option_contract_symbol(sym)
            raw_qty = abs(_opt_safe_float(item.get("quantity"), 0.0) or 0.0)
            qdir = str(item.get("quantity-direction") or "Long").strip().lower()
            side = (
                "short"
                if (
                    "short" in qdir
                    or (_opt_safe_float(item.get("quantity"), 0.0) or 0.0) < 0
                )
                else "long"
            )
            avg_open = _opt_safe_float(item.get("average-open-price"), 0.0) or 0.0
            close_p = _opt_safe_float(item.get("close-price"), None)
            mult = _opt_safe_float(
                item.get("multiplier"), 100.0 if is_opt else 1.0
            ) or (100.0 if is_opt else 1.0)
            und = str(item.get("underlying-symbol") or "").strip().upper()
            if not und and is_opt:
                _, parsed_und, _, _, _ = _parse_occ_contract(sym)
                und = parsed_und
            if is_opt:
                opt_syms.append(sym)
            else:
                eq_syms.append(sym)
            parsed_positions.append(
                {
                    "symbol": sym,
                    "underlying_symbol": und or sym,
                    "is_option": is_opt,
                    "asset_class": "us_option" if is_opt else "us_equity",
                    "side": side,
                    "qty": raw_qty,
                    "qty_available": raw_qty,
                    "avg_entry_price": avg_open,
                    "close_price": close_p,
                    "multiplier": mult,
                    "raw": item,
                }
            )

        # Enrich with Prod live quotes when Prod credentials are available so
        # Sandbox positions reflect live Prod pricing & P/L.
        prod_quotes = {}
        if self.has_env_credentials("prod") and (opt_syms or eq_syms):
            try:
                if opt_syms:
                    prod_quotes.update(self.get_quotes_batch(opt_syms, is_option=True))
                if eq_syms:
                    prod_quotes.update(self.get_quotes_batch(eq_syms, is_option=False))
            except Exception as exc:
                logging.warning("TASTYTRADE_PROD_POSITION_QUOTE_WARN detail=%s", exc)

        out = []
        for entry in parsed_positions:
            sym = entry["symbol"]
            q = prod_quotes.get(sym)
            cur_price = None
            if q is not None:
                cur_price = (
                    q.mid_price
                    or q.mark_price
                    or q.last_price
                    or q.bid_price
                    or q.ask_price
                )
            if cur_price is None or cur_price <= 0:
                cur_price = (
                    entry["close_price"]
                    if (entry["close_price"] and entry["close_price"] > 0)
                    else entry["avg_entry_price"]
                )
            avg_e = entry["avg_entry_price"]
            qty_f = entry["qty"]
            mult = entry["multiplier"]
            cost_basis = round(avg_e * qty_f * mult, 2) if avg_e > 0 else 0.0
            mkt_val = round((cur_price or 0.0) * qty_f * mult, 2)
            sign = -1.0 if entry["side"] == "short" else 1.0
            upl = round((mkt_val - cost_basis) * sign, 2) if cost_basis > 0 else 0.0
            upl_pc = (
                ((cur_price - avg_e) / avg_e) * sign
                if (avg_e > 0 and cur_price is not None)
                else 0.0
            )
            prev_close = entry["close_price"]
            intraday_pl = (
                round(((cur_price or 0.0) - prev_close) * qty_f * mult * sign, 2)
                if (prev_close is not None and prev_close > 0 and cur_price is not None)
                else None
            )
            out.append(
                SimpleNamespace(
                    symbol=sym,
                    underlying_symbol=entry["underlying_symbol"],
                    asset_class=entry["asset_class"],
                    side=entry["side"],
                    qty=qty_f,
                    qty_available=qty_f,
                    avg_entry_price=avg_e,
                    current_price=cur_price or 0.0,
                    bid_price=getattr(q, "bid_price", None) if q is not None else None,
                    ask_price=getattr(q, "ask_price", None) if q is not None else None,
                    mid_price=getattr(q, "mid_price", None) if q is not None else None,
                    mark_price=getattr(q, "mark_price", None) if q is not None else None,
                    lastday_price=entry["close_price"] or avg_e,
                    cost_basis=cost_basis,
                    market_value=mkt_val,
                    unrealized_pl=upl,
                    unrealized_plpc=upl_pc,
                    unrealized_intraday_pl=intraday_pl,
                    multiplier=mult,
                    raw=entry["raw"],
                )
            )
        return out

    def _build_order_payload(
        self,
        order_data=None,
        *args,
        symbol=None,
        qty=None,
        side=None,
        order_type=None,
        limit_price=None,
        time_in_force="Day",
        is_option=None,
        underlying_symbol=None,
    ):
        if isinstance(order_data, str):
            pos = [order_data] + list(args)
            order_data = None
            if len(pos) > 0 and symbol is None:
                symbol = pos[0]
            if len(pos) > 1 and qty is None:
                qty = pos[1]
            if len(pos) > 2 and side is None:
                side = pos[2]
            if len(pos) > 3 and order_type is None:
                order_type = pos[3]
            if len(pos) > 4 and limit_price is None:
                limit_price = pos[4]
            if len(pos) > 5 and pos[5] is not None:
                time_in_force = pos[5]
            if len(pos) > 6 and is_option is None:
                is_option = pos[6]
            if len(pos) > 7 and underlying_symbol is None:
                underlying_symbol = pos[7]
        if order_data is not None:
            symbol = getattr(order_data, "symbol", symbol)
            qty = getattr(order_data, "qty", qty)
            raw_side = getattr(order_data, "side", side)
            side = getattr(raw_side, "value", raw_side)
            raw_tif = getattr(order_data, "time_in_force", time_in_force)
            tif_s = str(getattr(raw_tif, "value", raw_tif) or "Day").strip().lower()
            time_in_force = "GTC" if tif_s == "gtc" else "Day"
            lp_attr = getattr(order_data, "limit_price", None)
            if lp_attr is not None:
                limit_price = lp_attr
                order_type = "limit"
            elif order_type is None:
                order_type = "market"

        sym_upper = _from_tastytrade_occ(symbol).upper()
        if not sym_upper:
            raise ValueError("Order symbol is required")
        opt = (
            _is_option_contract_symbol(sym_upper)
            if is_option is None
            else bool(is_option)
        )
        q_val = _opt_safe_float(qty, 0.0) or 0.0
        if q_val <= 0:
            raise ValueError(f"Order qty must be positive; got {qty!r}")
        q_clean = int(round(q_val)) if abs(q_val - round(q_val)) < 1e-9 else q_val

        side_l = str(side or "buy").strip().lower()
        if side_l not in {"buy", "sell"}:
            raise ValueError(f"Unsupported Tastytrade order side: {side!r}")
        if opt:
            action = "Buy to Open" if side_l == "buy" else "Sell to Close"
        else:
            action = "Buy" if side_l == "buy" else "Sell"

        eff_type = str(order_type or "limit").strip().lower()
        payload = {
            "time-in-force": time_in_force or "Day",
            "order-type": (
                "Limit"
                if (
                    eff_type == "limit"
                    and limit_price is not None
                    and float(limit_price) > 0
                )
                else "Market"
            ),
            "legs": [
                {
                    "instrument-type": "Equity Option" if opt else "Equity",
                    "symbol": _to_tastytrade_occ(sym_upper) if opt else sym_upper,
                    "quantity": q_clean,
                    "action": action,
                }
            ],
        }
        if payload["order-type"] == "Limit":
            lp_clean = round(max(0.01, float(limit_price)), 2)
            payload["price"] = f"{lp_clean:.2f}"
            payload["price-effect"] = "Debit" if side_l == "buy" else "Credit"
        return payload

    def _normalize_order(self, raw_order):
        if not isinstance(raw_order, dict):
            return SimpleNamespace(
                id=None,
                status="unknown",
                symbol="",
                side="",
                qty=0,
                filled_qty=0,
                filled_avg_price=None,
            )
        order_obj = (
            raw_order.get("order")
            if isinstance(raw_order.get("order"), dict)
            else raw_order
        )
        legs = order_obj.get("legs") or []
        leg0 = legs[0] if legs and isinstance(legs[0], dict) else {}
        sym = _from_tastytrade_occ(leg0.get("symbol") or "").upper()
        inst_type = str(leg0.get("instrument-type") or "").lower()
        is_opt = ("option" in inst_type) or _is_option_contract_symbol(sym)
        action = str(leg0.get("action") or "").lower()
        side = "sell" if "sell" in action else ("buy" if "buy" in action else "")
        qty = _opt_safe_float(leg0.get("quantity"), 0.0) or 0.0
        rem_qty = _opt_safe_float(leg0.get("remaining-quantity"), None)
        fills = leg0.get("fills") or []
        filled_qty = 0.0
        filled_cost = 0.0
        filled_at = None
        for fl in fills:
            if not isinstance(fl, dict):
                continue
            fq = _opt_safe_float(fl.get("quantity"), 0.0) or 0.0
            fp = _opt_safe_float(fl.get("fill-price"), 0.0) or 0.0
            filled_qty += fq
            filled_cost += fq * fp
            filled_at = fl.get("filled-at") or filled_at
        if filled_qty <= 0 and rem_qty is not None and qty > 0:
            status_low = str(order_obj.get("status") or "").lower()
            if "fill" in status_low:
                filled_qty = max(0.0, qty - rem_qty)
        avg_fill = (
            (filled_cost / filled_qty)
            if (filled_qty > 0 and filled_cost > 0)
            else (
                _opt_safe_float(order_obj.get("price"), None)
                if "fill" in str(order_obj.get("status") or "").lower()
                else None
            )
        )
        return SimpleNamespace(
            id=str(order_obj.get("id") or "") or None,
            status=str(order_obj.get("status") or "submitted"),
            symbol=sym,
            asset_class="us_option" if is_opt else "us_equity",
            side=side,
            qty=qty,
            filled_qty=filled_qty,
            filled_avg_price=avg_fill,
            filled_at=filled_at
            or order_obj.get("terminal-at")
            or order_obj.get("updated-at"),
            submitted_at=order_obj.get("received-at") or order_obj.get("created-at"),
            created_at=order_obj.get("created-at"),
            updated_at=order_obj.get("updated-at"),
            raw=raw_order,
        )

    def dry_run_order(self, order_data=None, *args, **kwargs):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        payload = self._build_order_payload(order_data, *args, **kwargs)
        resp = self._request_json(
            "POST",
            f"/accounts/{encoded_acct}/orders/dry-run",
            payload=payload,
            env=self.transaction_env,
        )
        data = resp.get("data", resp) if isinstance(resp, dict) else {}
        return self._normalize_order(data)

    def submit_order(self, order_data=None, *args, **kwargs):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        payload = self._build_order_payload(order_data, *args, **kwargs)
        resp = self._request_json(
            "POST",
            f"/accounts/{encoded_acct}/orders",
            payload=payload,
            env=self.transaction_env,
        )
        data = resp.get("data", resp) if isinstance(resp, dict) else {}
        return self._normalize_order(data)

    def get_order_by_id(self, order_id):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        encoded_oid = urllib.parse.quote(str(order_id), safe="")
        resp = self._request_json(
            "GET",
            f"/accounts/{encoded_acct}/orders/{encoded_oid}",
            env=self.transaction_env,
        )
        data = resp.get("data", resp) if isinstance(resp, dict) else {}
        return self._normalize_order(data)

    def cancel_order_by_id(self, order_id):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        encoded_oid = urllib.parse.quote(str(order_id), safe="")
        resp = self._request_json(
            "DELETE",
            f"/accounts/{encoded_acct}/orders/{encoded_oid}",
            env=self.transaction_env,
        )
        data = resp.get("data", resp) if isinstance(resp, dict) else {}
        return self._normalize_order(data) if isinstance(data, dict) else resp

    def get_orders(self, status=None, symbols=None, limit=50, filter=None):
        acct = self.get_account_number()
        encoded_acct = urllib.parse.quote(acct, safe="")
        if filter is not None:
            if status is None:
                st = getattr(filter, "status", None)
                status = getattr(st, "value", st)
            if symbols is None:
                symbols = getattr(filter, "symbols", None)
            if limit == 50 and getattr(filter, "limit", None) is not None:
                limit = int(getattr(filter, "limit"))
        query = {"per-page": max(1, min(250, int(limit or 50)))}
        if symbols and len(symbols) == 1:
            one_sym = str(symbols[0]).strip().upper()
            query["underlying-symbol"] = (
                _parse_occ_contract(one_sym)[1]
                if _is_option_contract_symbol(one_sym)
                else one_sym
            )
        resp = self._request_json(
            "GET",
            f"/accounts/{encoded_acct}/orders",
            env=self.transaction_env,
            query=query,
        )
        orders = [self._normalize_order(item) for item in self._extract_items(resp)]
        if symbols:
            want = {_from_tastytrade_occ(s).upper() for s in symbols}
            orders = [o for o in orders if o.symbol in want]
        if status and str(status).lower() not in {"all", "any"}:
            st_l = str(status).lower()
            if st_l == "closed":
                orders = [
                    o
                    for o in orders
                    if str(o.status).lower()
                    in {"filled", "cancelled", "canceled", "expired", "rejected"}
                ]
            elif st_l == "open":
                orders = [
                    o
                    for o in orders
                    if str(o.status).lower()
                    in {"live", "received", "routed", "in-flight"}
                ]
        return orders[: int(limit or 50)]


def get_pruned_option_chain_tastytrade(
    underlying_ticker,
    tt_client,
    right="CALL",
    expiration_date=None,
    spot_hint=None,
    include_greeks=True,
    prefer_spot_hint=False,
    max_strikes=None,
    return_dict=False,
):
    """Fetch option chain from Tastytrade Prod matching getOptionsContracts semantics."""
    if not underlying_ticker or tt_client is None:
        err_dict = {"error": "missing_ticker_or_tastytrade_client"}
        return None, (err_dict if return_dict else json.dumps(err_dict, indent=2))
    ticker = str(underlying_ticker).split(",")[0].strip().upper()
    target_right = str(right or "CALL").strip().upper()
    if target_right not in {"CALL", "PUT"}:
        target_right = "CALL"

    if expiration_date and str(expiration_date).strip():
        expiration_date = str(expiration_date).strip()[:10]
        try:
            target_friday = datetime.strptime(expiration_date, "%Y-%m-%d").date()
        except ValueError:
            target_friday = _three_fridays_away(datetime.now(MARKET_TZ).date())
            expiration_date = target_friday.strftime("%Y-%m-%d")
    else:
        target_friday = _three_fridays_away(datetime.now(MARKET_TZ).date())
        expiration_date = target_friday.strftime("%Y-%m-%d")

    nested = tt_client.get_option_chain_nested(ticker)
    expirations = (nested or {}).get("expirations") or []
    if not expirations:
        return None, json.dumps(
            {
                "error": f"No option expirations returned from Tastytrade Prod for {ticker}"
            },
            indent=2,
        )

    chosen_exp = None
    for exp_item in expirations:
        if str(exp_item.get("expiration-date") or "").strip() == expiration_date:
            chosen_exp = exp_item
            break
    if chosen_exp is None:
        # Nearest expiration >= target_friday (or nearest available date if none >= target)
        dated = []
        for exp_item in expirations:
            ed_str = str(exp_item.get("expiration-date") or "").strip()
            try:
                ed = datetime.strptime(ed_str, "%Y-%m-%d").date()
                dated.append((ed, exp_item))
            except ValueError:
                continue
        if not dated:
            return None, json.dumps(
                {"error": f"No parseable expirations in Tastytrade chain for {ticker}"},
                indent=2,
            )
        dated.sort(key=lambda pair: pair[0])
        future_matches = [pair for pair in dated if pair[0] >= target_friday]
        if future_matches:
            chosen_exp = future_matches[0][1]
        else:
            chosen_exp = min(
                dated, key=lambda pair: abs((pair[0] - target_friday).days)
            )[1]

    strikes_list = chosen_exp.get("strikes") or []
    if not strikes_list:
        return None, json.dumps(
            {
                "error": f"No strikes found for {ticker} exp={chosen_exp.get('expiration-date')}"
            },
            indent=2,
        )

    strike_entries = []
    sym_key = "call" if target_right == "CALL" else "put"
    stream_key = "call-streamer-symbol" if target_right == "CALL" else "put-streamer-symbol"
    streamer_by_compact = {}
    for st_obj in strikes_list:
        if not isinstance(st_obj, dict):
            continue
        sp = _opt_safe_float(st_obj.get("strike-price"), None)
        raw_opt_sym = st_obj.get(sym_key)
        if sp is None or not raw_opt_sym:
            continue
        compact_sym = _from_tastytrade_occ(raw_opt_sym).upper()
        strike_entries.append((compact_sym, sp))
        raw_stream = st_obj.get(stream_key)
        streamer_by_compact[compact_sym] = (
            str(raw_stream).strip()
            if raw_stream
            else _to_dxlink_option_symbol(compact_sym)
        )

    if not strike_entries:
        return None, json.dumps(
            {
                "error": f"No {target_right} contracts returned from Tastytrade for {ticker}"
            },
            indent=2,
        )

    # Determine spot reference price so we can pre-prune strikes to <= 80 (1 batch call).
    # When prefer_spot_hint=True (used by eager RSI-signal background snapshots), reuse
    # the freshly finalized 1m close price directly to save an extra equity REST call.
    hint_val = _opt_safe_float(spot_hint, None)
    stk_ask_price = 0.0
    if prefer_spot_hint and hint_val is not None and hint_val > 0:
        stk_ask_price = hint_val
    else:
        spot_quote = tt_client.get_quote(ticker, is_option=False)
        if spot_quote is not None:
            stk_ask_price = (
                _opt_safe_float(spot_quote.ask_price, None)
                or _opt_safe_float(spot_quote.last_price, None)
                or _opt_safe_float(spot_quote.mark_price, None)
                or _opt_safe_float(spot_quote.mid_price, None)
                or _opt_safe_float(spot_quote.bid_price, None)
                or 0.0
            )
        if stk_ask_price <= 0 and hint_val is not None and hint_val > 0:
            stk_ask_price = hint_val

    eff_max_strikes = (
        int(max_strikes)
        if max_strikes is not None
        else int(getattr(_cfg, "OPTION_CHAIN_MAX_STRIKES", 24) or 24)
    )
    eff_max_strikes = max(10, min(80, eff_max_strikes))
    if stk_ask_price > 0:
        target_entries = sorted(
            strike_entries, key=lambda pair: (abs(pair[1] - stk_ask_price), pair[1])
        )[:eff_max_strikes]
        target_entries = sorted(target_entries, key=lambda pair: pair[1])
    else:
        sorted_all = sorted(strike_entries, key=lambda pair: pair[1])
        if len(sorted_all) <= 20:
            target_entries = sorted_all
        else:
            mid_idx = len(sorted_all) // 2
            start_i = max(0, mid_idx - 10)
            target_entries = sorted_all[start_i : start_i + 20]

    opt_quotes = tt_client.get_quotes_batch(
        [s for s, _ in target_entries], is_option=True
    )

    def _raw_quote_num(raw_dict, *keys):
        if not isinstance(raw_dict, dict):
            return None
        for k in keys:
            if raw_dict.get(k) is not None:
                v = _opt_safe_float(raw_dict.get(k), None)
                if v is not None:
                    return v
        return None

    parsed_contracts = []
    need_greeks_map = {}
    for compact_sym, strike_price in target_entries:
        q = opt_quotes.get(compact_sym)
        raw_q = getattr(q, "raw", None) if q is not None else None
        raw_bid = _opt_safe_float(q.bid_price, None) if q is not None else None
        raw_ask = _opt_safe_float(q.ask_price, None) if q is not None else None
        bid_val = round(raw_bid, 4) if (raw_bid is not None and raw_bid > 0) else None
        ask_val = round(raw_ask, 4) if (raw_ask is not None and raw_ask > 0) else None
        mid_val = (
            round((bid_val + ask_val) / 2.0, 4)
            if (bid_val is not None and ask_val is not None and ask_val >= bid_val)
            else (_opt_safe_float(getattr(q, "mid_price", None), None) if q is not None else None)
        )
        if mid_val is not None and mid_val <= 0:
            mid_val = None
        spread_pct = (
            round(((ask_val - bid_val) / mid_val) * 100.0, 2)
            if (
                bid_val is not None
                and ask_val is not None
                and mid_val is not None
                and mid_val > 0
                and ask_val >= bid_val
            )
            else None
        )
        last_px = _opt_safe_float(getattr(q, "last_price", None), None) if q is not None else None
        delta_v = _raw_quote_num(raw_q, "delta")
        gamma_v = _raw_quote_num(raw_q, "gamma")
        theta_v = _raw_quote_num(raw_q, "theta")
        vega_v = _raw_quote_num(raw_q, "vega")
        iv_v = _raw_quote_num(raw_q, "volatility", "implied-volatility", "implied_volatility", "iv")
        vol_v = _raw_quote_num(raw_q, "volume")
        oi_v = _raw_quote_num(raw_q, "open-interest", "open_interest", "openInterest")

        if delta_v is None and compact_sym in streamer_by_compact:
            need_greeks_map[compact_sym] = streamer_by_compact[compact_sym]

        parsed_contracts.append(
            {
                "contract": compact_sym,
                "strike": strike_price,
                "bid": bid_val,
                "ask": ask_val,
                "mid": round(mid_val, 4) if mid_val is not None else None,
                "spread_pct": spread_pct,
                "last_price": round(last_px, 4) if last_px is not None else None,
                "delta": round(delta_v, 4) if delta_v is not None else None,
                "gamma": round(gamma_v, 4) if gamma_v is not None else None,
                "theta": round(theta_v, 4) if theta_v is not None else None,
                "vega": round(vega_v, 4) if vega_v is not None else None,
                "iv": round(iv_v, 4) if iv_v is not None else None,
                "volume": int(vol_v) if vol_v is not None else None,
                "open_interest": int(oi_v) if oi_v is not None else None,
                "distance_from_spot": (
                    round(abs(strike_price - stk_ask_price), 4)
                    if stk_ask_price > 0
                    else strike_price
                ),
            }
        )

    if (
        include_greeks
        and stk_ask_price > 0
        and need_greeks_map
        and hasattr(tt_client, "get_option_greeks_batch")
    ):
        greeks_map = tt_client.get_option_greeks_batch(need_greeks_map) or {}
        if greeks_map:
            for item in parsed_contracts:
                g = greeks_map.get(item["contract"])
                if not isinstance(g, dict):
                    continue
                if item["delta"] is None and g.get("delta") is not None:
                    item["delta"] = round(g["delta"], 4)
                if item["gamma"] is None and g.get("gamma") is not None:
                    item["gamma"] = round(g["gamma"], 4)
                if item["theta"] is None and g.get("theta") is not None:
                    item["theta"] = round(g["theta"], 4)
                if item["vega"] is None and g.get("vega") is not None:
                    item["vega"] = round(g["vega"], 4)
                if item["iv"] is None and g.get("iv") is not None:
                    item["iv"] = round(g["iv"], 4)

    pruned_chain = sorted(parsed_contracts, key=lambda x: x["strike"])

    # Select 2nd OTM contract matching getOptionsContracts.get_one_contract
    selected_contract = None
    if stk_ask_price > 0:
        otm = 0
        ordered = (
            pruned_chain if target_right == "CALL" else list(reversed(pruned_chain))
        )
        for c in ordered:
            is_otm = (
                (c["strike"] > stk_ask_price)
                if target_right == "CALL"
                else (c["strike"] < stk_ask_price)
            )
            if is_otm:
                otm += 1
                if otm == 2:
                    selected_contract = c
                    break

    now_utc = datetime.now(UTC)
    payload_dict = {
        "underlying": ticker,
        "provider": "tastytrade",
        "expiration_date": str(
            chosen_exp.get("expiration-date") or expiration_date
        ),
        "option_type": target_right.lower(),
        "timestamp": format_display_ts(now_utc, "%Y-%m-%d %H:%M:%S %Z"),
        "utc_timestamp": now_utc.isoformat(),
        "spot_ask_price": round(float(stk_ask_price), 4) if stk_ask_price > 0 else None,
        "chain_snapshot": pruned_chain,
    }
    if return_dict:
        return selected_contract, payload_dict
    return selected_contract, json.dumps(payload_dict, indent=2)

