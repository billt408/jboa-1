"""TradingView webhook payload validators and Flask HTTP webhook receiver.

Extracted from ``lib/multistream/engine/providers.py`` with zero changes to
payload validation, token authentication, queuing, or option-chain collection.
"""

import asyncio
import hmac
import json
import logging
import math
import queue
import threading
import traceback
from datetime import datetime, timedelta
from uuid import uuid4

from lib.getOptionsContracts import get_pruned_option_chain

from lib.multistream import config as _cfg
from lib.multistream.brokers import (
    TastytradeClient,
    _extract_option_chain_error_message,
    _unpack_pruned_option_chain_result,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.indicators import rsi_signal
from lib.multistream.occ_utils import positive_price
from lib.multistream.time_utils import (
    MINUTE,
    UTC,
    as_display_tz,
    as_utc,
    display_tz_abbr,
    minute_utc,
    regular_session,
)

__all__ = [
    "TradingviewProvider",
    "_normalize_tv_timeframe",
    "_parse_tv_bar_start",
    "_validate_tradingview_item",
    "set_tradingview_runtime",
    "validate_tradingview_payload",
]

_PROVIDER_LOGGER_FACTORY = None
_CONTRACT_DETAILS_EXTRACTOR = None


def set_tradingview_runtime(*, logger_factory=None, contract_details_extractor=None) -> None:
    """Register logger factory and contract details extractor callbacks."""
    global _PROVIDER_LOGGER_FACTORY, _CONTRACT_DETAILS_EXTRACTOR
    if logger_factory is not None:
        _PROVIDER_LOGGER_FACTORY = logger_factory
    if contract_details_extractor is not None:
        _CONTRACT_DETAILS_EXTRACTOR = contract_details_extractor


def _create_provider_logger(provider: str, symbol: str):
    if callable(_PROVIDER_LOGGER_FACTORY):
        return _PROVIDER_LOGGER_FACTORY(provider, symbol)
    return logging.getLogger(f"{provider}.{symbol}")


def _extract_contract_details_cb(contract, clean_payload=None, desired_right=None):
    if callable(_CONTRACT_DETAILS_EXTRACTOR):
        return _CONTRACT_DETAILS_EXTRACTOR(contract, clean_payload, desired_right)
    if isinstance(contract, str) and contract.strip():
        return contract.strip().upper(), None, None
    return None, None, None


def _normalize_tv_timeframe(raw_tf):
    if raw_tf is None:
        return "1m"
    tf = str(raw_tf).strip().lower()
    if tf in {"1m", "1", "1min", "1t"}:
        return "1m"
    return None


def _parse_tv_bar_start(raw_time, now):
    timestamp = None
    if isinstance(raw_time, (int, float)) and not isinstance(raw_time, bool):
        if math.isfinite(raw_time) and raw_time > 0:
            epoch_sec = float(raw_time) / (1000.0 if raw_time > 1e11 else 1.0)
            timestamp = minute_utc(datetime.fromtimestamp(epoch_sec, UTC))
    elif isinstance(raw_time, str) and raw_time.strip() and len(raw_time) <= 100:
        try:
            parsed = as_utc(
                datetime.fromisoformat(raw_time.strip().replace("Z", "+00:00"))
            )
            timestamp = minute_utc(parsed)
        except (TypeError, ValueError, OverflowError):
            timestamp = None

    if timestamp is None:
        raise ValueError(
            "bar_start must be a timezone-aware ISO-8601 minute-start string or Unix timestamp"
        )
    if (now + timedelta(seconds=5)) < timestamp:
        raise ValueError("bar_start cannot be in the future")
    if not regular_session(timestamp):
        raise ValueError("bar_start must identify a completed regular-session minute")
    return timestamp


def _validate_tradingview_item(
    item,
    allowed_symbols,
    now,
    *,
    default_timestamp=None,
    default_timeframe="1m",
    default_bar_closed=True,
):
    if not isinstance(item, dict):
        raise ValueError("Each symbol item must be a JSON object")

    raw_ticker = (
        item.get("ticker")
        if "ticker" in item
        else (item.get("symbol") if "symbol" in item else item.get("sym"))
    )
    if (
        not isinstance(raw_ticker, str)
        or not raw_ticker.strip()
        or len(raw_ticker) > 100
    ):
        raise ValueError("ticker must be a nonempty string of at most 100 characters")
    ticker = raw_ticker.strip().upper()
    if ticker in allowed_symbols:
        symbol = ticker
    else:
        base_ticker = ticker.rsplit(":", 1)[-1].strip()
        if base_ticker in allowed_symbols:
            symbol = base_ticker
        elif base_ticker.endswith(".US") and base_ticker[:-3] in allowed_symbols:
            symbol = base_ticker[:-3]
        else:
            symbol = base_ticker
    if symbol not in allowed_symbols:
        return None, symbol  # Unconfigured symbol; caller records as skipped

    raw_price = item.get("price") if "price" in item else item.get("close")
    try:
        price = positive_price(raw_price)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{symbol}: price must be finite and positive") from None

    raw_rsi = item.get("rsi_value") if "rsi_value" in item else item.get("rsi")
    if raw_rsi is None or raw_rsi == "" or raw_rsi == "N/A":
        rsi = None
    else:
        try:
            if isinstance(raw_rsi, bool):
                raise ValueError()
            rsi = float(raw_rsi)
            if not math.isfinite(rsi) or not 0 <= rsi <= 100:
                raise ValueError()
        except (TypeError, ValueError, OverflowError):
            raise ValueError(
                f"{symbol}: rsi_value must be between 0 and 100, or omitted"
            ) from None

    norm_tf = _normalize_tv_timeframe(item.get("timeframe", default_timeframe))
    if norm_tf != "1m":
        raise ValueError(f'{symbol}: timeframe must be "1m" or "1"')

    bar_closed = item.get("bar_closed", default_bar_closed)
    if isinstance(bar_closed, str):
        bar_closed = bar_closed.strip().lower() == "true"
    if bar_closed is not True:
        raise ValueError(f"{symbol}: bar_closed must be JSON true")

    raw_time = (
        item.get("bar_start")
        if item.get("bar_start") is not None
        else (
            item.get("timestamp")
            if item.get("timestamp") is not None
            else item.get("time")
        )
    )
    if raw_time is not None:
        timestamp = _parse_tv_bar_start(raw_time, now)
    elif default_timestamp is not None:
        timestamp = default_timestamp
    else:
        timestamp = minute_utc(now) - MINUTE
        if not regular_session(timestamp):
            raise ValueError(
                f"{symbol}: missing bar_start timestamp outside regular session"
            )

    return (
        {
            "symbol": symbol,
            "ticker": ticker,
            "price": price,
            "rsi_value": rsi,
            "signal": item.get("signal"),
            "event_time": timestamp.isoformat(),
            "received_at": now.isoformat(),
            "timeframe": "1m",
            "bar_closed": True,
        },
        None,
    )


def validate_tradingview_payload(payload, allowed_symbols):
    """Parse and validate TradingView 1-minute webhook payloads (batch or single-symbol).

    Accepts consolidated batch payloads:
      {
        "event": "rsi_batch",
        "timeframe": "1m",
        "bar_start": "2026-11-15T14:30:00Z",
        "bar_closed": true,
        "count": 21,
        "data": [
          {"ticker": "NASDAQ:NVDA", "rsi_value": 54.32, "price": 142.50, "signal": "neutral"},
          ...
        ]
      }
    Also accepts single-symbol Watchlist/Chart Alert JSON objects
    ({"ticker": "NASDAQ:NVDA", "rsi_value": ..., "price": ..., ...}), top-level
    arrays, or "symbols" / "items" / "records" / "bars" lists or symbol-keyed dicts.
    """
    now = datetime.now(UTC)

    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            raise ValueError("JSON payload must be a batch or symbol object") from None

    if isinstance(payload, dict) and isinstance(payload.get("payload"), dict):
        if not any(
            k in payload for k in ("data", "symbols", "items", "ticker", "symbol")
        ):
            payload = payload["payload"]

    if isinstance(payload, list):
        raw_items = payload
        envelope = {}
    elif isinstance(payload, dict):
        envelope = payload
        raw_items = None
        for key in ("data", "symbols", "items", "records", "bars"):
            if key in payload:
                candidate = payload[key]
                if isinstance(candidate, dict):
                    raw_items = [
                        {"ticker": k, **v} if isinstance(v, dict) else v
                        for k, v in candidate.items()
                    ]
                else:
                    raw_items = candidate
                break
        if raw_items is None and (
            "ticker" in payload or "symbol" in payload or "sym" in payload
        ):
            raw_items = [payload]
        if raw_items is None:
            raise ValueError(
                'Payload must be a single symbol object (with "ticker"/"symbol") '
                'or a batch object containing a "data" (or "symbols") array'
            )
    else:
        raise ValueError("JSON payload must be a batch or symbol object")

    if not isinstance(raw_items, list) or len(raw_items) == 0:
        raise ValueError("Batch payload symbol list must be a non-empty JSON array")

    default_timeframe = _normalize_tv_timeframe(envelope.get("timeframe", "1m"))
    if default_timeframe != "1m":
        raise ValueError('Batch timeframe must be "1m" or "1"')

    default_bar_closed = envelope.get("bar_closed", True)
    if isinstance(default_bar_closed, str):
        default_bar_closed = default_bar_closed.strip().lower() == "true"
    if default_bar_closed is not True:
        raise ValueError("Batch bar_closed must be JSON true")

    default_timestamp = None
    raw_env_time = (
        envelope.get("bar_start")
        if envelope.get("bar_start") is not None
        else (
            envelope.get("timestamp")
            if envelope.get("timestamp") is not None
            else envelope.get("time")
        )
    )
    if raw_env_time is not None:
        default_timestamp = _parse_tv_bar_start(raw_env_time, now)

    events = []
    skipped = []
    errors = []

    for idx, item in enumerate(raw_items):
        try:
            event, skipped_sym = _validate_tradingview_item(
                item,
                allowed_symbols,
                now,
                default_timestamp=default_timestamp,
                default_timeframe=default_timeframe,
                default_bar_closed=default_bar_closed,
            )
            if skipped_sym is not None:
                skipped.append(skipped_sym)
            elif event is not None:
                events.append(event)
        except ValueError as exc:
            errors.append(f"item[{idx}]: {exc}")

    if not events:
        if errors:
            raise ValueError("; ".join(errors[:5]))
        if skipped:
            raise ValueError(
                f"None of the submitted tickers match configured target_symbols: {', '.join(skipped[:10])}"
            )
        raise ValueError("No valid symbol records in batch payload")

    return {
        "events": events,
        "skipped": skipped,
        "errors": errors,
        "bar_start": (
            default_timestamp.isoformat()
            if default_timestamp is not None
            else events[0]["event_time"]
        ),
    }


class TradingviewProvider:
    def __init__(
        self,
        symbols,
        coordinator,
        host=None,
        port=None,
        credentials=None,
        option_client=None,
    ):
        eff_host = _cfg.WEBHOOK_HOST if host is None else host
        eff_port = int(_cfg.WEBHOOK_PORT if port is None else port)
        if not _cfg.WEBHOOK_TOKEN and eff_host not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("Set WEBHOOK_TOKEN before binding a non-loopback host")
        self.provider = "TRADINGVIEW"
        self.symbols = set(symbols)
        self.coordinator = coordinator
        self.host, self.port = eff_host, eff_port
        self.credentials = dict(credentials or {})
        self.option_client = option_client
        self.option_chain_lock = asyncio.Lock()
        self.option_chain_scheduled = set()
        self.queue = queue.Queue(maxsize=_cfg.WEBHOOK_QUEUE_LIMIT)
        self.stop = threading.Event()
        self.server = None
        self.thread = None
        self.thread_error = None
        self.logger = _create_provider_logger(self.provider, "_STREAM")
        self.latest = {}
        self.stats_lock = threading.Lock()
        self.stats = {
            "requests_total": 0,
            "events_queued": 0,
            "rejected_count": 0,
            "last_webhook_utc": None,
            "last_received_symbols": [],
            "last_skipped_symbols": [],
            "last_error": None,
        }
        self.app = self.create_app()

    def get_stats(self):
        with self.stats_lock:
            return {
                "requests_total": self.stats["requests_total"],
                "events_queued": self.stats["events_queued"],
                "rejected_count": self.stats["rejected_count"],
                "last_webhook_utc": self.stats["last_webhook_utc"],
                "last_received_symbols": list(self.stats["last_received_symbols"]),
                "last_skipped_symbols": list(self.stats["last_skipped_symbols"]),
                "last_error": self.stats["last_error"],
                "latest_symbols": sorted(list(self.latest.keys())),
            }

    def _record_stat_error(self, message):
        with self.stats_lock:
            self.stats["rejected_count"] += 1
            self.stats["last_error"] = str(message)[:160]

    def create_app(self):
        from flask import Flask, request, jsonify

        app = Flask("tradingview_webhook")
        app.config["MAX_CONTENT_LENGTH"] = _cfg.WEBHOOK_MAX_BYTES

        @app.errorhandler(413)
        def too_large(_error):
            return (
                jsonify(
                    status="error",
                    message="Payload too large",
                ),
                413,
            )

        @app.get("/")
        def index():
            host_ip = request.host.split(":")[0]
            scheme = (
                "https"
                if (
                    request.is_secure
                    or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
                )
                else "http"
            )
            dashboard_url = f"{scheme}://{host_ip}:{_cfg.DASHBOARD_PORT}/"
            tv_stats = self.get_stats()
            html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>TradingView Webhook Gateway</title>
    <meta http-equiv="refresh" content="2; url={dashboard_url}">
    <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen flex items-center justify-center p-6 antialiased">
    <div class="max-w-md w-full bg-slate-900/90 border border-slate-800 rounded-2xl p-8 text-center shadow-2xl backdrop-blur">
        <div class="w-14 h-14 bg-indigo-500/20 text-indigo-400 border border-indigo-500/30 rounded-2xl flex items-center justify-center mx-auto mb-4 text-2xl font-black">
            K
        </div>
        <h1 class="text-xl font-bold mb-2">TradingView Webhook Gateway</h1>
        <p class="text-xs text-slate-400 leading-relaxed mb-4">
            Webhook ingestion active on port {self.port} (<code class="text-indigo-300">/webhook</code>).<br>
            Requests: <strong>{tv_stats['requests_total']}</strong> &bull; Events queued: <strong>{tv_stats['events_queued']}</strong><br>
            Redirecting to the <strong>RSI & Price Kinematics Dashboard</strong> on port {_cfg.DASHBOARD_PORT}...
        </p>
        <a href="{dashboard_url}" class="inline-flex items-center gap-2 px-5 py-2.5 bg-indigo-600 hover:bg-indigo-500 text-white font-medium rounded-xl text-sm transition shadow-lg shadow-indigo-600/30">
            Open Kinematics Dashboard &rarr;
        </a>
    </div>
</body>
</html>"""
            return html, 200, {"Content-Type": "text/html"}

        @app.get("/health")
        def health():
            return jsonify(status="ok", provider=self.provider, **self.get_stats()), 200

        @app.post("/webhook")
        def receive():
            with self.stats_lock:
                self.stats["requests_total"] += 1
                self.stats["last_webhook_utc"] = datetime.now(UTC).isoformat()

            payload = request.get_json(force=True, silent=True)
            if payload is None:
                raw_text = request.get_data(as_text=True) or ""
                if raw_text.strip():
                    try:
                        payload = json.loads(raw_text.strip().lstrip("\ufeff"))
                    except Exception:
                        payload = None

            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except Exception:
                    payload = None

            if not isinstance(payload, (dict, list)):
                self._record_stat_error("JSON payload must be a batch or symbol object")
                return (
                    jsonify(
                        status="error",
                        message="JSON payload must be a batch or symbol object",
                    ),
                    400,
                )

            if _cfg.WEBHOOK_TOKEN:
                supplied = request.headers.get("X-Webhook-Token")
                if supplied is None and isinstance(payload, dict):
                    supplied = payload.get("webhook_token", "")
                if not isinstance(supplied, str) or not hmac.compare_digest(
                    supplied.encode("utf-8"), _cfg.WEBHOOK_TOKEN.encode("utf-8")
                ):
                    self._record_stat_error("Unauthorized (invalid webhook token)")
                    return jsonify(status="error", message="Unauthorized"), 401

            try:
                parsed = validate_tradingview_payload(
                    payload,
                    self.symbols,
                )
                events = parsed.get("events") or []
                skipped = parsed.get("skipped") or []
                errors = parsed.get("errors") or []

                if not events:
                    self._record_stat_error(
                        "Batch payload yielded no valid symbol events"
                    )
                    return (
                        jsonify(
                            status="error",
                            message="Batch payload yielded no valid symbol events",
                        ),
                        400,
                    )

                queued_symbols = []
                for event in events:
                    self.queue.put_nowait(event)
                    queued_symbols.append(event["symbol"])

                with self.stats_lock:
                    self.stats["events_queued"] += len(queued_symbols)
                    self.stats["last_received_symbols"] = list(queued_symbols[:50])
                    if skipped:
                        self.stats["last_skipped_symbols"] = list(
                            dict.fromkeys(skipped)
                        )[:30]
                    self.stats["last_error"] = "; ".join(errors[:3]) if errors else None

                if skipped:
                    self.logger.warning(
                        "WEBHOOK_BATCH_SKIPPED symbols=%s reason=not_in_target_symbols",
                        ",".join(skipped),
                    )
                if errors:
                    self.logger.warning(
                        "WEBHOOK_BATCH_PARTIAL_ERRORS count=%d details=%s",
                        len(errors),
                        "; ".join(errors[:5]),
                    )

                self.logger.info(
                    "WEBHOOK_BATCH_RECEIVED queued=%d skipped=%d errors=%d bar_start=%s",
                    len(queued_symbols),
                    len(skipped),
                    len(errors),
                    parsed.get("bar_start"),
                )

                return (
                    jsonify(
                        status="queued",
                        provider=self.provider,
                        event="rsi_batch",
                        queued_count=len(queued_symbols),
                        received=queued_symbols,
                        skipped=skipped,
                        errors=errors,
                    ),
                    200,
                )

            except ValueError as exc:
                self._record_stat_error(str(exc))
                payload_keys = (
                    list(payload.keys())[:12]
                    if isinstance(payload, dict)
                    else f"len={len(payload)}"
                )
                self.logger.warning(
                    "WEBHOOK_VALIDATION_FAILED reason=%s payload_keys=%s",
                    exc,
                    payload_keys,
                )
                print(f"[VALIDATION FAILED]: {exc} (keys={payload_keys})")
                return jsonify(status="error", message=str(exc)), 400

            except queue.Full:
                self._record_stat_error("Receiver busy; alert not queued")
                return (
                    jsonify(status="error", message="Receiver busy; alert not queued"),
                    503,
                )

            except Exception as exc:
                self._record_stat_error(f"Internal error: {type(exc).__name__}")
                # This block captures exactly what line crashed inside your processing pipeline
                print(
                    "\n=================== CRITICAL SERVER TRACEBACK (500) ==================="
                )
                traceback.print_exc()
                print(
                    "=======================================================================\n"
                )
                return (
                    jsonify(status="error", message="Internal Server Processing Error"),
                    500,
                )

        return app

    def serve(self):
        try:
            while not self.stop.is_set():
                self.server.handle_request()
        except Exception as exc:
            self.thread_error = type(exc).__name__
        finally:
            self.server.server_close()

    def record(self, event):
        accepted = self.coordinator.submit(
            self.provider,
            event["symbol"],
            datetime.fromisoformat(event["event_time"]),
            event["price"],
            source="TRADINGVIEW_WEBHOOK",
            kind="webhook",
            # Use event-loop acceptance time for the strict deadline. The original
            # HTTP receipt time remains in the diagnostic event, not the snapshot.
            reported_rsi=event["rsi_value"],
        )
        self.latest[event["symbol"]] = {**event, "accepted_for_summary": accepted}
        self.logger.debug(
            "WEBHOOK_ACCEPTED symbol=%s accepted=%s", event["symbol"], accepted
        )

    def schedule_option_chain(self, event):
        """Queue option-chain collection on a BUY or SELL RSI signal.

        rsi <= OPTION_CHAIN_RSI_LOW is the BUY signal (oversold);
        rsi >= OPTION_CHAIN_RSI_HIGH is the SELL signal (overbought).
        Called on the event loop right after record(); collection itself runs
        as a background task so a slow Alpaca call never blocks the webhook
        drain loop. Only one collection runs at a time per provider.
        """
        rsi = event.get("rsi_value")
        if rsi is None:
            return
        signal = rsi_signal(rsi)
        if signal is None:
            return
        symbol = event["symbol"]
        self.logger.info(
            "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
            self.provider,
            symbol,
            rsi,
            signal.upper(),
        )
        # Also surface the signal on the console/root multiStreamRSI log.
        logging.info(
            "RSI_SIGNAL provider=%s symbol=%s rsi=%.4f signal=%s",
            self.provider,
            symbol,
            rsi,
            signal.upper(),
        )
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        if chain_prov == "tastytrade":
            if (
                not self.credentials.get("tastytrade_prod_client_secret")
                or not self.credentials.get("tastytrade_prod_refresh_token")
            ) and not isinstance(self.option_client, TastytradeClient):
                self.logger.warning(
                    "OPTION_CHAIN_SKIPPED provider=tastytrade signal=%s symbol=%s rsi=%.4f reason=missing_tastytrade_prod_credentials",
                    signal.upper(),
                    symbol,
                    rsi,
                )
                return
        elif not self.credentials.get("alpaca_key") or not self.credentials.get(
            "alpaca_secret"
        ):
            self.logger.warning(
                "OPTION_CHAIN_SKIPPED provider=alpaca signal=%s symbol=%s rsi=%.4f reason=missing_alpaca_credentials",
                signal.upper(),
                symbol,
                rsi,
            )
            return
        if self.option_client is None:
            self.logger.warning(
                "OPTION_CHAIN_SKIPPED provider=%s signal=%s symbol=%s rsi=%.4f reason=no_option_client",
                chain_prov,
                signal.upper(),
                symbol,
                rsi,
            )
            return
        dedup_key = (symbol, event.get("event_time"))
        if dedup_key in self.option_chain_scheduled:
            return
        if len(self.option_chain_scheduled) > 500:
            self.option_chain_scheduled.clear()
        self.option_chain_scheduled.add(dedup_key)
        asyncio.create_task(self.collect_option_chain(event, signal))

    async def collect_option_chain(self, event, signal):
        """Fetch the pruned option chain from the configured optionchainprovider and persist the full clean payload."""
        symbol = event["symbol"]
        rsi = event["rsi_value"]
        label = signal.upper()
        chain_prov = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
        async with self.option_chain_lock:
            try:
                if chain_prov == "tastytrade":
                    if not isinstance(self.option_client, TastytradeClient):
                        raise RuntimeError(
                            "optionchainprovider=tastytrade requires a TastytradeClient (no fallbacks)"
                        )
                    raw_chain_res = await asyncio.to_thread(
                        get_pruned_option_chain_tastytrade,
                        symbol,
                        self.option_client,
                    )
                else:
                    raw_chain_res = await asyncio.to_thread(
                        get_pruned_option_chain,
                        symbol,
                        self.credentials["alpaca_key"],
                        self.credentials["alpaca_secret"],
                        self.option_client,
                    )
                contract, clean_payload = _unpack_pruned_option_chain_result(
                    raw_chain_res
                )
            except Exception as exc:
                self.logger.error(
                    "OPTION_CHAIN_FAILED provider=%s signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                    chain_prov,
                    label,
                    symbol,
                    rsi,
                    type(exc).__name__,
                    exc,
                )
                return
            try:
                path = self.write_option_chain_payload(
                    symbol, rsi, signal, event, clean_payload
                )
            except Exception as exc:
                self.logger.error(
                    "OPTION_CHAIN_WRITE_FAILED signal=%s symbol=%s rsi=%.4f error_type=%s detail=%s",
                    label,
                    symbol,
                    rsi,
                    type(exc).__name__,
                    exc,
                )
                return
            parsed_sym, _, _ = _extract_contract_details_cb(
                contract, clean_payload
            )
            if contract is None or not parsed_sym:
                err_detail = (
                    _extract_option_chain_error_message(contract, clean_payload)
                    or "empty_chain"
                )
                self.logger.warning(
                    "OPTION_CHAIN_NO_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f detail=%s file=%s",
                    self.provider,
                    chain_prov,
                    label,
                    symbol,
                    rsi,
                    err_detail,
                    path.name,
                )
                return
            self.coordinator.record_option_contract(
                symbol=symbol,
                contract=contract,
                signal=signal,
                event_time=event.get("event_time"),
                clean_payload=clean_payload,
                source=f"{self.provider}:{chain_prov.upper()}",
            )
            self.logger.info(
                "OPTION_CHAIN_CONTRACT provider=%s chain_provider=%s signal=%s symbol=%s rsi=%.4f contract=%s file=%s",
                self.provider,
                chain_prov,
                label,
                symbol,
                rsi,
                parsed_sym,
                path.name,
            )

    def write_option_chain_payload(self, symbol, rsi, signal, event, clean_payload):
        """Write the entire clean payload to a uniquely named JSON file."""
        directory = _cfg.LOG_ROOT / "optionchains"
        directory.mkdir(parents=True, exist_ok=True)
        safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in symbol)
        try:
            bar_time = as_display_tz(event["event_time"])
        except (KeyError, TypeError, ValueError):
            bar_time = as_display_tz()
        tz_lbl = "".join(c for c in display_tz_abbr(bar_time) if c.isalnum()) or "TZ"
        stamp = f"{bar_time.strftime('%Y%m%dT%H%M%S')}_{tz_lbl}"
        # The short random suffix guarantees uniqueness even if two alerts
        # fire for the same symbol, RSI and minute.
        filename = (
            f"optionchain-{self.provider}-{safe}-{signal.upper()}-rsi{rsi:.2f}-"
            f"{stamp}-{uuid4().hex[:6]}.json"
        )
        path = directory / filename
        path.write_text(
            json.dumps(clean_payload, indent=2, default=str), encoding="utf-8"
        )
        return path

    async def run(self):
        from werkzeug.serving import make_server, WSGIRequestHandler

        class BoundedRequestHandler(WSGIRequestHandler):
            def setup(self):
                super().setup()
                self.connection.settimeout(2.0)

        self.server = make_server(
            self.host,
            self.port,
            self.app,
            threaded=True,
            request_handler=BoundedRequestHandler,
        )
        self.server.request_queue_size = 128
        self.server.timeout = 0.5
        self.thread = threading.Thread(
            target=self.serve,
            name="TRADINGVIEW-webhook",
            daemon=True,
        )
        self.thread.start()
        self.coordinator.set_connected(self.provider, True)

        logging.info(
            "TRADINGVIEW listening host=%s port=%d " "route=/webhook authentication=%s",
            self.host,
            self.port,
            "token" if _cfg.WEBHOOK_TOKEN else "none-loopback-only",
        )

        try:
            while True:
                for _ in range(100):
                    try:
                        event = self.queue.get_nowait()
                    except queue.Empty:
                        break

                    try:
                        self.record(event)
                        # Eager RSI-signal option-chain collection is handled centrally by
                        # RsiOptionChainCollector on finalized minutes using [market_signal_providers] priority
                        # (with per-symbol cooldown, pacing, and single-call safeguards) so
                        # TradingView, Tastytrade, and Alpaca never double-fetch.
                    finally:
                        self.queue.task_done()

                if not self.thread.is_alive():
                    raise RuntimeError(
                        "TRADINGVIEW server thread stopped: " + str(self.thread_error)
                    )

                await asyncio.sleep(0.05)
        finally:
            self.coordinator.set_connected(self.provider, False)
            self.stop.set()
            await asyncio.to_thread(self.thread.join, 3.0)

            if self.thread.is_alive():
                logging.error("TRADINGVIEW thread did not stop within timeout")
                if self.server is not None:
                    try:
                        self.server.server_close()
                    except Exception:
                        pass

            while True:
                try:
                    event = self.queue.get_nowait()
                except queue.Empty:
                    break

                try:
                    self.record(event)
                finally:
                    self.queue.task_done()
