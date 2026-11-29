"""Historical 1-minute option bar fetching (Alpaca / Tastytrade DXLink) and bar lookup utilities."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

from lib.findthewinners.common import (
    MINUTE,
    UTC,
    _opt_parse_utc,
    _opt_safe_float,
    _to_dxlink_option_symbol,
    as_utc,
    minute_utc,
)

__all__ = [
    "_fetch_option_bars_alpaca",
    "_fetch_option_bars_tastytrade",
    "_lookup_bar_carry_forward",
    "_lookup_bar_near",
    "_lookup_session_end_bar",
]


def _fetch_option_bars_alpaca(
    symbol_ranges: dict[str, tuple[datetime, datetime]],
    api_key: str,
    api_secret: str,
) -> tuple[dict[str, dict[datetime, dict]], bool, str]:
    """Fetch 1m option bars for each contract using alpaca-py or REST fallback."""
    bars_out: dict[str, dict[datetime, dict]] = {s: {} for s in symbol_ranges}
    if not symbol_ranges:
        return bars_out, True, "No contracts to fetch"
    if not api_key or not api_secret:
        return (
            bars_out,
            False,
            "Alpaca credentials unavailable (set ALPACA_API_KEY/ALPACA_SECRET_KEY or lib/parms.ini)",
        )

    norm_ranges = {
        sym: (minute_utc(as_utc(r[0])), minute_utc(as_utc(r[1])))
        for sym, r in symbol_ranges.items()
    }

    def _add_bar(per_min: dict, ts_raw, close_raw, high_raw, low_raw=None):
        ts = _opt_parse_utc(ts_raw)
        c_p = _opt_safe_float(close_raw, None)
        h_p = _opt_safe_float(high_raw, None)
        l_p = _opt_safe_float(low_raw, None)
        if ts is not None and c_p is not None and c_p > 0:
            mk = minute_utc(ts)
            h_eff = h_p if (h_p is not None and h_p >= c_p) else c_p
            l_eff = l_p if (l_p is not None and 0 < l_p <= c_p) else c_p
            per_min[mk] = {
                "c": round(float(c_p), 4),
                "h": round(float(h_eff), 4),
                "l": round(float(l_eff), 4),
            }

    # Try alpaca-py first (same SDK used in multiStreamRSI)
    used_sdk = False
    try:
        try:
            from alpaca.data.historical.option import OptionHistoricalDataClient  # type: ignore
        except ImportError:
            from alpaca.data.historical import OptionHistoricalDataClient  # type: ignore
        from alpaca.data.requests import OptionBarsRequest  # type: ignore
        from alpaca.data.timeframe import TimeFrame  # type: ignore

        client = OptionHistoricalDataClient(api_key, api_secret)
        used_sdk = True
        items = list(norm_ranges.items())
        chunk_size = 10
        for i in range(0, len(items), chunk_size):
            chunk = items[i : i + chunk_size]
            chunk_syms = [s for s, _ in chunk]
            min_start = min(r[0] for _, r in chunk)
            max_end = max(r[1] for _, r in chunk) + MINUTE
            try:
                req = OptionBarsRequest(
                    symbol_or_symbols=chunk_syms,
                    timeframe=TimeFrame.Minute,
                    start=min_start,
                    end=max_end,
                )
                resp = client.get_option_bars(req)
                raw_dict = getattr(resp, "data", resp)
                if isinstance(raw_dict, dict):
                    for raw_sym, b_list in raw_dict.items():
                        s_u = str(raw_sym).strip().upper()
                        per_min = bars_out.setdefault(s_u, {})
                        for b in b_list or []:
                            if isinstance(b, dict):
                                _add_bar(
                                    per_min,
                                    b.get("timestamp") or b.get("t"),
                                    b.get("close") or b.get("c"),
                                    b.get("high") or b.get("h"),
                                    b.get("low") or b.get("l"),
                                )
                            else:
                                _add_bar(
                                    per_min,
                                    getattr(b, "timestamp", None),
                                    getattr(b, "close", None),
                                    getattr(b, "high", None),
                                    getattr(b, "low", None),
                                )
            except Exception:
                for s_u, (s_min, e_min) in chunk:
                    try:
                        req = OptionBarsRequest(
                            symbol_or_symbols=s_u,
                            timeframe=TimeFrame.Minute,
                            start=s_min,
                            end=e_min + MINUTE,
                        )
                        resp = client.get_option_bars(req)
                        raw_dict = getattr(resp, "data", resp)
                        if isinstance(raw_dict, dict):
                            b_list = raw_dict.get(s_u) or (
                                next(iter(raw_dict.values()), []) if raw_dict else []
                            )
                            per_min = bars_out.setdefault(s_u, {})
                            for b in b_list or []:
                                if isinstance(b, dict):
                                    _add_bar(
                                        per_min,
                                        b.get("timestamp") or b.get("t"),
                                        b.get("close") or b.get("c"),
                                        b.get("high") or b.get("h"),
                                        b.get("low") or b.get("l"),
                                    )
                                else:
                                    _add_bar(
                                        per_min,
                                        getattr(b, "timestamp", None),
                                        getattr(b, "close", None),
                                        getattr(b, "high", None),
                                        getattr(b, "low", None),
                                    )
                    except Exception:
                        continue
    except ImportError:
        used_sdk = False

    if not used_sdk:
        # Pure stdlib REST fallback: https://data.alpaca.markets/v1beta1/options/bars
        items = list(norm_ranges.items())
        chunk_size = 10
        base_url = "https://data.alpaca.markets/v1beta1/options/bars"
        for i in range(0, len(items), chunk_size):
            chunk = items[i : i + chunk_size]
            chunk_syms = [s for s, _ in chunk]
            min_start = min(r[0] for _, r in chunk)
            max_end = max(r[1] for _, r in chunk) + MINUTE
            page_token = None
            while True:
                params = {
                    "symbols": ",".join(chunk_syms),
                    "timeframe": "1Min",
                    "start": min_start.isoformat().replace("+00:00", "Z"),
                    "end": max_end.isoformat().replace("+00:00", "Z"),
                    "limit": "10000",
                }
                if page_token:
                    params["page_token"] = page_token
                url = f"{base_url}?{urllib.parse.urlencode(params)}"
                req = urllib.request.Request(
                    url,
                    headers={
                        "APCA-API-KEY-ID": api_key,
                        "APCA-API-SECRET-KEY": api_secret,
                        "Accept": "application/json",
                    },
                )
                try:
                    with urllib.request.urlopen(req, timeout=20.0) as resp:
                        raw_data = json.loads(resp.read().decode("utf-8"))
                except Exception as exc:
                    return (
                        bars_out,
                        False,
                        f"Alpaca REST option bars request failed: {exc}",
                    )
                for raw_sym, b_list in (raw_data.get("bars") or {}).items():
                    s_u = str(raw_sym).strip().upper()
                    per_min = bars_out.setdefault(s_u, {})
                    for b in b_list or []:
                        if isinstance(b, dict):
                            _add_bar(
                                per_min,
                                b.get("t") or b.get("timestamp"),
                                b.get("c") or b.get("close"),
                                b.get("h") or b.get("high"),
                                b.get("l") or b.get("low"),
                            )
                page_token = raw_data.get("next_page_token")
                if not page_token:
                    break

    # Trim to each symbol's requested range
    for s_u, (s_min, e_min) in norm_ranges.items():
        bars_out[s_u] = {
            mk: bval
            for mk, bval in bars_out.get(s_u, {}).items()
            if s_min <= mk <= e_min
        }

    with_bars = sum(1 for v in bars_out.values() if v)
    method = "alpaca-py" if used_sdk else "Alpaca REST"
    return (
        bars_out,
        True,
        f"{method} 1m bars fetched ({with_bars}/{len(bars_out)} contracts returned bars)",
    )


def _fetch_option_bars_tastytrade(
    symbol_ranges: dict[str, tuple[datetime, datetime]],
    client_secret: str,
    refresh_token: str,
    client_id: str = "",
    prod_base_url: str = "https://api.tastyworks.com",
) -> tuple[dict[str, dict[datetime, dict]], bool, str]:
    """Fetch 1m option bars for each contract via Tastytrade Prod DXLink Candle{=1m}."""
    bars_out: dict[str, dict[datetime, dict]] = {s: {} for s in symbol_ranges}
    if not symbol_ranges:
        return bars_out, True, "No contracts to fetch"
    if not client_secret or not refresh_token:
        return (
            bars_out,
            False,
            "Tastytrade Prod credentials unavailable (set TASTYTRADE_PROD_CLIENT_SECRET/TASTYTRADE_PROD_REFRESH_TOKEN or lib/parms.ini)",
        )

    try:
        import asyncio
        import time as _time
        import aiohttp  # type: ignore
    except Exception as exc:
        return (
            bars_out,
            False,
            f"Tastytrade DXLink option bars require aiohttp ({type(exc).__name__})",
        )

    base = str(prod_base_url or "https://api.tastyworks.com").rstrip("/")
    ua = os.getenv("TASTYTRADE_USER_AGENT", "multiStreamRSI/1.0")

    try:
        form_data = {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token.strip(),
            "client_secret": client_secret.strip(),
        }
        if str(client_id or "").strip():
            form_data["client_id"] = str(client_id).strip()
        tok_req = urllib.request.Request(
            f"{base}/oauth/token",
            data=urllib.parse.urlencode(form_data).encode("utf-8"),
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
                "User-Agent": ua,
            },
            method="POST",
        )
        with urllib.request.urlopen(tok_req, timeout=20) as resp:
            tok_payload = json.loads(resp.read().decode("utf-8"))
        access_token = str(tok_payload.get("access_token") or "").strip()
        if not access_token:
            return (
                bars_out,
                False,
                "Tastytrade OAuth token exchange returned no access_token",
            )

        qt_req = urllib.request.Request(
            f"{base}/api-quote-tokens",
            headers={
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
                "User-Agent": ua,
            },
            method="GET",
        )
        with urllib.request.urlopen(qt_req, timeout=20) as resp:
            qt_payload = json.loads(resp.read().decode("utf-8"))
        qt_data = (
            qt_payload.get("data", qt_payload) if isinstance(qt_payload, dict) else {}
        )
        quote_token = str(qt_data.get("token") or "").strip()
        dxlink_url = str(
            qt_data.get("dxlink-url") or qt_data.get("dxlink_url") or ""
        ).strip()
        if not quote_token or not dxlink_url:
            return (
                bars_out,
                False,
                "Tastytrade /api-quote-tokens missing dxlink-url or token",
            )
    except Exception as exc:
        return (
            bars_out,
            False,
            f"Tastytrade Prod auth/quote-token failed ({type(exc).__name__}: {exc})",
        )

    norm_items = []
    for raw_sym, (s_dt, e_dt) in symbol_ranges.items():
        sym_u = str(raw_sym or "").strip().upper()
        if not sym_u:
            continue
        s_min = minute_utc(as_utc(s_dt))
        e_min = minute_utc(as_utc(e_dt))
        if e_min < s_min:
            e_min = s_min
        dx_sym = _to_dxlink_option_symbol(sym_u)
        norm_items.append((sym_u, dx_sym, s_min, e_min))

    def _parse_dx_candles(data, field_order):
        order = list(
            field_order
            or ("eventSymbol", "time", "close", "high", "low", "eventFlags")
        )
        out_rows = []

        def _extract_dict(obj):
            if not isinstance(obj, dict):
                return None
            ev_sym = obj.get("eventSymbol") or obj.get("symbol")
            raw_time = obj.get("time")
            if ev_sym is None or raw_time is None:
                return None
            return (
                str(ev_sym),
                raw_time,
                obj.get("close"),
                obj.get("high"),
                obj.get("low"),
                obj.get("eventFlags", 0),
            )

        def _extract_row(vals):
            if not isinstance(vals, (list, tuple)) or len(vals) < len(order):
                return None
            return _extract_dict({f: vals[i] for i, f in enumerate(order)})

        if not isinstance(data, list):
            return out_rows
        if data and all(isinstance(item, dict) for item in data):
            for item in data:
                if str(item.get("eventType") or "Candle") == "Candle":
                    r = _extract_dict(item)
                    if r:
                        out_rows.append(r)
            return out_rows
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
                            r = _extract_row(sub)
                            if r:
                                out_rows.append(r)
                    elif isinstance(chunk[0], dict):
                        for sub in chunk:
                            r = _extract_dict(sub)
                            if r:
                                out_rows.append(r)
                    else:
                        step = len(order)
                        if step > 0:
                            for pos in range(0, len(chunk) - step + 1, step):
                                r = _extract_row(chunk[pos : pos + step])
                                if r:
                                    out_rows.append(r)
                continue
            elif isinstance(head, dict):
                if str(head.get("eventType") or "Candle") == "Candle":
                    r = _extract_dict(head)
                    if r:
                        out_rows.append(r)
            idx += 1
        return out_rows

    async def _fetch_all_chunks():
        chunk_size = 15
        timeout = aiohttp.ClientTimeout(total=25, connect=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            for i in range(0, len(norm_items), chunk_size):
                chunk = norm_items[i : i + chunk_size]
                dx_to_meta = {
                    dx.upper(): (sym_u, s_min, e_min)
                    for sym_u, dx, s_min, e_min in chunk
                }
                sub_adds = [
                    {
                        "type": "Candle",
                        "symbol": f"{dx}{{=1m}}",
                        "fromTime": int(s_min.timestamp() * 1000),
                    }
                    for _, dx, s_min, _ in chunk
                ]
                target_dx = set(dx_to_meta.keys())
                completed_dx = set()
                field_order = [
                    "eventSymbol",
                    "time",
                    "close",
                    "high",
                    "low",
                    "eventFlags",
                ]
                deadline = _time.monotonic() + 18.0
                last_activity = _time.monotonic()
                try:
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
                        while _time.monotonic() < deadline:
                            wait_for = min(1.5, max(0.05, deadline - _time.monotonic()))
                            try:
                                msg = await ws.receive(timeout=wait_for)
                            except asyncio.TimeoutError:
                                if (
                                    subscribed
                                    and (_time.monotonic() - last_activity) >= 1.5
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
                                            {
                                                "type": "AUTH",
                                                "channel": 0,
                                                "token": quote_token,
                                            }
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
                                    last_activity = _time.monotonic()
                                elif ftype == "FEED_CONFIG" and frame.get("channel") == 1:
                                    ev_fields = frame.get("eventFields") or {}
                                    if isinstance(ev_fields, dict) and isinstance(
                                        ev_fields.get("Candle"), list
                                    ):
                                        field_order = list(ev_fields["Candle"])
                                elif ftype == "FEED_DATA" and frame.get("channel") == 1:
                                    last_activity = _time.monotonic()
                                    for (
                                        raw_sym,
                                        raw_time,
                                        raw_close,
                                        raw_high,
                                        raw_low,
                                        raw_flags,
                                    ) in _parse_dx_candles(
                                        frame.get("data"), field_order
                                    ):
                                        base_dx = (
                                            str(raw_sym or "")
                                            .split("{", 1)[0]
                                            .strip()
                                            .upper()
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
                                            c_p = _opt_safe_float(raw_close, None)
                                            h_p = _opt_safe_float(raw_high, None)
                                            l_p = _opt_safe_float(raw_low, None)
                                            epoch_ms = _opt_safe_float(raw_time, None)
                                            if (
                                                c_p is not None
                                                and c_p > 0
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
                                                            h_p
                                                            if (
                                                                h_p is not None
                                                                and h_p >= c_p
                                                            )
                                                            else c_p
                                                        )
                                                        l_eff = (
                                                            l_p
                                                            if (
                                                                l_p is not None
                                                                and 0 < l_p <= c_p
                                                            )
                                                            else c_p
                                                        )
                                                        bars_out[sym_u][mk] = {
                                                            "c": round(float(c_p), 4),
                                                            "h": round(float(h_eff), 4),
                                                            "l": round(float(l_eff), 4),
                                                        }
                                                except (ValueError, OverflowError, OSError):
                                                    pass
                                        if flags & 0x18:
                                            completed_dx.add(base_dx)
                                    if completed_dx >= target_dx:
                                        break
                except Exception:
                    continue

    try:
        asyncio.run(_fetch_all_chunks())
    except Exception as exc:
        return (
            bars_out,
            False,
            f"Tastytrade DXLink option bars fetch failed ({type(exc).__name__}: {exc})",
        )

    with_bars = sum(1 for v in bars_out.values() if v)
    return (
        bars_out,
        True,
        f"Tastytrade DXLink 1m bars fetched ({with_bars}/{len(bars_out)} contracts returned bars)",
    )


def _lookup_bar_near(con_bars: dict, target_min: datetime):
    if not con_bars:
        return None
    if target_min in con_bars:
        return con_bars[target_min].get("c")
    for delta_m in (-1, 1, -2, 2, -3):
        cand = con_bars.get(target_min + timedelta(minutes=delta_m))
        if cand and cand.get("c"):
            return cand["c"]
    return None


def _lookup_bar_carry_forward(con_bars: dict, buy_min: datetime, target_min: datetime):
    """Return the latest option close strictly after buy_min and at or before target_min."""
    if not con_bars:
        return None
    latest_bm = None
    latest_px = None
    for bm, bval in con_bars.items():
        if buy_min < bm <= target_min and bval.get("c"):
            if latest_bm is None or bm > latest_bm:
                latest_bm = bm
                latest_px = bval["c"]
    return latest_px


def _lookup_session_end_bar(
    con_bars: dict,
    buy_min: datetime,
    eval_end_dt: datetime,
    sell_chain: dict | None,
    contract: str,
    session_close_dt: datetime,
) -> tuple[float | None, datetime | None, str]:
    """Resolve the end-of-session option price between buy_min and eval_end_dt.

    In 1m bar data, the closing minute of a 16:00 ET regular session is the
    15:59 ET bar (eval_end_dt - 1m) or eval_end_dt. If the option did not trade
    in that exact minute, fall back to the latest bar in (buy_min, eval_end_dt].
    """
    if con_bars:
        close_bar_target = minute_utc(eval_end_dt) - MINUTE
        for probe in (
            minute_utc(eval_end_dt),
            close_bar_target,
            close_bar_target - MINUTE,
        ):
            if probe > buy_min and probe in con_bars and con_bars[probe].get("c"):
                return con_bars[probe]["c"], probe, "session_close_bar"

        valid_mins = sorted(
            bm
            for bm, bval in con_bars.items()
            if buy_min < bm <= eval_end_dt and bval.get("c")
        )
        if valid_mins:
            last_bm = valid_mins[-1]
            mins_before = max(
                0, int(round((session_close_dt - last_bm).total_seconds() / 60.0))
            )
            tag = (
                "session_close_bar"
                if mins_before <= 2
                else f"last_session_bar(-{mins_before}m)"
            )
            return con_bars[last_bm]["c"], last_bm, tag

    if sell_chain and contract in sell_chain:
        snap = sell_chain[contract]
        s_bid = _opt_safe_float(snap.get("bid"), None)
        s_ask = _opt_safe_float(snap.get("ask"), None)
        s_mid = _opt_safe_float(snap.get("mid"), None)
        s_last = _opt_safe_float(snap.get("last_price"), None)
        px = None
        if s_bid and s_bid > 0 and s_ask and s_ask > 0:
            px = round((s_bid + s_ask) / 2.0, 4)
        elif s_mid and s_mid > 0:
            px = s_mid
        elif s_last and s_last > 0:
            px = s_last
        elif s_bid and s_bid > 0:
            px = s_bid
        if px is not None:
            return px, None, "sell_chain_fallback"

    return None, None, "unavailable"
