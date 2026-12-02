import json
import logging
import math
import urllib.parse
import urllib.request
from datetime import datetime
from lib.utils import (
    extract_strike_price,
    get_current_ask_price,
    get_three_fridays_away,
)

try:
    from lib.multistream.http_pool import http_request_bytes as _http_request_bytes
except Exception:
    _http_request_bytes = None


def _http_get_json(url, headers, timeout=15.0):
    if _http_request_bytes is not None:
        _, raw_bytes, _ = _http_request_bytes(
            "GET", url, headers=headers, timeout=timeout
        )
        return json.loads(raw_bytes.decode("utf-8"))
    req = urllib.request.Request(url, headers=headers, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def get_one_contract(pruned_chain, stk_ask_price, option_type="call"):
    # Clear terminal logging format
    opt_t = str(option_type or "call").strip().lower()
    otm = 0
    ordered = (
        list(reversed(pruned_chain))
        if opt_t == "put"
        else list(pruned_chain)
    )
    for contract in ordered:
        logging.debug("^" * 40)
        logging.debug(
            f"Option Symbol: {contract['contract']} | Strike: {contract['strike']} | Bid: {contract['bid']} | Ask: {contract['ask']}"
        )
        logging.debug(f"Strike Price: {stk_ask_price} | Spot Price: {stk_ask_price}")
        if stk_ask_price > 0:
            is_itm = (
                contract["strike"] >= stk_ask_price
                if opt_t == "put"
                else contract["strike"] <= stk_ask_price
            )
            if is_itm:
                logging.debug("  IN-THE-MONEY (ITM)")
            else:
                logging.debug("  OUT-OF-THE-MONEY (OTM)")
                otm += 1
                if otm == 2:
                    logging.debug(
                        "  This is the second OTM contract, stopping further logging."
                    )
                    logging.debug(
                        f"Option Symbol: {contract['contract']} | Strike: {contract['strike']} | Bid: {contract['bid']} | Ask: {contract['ask']}"
                    )
                    return contract
    return None


def get_pruned_option_chain(
    underlying_ticker,
    api_key,
    api_secret,
    client,
    *,
    option_type="call",
    expiration_date=None,
    spot_hint=None,
    strike_window_pct=0.15,
    max_strikes=None,
    return_dict=False,
):
    """
    Fetches the pruned option chain using Alpaca's dedicated option-chain snapshot endpoint,
    handles full page token loops, and centers the final output around the spot price.

    When ``spot_hint`` is provided, avoids an extra equity quote REST round-trip and passes
    server-side ``strike_price_gte`` / ``strike_price_lte`` bounds (±strike_window_pct)
    with automatic unbounded fallback if the bounded query returns zero contracts.
    """
    if "," in underlying_ticker:
        underlying_ticker = underlying_ticker.split(",")[0].strip()
    ticker = underlying_ticker.upper().strip()
    opt_type = str(option_type or "call").strip().lower()
    if opt_type not in {"call", "put"}:
        opt_type = "call"

    if expiration_date and str(expiration_date).strip():
        exp_str = str(expiration_date).strip()[:10]
    else:
        current_date_var = datetime.today().date()
        target_friday = get_three_fridays_away(start_date=current_date_var)
        exp_str = target_friday.strftime("%Y-%m-%d")

    logging.debug(f" Target Expiration Date (3 Fridays Away): {exp_str}")

    # Resolve spot price up-front so we can apply server-side strike bounds
    stk_ask_price = 0.0
    if spot_hint is not None:
        try:
            sh = float(spot_hint)
            if math.isfinite(sh) and sh > 0:
                stk_ask_price = sh
        except (TypeError, ValueError):
            stk_ask_price = 0.0
    if stk_ask_price <= 0:
        if logging.getLogger().isEnabledFor(logging.DEBUG) and client is not None:
            try:
                logging.debug("Using \n%s", json.dumps(vars(client), indent=2, default=str))
            except Exception:
                pass
        stk_ask_price = get_current_ask_price(ticker, client)
    logging.debug(f" Current Spot Ask Price for {ticker}: {stk_ask_price}")

    # ==========================================================================
    # ONE-STEP: Call the native option-chain snapshot endpoint directly
    # ==========================================================================
    base_url = f"https://data.alpaca.markets/v1beta1/options/snapshots/{ticker}"
    req_headers = {
        "APCA-API-KEY-ID": api_key,
        "APCA-API-SECRET-KEY": api_secret,
        "accept": "application/json",
    }

    def _fetch_snapshots(use_strike_bounds: bool):
        snapshots = {}
        page_token = None
        while True:
            params = {
                "feed": "indicative",
                "expiration_date": exp_str,
                "type": opt_type,
                "limit": 1000,
            }
            if (
                use_strike_bounds
                and stk_ask_price > 0
                and strike_window_pct
                and float(strike_window_pct) > 0
            ):
                pct = float(strike_window_pct)
                lo = max(0.01, round(stk_ask_price * (1.0 - pct), 2))
                hi = round(stk_ask_price * (1.0 + pct), 2)
                params["strike_price_gte"] = f"{lo:.2f}"
                params["strike_price_lte"] = f"{hi:.2f}"
            if page_token:
                params["page_token"] = page_token

            url = f"{base_url}?{urllib.parse.urlencode(params)}"
            raw_data = _http_get_json(url, req_headers, timeout=15.0)
            page_snapshots = raw_data.get("snapshots", {})
            snapshots.update(page_snapshots)

            page_token = raw_data.get("next_page_token")
            if not page_token:
                break
        return snapshots

    try:
        use_bounds = bool(
            stk_ask_price > 0 and strike_window_pct and float(strike_window_pct) > 0
        )
        all_snapshots = _fetch_snapshots(use_strike_bounds=use_bounds)
        if not all_snapshots and use_bounds:
            all_snapshots = _fetch_snapshots(use_strike_bounds=False)
    except Exception as e:
        return f"Error fetching option chain from Alpaca: {str(e)}"

    logging.debug(
        f" Target Master Contracts returned by Alpaca: {len(all_snapshots)} {opt_type.capitalize()} options."
    )
    if not all_snapshots:
        return f"No snapshot data returned from Alpaca for {ticker}."

    # ==========================================================================
    # PROCESS, CENTER AND PRUNE AROUND SPOT PRICE
    # ==========================================================================
    parsed_contracts = []
    for contract_symbol, details in all_snapshots.items():
        if not details:
            continue
        greeks = details.get("greeks", {}) or {}
        latest_quote = details.get("latestQuote", {}) or {}
        strike_price = extract_strike_price(contract_symbol)

        entry = {
            "contract": contract_symbol,
            "strike": strike_price,
            "bid": latest_quote.get("bp", 0),
            "ask": latest_quote.get("ap", 0),
            "gamma": (
                round(float(greeks.get("gamma", 0)), 4)
                if greeks.get("gamma")
                else 0
            ),
            "theta": (
                round(float(greeks.get("theta", 0)), 4)
                if greeks.get("theta")
                else 0
            ),
            "distance_from_spot": (
                abs(strike_price - stk_ask_price)
                if stk_ask_price > 0
                else strike_price
            ),
        }
        if greeks.get("delta") is not None:
            try:
                entry["delta"] = round(float(greeks.get("delta")), 4)
            except (TypeError, ValueError):
                pass
        parsed_contracts.append(entry)

    # Sort items based on proximity distance to stock spot value
    eff_limit = 1000
    if max_strikes is not None:
        try:
            eff_limit = max(10, int(max_strikes))
        except (TypeError, ValueError):
            eff_limit = 1000
    if stk_ask_price > 0:
        sorted_by_proximity = sorted(
            parsed_contracts, key=lambda x: x["distance_from_spot"]
        )
        pruned_list = sorted_by_proximity[:eff_limit]
        # Re-sort chronologically by strike for standard user display
        pruned_chain = sorted(pruned_list, key=lambda x: x["strike"])
    else:
        sorted_by_strike = sorted(parsed_contracts, key=lambda x: x["strike"])
        pruned_chain = sorted_by_strike[: min(20, eff_limit)]
    logging.debug(f" pruned chain length: {len(pruned_chain)}")
    contract = get_one_contract(pruned_chain, stk_ask_price, option_type=opt_type)

    payload_dict = {
        "underlying": ticker,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "chain_snapshot": pruned_chain,
    }
    if return_dict:
        return contract, payload_dict
    return contract, json.dumps(payload_dict, indent=2)
