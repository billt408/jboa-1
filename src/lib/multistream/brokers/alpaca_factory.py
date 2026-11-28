"""Broker client factories (Alpaca & Tastytrade) and option-chain result unpackers.

Extracted from ``multiStreamRSI.py`` (Refactor Step 5) with strict zero-fallback
broker routing preserved verbatim. Dynamic settings are read via module
attributes on ``lib.multistream.config`` so live ``load_settings()`` updates
always propagate immediately.
"""

import json
import logging

from alpaca.data.historical import StockHistoricalDataClient

from lib.multistream import config as _cfg
from lib.multistream.brokers.tastytrade import TastytradeClient
from lib.multistream.occ_utils import (
    _OCC_CONTRACT_RE,
    _is_valid_occ_symbol,
)

__all__ = [
    "_build_tastytrade_quote_client",
    "_extract_option_chain_error_message",
    "_looks_like_single_option_contract",
    "_maybe_parse_json_str",
    "_unpack_pruned_option_chain_result",
    "build_option_chain_client",
    "build_trading_client",
    "diagnose_trading_client_config",
]


def _build_tastytrade_quote_client(keys):
    """Build a Prod TastytradeClient strictly for market quotes / option chains (no sandbox fallback)."""
    p_sec = (keys.get("tastytrade_prod_client_secret") or "").strip()
    p_ref = (keys.get("tastytrade_prod_refresh_token") or "").strip()
    if not p_sec or not p_ref:
        return None
    p_cid = (keys.get("tastytrade_prod_client_id") or "").strip()
    p_acct = (
        (keys.get("tastytrade_prod_account_number") or "").strip()
        or (keys.get("tastytrade_account_number") or "").strip()
        or _cfg.TASTYTRADE_PROD_ACCOUNT_NUMBER
        or _cfg.TASTYTRADE_ACCOUNT_NUMBER
    )
    return TastytradeClient(
        prod_client_id=p_cid,
        prod_client_secret=p_sec,
        prod_refresh_token=p_ref,
        transaction_env="prod",
        prod_account_number=p_acct,
        account_number=p_acct,
    )


def diagnose_trading_client_config(keys, paper=None):
    """Return a concise diagnostic string if trading client credentials are missing, else None."""
    provider = str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
    if provider == "tastytrade":
        env = (
            str(
                (keys or {}).get("tastytrade_transaction_env")
                or _cfg.TASTYTRADE_TRANSACTION_ENV
                or "sandbox"
            )
            .strip()
            .lower()
        )
        if env == "live":
            env = "prod"
        if env not in {"sandbox", "prod"}:
            return f"unsupported_tastytrade_transaction_env:{env}"
        prefix = f"tastytrade_{env}_"
        c_sec = ((keys or {}).get(prefix + "client_secret") or "").strip()
        c_ref = ((keys or {}).get(prefix + "refresh_token") or "").strip()
        if not c_sec or not c_ref:
            return f"missing_tastytrade_{env}_credentials (client_secret/refresh_token)"
        p_sec = ((keys or {}).get("tastytrade_prod_client_secret") or "").strip()
        p_ref = ((keys or {}).get("tastytrade_prod_refresh_token") or "").strip()
        if env == "sandbox" and (not p_sec or not p_ref):
            return "missing_prod_quote_credentials (tastytrade sandbox also requires prod client_secret/refresh_token)"
        return None
    if provider != "alpaca":
        return f"unsupported_transactionprovider:{provider}"
    if not (keys or {}).get("alpaca_key") or not (keys or {}).get("alpaca_secret"):
        return "missing_alpaca_credentials (api_key/secret_key)"
    return None


def build_trading_client(keys, paper=None):
    """Create the configured transaction client (Alpaca TradingClient or TastytradeClient) with zero fallbacks."""
    provider = str(_cfg.OPTION_TRANSACTION_PROVIDER or "alpaca").strip().lower()
    if provider == "tastytrade":
        env = (
            str(
                (keys or {}).get("tastytrade_transaction_env")
                or _cfg.TASTYTRADE_TRANSACTION_ENV
                or "sandbox"
            )
            .strip()
            .lower()
        )
        if env == "live":
            env = "prod"
        if env not in {"sandbox", "prod"}:
            raise ValueError(f"Unsupported tastytrade transaction_env: {env!r}")

        prefix = f"tastytrade_{env}_"
        c_id = ((keys or {}).get(prefix + "client_id") or "").strip()
        c_sec = ((keys or {}).get(prefix + "client_secret") or "").strip()
        c_ref = ((keys or {}).get(prefix + "refresh_token") or "").strip()
        if not c_sec or not c_ref:
            logging.warning(
                "TRADING_CLIENT_DISABLED provider=tastytrade env=%s reason=missing_tastytrade_%s_credentials no_fallback=true",
                env,
                env,
            )
            return None

        acct_num = (
            ((keys or {}).get(prefix + "account_number") or "").strip()
            or ((keys or {}).get("tastytrade_account_number") or "").strip()
            or (
                _cfg.TASTYTRADE_PROD_ACCOUNT_NUMBER
                if env == "prod"
                else _cfg.TASTYTRADE_SANDBOX_ACCOUNT_NUMBER
            )
            or _cfg.TASTYTRADE_ACCOUNT_NUMBER
        )
        p_sec = ((keys or {}).get("tastytrade_prod_client_secret") or "").strip()
        p_ref = ((keys or {}).get("tastytrade_prod_refresh_token") or "").strip()
        p_cid = ((keys or {}).get("tastytrade_prod_client_id") or "").strip()
        if env == "sandbox" and (not p_sec or not p_ref):
            logging.warning(
                "TRADING_CLIENT_DISABLED provider=tastytrade env=sandbox reason=missing_prod_quote_credentials no_fallback=true"
            )
            return None

        return TastytradeClient(
            prod_client_id=p_cid,
            prod_client_secret=p_sec,
            prod_refresh_token=p_ref,
            sandbox_client_id=(c_id if env == "sandbox" else ""),
            sandbox_client_secret=(c_sec if env == "sandbox" else ""),
            sandbox_refresh_token=(c_ref if env == "sandbox" else ""),
            transaction_env=env,
            account_number=acct_num,
            prod_account_number=(
                (keys or {}).get("tastytrade_prod_account_number")
                or _cfg.TASTYTRADE_PROD_ACCOUNT_NUMBER
            ),
            sandbox_account_number=(
                (keys or {}).get("tastytrade_sandbox_account_number")
                or _cfg.TASTYTRADE_SANDBOX_ACCOUNT_NUMBER
            ),
        )

    if provider != "alpaca":
        raise ValueError(
            f"Unsupported [option_trading] transactionprovider: {provider!r}"
        )

    if not keys.get("alpaca_key") or not keys.get("alpaca_secret"):
        logging.warning(
            "TRADING_CLIENT_DISABLED provider=alpaca reason=missing_alpaca_credentials no_fallback=true "
            "hint=provide api_key/secret_key in parms.ini CREDENTIALS or "
            "ALPACA_API_KEY/ALPACA_SECRET_KEY environment variables"
        )
        return None
    from alpaca.trading.client import TradingClient

    use_paper = _cfg.ALPACA_PAPER if paper is None else bool(paper)
    return TradingClient(keys["alpaca_key"], keys["alpaca_secret"], paper=use_paper)


def build_option_chain_client(keys):
    """Create the configured option-chain provider client (Alpaca StockHistoricalDataClient or Prod TastytradeClient) with zero fallbacks."""
    provider = str(_cfg.OPTION_CHAIN_PROVIDER or "alpaca").strip().lower()
    if provider == "tastytrade":
        client = _build_tastytrade_quote_client(keys or {})
        if client is None:
            logging.warning(
                "OPTION_CHAIN_DISABLED provider=tastytrade reason=missing_tastytrade_prod_credentials no_fallback=true"
            )
        return client

    if provider != "alpaca":
        raise ValueError(
            f"Unsupported [option_trading] optionchainprovider: {provider!r}"
        )

    if not keys.get("alpaca_key") or not keys.get("alpaca_secret"):
        logging.warning(
            "OPTION_CHAIN_DISABLED provider=alpaca reason=missing_alpaca_credentials no_fallback=true "
            "hint=provide api_key/secret_key in parms.ini CREDENTIALS or "
            "ALPACA_API_KEY/ALPACA_SECRET_KEY environment variables"
        )
        return None

    return StockHistoricalDataClient(keys["alpaca_key"], keys["alpaca_secret"])


def _extract_option_chain_error_message(contract, clean_payload=None):
    """Extract a readable non-OCC error/status string from an option-chain failure response."""
    visited = set()

    def _walk(node, depth=0):
        if node is None or depth > 3:
            return None
        if isinstance(node, str):
            text = " ".join(node.split()).strip()
            if text and not _is_valid_occ_symbol(text):
                return text[:160]
            return None
        node_id = id(node)
        if node_id in visited:
            return None
        visited.add(node_id)
        if isinstance(node, dict):
            for key in (
                "error",
                "message",
                "detail",
                "reason",
                "status_message",
                "msg",
            ):
                val = node.get(key)
                if isinstance(val, str) and val.strip():
                    text = " ".join(val.split()).strip()
                    if text and not _is_valid_occ_symbol(text):
                        return text[:160]
            for val in node.values():
                found = _walk(val, depth + 1)
                if found:
                    return found
        elif isinstance(node, (list, tuple)):
            for el in node:
                found = _walk(el, depth + 1)
                if found:
                    return found
        return None

    return _walk(contract) or _walk(clean_payload)


def _looks_like_single_option_contract(obj):
    """Heuristic check for a single valid OCC option contract (symbol, dict, or SDK model)."""
    if obj is None:
        return False
    if isinstance(obj, str):
        return _is_valid_occ_symbol(obj)
    if isinstance(obj, dict):
        if any(
            k in obj for k in ("call", "put", "contracts", "chain", "clean_payload")
        ):
            return False
        return any(
            _is_valid_occ_symbol(obj.get(k))
            for k in ("symbol", "contract_symbol", "option_symbol", "contract")
        )
    return _is_valid_occ_symbol(getattr(obj, "symbol", None))


def _maybe_parse_json_str(payload):
    if isinstance(payload, str):
        s = payload.strip()
        if s.startswith(("{", "[")):
            try:
                return json.loads(s)
            except Exception:
                return payload
    return payload


def _unpack_pruned_option_chain_result(res):
    """Safely unpack get_pruned_option_chain return values of varying shapes into (contract, clean_payload)."""
    if res is None:
        return None, None
    if isinstance(res, str):
        text = res.strip()
        if _is_valid_occ_symbol(text):
            return text.upper(), res
        return None, ({"error": text} if text else None)
    if isinstance(res, dict):
        if "contract" in res and "clean_payload" in res:
            c = res.get("contract")
            p = _maybe_parse_json_str(res.get("clean_payload"))
            if isinstance(c, str) and c.strip() and not _is_valid_occ_symbol(c):
                err_payload = (
                    p
                    if isinstance(p, dict)
                    else {"error": c.strip(), "clean_payload": p}
                )
                return None, err_payload
            return c, p
        return res, res
    if isinstance(res, list):
        if not res:
            return None, []
        if len(res) == 2 and not _looks_like_single_option_contract(res[1]):
            c, p = res[0], _maybe_parse_json_str(res[1])
            if isinstance(c, str) and c.strip() and not _is_valid_occ_symbol(c):
                return None, (p if p is not None else {"error": c.strip()})
            return c, p
        if all(isinstance(el, str) and not _is_valid_occ_symbol(el) for el in res):
            return None, {
                "error": "; ".join(el.strip() for el in res if el.strip())[:240]
            }
        return res, res
    if isinstance(res, tuple):
        if not res:
            return None, None
        if len(res) == 1:
            return _unpack_pruned_option_chain_result(res[0])
        if len(res) == 2:
            c, p = res[0], _maybe_parse_json_str(res[1])
            if isinstance(c, str) and c.strip() and not _is_valid_occ_symbol(c):
                if isinstance(p, dict):
                    merged = dict(p)
                    merged.setdefault("error", c.strip())
                    return None, merged
                return None, (
                    {"error": c.strip(), "detail": p}
                    if p is not None
                    else {"error": c.strip()}
                )
            return c, p
        # 3+ tuple: handle both (contract, clean_payload, extra...) and (call_contract, put_contract, clean_payload, ...)
        if _looks_like_single_option_contract(
            res[0]
        ) and _looks_like_single_option_contract(res[1]):
            pair = {}
            for item in res[:2]:
                sym = ""
                if isinstance(item, str):
                    sym = item.strip().upper()
                elif isinstance(item, dict):
                    sym = (
                        str(
                            item.get("symbol")
                            or item.get("contract_symbol")
                            or item.get("option_symbol")
                            or item.get("contract")
                            or ""
                        )
                        .strip()
                        .upper()
                    )
                    rtype = (
                        str(item.get("type") or item.get("right") or "").strip().lower()
                    )
                    if rtype in {"call", "put"} and rtype not in pair:
                        pair[rtype] = item
                        continue
                else:
                    sym = str(getattr(item, "symbol", "") or "").strip().upper()
                m_occ = _OCC_CONTRACT_RE.match(sym)
                if m_occ:
                    rk = "call" if sym[-9] == "C" else "put"
                    if rk not in pair:
                        pair[rk] = item
                        continue
                if "call" not in pair:
                    pair["call"] = item
                elif "put" not in pair:
                    pair["put"] = item
            payload = (
                res[2]
                if isinstance(res[2], (dict, list))
                else {"contracts": list(res[:2]), "extra": list(res[2:])}
            )
            return pair, payload
        first = res[0]
        second = res[1] if res[1] is not None else res[2]
        if isinstance(first, str) and first.strip() and not _is_valid_occ_symbol(first):
            if isinstance(second, dict):
                merged = dict(second)
                merged.setdefault("error", first.strip())
                return None, merged
            return None, {"error": first.strip(), "detail": list(res[1:])}
        return first, second
    return res, res

