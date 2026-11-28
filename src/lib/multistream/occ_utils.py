"""Pure OCC option contract symbol, expiration, and numeric parsing utilities.

Zero dependencies on brokers, trackers, or web servers.
"""

from datetime import datetime, timedelta
import math
import re

from lib.multistream.time_utils import MARKET_TZ

OPTION_CONTRACT_SYMBOL_RE = re.compile(
    r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$"
)
_OCC_CONTRACT_RE = re.compile(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$")


def positive_price(value):
    if isinstance(value, bool):
        raise ValueError("Price must not be boolean")
    price = float(value)
    if not math.isfinite(price) or price <= 0:
        raise ValueError("Price must be finite and positive")
    return price


def _opt_safe_float(val, default=None):
    if val is None or isinstance(val, bool):
        return default
    try:
        num = float(val)
    except (TypeError, ValueError):
        return default
    return num if math.isfinite(num) else default


def _parse_occ_contract(symbol):
    sym = str(symbol or "").strip().upper()
    m = OPTION_CONTRACT_SYMBOL_RE.match(sym)
    if not m:
        return False, sym, "EQUITY", None, None
    underlying, yy, mm, dd, cp, strike_raw = m.groups()
    right = "CALL" if cp == "C" else "PUT"
    strike = round(int(strike_raw) / 1000.0, 4)
    expiry = f"20{yy}-{mm}-{dd}"
    return True, underlying, right, strike, expiry


def _is_option_contract_symbol(symbol, asset_class=None):
    if asset_class is not None:
        ac_val = getattr(asset_class, "value", asset_class)
        if "option" in str(ac_val).lower():
            return True
    return bool(OPTION_CONTRACT_SYMBOL_RE.match(str(symbol or "").strip().upper()))


def _is_valid_occ_symbol(value):
    """Return True strictly for valid OCC option contract symbols (e.g., AAPL261218C00250000)."""
    if not isinstance(value, str):
        return False
    return bool(_OCC_CONTRACT_RE.match(value.strip().upper()))


def _to_tastytrade_occ(symbol):
    """Convert compact OCC (AAPL261218C00250000) to Tastytrade 21-char padded OCC."""
    s = str(symbol or "").strip().upper()
    m = OPTION_CONTRACT_SYMBOL_RE.match(s)
    if m:
        und, yy, mm, dd, cp, strike_raw = m.groups()
        return f"{und:<6}{yy}{mm}{dd}{cp}{strike_raw}"
    m_sp = re.match(r"^([A-Z]{1,6})\s+(\d{6}[CP]\d{8})$", s)
    if m_sp:
        return f"{m_sp.group(1):<6}{m_sp.group(2)}"
    return s


def _from_tastytrade_occ(symbol):
    """Convert Tastytrade padded OCC (AAPL  261218C00250000) to compact OCC."""
    s = str(symbol or "").strip().upper()
    m_sp = re.match(r"^([A-Z]{1,6})\s+(\d{6}[CP]\d{8})$", s)
    if m_sp:
        return f"{m_sp.group(1)}{m_sp.group(2)}"
    return s


def _to_dxlink_option_symbol(compact_occ):
    """Convert compact OCC (AAPL261218C00250000) to dxFeed streamer symbol (.AAPL261218C250)."""
    is_opt, und, right, strike, expiry = _parse_occ_contract(compact_occ)
    if not is_opt or strike is None or not expiry:
        return str(compact_occ or "").strip().upper()
    yy_mm_dd = expiry[2:4] + expiry[5:7] + expiry[8:10]
    cp = "C" if right == "CALL" else "P"
    strike_str = f"{strike:.4f}".rstrip("0").rstrip(".")
    return f".{und}{yy_mm_dd}{cp}{strike_str}"


def _three_fridays_away(start_date=None):
    """Compute target Friday 3 Fridays away, matching getOptionsContracts semantics."""
    base = start_date or datetime.now(MARKET_TZ).date()
    try:
        from lib.utils import get_three_fridays_away as _lib_three_fridays_away

        if callable(_lib_three_fridays_away):
            return _lib_three_fridays_away(start_date=base)
    except Exception:
        pass
    days_until_fri = (4 - base.weekday()) % 7
    if days_until_fri == 0:
        days_until_fri = 7
    return base + timedelta(days=days_until_fri + 14)
