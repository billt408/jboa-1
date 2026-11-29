"""Pure time, timezone, NYSE market-calendar, and session-window utilities.

Zero dependencies on brokers, trackers, or web servers.
"""

from datetime import datetime, time as clock_time, timedelta, timezone
from functools import lru_cache
import logging
import os
from zoneinfo import ZoneInfo

try:
    import pandas_market_calendars as mcal  # type: ignore
except ImportError:
    mcal = None

MARKET_TZ = ZoneInfo("America/New_York")
UTC = timezone.utc
MINUTE = timedelta(minutes=1)

OPEN_TIME = clock_time(9, 30)
CLOSE_TIME = clock_time(16, 0)
EXTENDED_OPEN_TIME = clock_time(4, 0)
EXTENDED_CLOSE_TIME = clock_time(20, 0)

_TIMEZONE_ALIASES = {
    "PST": "America/Los_Angeles",
    "PDT": "America/Los_Angeles",
    "PT": "America/Los_Angeles",
    "PACIFIC": "America/Los_Angeles",
    "US/PACIFIC": "America/Los_Angeles",
    "AMERICA/LOS_ANGELES": "America/Los_Angeles",
    "EST": "America/New_York",
    "EDT": "America/New_York",
    "ET": "America/New_York",
    "EASTERN": "America/New_York",
    "US/EASTERN": "America/New_York",
    "AMERICA/NEW_YORK": "America/New_York",
    "CST": "America/Chicago",
    "CDT": "America/Chicago",
    "CT": "America/Chicago",
    "CENTRAL": "America/Chicago",
    "US/CENTRAL": "America/Chicago",
    "AMERICA/CHICAGO": "America/Chicago",
    "MST": "America/Denver",
    "MDT": "America/Denver",
    "MT": "America/Denver",
    "MOUNTAIN": "America/Denver",
    "US/MOUNTAIN": "America/Denver",
    "AMERICA/DENVER": "America/Denver",
    "UTC": "UTC",
    "GMT": "UTC",
    "Z": "UTC",
}

DISPLAY_TIMEZONE_SETTING = os.getenv("DISPLAY_TIMEZONE", "PST").strip() or "PST"


def _resolve_display_timezone(spec):
    raw = str(spec or "PST").strip() or "PST"
    upper = raw.upper()
    canonical = _TIMEZONE_ALIASES.get(upper, raw)
    try:
        tz = ZoneInfo(canonical)
        return tz, canonical
    except Exception:
        logging.warning(
            "Invalid timezone %r; falling back to America/Los_Angeles (PST)", raw
        )
        return ZoneInfo("America/Los_Angeles"), "America/Los_Angeles"


DISPLAY_TZ, DISPLAY_TZ_IANA = _resolve_display_timezone(DISPLAY_TIMEZONE_SETTING)


def _normalize_rsi_session_mode(raw_mode) -> str:
    mode = str(raw_mode or "extended").strip().lower() or "extended"
    if mode in {"eth", "ext", "all"}:
        return "extended"
    if mode in {"rth", "reg"}:
        return "regular"
    if mode not in {"extended", "regular"}:
        return "extended"
    return mode


RSI_SESSION_MODE = _normalize_rsi_session_mode(
    os.getenv("RSI_SESSION_MODE", "extended")
)


def set_display_timezone(spec):
    """Update active display timezone and return (DISPLAY_TZ, DISPLAY_TZ_IANA)."""
    global DISPLAY_TIMEZONE_SETTING, DISPLAY_TZ, DISPLAY_TZ_IANA
    DISPLAY_TIMEZONE_SETTING = str(spec or "PST").strip() or "PST"
    DISPLAY_TZ, DISPLAY_TZ_IANA = _resolve_display_timezone(DISPLAY_TIMEZONE_SETTING)
    return DISPLAY_TZ, DISPLAY_TZ_IANA


def set_rsi_session_mode(mode: str) -> str:
    """Update active RSI session mode ('extended' or 'regular')."""
    global RSI_SESSION_MODE
    RSI_SESSION_MODE = _normalize_rsi_session_mode(mode)
    return RSI_SESSION_MODE


def as_display_tz(value=None):
    if value is None:
        dt = datetime.now(timezone.utc)
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        dt = (
            parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)
        )
    elif isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    else:
        raise TypeError("Timestamp must be a datetime, ISO string, or None")
    return dt.astimezone(DISPLAY_TZ)


def display_tz_abbr(dt=None):
    target = as_display_tz(dt)
    abbr = target.tzname()
    return abbr or DISPLAY_TIMEZONE_SETTING.upper() or DISPLAY_TZ_IANA


def format_display_ts(value=None, fmt="%Y-%m-%d %H:%M:%S %Z"):
    return as_display_tz(value).strftime(fmt)


def format_display_iso(value=None):
    return as_display_tz(value).isoformat()


class TzFormatter(logging.Formatter):
    """Logging formatter emitting %(asctime)s in the configured DISPLAY_TZ."""

    def formatTime(self, record, datefmt=None):
        dt = datetime.fromtimestamp(record.created, DISPLAY_TZ)
        if datefmt:
            return dt.strftime(datefmt)
        return f"{dt.strftime('%Y-%m-%d %H:%M:%S')},{int(record.msecs):03d}"


def _reconfigure_logging_timezone():
    fmt = TzFormatter("%(asctime)s %(levelname)s %(message)s")
    root = logging.getLogger()
    for h in root.handlers:
        h.setFormatter(fmt)
    for name, lgr in list(logging.Logger.manager.loggerDict.items()):
        if not isinstance(lgr, logging.Logger):
            continue
        if name.endswith(".minute_summary"):
            continue
        if name.startswith("rsi."):
            for h in lgr.handlers:
                h.setFormatter(fmt)


def normalized_time(value):
    if not isinstance(value, datetime):
        raise TypeError("Timestamp must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware")
    return value.astimezone(MARKET_TZ)


def as_utc(value):
    return normalized_time(value).astimezone(UTC)


def minute_utc(value):
    return as_utc(value).replace(second=0, microsecond=0)


def _opt_parse_utc(raw):
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return as_utc(raw) if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
    if isinstance(raw, str) and raw.strip():
        try:
            dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
            return as_utc(dt) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
        except ValueError:
            return None
    return None


def parse_local(value):
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        result = result.replace(tzinfo=MARKET_TZ)
    return normalized_time(result)


MARKET_CALENDAR = mcal.get_calendar("NYSE") if mcal is not None else None


@lru_cache(maxsize=512)
def session_bounds(day):
    if MARKET_CALENDAR is not None:
        schedule = MARKET_CALENDAR.schedule(start_date=day, end_date=day)
        if schedule.empty:
            return None
        row = schedule.iloc[0]
        return (
            as_utc(row["market_open"].to_pydatetime()),
            as_utc(row["market_close"].to_pydatetime()),
        )
    if day.weekday() >= 5:
        return None
    open_dt = datetime.combine(day, OPEN_TIME, tzinfo=MARKET_TZ).astimezone(UTC)
    close_dt = datetime.combine(day, CLOSE_TIME, tzinfo=MARKET_TZ).astimezone(UTC)
    return (open_dt, close_dt)


def regular_session(timestamp):
    value = as_utc(timestamp)
    bounds = session_bounds(value.astimezone(MARKET_TZ).date())
    return bounds is not None and bounds[0] <= value < bounds[1]


def extended_bounds(day):
    """Return (04:00 ET in UTC, 20:00 ET in UTC) for a valid NYSE trading day."""
    if session_bounds(day) is None:
        return None
    ext_open = as_utc(datetime.combine(day, EXTENDED_OPEN_TIME, tzinfo=MARKET_TZ))
    ext_close = as_utc(datetime.combine(day, EXTENDED_CLOSE_TIME, tzinfo=MARKET_TZ))
    return (ext_open, ext_close)


def extended_session(timestamp):
    """Return True if timestamp falls within NYSE extended trading hours (04:00–20:00 ET) on a trading day."""
    value = as_utc(timestamp)
    bounds = extended_bounds(value.astimezone(MARKET_TZ).date())
    return bounds is not None and bounds[0] <= value < bounds[1]


def session_allowed(timestamp, session_mode=None):
    """Return True if bar timestamp matches configured RSI_SESSION_MODE (extended or regular)."""
    mode = RSI_SESSION_MODE if session_mode is None else session_mode
    if mode == "extended":
        return extended_session(timestamp)
    return regular_session(timestamp)


def next_session_minute(value):
    value = minute_utc(value)
    day = value.astimezone(MARKET_TZ).date()
    for _ in range(370):
        bounds = session_bounds(day)
        if bounds is not None:
            opening, closing = bounds
            if value < closing:
                return max(opening, value)
        day += timedelta(days=1)
        value = as_utc(datetime.combine(day, clock_time(0), tzinfo=MARKET_TZ))
    raise RuntimeError("Could not find the next NYSE session")


def _parse_et_clock_minutes(hhmm_str):
    """Parse an HH:MM 24-hour ET clock string into minutes since midnight (0..1439)."""
    text = str(hhmm_str or "").strip()
    if not text:
        return None
    parts = text.split(":")
    if len(parts) != 2:
        return None
    try:
        hh = int(parts[0])
        mm = int(parts[1])
    except (TypeError, ValueError):
        return None
    if 0 <= hh <= 23 and 0 <= mm <= 59:
        return hh * 60 + mm
    return None


def _is_within_entry_window_et(ts_value, start_et, end_et):
    """Check whether ts_value (datetime or ISO string, UTC/aware) falls within [start_et, end_et] ET.

    Returns (allowed: bool, detail: Optional[str]).
    Empty start_et/end_et disables the corresponding bound.
    """
    start_mins = _parse_et_clock_minutes(start_et)
    end_mins = _parse_et_clock_minutes(end_et)
    if start_mins is None and end_mins is None:
        return True, None
    dt = None
    if isinstance(ts_value, datetime):
        dt = ts_value if ts_value.tzinfo is not None else ts_value.replace(tzinfo=UTC)
    elif ts_value is not None:
        dt = _opt_parse_utc(ts_value)
    if dt is None:
        dt = datetime.now(UTC)
    et_dt = dt.astimezone(MARKET_TZ)
    et_mins = et_dt.hour * 60 + et_dt.minute
    et_label = et_dt.strftime("%H:%M")
    win_label = f"{start_et or '*'}-{end_et or '*'}"
    if start_mins is not None and end_mins is not None and start_mins > end_mins:
        # Overnight wraparound safety (unlikely for RTH, handled defensively)
        if not (et_mins >= start_mins or et_mins <= end_mins):
            return False, f"outside_entry_window_et(et={et_label},window={win_label})"
        return True, None
    if start_mins is not None and et_mins < start_mins:
        return False, f"outside_entry_window_et(et={et_label},window={win_label})"
    if end_mins is not None and et_mins > end_mins:
        return False, f"outside_entry_window_et(et={et_label},window={win_label})"
    return True, None
