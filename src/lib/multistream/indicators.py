"""Pure technical indicators, smoothing series, kinematic forecasting, and SessionRSI.

Zero dependencies on brokers, trackers, or web servers.
"""

from dataclasses import dataclass
from datetime import datetime
import logging
import math
import os
from typing import Callable, Optional

from lib.multistream.occ_utils import positive_price
from lib.multistream.time_utils import normalized_time, session_allowed

MODE = "wilder"
RSI_PERIOD = 14

KINEMATICS_SMOOTH_METHOD = (
    os.getenv("KINEMATICS_SMOOTH_METHOD", "hma").strip().lower()
)
if KINEMATICS_SMOOTH_METHOD not in {"hma", "ema", "none"}:
    KINEMATICS_SMOOTH_METHOD = "hma"
KINEMATICS_SMOOTH_PERIOD = max(
    2, int(os.getenv("KINEMATICS_SMOOTH_PERIOD", str(RSI_PERIOD)))
)
KINEMATICS_RSI_OVERBOUGHT = float(os.getenv("KINEMATICS_RSI_OVERBOUGHT", "70.0"))
KINEMATICS_RSI_OVERSOLD = float(os.getenv("KINEMATICS_RSI_OVERSOLD", "30.0"))
OPTION_CHAIN_RSI_LOW = float(os.getenv("OPTION_CHAIN_RSI_LOW", "35"))
OPTION_CHAIN_RSI_HIGH = float(os.getenv("OPTION_CHAIN_RSI_HIGH", "65"))

_DEFAULT_LOGGER_FACTORY: Optional[Callable[[str, str], logging.Logger]] = None


def set_default_logger_factory(
    factory: Optional[Callable[[str, str], logging.Logger]],
) -> None:
    """Register optional logger factory (provider, symbol) -> Logger for SessionRSI."""
    global _DEFAULT_LOGGER_FACTORY
    _DEFAULT_LOGGER_FACTORY = factory


def configure_indicator_defaults(
    *,
    smooth_method: Optional[str] = None,
    smooth_period: Optional[int] = None,
    rsi_overbought: Optional[float] = None,
    rsi_oversold: Optional[float] = None,
    rsi_low: Optional[float] = None,
    rsi_high: Optional[float] = None,
) -> None:
    """Sync default smoothing/RSI thresholds from runtime configuration."""
    global KINEMATICS_SMOOTH_METHOD, KINEMATICS_SMOOTH_PERIOD
    global KINEMATICS_RSI_OVERBOUGHT, KINEMATICS_RSI_OVERSOLD
    global OPTION_CHAIN_RSI_LOW, OPTION_CHAIN_RSI_HIGH

    if smooth_method is not None:
        m = str(smooth_method).strip().lower()
        if m in {"hma", "ema", "none"}:
            KINEMATICS_SMOOTH_METHOD = m
    if smooth_period is not None:
        KINEMATICS_SMOOTH_PERIOD = max(2, int(smooth_period))
    if rsi_overbought is not None:
        KINEMATICS_RSI_OVERBOUGHT = float(rsi_overbought)
    if rsi_oversold is not None:
        KINEMATICS_RSI_OVERSOLD = float(rsi_oversold)
    if rsi_low is not None:
        OPTION_CHAIN_RSI_LOW = float(rsi_low)
    if rsi_high is not None:
        OPTION_CHAIN_RSI_HIGH = float(rsi_high)


@dataclass(frozen=True)
class Bar:
    timestamp: datetime
    close: float


@dataclass(frozen=True)
class MinuteCandidate:
    close: float
    event_time: datetime
    received_at: datetime
    source: str
    kind: str
    reported_rsi: float | None = None


def compute_wma(values, period):
    """Compute Weighted Moving Average series over values."""
    if not values:
        return []
    n = max(1, int(period))
    out = []
    for i in range(len(values)):
        window = values[max(0, i - n + 1) : i + 1]
        k = len(window)
        denom = k * (k + 1) / 2.0
        weighted = sum(val * (idx + 1) for idx, val in enumerate(window))
        out.append(weighted / denom)
    return out


def compute_ema(values, period):
    """Compute Exponential Moving Average series over values."""
    if not values:
        return []
    n = max(1, int(period))
    alpha = 2.0 / (n + 1.0)
    out = [float(values[0])]
    for val in values[1:]:
        out.append(alpha * float(val) + (1.0 - alpha) * out[-1])
    return out


def compute_hma(values, period):
    """Compute Hull Moving Average (HMA) series: WMA(2*WMA(n/2) - WMA(n), sqrt(n))."""
    if not values:
        return []
    n = max(2, int(period))
    half_n = max(1, n // 2)
    sqrt_n = max(1, int(round(math.sqrt(n))))
    wma_half = compute_wma(values, half_n)
    wma_full = compute_wma(values, n)
    raw_hull = [2.0 * h - f for h, f in zip(wma_half, wma_full)]
    return compute_wma(raw_hull, sqrt_n)


def compute_smoothed_series(values, period=None, method=None):
    """Return smoothed price series aligned to the given period (HMA, EMA, or raw)."""
    if period is None:
        period = KINEMATICS_SMOOTH_PERIOD
    if method is None:
        method = KINEMATICS_SMOOTH_METHOD
    clean = [float(v) for v in values]
    if not clean or method == "none":
        return clean
    if method == "ema":
        return compute_ema(clean, period)
    return compute_hma(clean, period)


def classify_rsi_zone(rsi_val, overbought=None, oversold=None):
    """Classify RSI into boundary friction zones."""
    if overbought is None:
        overbought = KINEMATICS_RSI_OVERBOUGHT
    if oversold is None:
        oversold = KINEMATICS_RSI_OVERSOLD
    if rsi_val is None or not math.isfinite(rsi_val):
        return "unknown"
    if rsi_val >= overbought:
        return "overbought"
    if rsi_val <= oversold:
        return "oversold"
    if 40.0 <= rsi_val <= 60.0:
        return "neutral_band"
    if rsi_val > 60.0:
        return "upper_expansion"
    return "lower_expansion"


def rsi_signal(rsi, low=None, high=None):
    """Classify a TradingView-reported RSI value as a buy or sell signal.

    Returns "buy" when rsi <= OPTION_CHAIN_RSI_LOW (oversold), "sell" when
    rsi >= OPTION_CHAIN_RSI_HIGH (overbought), and None inside the neutral
    band or when the RSI is unavailable.
    """
    if rsi is None:
        return None
    low_val = OPTION_CHAIN_RSI_LOW if low is None else low
    high_val = OPTION_CHAIN_RSI_HIGH if high is None else high
    if rsi <= low_val:
        return "buy"
    if rsi >= high_val:
        return "sell"
    return None


def compute_kinematic_forecast(
    close,
    velocity,
    acceleration,
    rsi,
    prev_velocity=None,
    prev_acceleration=None,
    overbought=None,
    oversold=None,
):
    """Compute next-step kinematic projection P_hat_{t+1} = P_t + v_t + 0.5*a_t,
    leading/confirmed crossover signals, and 4-state RSI-filtered trading action."""
    if overbought is None:
        overbought = KINEMATICS_RSI_OVERBOUGHT
    if oversold is None:
        oversold = KINEMATICS_RSI_OVERSOLD
    projected_price = None
    projected_delta = None
    projected_delta_pct = None

    if (
        close is not None
        and math.isfinite(close)
        and velocity is not None
        and math.isfinite(velocity)
    ):
        acc = (
            float(acceleration)
            if (acceleration is not None and math.isfinite(acceleration))
            else 0.0
        )
        delta = float(velocity) + 0.5 * acc
        projected_delta = round(delta, 4)
        projected_price = round(float(close) + delta, 4)
        if close > 0:
            projected_delta_pct = round((delta / float(close)) * 100.0, 4)

    crossover_signal = "none"
    if velocity is not None and prev_velocity is not None:
        if prev_velocity >= 0 and velocity < 0:
            crossover_signal = "confirmed_bearish"
        elif prev_velocity <= 0 and velocity > 0:
            crossover_signal = "confirmed_bullish"
    if (
        crossover_signal == "none"
        and acceleration is not None
        and prev_acceleration is not None
    ):
        if (
            prev_acceleration >= 0
            and acceleration < 0
            and (velocity is None or velocity > 0)
        ):
            crossover_signal = "leading_bearish"
        elif (
            prev_acceleration <= 0
            and acceleration > 0
            and (velocity is None or velocity < 0)
        ):
            crossover_signal = "leading_bullish"

    rsi_zone = classify_rsi_zone(rsi, overbought=overbought, oversold=oversold)
    forecast_direction = "neutral"
    trading_action = "Hold / Monitor"

    if velocity is not None and acceleration is not None and rsi is not None:
        if velocity > 0 and acceleration < 0 and rsi >= overbought:
            forecast_direction = "bearish_reversal"
            trading_action = "Prepare to Short / Exit Longs"
        elif velocity < 0 and acceleration > 0 and rsi <= oversold:
            forecast_direction = "bullish_reversal"
            trading_action = "Prepare to Buy / Exit Shorts"
        elif velocity > 0 and acceleration > 0 and 40.0 <= rsi <= 60.0:
            forecast_direction = "bullish_continuation"
            trading_action = "Hold Long / Trend Follow"
        elif velocity < 0 and acceleration < 0 and 40.0 <= rsi <= 60.0:
            forecast_direction = "bearish_continuation"
            trading_action = "Hold Short / Trend Follow"
        elif velocity > 0 and acceleration > 0 and rsi > 60.0 and rsi < overbought:
            forecast_direction = "bullish_momentum"
            trading_action = "Trail Long / Watch 70 Friction"
        elif velocity < 0 and acceleration < 0 and rsi < 40.0 and rsi > oversold:
            forecast_direction = "bearish_momentum"
            trading_action = "Trail Short / Watch 30 Support"
        elif velocity > 0 and acceleration < 0:
            forecast_direction = "bullish_decelerating"
            trading_action = "Tighten Stops / Watch Crossover"
        elif velocity < 0 and acceleration > 0:
            forecast_direction = "bearish_decelerating"
            trading_action = "Watch for Bottom Crossover"

    return {
        "projected_price_next": projected_price,
        "projected_delta": projected_delta,
        "projected_delta_pct": projected_delta_pct,
        "rsi_zone": rsi_zone,
        "forecast_direction": forecast_direction,
        "trading_action": trading_action,
        "crossover_signal": crossover_signal,
    }


def classify_kinematic_regime(
    rsi_velocity, rsi_acceleration, price_velocity=None, price_acceleration=None
):
    """Classify kinematics into one of 4 phase regimes or neutral.

    Accelerating Bullish: v > 0, a > 0 (buying thrust expanding)
    Decelerating Bullish: v > 0, a <= 0 (buying waning / topping)
    Accelerating Bearish: v < 0, a < 0 (selling impulse accelerating)
    Decelerating Bearish: v < 0, a >= 0 (selling decelerating / absorption)
    """
    if rsi_velocity is not None:
        if rsi_velocity > 0:
            if rsi_acceleration is not None and rsi_acceleration > 0:
                return "accelerating_bullish"
            return "decelerating_bullish"
        elif rsi_velocity < 0:
            if rsi_acceleration is not None and rsi_acceleration < 0:
                return "accelerating_bearish"
            return "decelerating_bearish"

    if price_velocity is not None:
        if price_velocity > 0:
            if price_acceleration is not None and price_acceleration > 0:
                return "accelerating_bullish"
            return "decelerating_bullish"
        elif price_velocity < 0:
            if price_acceleration is not None and price_acceleration < 0:
                return "accelerating_bearish"
            return "decelerating_bearish"

    return "neutral"


class SessionRSI:
    def __init__(
        self,
        symbol,
        provider,
        mode=MODE,
        period=RSI_PERIOD,
        cross_session=True,
        logger=None,
        logger_factory=None,
    ):
        if mode not in {"since_open", "wilder"}:
            raise ValueError("Unknown RSI mode")
        if isinstance(period, bool) or not isinstance(period, int) or period < 2:
            raise ValueError("period must be an integer >= 2")
        self.symbol = symbol
        self.mode = mode
        self.period = period
        # When True, a new session rolls the Wilder averages forward instead of
        # clearing them: the first bar of the day contributes the overnight
        # change from the previous close, like TradingView's bar series.
        self.cross_session = cross_session
        if logger is not None:
            self.logger = logger
        elif callable(logger_factory):
            self.logger = logger_factory(provider, symbol)
        elif callable(_DEFAULT_LOGGER_FACTORY):
            self.logger = _DEFAULT_LOGGER_FACTORY(provider, symbol)
        else:
            self.logger = logging.getLogger(f"rsi.{provider}.{symbol}")
        self.session_date = None
        self.last_timestamp = None
        self.previous_close = None
        self.changes = 0
        self.gain_sum = self.loss_sum = 0.0
        self.average_gain = self.average_loss = None
        self.previous_rsi = None
        self.previous_rsi_velocity = None
        self.previous_price_velocity = None
        self.latest_rsi_velocity = None
        self.latest_rsi_acceleration = None
        self.latest_price_velocity = None
        self.latest_price_acceleration = None
        self.latest = None
        self._last_metrics = None
        self.warmup_bars = 0
        self.provider = provider

    def reset_session(self, day):
        self.session_date = day
        self.last_timestamp = self.previous_close = None
        self.changes = 0
        self.gain_sum = self.loss_sum = 0.0
        self.average_gain = self.average_loss = self.latest = None
        self.previous_rsi = None
        self.previous_rsi_velocity = None
        self.previous_price_velocity = None
        self.latest_rsi_velocity = None
        self.latest_rsi_acceleration = None
        self.latest_price_velocity = None
        self.latest_price_acceleration = None
        self._last_metrics = None
        self.warmup_bars = 0
        self.logger.info("SESSION_START date=%s", day)

    def begin_session(self, day):
        """Enter a new session, keeping converged Wilder state when possible.

        With cross_session enabled and the averages already seeded (at least
        `period` changes observed), the averages, previous_close and change
        counter roll forward so the first bar of the day measures the overnight
        gap from the prior close — the same series TradingView smooths over.
        Otherwise this falls back to a cold per-session reset.
        """
        if self.cross_session and self.average_gain is not None:
            # Keep previous_close, average_gain/average_loss and the change
            # counter exactly as they are: the next bar's change is the
            # overnight gap, and the recursion continues without reseeding.
            self.session_date = day
            self.last_timestamp = None
            self.logger.info(
                "SESSION_ROLLOVER date=%s rsi_state=carried avg_gain=%.6f avg_loss=%.6f prev_rsi=%s",
                day,
                self.average_gain or 0.0,
                self.average_loss or 0.0,
                f"{self.previous_rsi:.2f}" if self.previous_rsi is not None else "n/a",
            )
        else:
            self.reset_session(day)

    def process_bar(self, bar, source, warmup=False, rsi_30d=None):
        """Apply one completed minute close to this provider's RSI.

        warmup=True feeds history into the Wilder state without emitting an
        observation; it is used only for startup seeding, never live minutes.
        """
        timestamp = normalized_time(bar.timestamp)
        close = positive_price(bar.close)

        if timestamp.second or timestamp.microsecond:
            raise ValueError("Bar must be minute-aligned")

        if not session_allowed(timestamp):
            return None

        if self.session_date is not None and timestamp.date() < self.session_date:
            return None

        if self.last_timestamp is not None and timestamp <= self.last_timestamp:
            return None

        if self.session_date != timestamp.date():
            self.begin_session(timestamp.date())

        if warmup:
            self.warmup_bars += 1

        value = None

        if self.previous_close is not None:
            change = close - self.previous_close
            gain = max(change, 0.0)
            loss = max(-change, 0.0)

            self.changes += 1
            self.gain_sum += gain
            self.loss_sum += loss

            up = down = None

            if self.mode == "since_open":
                up = self.gain_sum
                down = self.loss_sum

            elif self.average_gain is None and self.changes == self.period:
                self.average_gain = self.gain_sum / self.period
                self.average_loss = self.loss_sum / self.period
                up = self.average_gain
                down = self.average_loss

            elif self.changes > self.period:
                self.average_gain = (
                    self.average_gain * (self.period - 1) + gain
                ) / self.period

                self.average_loss = (
                    self.average_loss * (self.period - 1) + loss
                ) / self.period

                up = self.average_gain
                down = self.average_loss

            if up is not None:
                if up == 0.0 and down == 0.0:
                    value = 50.0
                elif down == 0.0:
                    value = 100.0
                else:
                    value = 100.0 - 100.0 / (1.0 + up / down)

        # Compute 1-minute velocity and acceleration metrics
        price_velocity = None
        price_velocity_pct = None
        price_acceleration = None
        if self.previous_close is not None:
            price_velocity = round(close - self.previous_close, 4)
            if self.previous_close > 0:
                price_velocity_pct = round(
                    (price_velocity / self.previous_close) * 100.0, 4
                )
            if self.previous_price_velocity is not None:
                price_acceleration = round(
                    price_velocity - self.previous_price_velocity, 4
                )

        rsi_velocity = None
        rsi_acceleration = None
        if value is not None:
            if self.previous_rsi is not None:
                rsi_velocity = round(value - self.previous_rsi, 4)
                if self.previous_rsi_velocity is not None:
                    rsi_acceleration = round(
                        rsi_velocity - self.previous_rsi_velocity, 4
                    )

        # Update tracking state
        self.previous_price_velocity = price_velocity
        self.latest_price_velocity = price_velocity
        self.latest_price_acceleration = price_acceleration
        self.previous_close = close
        self.last_timestamp = timestamp

        if value is not None:
            if rsi_velocity is not None:
                self.previous_rsi_velocity = rsi_velocity
            self.latest_rsi_velocity = rsi_velocity
            self.latest_rsi_acceleration = rsi_acceleration
            self.previous_rsi = value

        self._last_metrics = {
            "timestamp": timestamp,
            "close": close,
            "rsi": value,
            "rsi_30d": rsi_30d,
            "rsi_velocity": rsi_velocity,
            "rsi_acceleration": rsi_acceleration,
            "price_velocity": price_velocity,
            "price_velocity_pct": price_velocity_pct,
            "price_acceleration": price_acceleration,
            "changes": self.changes,
        }

        observation = None

        if value is not None and not warmup:
            observation = {
                "provider": self.provider,
                "symbol": self.symbol,
                "datetime": timestamp.isoformat(),
                "close": close,
                "rsi": value,
                "rsi_30d": rsi_30d,
                "rsi_velocity": rsi_velocity,
                "rsi_acceleration": rsi_acceleration,
                "price_velocity": price_velocity,
                "price_velocity_pct": price_velocity_pct,
                "price_acceleration": price_acceleration,
            }
            self.latest = observation

        message = (
            "MINUTE provider=%s symbol=%s source=%s timestamp=%s "
            "close=%.8f rsi=%s rsi_30d=%s v_rsi=%s a_rsi=%s v_p=%s changes=%d"
        )
        arguments = (
            self.provider,
            self.symbol,
            source,
            timestamp.isoformat(),
            close,
            "warming-up" if value is None else f"{value:.2f}",
            "n/a" if rsi_30d is None else f"{float(rsi_30d):.2f}",
            "n/a" if rsi_velocity is None else f"{rsi_velocity:+.2f}",
            "n/a" if rsi_acceleration is None else f"{rsi_acceleration:+.2f}",
            "n/a" if price_velocity is None else f"{price_velocity:+.2f}",
            self.changes,
        )

        self.logger.debug(message, *arguments)

        if source != "REST_BACKFILL":
            logging.debug(message, *arguments)

        return observation

    def preview_rsi(self, close):
        """Return a non-mutating Wilder RSI estimate for a developing intra-minute close."""
        fallback_rsi = (
            self.previous_rsi
            if self.previous_rsi is not None
            else (self.latest.get("rsi") if isinstance(self.latest, dict) else None)
        )
        if close is None or self.previous_close is None:
            return fallback_rsi
        try:
            c_val = positive_price(close)
        except Exception:
            return fallback_rsi
        change = c_val - self.previous_close
        gain = max(change, 0.0)
        loss = max(-change, 0.0)
        up = down = None
        if self.mode == "since_open":
            up = self.gain_sum + gain
            down = self.loss_sum + loss
        elif self.average_gain is not None and self.average_loss is not None:
            up = (self.average_gain * (self.period - 1) + gain) / self.period
            down = (self.average_loss * (self.period - 1) + loss) / self.period
        elif (self.changes + 1) == self.period:
            up = (self.gain_sum + gain) / self.period
            down = (self.loss_sum + loss) / self.period
        if up is None or down is None:
            return fallback_rsi
        if up == 0.0 and down == 0.0:
            return 50.0
        if down == 0.0:
            return 100.0
        return round(100.0 - 100.0 / (1.0 + up / down), 4)
