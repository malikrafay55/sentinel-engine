from dataclasses import dataclass

from ..history import DAY_MS
from ..indicators import atr, ema
from .base import Idea
from .historical_v2 import HistoricalV2


@dataclass(frozen=True)
class BreakoutIdea(Idea):
    strength: float
    trailing_stop_atr_mult: float


class Breakout1dV3(HistoricalV2):
    name = "breakout_1d_v3"
    version = "v3.0.0"
    interval = "1d"
    cooldown_sec = 259_200

    def decide(self, context):
        bars = context.candles
        if len(bars) < 50 or (context.trigger_close + 1) % DAY_MS:
            return None
        trigger = bars[-1]
        prior = bars[-21:-1]
        high = max(bar.high for bar in prior)
        low = min(bar.low for bar in prior)
        average = ema([bar.close for bar in bars], 50)
        width = atr(bars, 14)
        if width is None or width <= 0:
            return None
        if trigger.close > max(high, average):
            direction, entry, sign, level = "LONG", context.quote.ask, 1, high
        elif trigger.close < min(low, average):
            direction, entry, sign, level = "SHORT", context.quote.bid, -1, low
        else:
            return None
        stop = entry - sign * 2.5 * width
        if stop <= 0:
            return None
        strength = sign * (trigger.close - level) / width
        return BreakoutIdea(direction, entry, stop, None, 1.0,
                            f"daily breakout level={level:.8g} atr={width:.8g} strength={strength:.8g}",
                            strength, 3.0)
