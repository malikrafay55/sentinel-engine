import statistics

from ..indicators import atr, rsi
from .historical_v2 import HistoricalV2


def funding_zscore(rates):
    window = rates[-90:]
    if len(window) < 30:
        return None
    spread = statistics.stdev(window)
    return (window[-1] - statistics.fmean(window)) / spread if spread > 1e-9 else None


class FundingZScoreV2(HistoricalV2):
    name = "funding_zscore_v2"
    interval = "1h"
    cooldown_sec = 43_200

    def decide(self, context):
        rates = [event.rate for event in context.settlements]
        z = funding_zscore(rates)
        if z is None:
            return None
        bars = context.candles
        closes = [bar.close for bar in bars]
        before, current = rsi(closes[:-1], 14), rsi(closes, 14)
        width = atr(bars, 14)
        if any(value is None for value in (before, current, width)):
            return None
        previous, trigger = bars[-2:]
        rate = rates[-1]
        if (z >= 2.2 and rate >= .0001 and previous.close > previous.open and
                trigger.close < trigger.open and current < before and before >= 58):
            side = "SHORT"
        elif (z <= -2.2 and rate <= -.0001 and previous.close < previous.open and
              trigger.close > trigger.open and current > before and before <= 42):
            side = "LONG"
        else:
            return None
        return self.bracket(context, side, 1.5 * width, 2, .60,
                            f"1h reversal, funding z={z:.3f} rate={rate:+.6f}; RSI {before:.2f}->{current:.2f}")
