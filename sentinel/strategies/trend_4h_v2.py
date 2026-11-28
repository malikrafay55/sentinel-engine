from ..indicators import atr, ema, rsi
from .historical_v2 import HistoricalV2


class Trend4hV2(HistoricalV2):
    name = "trend_4h_v2"
    interval = "4h"
    cooldown_sec = 86_400

    def decide(self, context):
        bars = context.candles
        closes = [bar.close for bar in bars]
        fast, slow = ema(closes, 20), ema(closes, 50)
        prior, strength, width = ema(closes[:-1], 20), rsi(closes, 14), atr(bars, 14)
        if any(value is None for value in (fast, slow, prior, strength, width)):
            return None
        close = closes[-1]
        if width / close < .008:
            return None
        if close > fast > slow and fast > prior and 48 <= strength <= 68:
            side = "LONG"
        elif close < fast < slow and fast < prior and 32 <= strength <= 52:
            side = "SHORT"
        else:
            return None
        return self.bracket(context, side, 2 * width, 2.5, .60,
                            f"4h EMA slope and RSI={strength:.2f}; ATR/close={width / close:.4f}")
