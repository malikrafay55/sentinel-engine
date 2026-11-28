from ..indicators import atr, rsi
from .base import Strategy


class FundingSnapback(Strategy):
    name = "funding_snapback_v1"
    version = "v1.0.0"
    interval = "15m"

    def decide(self, context):
        config = self.config
        rate = context.quote.funding_rate
        if self.market != "perp" or rate is None or abs(rate) < config["extreme_rate"]:
            return None
        closes = [bar.close for bar in context.bars_15m]
        before = rsi(closes[:-1], config["rsi_period"])
        after = rsi(closes, config["rsi_period"])
        fast = atr(context.bars_15m, config["atr_period"])
        slow = atr(context.bars_1h, config["atr_period"])
        if any(value is None for value in (before, after, fast, slow)) or len(closes) < 4:
            return None
        a, b, c, d = closes[-4:]
        if rate > 0 and a < b < c and d < c and before >= config["rsi_overbought"] and after < before:
            direction = "SHORT"
        elif rate < 0 and a > b > c and d > c and before <= config["rsi_oversold"] and after > before:
            direction = "LONG"
        else:
            return None
        risk = max(fast * config["stop_atr_15m"], slow * config["stop_atr_1h_floor"])
        return self.bracket(context, direction, risk, config["reward_risk"], 0.60,
                            f"funding {rate:+.6f}, 15m RSI reversal {before:.2f}->{after:.2f}")
