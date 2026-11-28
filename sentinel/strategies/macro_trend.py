from ..indicators import atr, ema, rsi
from .base import Strategy


class MacroTrend(Strategy):
    name = "macro_trend_v1"
    version = "v1.0.0"
    interval = "1h"

    def decide(self, context):
        config = self.config
        current = context.regime
        if current.macro_state == "RISK_OFF" and (
                current.vix_level is not None and current.vix_level >= config["vix_long_block"]):
            return None
        for bars in (context.bars_1h, context.bars_15m):
            closes = [bar.close for bar in bars]
            fast = ema(closes, config["ema_fast"])
            slow = ema(closes, config["ema_slow"])
            if fast is None or slow is None or not closes[-1] > fast > slow:
                return None
        closes = [bar.close for bar in context.bars_1h]
        before = rsi(closes[:-1], config["rsi_period"])
        after = rsi(closes, config["rsi_period"])
        width = atr(context.bars_1h, config["atr_period"])
        if before is None or after is None or width is None:
            return None
        if config["rsi_pullback_min"] <= before <= config["rsi_pullback_max"] and after > before:
            return self.bracket(context, "LONG", width * config["stop_atr"],
                                config["reward_risk"], 0.60,
                                f"1h/15m EMA alignment, 1h RSI rebound {before:.2f}->{after:.2f}")
        return None
