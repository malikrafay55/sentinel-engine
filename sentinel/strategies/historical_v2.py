from dataclasses import dataclass

from ..bars import Bar
from ..history import Funding
from ..models import Quote
from ..regime import Regime
from .base import Strategy


@dataclass(frozen=True)
class HistoricalContext:
    quote: Quote
    regime: Regime
    candles: list[Bar]
    settlements: list[Funding]
    trigger_close: int


class HistoricalV2(Strategy):
    market = "perp"
    version = "v2.0.0"

    def __init__(self):
        # Paper's persisted cooldown uses the same per-strategy symbol policy as v1.
        super().__init__({"market_type": self.market, "cooldown_sec": self.cooldown_sec})

    def evaluate(self, context):
        quote, bars, close = context.quote, context.candles, context.trigger_close
        if (not bars or bars[-1].close_ts_ms != close or quote.market_type != self.market
                or quote.is_delayed or quote.received_ts_ms <= close
                or (quote.source_ts_ms is not None and quote.source_ts_ms <= close)):
            return None
        if any(not bar.is_closed or bar.close_ts_ms > close or bar.interval != self.interval or
               (bar.symbol, bar.venue, bar.market_type) != (quote.symbol, quote.venue, self.market)
               for bar in bars):
            return None
        if any(a.close_ts_ms + 1 != b.open_ts_ms for a,b in zip(bars,bars[1:])):
            return None
        if any(item.symbol != quote.symbol or item.ts_ms > close for item in context.settlements):
            return None
        return self.decide(context)
