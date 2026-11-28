from abc import ABC, abstractmethod
from dataclasses import dataclass

from ..bars import Bar
from ..models import Quote
from ..regime import Regime


@dataclass(frozen=True)
class Context:
    quote: Quote
    regime: Regime
    bars_15m: list[Bar]
    bars_1h: list[Bar]
    trigger_close: int


@dataclass(frozen=True)
class Idea:
    direction: str
    entry: float
    stop: float
    target: float
    confidence: float
    rationale: str


class Strategy(ABC):
    name: str
    version: str
    interval: str

    def __init__(self, config):
        self.config = config
        self.market = config["market_type"]

    def evaluate(self, context):
        # Also enforce the as-of boundary at the strategy API, independently of SQL.
        for bars in (context.bars_15m, context.bars_1h):
            if not bars or any(not bar.is_closed or bar.close_ts_ms > context.trigger_close
                               or (bar.symbol, bar.venue, bar.market_type) != (
                                   context.quote.symbol, context.quote.venue, self.market)
                               for bar in bars):
                return None
        trigger_bars = context.bars_1h if self.interval == "1h" else context.bars_15m
        if (context.quote.is_delayed or context.quote.market_type != self.market
                or context.quote.received_ts_ms <= context.trigger_close
                or (context.quote.source_ts_ms is not None
                    and context.quote.source_ts_ms <= context.trigger_close)
                or trigger_bars[-1].close_ts_ms != context.trigger_close):
            return None
        return self.decide(context)

    @abstractmethod
    def decide(self, context):
        raise NotImplementedError

    def bracket(self, context, direction, risk, reward, confidence, reason):
        sign = 1 if direction == "LONG" else -1
        entry = context.quote.ask if sign == 1 else context.quote.bid
        stop, target = entry - sign * risk, entry + sign * risk * reward
        if risk <= 0 or min(stop, target) <= 0:
            return None
        return Idea(direction, entry, stop, target, confidence, reason)
