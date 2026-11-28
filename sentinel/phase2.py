import asyncio
import logging

from .bars import Bars, load_bars
from .models import utc_ms
from .paper import Paper
from .regime import classify
from .strategies import STRATEGIES
from .strategies.base import Context

LOG = logging.getLogger(__name__)


class PaperRuntime:
    def __init__(self, session, store, config, startup):
        self.store = store
        self.config = config
        self.startup = startup
        self.symbols = config["crypto"]["symbols"]
        self.bars = Bars(session, store, self.symbols, config["bars"], startup)
        self.paper = Paper(store, config["paper"], startup)
        self.strategies = [kind(config["strategies"][kind.name]) for kind in STRATEGIES]
        self.quotes = {}
        self.regime = None
        self.evaluations = 0

    def on_quote(self, quote):
        key = (quote.symbol, quote.market_type)
        previous = self.quotes.get(key)
        if (previous and previous.source_ts_ms is not None and quote.source_ts_ms is not None
                and quote.source_ts_ms < previous.source_ts_ms):
            return
        self.quotes[key] = quote
        self.paper.on_quote(quote)

    def on_disconnect(self, role):
        market = "perp" if role == "mark" else role
        for key in [key for key in self.quotes if key[1] == market]:
            self.quotes.pop(key)

    def on_mark(self, symbol, mark, received):
        self.paper.on_mark(symbol, mark, received)

    def evaluate(self, now):
        if not self.config.get("auto_execute_v1", False):
            return
        if self.regime is None or not 0 <= now - self.regime.ts_ms <= 2 * self.config["regime"]["poll_sec"] * 1000:
            return
        self.paper.fund(now)
        for strategy in self.strategies:
            for symbol in self.symbols:
                quote = self.quotes.get((symbol, strategy.market))
                if not quote or not 0 <= now - quote.received_ts_ms <= self.config["paper"]["max_quote_age_ms"]:
                    continue
                if not all((symbol, strategy.market, width) in self.bars.warmed for width in ("15m", "1h")):
                    continue
                db = self.store.db
                trigger = load_bars(db, symbol, strategy.market, strategy.interval, now, 1)
                if not trigger:
                    continue
                close = trigger[0].close_ts_ms
                # Binance timestamps candle close as the last millisecond inside the interval.
                if close + 1 <= self.startup or now - close > self.config["paper"]["signal_window_ms"]:
                    continue
                short = load_bars(db, symbol, strategy.market, "15m", close + 1, 200)
                hourly = load_bars(db, symbol, strategy.market, "1h", close + 1, 200)
                context = Context(quote, self.regime, short, hourly, close)
                self.evaluations += 1
                idea = strategy.evaluate(context)
                if idea is not None:
                    self.paper.submit(now, strategy, context, idea)

    async def run(self):
        loop = asyncio.get_running_loop()
        next_mark = 0
        try:
            while True:
                now = utc_ms()
                tick = loop.time()
                previous = self.regime
                self.regime = classify(self.store, now, self.config["regime"], self.symbols, previous)
                state_changed = previous and (previous.macro_state, previous.vol_state) != (
                    self.regime.macro_state, self.regime.vol_state)
                if tick >= next_mark or state_changed:
                    self.paper.mark_account(now)
                    next_mark = tick + self.config["paper"]["ledger_mark_sec"]
                self.evaluate(now)
                await asyncio.sleep(1)
        finally:
            LOG.info("paper runtime stopped strategy_evaluations=%d warmed_series=%d",
                     self.evaluations, len(self.bars.warmed))
