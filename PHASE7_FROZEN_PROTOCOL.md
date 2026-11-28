# Phase 7 frozen protocol

Run the unchanged trend_4h_v2 strategy alone on BTCUSDT, ETHUSDT and SOLUSDT. Exclude funding_zscore_v2 as a signal generator. Cost settlements still use the actual historical perpetual funding rate and the latest already-closed 15-minute candle as mark proxy.

Anchor both configurations at the exact Phase 6 cache cutoff, 1795439700000 UTC epoch milliseconds (2026-11-23 13:15 UTC). Use the preceding 730 days as four equal chronological 182.5-day intervals with boundaries aligned to 15 minutes. Fold windows are left-inclusive and right-exclusive for opening positions and stop clusters. End equity marks any remaining positions at their modeled final exit touch. Each fold starts with USD 10,000, zero positions, empty cooldowns and an unlatched breaker. Pre-fold history warms indicators and settlement context without producing earlier trades. The first new trigger can use the candle closed just before its boundary.

Config A sets 1.0% risk per trade and Config B sets 0.5%. Copy the existing paper settings for each offline run. Other execution and capital constraints are identical, including the shared concurrent-position, symbol and notional caps, drawdown breaker, 1 bps half-spread, 2 bps adverse slippage and 5 bps perp taker fee. Funding uses recorded settlement times and rates. Fifteen-minute dual bracket hits resolve to the stop. No historical macro/VIX/news are supplied. The sizing change does not introduce a correlation filter or discretionary signal selection.

Combine folds with equal initial capital. Combined return equals total ending equity divided by USD 40,000 minus one. Combined profit factor pools net wins and net losses across closed trades. Average drag is the arithmetic mean of fold fee-plus-funding drag. Cash and gross unlevered BTC spot use the same fold boundaries.

Report elapsed time with exactly two and three distinct symbols simultaneously open, with counts of episodes entering each state. A stop is clustered if any other symbol had a stop within plus or minus four hours, inclusive. Count each stop once within its fold. Inspect the matching late-November/December window from 2025-11-23 13:15 UTC through 2026-01-01 00:00 UTC, exclusive at the right edge.

The gate requires (at least three profitable folds OR combined return above zero and combined profit factor above 1.20), zero latched breakers, and average fee-plus-funding drag strictly below 3%. Run each of the two cases once. The gate is offline evidence only. Do not modify the live engine, dashboard, backup timer, database, settings or strategy files.
