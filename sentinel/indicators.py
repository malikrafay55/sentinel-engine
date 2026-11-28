def ema(values, period):
    if len(values) < period:
        return None
    value = sum(values[:period]) / period
    alpha = 2 / (period + 1)
    for following in values[period:]:
        value += alpha * (following - value)
    return value


def wilder(values, period):
    if len(values) < period:
        return None
    value = sum(values[:period]) / period
    for following in values[period:]:
        value += (following - value) / period
    return value


def rsi(closes, period):
    moves = [current - prior for prior, current in zip(closes, closes[1:])]
    gain = wilder([max(move, 0.0) for move in moves], period)
    loss = wilder([max(-move, 0.0) for move in moves], period)
    if gain is None:
        return None
    if loss == 0:
        return 100.0 if gain else 50.0
    return 100 - 100 / (1 + gain / loss)


def atr(bars, period):
    ranges = [max(bar.high - bar.low, abs(bar.high - prior.close), abs(bar.low - prior.close))
              for prior, bar in zip(bars, bars[1:])]
    return wilder(ranges, period)
