from bisect import bisect_left
from collections import Counter, defaultdict

FOUR_HOURS = 14_400_000


def overlap(positions, start, end, stop_reasons=("STOP_LOSS",)):
    if start >= end:
        raise ValueError("overlap window must have positive duration")
    events = defaultdict(Counter)
    stops = defaultdict(list)
    events[start]
    events[end]

    for position in positions:
        symbol, opened, closed, reason = position
        left, right = max(start, opened), min(end, closed if closed is not None else end)
        if left < right:
            events[left][symbol] += 1
            events[right][symbol] -= 1
        if reason in stop_reasons and closed is not None and start <= closed < end:
            stops[symbol].append(closed)

    durations, episodes = Counter(), Counter()
    active = Counter()
    previous_count = 0
    times = sorted(events)
    for left, right in zip(times, times[1:]):
        active.update(events[left])
        count = sum(quantity > 0 for quantity in active.values())
        durations[count] += right - left
        if count and count != previous_count:
            episodes[count] += 1
        previous_count = count

    for times in stops.values():
        times.sort()
    clustered = 0
    for symbol, times in stops.items():
        for when in times:
            for other_symbol, others in stops.items():
                if other_symbol == symbol:
                    continue
                index = bisect_left(others, when - FOUR_HOURS)
                if index < len(others) and others[index] <= when + FOUR_HOURS:
                    clustered += 1
                    break
    count = sum(map(len, stops.values()))
    return {
        "window_ms": end-start,
        "active_ms": end-start-durations[0],
        "duration_ms_by_symbol_count": {str(n): durations[n] for n in range(4)},
        "episodes_by_symbol_count": {str(n): episodes[n] for n in range(1, 4)},
        "stop_losses": count,
        "clustered_stop_losses": clustered,
        "clustered_stop_pct": 100 * clustered / count if count else None,
    }


def correlation(db, start, end, stop_reasons=("STOP_LOSS",)):
    positions = db.execute("""
        SELECT symbol, opened_ts_ms, closed_ts_ms, exit_reason FROM paper_positions
        WHERE opened_ts_ms<? AND (closed_ts_ms IS NULL OR closed_ts_ms>=?)
    """, (end, start)).fetchall()
    return overlap(positions, start, end, stop_reasons)
