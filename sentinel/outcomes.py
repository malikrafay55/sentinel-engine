"""Observe proposal outcomes without using fills or changing trading settings."""
from .paper import records, transaction

HOUR = 3_600_000
HORIZONS = (1, 4, 24)


def observed_prices(db, runtime_quotes, now):
    prices = {}
    for row in records(db, """
        SELECT symbol,price,received_ts_ms FROM radar_crypto_movers
        WHERE received_ts_ms BETWEEN ? AND ?
    """, (now - 120_000, now)):
        prices[row["symbol"], "perp"] = row["price"], row["received_ts_ms"]
    for row in records(db, """
        SELECT symbol,price,source_ts_ms FROM equity_quotes q
        WHERE q.received_ts_ms BETWEEN ? AND ? AND q.market_state<>'CLOSED'
          AND q.source_ts_ms BETWEEN ? AND ?
          AND q.id=(SELECT id FROM equity_quotes WHERE symbol=q.symbol
                    ORDER BY received_ts_ms DESC,id DESC LIMIT 1)
    """, (now - 360_000, now, now - 1_200_000, now)):
        prices[row["symbol"], "equity_sim"] = row["price"], row["source_ts_ms"]
    for key, quote in runtime_quotes.items():
        source = quote.source_ts_ms if quote.source_ts_ms is not None else quote.received_ts_ms
        if (not quote.is_delayed and 0 <= now - quote.received_ts_ms <= 15_000
                and 0 <= now - source <= 15_000):
            prices[key] = (quote.bid + quote.ask) / 2, source
    return prices


def pending_outcomes(db, now):
    return records(db, """
        SELECT * FROM proposal_outcomes WHERE created_ts_ms BETWEEN ? AND ?
            AND (hypothetical_outcome='OPEN' OR eval_1h_ts_ms IS NULL
                 OR eval_4h_ts_ms IS NULL OR eval_24h_ts_ms IS NULL)
    """, (now - 25 * HOUR, now))

def missing_perp_horizons(db, runtime_quotes, now):
    due = {
        row["symbol"] for row in pending_outcomes(db, now)
        if row["market_type"] == "perp" and any(
            row[f"eval_{hours}h_ts_ms"] is None and
            0 <= now - (row["created_ts_ms"] + hours * HOUR) <= HOUR
            for hours in HORIZONS
        )
    }
    if not due:
        return set()
    prices = observed_prices(db, runtime_quotes, now)
    return {symbol for symbol in due if (symbol, "perp") not in prices}


def evaluate_outcomes(db, runtime_quotes, now, fallback_prices=None):
    with transaction(db):
        pending = pending_outcomes(db, now)
        if not pending:
            return
        prices = {**(fallback_prices or {}), **observed_prices(db, runtime_quotes, now)}
        for row in pending:
            sample = prices.get((row["symbol"], row["market_type"]))
            created = row["created_ts_ms"]
            updates = {}
            if sample and sample[1] > max(created, row["last_checked_ts_ms"] or 0):
                price, observed = sample
                sign = 1 if row["direction"] == "LONG" else -1
                move = 100 * sign * (price / row["ref_price"] - 1)
                updates["last_checked_ts_ms"] = observed
                if observed <= created + 24 * HOUR:
                    updates.update(mfe_pct=max(row["mfe_pct"], move), mae_pct=min(row["mae_pct"], move))
                    if row["hypothetical_outcome"] == "OPEN":
                        if sign * (price - row["stop_loss"]) <= 0:
                            updates.update(hypothetical_outcome="STOP_HIT", resolved_ts_ms=observed)
                        elif sign * (price - row["take_profit"]) >= 0:
                            updates.update(hypothetical_outcome="TARGET_HIT", resolved_ts_ms=observed)
                for hours in HORIZONS:
                    field = f"eval_{hours}h"
                    # An observation must be near the horizon, and can only populate it once.
                    if row[field + "_ts_ms"] is None and 0 <= observed - (created + hours * HOUR) <= HOUR:
                        updates.update({field + "_price": price, field + "_pct": move, field + "_ts_ms": observed})
            if (row["hypothetical_outcome"] == "OPEN" and "hypothetical_outcome" not in updates
                    and now >= created + 24 * HOUR):
                updates.update(hypothetical_outcome="EXPIRED_FLAT", resolved_ts_ms=created + 24 * HOUR)
            if updates:
                # Column names are literals or generated from the fixed HORIZONS tuple.
                assignment = ", ".join(f"{key}=?" for key in updates)
                db.execute(f"UPDATE proposal_outcomes SET {assignment} WHERE proposal_id=?",
                           (*updates.values(), row["proposal_id"]))


def outcome_summary(db):
    return [dict(row) for row in records(db, """
        WITH classified AS (
            SELECT o.*, CASE
                WHEN p.execution_origin='MANUAL' THEN 'APPROVED'
                WHEN p.status='REJECTED' THEN 'REJECTED'
                WHEN p.status='EXPIRED' THEN 'EXPIRED'
            END AS decision
            FROM proposal_outcomes o JOIN trade_proposals p ON p.id=o.proposal_id
            WHERE p.execution_origin IS NOT 'AUTO'
        )
        SELECT trigger_type,decision,COUNT(*) AS count,
            COUNT(*) FILTER (WHERE hypothetical_outcome IN ('TARGET_HIT','STOP_HIT')
                             OR eval_24h_ts_ms IS NOT NULL) AS resolved_count,
            100.0*COUNT(*) FILTER (WHERE hypothetical_outcome='TARGET_HIT') /
                COUNT(*) FILTER (WHERE hypothetical_outcome IN ('TARGET_HIT','STOP_HIT')
                                 OR eval_24h_ts_ms IS NOT NULL) AS target_hit_pct,
            100.0*COUNT(*) FILTER (WHERE hypothetical_outcome='STOP_HIT') /
                COUNT(*) FILTER (WHERE hypothetical_outcome IN ('TARGET_HIT','STOP_HIT')
                                 OR eval_24h_ts_ms IS NOT NULL) AS stop_hit_pct,
            AVG(eval_4h_pct) AS avg_4h_pct,
            AVG(mfe_pct) FILTER (WHERE last_checked_ts_ms IS NOT NULL) AS avg_mfe_pct,
            AVG(mae_pct) FILTER (WHERE last_checked_ts_ms IS NOT NULL) AS avg_mae_pct
        FROM classified WHERE decision IS NOT NULL
        GROUP BY trigger_type,decision ORDER BY trigger_type,decision
    """)]
