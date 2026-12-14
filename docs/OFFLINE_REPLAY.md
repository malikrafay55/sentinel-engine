# Private paper replay

Run from the project root with Python 3.12. Set FIRST and LAST to consecutive
proposal IDs from one pause. Use a new private directory outside every checkout.
Only the extractor opens SQLite, in read-only mode in one transaction. Neither
program imports the trading engine, connects to a service or changes settings.

```sh
umask 077
python scripts/replay_snapshot.py data/sentinel.db "$FIRST" "$LAST" > "$PRIVATE/input.json"
python scripts/offline_replay.py "$PRIVATE/input.json" > "$PRIVATE/results.json"
python -m unittest discover -s tests -p test_offline_replay.py
```

Use a single-season snapshot with a USD 10,000 starting balance, no partial fills
and no positions opened after the pause. Use the settings in effect at the
snapshot. The extractor checks the PAUSED audit trail. Keep both files private.
Results include the input SHA-256, skipped IDs and reasons, realized outcomes,
unresolved IDs, realized peak drawdown percentages and profit factor.

## Interpretation

* Ledger filters the historical entry stream. Manual and legacy trades and the
  two types of background exposure (open crypto and equity positions) remain
  fixed. Rejected entries do not create later stops. Original fills already
  include fees and funding. There are no replacement opportunities or new
  breaker decisions in this view. Drift is a retrospective fill diagnostic.
* Paused models a hypothetical fresh authorization at the start of the window.
  Existing positions reserve margin and slots throughout (negative IDs).
  Empty removes these reservations. Both start with the realized balance and
  prior stop history. Both assume fresh UTC loss budgets, a three-position
  limit, 1x leverage, a 1% risk ceiling and perpetual instruments. The model
  checks the recorded score, event and gap flags, suppression, symbol, cap,
  direction and estimated margin. It charges 7 bp per side (stress 20).
  Sampled first hits fill at the proposed levels. A 24h expiry settles when
  observed. Unresolved entries reserve capacity and never book P&L.
  UTC day and Monday week breakers use realized balances and latch on breach.
  Open P&L, exact spread, venue guards, funding, tick rounding, latency and
  intraperiod drawdowns are unavailable here. This cannot reconstruct actual
  orders or prove that a pause saved money.
* Combined applies a four-hour post-stop cooldown, one crypto position per
  direction, a two-stop rolling day lock, exclusion of longs scoring at least
  80 and staged risk reduction. Combined half halves the second position
  instead of blocking it. Loss scaling uses 75% size at 1%, 50% at 2% and a
  score floor of 85 at 2.5%. Thresholds are experimental.
* Exit diagnostics require side-specific quote gaps of at most one minute,
  including both endpoints. Changed portions pay modeled fees and exit slip
  with no funding credit or debit. Retained portions keep proportional actual
  net results. These isolated substitutions ignore released capacity. Partial
  sells half at 1R, breakeven arms at 1R, trailing gives back 0.75R after
  1.5R, decay leaves a losing position after one hour. R uses stored stop
  distance. Avoid using this on trades with modified stops.

Compare variants on identical inputs. The window used to select rules is
development data. Freeze rules before evaluating a later untouched window.
Never feed these diagnostics into live policy selection.

## Backup deployment

Update the installed user backup service timeout with the template change and
reload systemd user units. A bounded WAL read transaction keeps the source
snapshot stable while writers continue. Monitor WAL disk use during the copy.
Check the verified archive and rehearse a private restore before relying on it.
