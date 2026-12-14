# Paused forward comparison

Use Python 3.12 and the same single-season assumptions as OFFLINE_REPLAY.md.
In the deployment checkout run once with a new private state directory.

```sh
.venv/bin/python -B scripts/forward_shadow.py data/sentinel.db ~/.local/state/sentinel-shadow --init
```

Install both deploy/sentinel-shadow units in the user systemd directory and
enable the timer. Disable the timer before resuming or changing the desk.
Initialization captures current settings, trades and the next unseen ID.
Each hour the service recomputes from that boundary without submitting orders.
The cap and two-hour cooldown are the primary challengers. Additional checks
use raw component points for alignment (18) and volume (18 or higher), range
quality (18 or higher), and non-saturated positive momentum (below 26).
The combined arm adds all three to the cap and cooldown.

Read latest.json in the state directory and check its asof time and unit status.
A failed refresh retains the previous report. Never commit either private file.
Only perpetual proposals are evaluated. Open positions at initialization are
held fixed in the carry and cost stress arms, even after a real exit. Empty
removes them. Realized simulated breakers latch. Samples below 25 hours old
may change. Review coverage and unresolved entries before interpreting results.
No automatic promotion or restart occurs.
