"""Compare fixed paper policies. Only writes private reports under the state directory."""
import argparse
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

if __package__:
    from .offline_replay import HOUR, replay
    from .replay_snapshot import extract
else:
    from offline_replay import HOUR, replay
    from replay_snapshot import extract

RULES = {
    "control": ((), None),
    "cap": (("one",), None),
    "cap_2h": (("one", "cd2"), None),
    "aligned_volume": ((), "aligned_volume"),
    "range": ((), "range"),
    "avoid_extreme": ((), "avoid_extreme"),
    "combined": (("one", "cd2"), "all"),
}


def passes(x, gate):
    if not gate:
        return True
    c = json.loads(x["components"] or "{}")
    checks = {
        "aligned_volume": c.get("alignment", 0) >= 18 and c.get("volume", 0) >= 18,
        "range": c.get("range_quality", 0) >= 18,
        "avoid_extreme": 0 < c.get("momentum", 0) < 26,
    }
    return all(checks.values()) if gate == "all" else checks[gate]


def compare(data):
    proposals = data["proposals"]
    crypto = [x for x in proposals if x["market_type"] == "perp"]
    out = dict(asof=data["asof"], total=len(proposals), perps=len(crypto),
               mature=sum(x["start"] + 25*HOUR <= data["asof"] for x in crypto),
               unresolved=sum(x["outcome"] == "OPEN" for x in crypto), scenarios={})
    if not crypto:
        return out
    if any(not x["outcome"] for x in crypto):
        raise ValueError("Incomplete proposal tracking")
    for name, (flags, gate) in RULES.items():
        # Preserve the same starting instant, even when the first entry fails.
        rows = [x if passes(x, gate) else dict(x, score=-1) for x in crypto]
        out["scenarios"][name] = {}
        for label, carry, cost in (("carry", True, 7), ("empty", False, 7), ("stress", True, 20)):
            result = replay(dict(data, proposals=rows), flags, paper=True, carry=carry, bps=cost)
            out["scenarios"][name][label] = {k: v for k, v in result.items() if k != "skips"}
    return out


def sample(db, state, init=False):
    anchor = state / "anchor.json"
    db.execute("PRAGMA query_only=ON")
    # Pin the cutoff to the same transaction as the rows.
    db.execute("BEGIN")
    last = db.execute("SELECT coalesce(max(id),0) FROM trade_proposals").fetchone()[0]
    base = None if init else json.loads(anchor.read_text())
    first = last+1 if init else base["first"]
    data = extract(db, first, last, paths=False)
    cfg = data["settings"]
    if cfg["execution_mode"] != "PAUSED" or cfg["venue_mirror_mode"] != "SIM_ONLY":
        raise ValueError("Forward window requires paused simulation")
    if init:
        base = dict(first=first, settings=cfg, trades=data["trades"], rules=json.loads(json.dumps(RULES)))
        with anchor.open("x") as file:
            json.dump(base, file, allow_nan=False)
    if cfg != base["settings"] or base["rules"] != json.loads(json.dumps(RULES)) or last < first-1:
        raise ValueError("Window changed")
    if [t["id"] for t in data["trades"]] != [t["id"] for t in base["trades"]]:
        raise ValueError("Unexpected new trade")
    data["trades"] = base["trades"]
    report = dict(first=first, last=last, **compare(data))
    tmp = state / "latest.tmp"
    tmp.write_text(json.dumps(report, indent=2, allow_nan=False))
    tmp.replace(state / "latest.json")
    return report


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", type=Path)
    parser.add_argument("state", type=Path)
    parser.add_argument("--init", action="store_true")
    args = parser.parse_args()
    args.state.mkdir(exist_ok=True, parents=True, mode=0o700)
    uri = args.db.resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        report = sample(conn, args.state, args.init)
        print("Shadow window", report["first"], report["last"], report["total"])
