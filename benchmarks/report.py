"""Validate a full study and display each run without pooling percentiles."""
import json
import sys
from collections import Counter
from pathlib import Path

STEADY = {"low": 30, "medium": 80, "high": 160}
CASES = set(STEADY) | {"step", "burst", "outage", "mixed", "two_workers", "history", "crash",
                      "fanout1", "fanout5", "fanout20"}
CASES.update(f"{group}_{mode}" for group in ("merchant", "publisher") for mode in ("pool", "capped", "fair"))


def validate(row):
    final, cutoff = row["final"], row["phases"][-1]
    assert row["postgres"]["fsync"] == row["postgres"]["synchronous_commit"] == "on"
    assert row["planned"] == row["attempted"] + row["dropped"] == sum(row["responses"].values())
    responses = Counter()
    for phase in row["phases"]:
        responses.update(phase["submissions"])
    assert responses == row["responses"]
    assert row["responses"].get("202", 0) == row["accepted"] + row["repeats"] - row["ambiguous"] + row["unresolved"]
    fanout = int(row["case"][6:]) if row["case"].startswith("fanout") else 1
    assert row["accepted"]*fanout == row["obligations"]
    for state in [*row["phases"], final]:
        assert state["incomplete"] == sum(state[k] for k in ("ready", "scheduled", "leased", "blocked"))
        assert sum(state[k] for k in ("incomplete", "exhausted", "acknowledged", "cancelled")) <= row["obligations"]
    assert row["obligations"] == sum(final[k] for k in ("incomplete", "exhausted", "acknowledged", "cancelled"))
    assert row["timings_ms"]["completed_ack"]["n"] == final["acknowledged"]
    assert row["receipts"]-row["duplicate_receipts"] >= row["effects"] >= final["acknowledged"]
    assert row["timings_ms"]["first"]["n"] <= row["obligations"]
    assert row["acceptance_ms"]["n"] == row["responses"].get("202", 0)
    if row["case"] == "crash":
        assert row["timings_ms"]["expired"] and row["duplicate_receipts"]
    if row["case"] == "history":
        assert row["cleanup"]["attempts"] and row["cleanup"]["payloads"]
    return (row["accepted"] == row["planned"] == final["acknowledged"]
            and cutoff["acknowledged"] >= .99*row["planned"]
            and cutoff["incomplete"] <= row["mid_incomplete"]+5)


def main(path):
    data = [json.loads(line) for line in path.read_text().splitlines()]
    assert len({r["commit"] for r in data}) == 1
    assert Counter((r["case"], r["repetition"]) for r in data) == Counter(
        (name, n) for name in CASES for n in (1, 2)), "expected two complete repetitions"
    passed = Counter()
    print("case              run planned accepted 429 dropped unknown intents cutoff final effects ack/s POST95 healthy95 ack95")
    for r in sorted(data, key=lambda row: (row["case"], row["repetition"])):
        if validate(r) and r["case"] in STEADY:
            passed[STEADY[r["case"]]] += 1
        timing = r["timings_ms"]
        print(f'{r["case"]:18} {r["repetition"]} {r["planned"]:8} {r["accepted"]:7} '
              f'{r["responses"].get("429",0):4} {r["dropped"]:6} {r["unresolved"]:6} '
              f'{r["obligations"]:7} {r["phases"][-1]["incomplete"]:5} {r["final"]["incomplete"]:5} '
              f'{r["effects"]:6} {r["ack_per_s"]:6} {r["acceptance_ms"].get("p95","-"):6} '
              f'{timing["healthy_first"].get("p95","-"):9} {timing["completed_ack"].get("p95","-"):7}')
    print("Highest tested single-worker rate passing both short steady runs",
          max((rate for rate, n in passed.items() if n == 2), default="none"))


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("v7-local.jsonl"))
