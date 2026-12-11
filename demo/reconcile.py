"""Compare quiescent component exports using only scoped Relay HTTP reads."""
import json
import sys
from collections import Counter
from pathlib import Path

from common import emit, relay


def check(intent, events, deliveries, receipts, effects):
    expected = {i["event"]: i for i in intent if i["state"] == "accepted"}
    problems = []
    if len(expected) != len(intent):
        problems.append("unresolved, rejected or duplicate producer identity")
    if set(events) != set(expected):
        problems.append("producer and Relay event sets differ")
    counts = Counter(r["event"] for r in receipts)
    projections = Counter(e["event"] for e in effects)
    for row in receipts + effects:
        item = expected.get(row["event"])
        if not item or item["merchant"] != row["merchant"]:
            problems.append("unexpected event or merchant")
    for row in effects:
        item = expected.get(row["event"], {})
        if any(row[key] != item.get(key) for key in ("payment", "amount", "currency")):
            problems.append("projection mismatch")
    states = Counter()
    for event, item in expected.items():
        view = events.get(event, {})
        delivery = deliveries.get(item["delivery"], {})
        state = delivery.get("state")
        states[state or "missing"] += 1
        if (view.get("deliveries") != [item["delivery"]] or view.get("recipient_id") != item["merchant"]
                or view.get("endpoint_id") != item["endpoint"] or delivery.get("event_id") != event
                or delivery.get("delivery_id") != item["delivery"] or view.get("counts") != {state: 1}):
            problems.append("delivery identity or state mismatch")
        if state not in ("acknowledged", "exhausted"):
            problems.append("work did not drain")
        if state == "acknowledged" and (projections[event] != 1 or not counts[event]):
            problems.append("acknowledged event missing receipt or effect")
        if projections[event] > min(1, counts[event]) or counts[event] > len(delivery.get("attempts", [])):
            problems.append("receipt/effect multiplicity mismatch")
    return dict(intended=len(intent), states=dict(states), receipts=sum(counts.values()), effects=len(effects),
                duplicate_receipts=sum(max(0, n-1) for n in counts.values()), problems=problems)


def reconcile(directory):
    path = Path(directory)
    intent, receipts, effects = [json.loads((path / (name + ".json")).read_text())
                                  for name in ("intent", "receipts", "effects")]
    events, deliveries = {}, {}
    after = ""
    while True:
        _, page = relay("/v1/events?after=" + after)
        for row in page:
            event, delivery = row["event_id"], row["delivery_id"]
            events[event] = relay("/v1/events/" + event)[1]
            deliveries[delivery] = relay("/v1/deliveries/" + delivery)[1]
            after = event
        if len(page) < 100:
            break
    return check(intent, events, deliveries, receipts, effects)


if __name__ == "__main__":
    result = reconcile(sys.argv[1])
    emit(result)
    sys.exit(bool(result["problems"]))
