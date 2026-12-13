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
    expected_targets = {}
    for event, item in expected.items():
        view = events.get(event, {})
        if view.get("recipient_id") != item["merchant"]:
            problems.append("recipient mismatch")
        if item.get("routing"):
            routing = item["routing"]
            if any(view.get(k) != v for k, v in routing.items()):
                problems.append("routing snapshot mismatch")
            targets = routing["targets"]
        else:
            targets = [dict(endpoint_id=item["endpoint"], delivery_id=item["delivery"])]
            if view.get("endpoint_id") != item["endpoint"]:
                problems.append("explicit endpoint mismatch")
        for target in targets:
            identity = event, target["endpoint_id"]
            if identity in expected_targets:
                problems.append("duplicate target")
            expected_targets[identity] = target["delivery_id"]

    def projection(row):
        item = expected.get(row["event"], {})
        return row["event"], row.get("endpoint", item.get("endpoint"))

    counts = Counter(projection(row) for row in receipts)
    projections = Counter(projection(row) for row in effects)
    for row in receipts + effects:
        item = expected.get(row["event"])
        if not item or item["merchant"] != row["merchant"] or projection(row) not in expected_targets:
            problems.append("unexpected event, merchant or projection")
    for row in effects:
        item = expected.get(row["event"], {})
        if any(row[key] != item.get(key) for key in ("payment", "amount", "currency")):
            problems.append("projection mismatch")
    states, allocations = Counter(), Counter()
    originals = {}
    for event, view in events.items():
        observed = Counter()
        for run in view["deliveries"]:
            delivery = deliveries[run]
            target = event, delivery["endpoint_id"]
            state = delivery["state"]
            observed[state] += 1
            allocations[target] += delivery["generation"]
            if (target not in expected_targets or delivery["event_id"] != event or delivery["delivery_id"] != run
                    or len(delivery["attempts"]) != delivery["generation"]):
                problems.append("delivery identity or history mismatch")
            if delivery["source"] is None:
                originals[target] = run
            elif deliveries.get(delivery["source"], {}).get("endpoint_id") != target[1]:
                problems.append("redrive source mismatch")
            if state not in ("acknowledged", "exhausted", "cancelled"):
                problems.append("work did not drain")
            if state == "acknowledged" and (projections[target] != 1 or not counts[target]):
                problems.append("acknowledged projection missing receipt or effect")
        if view["counts"] != observed:
            problems.append("delivery state mismatch")
        states.update(observed)
    if originals != expected_targets:
        problems.append("original target mismatch")
    for target in expected_targets:
        if projections[target] > min(1, counts[target]) or counts[target] > allocations[target]:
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
            event = row["event_id"]
            events[event] = relay("/v1/events/" + event)[1]
            for run in events[event]["deliveries"]:
                url = "/v1/deliveries/" + run
                deliveries[run] = relay(url)[1]
                attempts = deliveries[run]["attempts"]
                while attempts and attempts[-1]["generation"] < deliveries[run]["generation"]:
                    more = relay(url+"?after="+str(attempts[-1]["generation"]))[1]["attempts"]
                    if not more:
                        break
                    attempts.extend(more)
            after = event
        if len(page) < 100:
            break
    return check(intent, events, deliveries, receipts, effects)


if __name__ == "__main__":
    result = reconcile(sys.argv[1])
    emit(result)
    sys.exit(bool(result["problems"]))
