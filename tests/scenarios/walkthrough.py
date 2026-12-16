"""One short, disposable end-to-end demo using the ordinary Relay binary."""
import contextlib
import json
import tempfile

import lab


def demonstrate(l):
    l.role("api")
    l.merchant(0, "fast")
    l.merchant(1, "429")
    keys = [l.capture(i) for i in (0, 1)]
    l.publish()
    accepted = {r["id"]: r for r in l.export("producer", l.publisher)}
    assert all(accepted[key]["state"] == "accepted" for key in keys)
    print("Both payments committed to the outbox and Relay accepted both.", flush=True)

    def delivery(i):
        code, result, _ = l.http("/v1/deliveries/" + accepted[keys[i]]["delivery"])
        assert code == 200
        return result

    l.role("worker")
    lab.wait(lambda: delivery(0)["state"] == "acknowledged" and delivery(1)["reason"] == "retry_http")
    retry = delivery(1)
    assert retry["attempts"][0]["observations"][0]["status"] == 429
    print("Merchant A acknowledged. Merchant B returned 429 and can retry at", retry["due"], flush=True)
    l.merchant(1, "drop_once")
    print("Merchant B will commit the payment and drop its first successful response.", flush=True)
    l.drain()
    recovered = delivery(1)
    assert recovered["event_id"] == retry["event_id"]
    print("One event", recovered["event_id"], "has the following attempt outcomes.")
    for attempt in recovered["attempts"]:
        print(attempt["generation"], attempt["observations"][0]["reason"])
    result = l.reconcile()
    assert result["effects"] == 2 and result["states"] == {"acknowledged": 2}
    assert result["receipts"] == 4 and not result["problems"]
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    lab.BIN = str(lab.ROOT / "bin/relay")
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as cleanup:
        demonstrate(lab.Lab(tmp, cleanup))
