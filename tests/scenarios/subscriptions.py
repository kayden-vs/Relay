"""V5 routing checks. Only synchronization and sizing use the Relay database."""
import json
import os
import statistics
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import psycopg

from lab import payload, wait
from lifecycle import rejected

TOPIC = "payment.captured"


def v5(l):
    m, other = l.merchants
    project, recipient, first = l.project, m["recipient"], m["endpoint"]
    scope = project, recipient
    url = f"http://127.0.0.1:{l.ports[1]}/hook"
    key = next(p.name for p in (l.tmp/"keys"/project).iterdir()
               if p.read_bytes() == Path(other["env"]["DEMO_SIGNING_FILE"]).read_bytes())
    second = l.op("endpoint", *scope, key, url)
    path = f"/v1/recipients/{recipient}/events"
    body = payload(m)

    def read(event):
        status, view, _ = l.http("/v1/events/"+event)
        assert status == 200
        return view

    l.role("api")
    l.op("subscribe", project, other["recipient"], other["endpoint"], TOPIC)
    rejected(l, "subscribe", *scope, other["endpoint"], TOPIC)
    foreign = l.op("issue", l.op("project"))
    assert l.http(path, body, "foreign", foreign)[0] == 404
    assert l.http(f"/v1/recipients/{uuid4()}/events",body,"missing")[0] == 404
    l.op("subscribe", *scope, first, TOPIC)
    l.op("subscribe", *scope, first, TOPIC)
    l.op("subscribe", *scope, second, "payment.refunded")
    l.op("disable", *scope, first)
    status, empty, _ = l.http(path, body, "zero")
    assert status == 202 and empty["disposition"] == "no_targets" and empty["targets"] == []
    assert empty["disabled_endpoints"] == [first] and read(empty["event_id"])["counts"] == {}
    usage = json.loads(l.op("reconcile"))
    assert usage["events"] == 1 and usage["payload_bytes"] > 0 and usage["outstanding"] == 0
    l.op("enable", *scope, first)
    l.op("subscribe", *scope, second, TOPIC)
    assert l.http(path, body, "zero")[1] == empty
    assert l.submit("zero", body)[0] == 409
    profile = json.loads(l.env["RELAY_PROFILE"])
    l.role("api", RELAY_PROFILE=json.dumps(profile | dict(RecipientOutstanding=1)))
    assert l.http(path, body, "pair")[0] == 429
    assert json.loads(l.op("reconcile")) == usage
    l.role("api")
    l.demo("producer", "capture", recipient, "subscriptions", "2750", "USD", env=l.publisher)
    l.publish()
    intent, = l.export("producer", l.publisher)
    assert intent["state"] == "accepted"
    event, targets = intent["event"], intent["routing"]["targets"]
    assert len(targets) == 2 and {t["endpoint_id"] for t in targets} == {first, second}
    assert json.loads(l.op("reconcile"))["outstanding"] == 2
    assert read(event)["targets"] == targets
    old = next(t for t in targets if t["endpoint_id"]==second)
    version = l.op("edit", *scope, second, url)
    assert version != old["version_id"]
    l.op("unsubscribe", *scope, second, TOPIC)
    l.merchant(0, "fast")
    l.merchant(1, "5xx", DEMO_MERCHANT=recipient)
    l.role("worker")
    l.drain()
    assert read(event)["counts"] == {"acknowledged": 1, "exhausted": 1}
    assert read(event)["targets"] == targets
    assert l.http("/v1/deliveries/"+old["delivery_id"])[1]["state"] == "exhausted"
    accounting = other["env"] | dict(DEMO_MERCHANT=recipient)
    assert not l.export("merchant", accounting, "effects")
    l.merchant(1, "fast", DEMO_MERCHANT=recipient)
    l.op("redrive", project, old["delivery_id"], version, "repair", "accounting online")
    l.drain()
    assert read(event)["counts"] == {"acknowledged": 2, "exhausted": 1}
    assert read(event)["targets"] == targets
    for env in (m["env"],accounting):
        effect, = l.export("merchant",env,"effects")
        assert all(effect[k]==intent[k] for k in ("event","merchant","payment","amount","currency"))
    assert not l.export("merchant", other["env"], "receipts")
    projections = [m, dict(endpoint=second, env=accounting), other]
    extra = [dict(state="accepted", merchant=recipient, event=empty["event_id"], routing=empty)]
    result = l.reconcile(projections=projections, extra=extra)
    assert result["effects"]==2 and result["problems"]==[] and result["duplicate_receipts"]==3
    assert l.reconcile(True, projections, extra)["problems"]
    l.stop(l.worker)
    # Serialize both race orders at the same advisory lock used by the two transactions.
    for edit_first in (False, True):
        request_key = "race-"+str(edit_first)
        with ThreadPoolExecutor(2) as pool, psycopg.connect(l.dsns["relay"]) as db:
            db.execute("SELECT pg_advisory_xact_lock(731426)")
            def edit():
                return l.op("subscribe", *scope, second, TOPIC)
            def submit():
                return l.http(path, body, request_key)
            one = pool.submit(edit if edit_first else submit)
            wait(lambda: l.db("SELECT count(*) FROM pg_stat_activity WHERE wait_event='advisory'") == [(1,)])
            two = pool.submit(submit if edit_first else edit)
            wait(lambda: l.db("SELECT count(*) FROM pg_stat_activity WHERE wait_event='advisory'") == [(2,)])
            db.commit()
            results = one.result(),two.result()
            status, receipt, _ = results[int(edit_first)]
        assert status == 202 and len(receipt["targets"]) == 1 + edit_first
        l.op("unsubscribe", *scope, second, TOPIC)
        assert l.http(path,body,request_key)[1] == receipt
    exported = l.http("/v1/events")[1]
    assert empty in exported and intent["routing"] in exported and len(exported)==4
    print(json.dumps(dict(stage="V5", projections=2, effects=2, race_orders=2)), flush=True)
    measure(l, key, url)


def measure(l, key, url):
    recipient = l.op("recipient",l.project)
    path = f"/v1/recipients/{recipient}/events"
    body = payload(dict(recipient=recipient))
    profile = json.loads(l.env["RELAY_PROFILE"]) | dict(ProjectOutstanding=1000, ProjectEvents=500)
    l.role("api", RELAY_PROFILE=json.dumps(profile))
    endpoints, report = [], {}
    for n in (0,1,5,20,21):
        while len(endpoints)<n:
            endpoint = l.op("endpoint", l.project,recipient,key,url)
            l.op("subscribe",l.project,recipient,endpoint,TOPIC)
            endpoints.append(endpoint)
        before = json.loads(l.op("reconcile"))
        if n==21:
            status, error, _ = l.http(path,body,"too-many")
            assert status==409 and error["code"]=="fanout_limit"
            assert json.loads(l.op("reconcile"))==before
            break
        for _ in range(16):
            status,receipt,_ = l.http(path,body,str(uuid4()))
            assert status==202 and len(receipt["targets"])==n
        after = json.loads(l.op("reconcile"))
        assert after["outstanding"]-before["outstanding"]==16*n
        assert after["events"]-before["events"]==16
    records = [json.loads(row) for row in os.pread(l.api.lablog.fileno(),1<<20,0).splitlines()]
    for n in (0,1,5,20):
        times = [r["transaction_us"] for r in records if r.get("targets")==n]
        assert len(times)==16
        report[n] = dict(median_us=statistics.median(times), max_us=max(times))
    print(json.dumps(dict(stage="fanout", per_count=16, transactions=report,
                          durability=l.db("SELECT current_setting('fsync'),current_setting('synchronous_commit')"))),
          flush=True)
