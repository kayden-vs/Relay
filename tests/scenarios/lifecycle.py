"""Operator and retention checks against an isolated migrated cluster."""
import base64
import json
import secrets
import signal
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from fleet import replica
from lab import payload, stopped, wait


def rejected(l, *args):
    try:
        l.op(*args)
    except RuntimeError as error:
        assert "ERROR:" not in str(error), error
        return
    raise AssertionError(f"unexpected operator success {args[0]}")


def v4(l):
    l.role("api")
    m, project = l.merchants[0], l.project
    scope = project, m["recipient"], m["endpoint"]
    path = "/v1/deliveries/"
    def inspect(d):
        status, record, _ = l.http(path+d)
        assert status == 200
        return record

    body = payload(m)
    ids = l.submit("original", body)[1]
    source = ids["delivery_id"]
    original = inspect(source)
    url = f"http://127.0.0.1:{l.ports[0]}/hook"
    version = l.op("edit", *scope, url)
    assert inspect(source)["version_id"] == original["version_id"] != version
    other = l.op("project")
    token = l.op("issue", other)
    rejected(l, "cancel", other, source, "foreign")
    l.op("disable", *scope)
    l.role("worker")
    wait(lambda: inspect(source)["reason"] == "disabled")
    assert inspect(source)["deadline"] == original["deadline"]
    assert l.submit("disabled", body)[0] == 409
    l.op("cancel", project, source, "replace destination")
    assert inspect(source)["state"] == "cancelled"
    l.stop(l.worker)
    l.op("enable", *scope)
    rejected(l, "redrive", other, source, version, "1", "wrong scope")
    rejected(l, "redrive", project, source, str(uuid4()), "2", "wrong version")
    args = ("redrive", project, source, version, "recover", "corrected")
    with ThreadPoolExecutor(6) as pool:
        runs = set(pool.map(lambda _: l.op(*args), range(10)))
    assert len(runs) == 1
    run = runs.pop()
    rejected(l, *args[:-1], "changed")
    rejected(l, "redrive", project, source, original["version_id"], "alternate", "busy")
    assert inspect(run)["source"] == source and inspect(run)["version_id"] == version
    assert l.submit("original", body)[1] == ids
    l.merchant(0, "fast")
    only = json.dumps(json.loads(l.env["RELAY_PROFILE"]) | {"Slots": 1, "LeaseMS": 5000})
    worker, _ = replica(l, "worker", RELAY_CHECKPOINT="claimed", RELAY_PROFILE=only)
    stopped(worker)
    rejected(l, "cancel", project, run, "leased")
    old = inspect(run)["attempts"][0]["key_id"]
    l.op("revoke-signing", project, old)
    rejected(l, "rotate", *scope, old)
    worker.send_signal(signal.SIGCONT)
    wait(lambda: inspect(run)["state"] == "blocked")
    assert not l.export("merchant", m["env"], "receipts")

    def provision():
        key = str(uuid4())
        file = l.tmp / "keys" / project / key
        file.write_bytes(base64.b64encode(secrets.token_bytes(32)))
        file.chmod(0o600)
        return file
    new = provision()
    l.merchant(0, "fast", DEMO_SIGNING_FILE=str(new))
    l.op("rotate", *scope, new.name)
    l.drain()
    assert inspect(run)["attempts"][-1]["key_id"] == new.name
    assert inspect(run)["state"] == "acknowledged" and inspect(run)["event_id"] == ids["event_id"]
    assert l.http(path+run+"?after=1")[1]["attempts"] == inspect(run)["attempts"][1:]
    assert l.http(path+run+"?after=-1")[0] == 400
    l.stop(worker)

    # A normal rotation with verification overlap and a clean, independent projection.
    fresh = provision()
    clean = m["env"] | dict(DEMO_DATABASE_URL=l.dsns["merchant1"], DEMO_SIGNING_FILE=str(new),
                            DEMO_OVERLAP_FILE=str(fresh))
    l.merchant(0, "fast", **clean)
    l.op("rotate", *scope, fresh.name)
    def compete(key):
        try:
            return l.op("redrive", project, run, version, key, "clean projection")
        except RuntimeError as error:
            assert "conflict" in str(error), error
    with ThreadPoolExecutor(6) as pool:
        race = list(pool.map(compete, map(str, range(6))))
    assert sum(bool(d) for d in race) == 1
    rebuilt = next(filter(bool, race))
    # A disable committed after claim must prevent the next authorization.
    worker, _ = replica(l, "worker", RELAY_CHECKPOINT="claimed", RELAY_PROFILE=only)
    stopped(worker)
    l.op("disable", *scope)
    worker.send_signal(signal.SIGCONT)
    wait(lambda: inspect(rebuilt)["state"] == "blocked")
    l.stop(worker)
    assert not l.export("merchant", clean, "receipts")
    l.op("enable", *scope)
    l.db("UPDATE deliveries SET due=now() WHERE id=%s", (rebuilt,))
    for i in range(4):
        assert l.submit("new"+str(i), payload(m))[0] == 202
    l.role("worker", RELAY_PROFILE=only)
    l.drain()
    l.stop(l.worker)
    assert inspect(rebuilt)["attempts"][0]["key_id"] == fresh.name
    assert inspect(rebuilt)["state"] == "acknowledged"
    assert l.db("""SELECT count(*) FROM attempts WHERE allocated_at <
                  (SELECT max(allocated_at) FROM attempts WHERE delivery=%s) AND delivery NOT IN (%s,%s)""", (rebuilt, run, rebuilt))[0][0] in (1, 2)
    assert len(l.export("merchant", m["env"], "effects")) == 1
    assert ids["event_id"] in {row["event"] for row in l.export("merchant", clean, "effects")}
    assert l.http("/v1/deliveries", token=token)[1] == []
    rows = l.http("/v1/deliveries")[1]
    assert l.http("/v1/deliveries?after="+rows[1]["delivery_id"])[1] == rows[2:]
    audit = json.loads(l.op("audit", project))
    assert len([a for a in audit if a["action"]=="redrive"]) == 2
    assert all(a["actor"] and a["project"] == project for a in audit)
    assert json.loads(l.op("audit", project, str(audit[2]["id"]))) == audit[3:]
    assert new.read_text() not in json.dumps(audit) and l.token not in json.dumps(audit)
    retention(l, ids, body)
    print(json.dumps(dict(stage="V4", same_key=10, competing_keys=6, recovery_runs=2, boundaries="passed")), flush=True)


def retention(l, ids, body):
    def seed(key, age, terminal_age=None):
        event, delivery = str(uuid4()), str(uuid4())
        l.db("""INSERT INTO events(id,project,recipient,endpoint,version,event_type,idem_key,fingerprint,traceparent,
                created_at,payload_expires) SELECT %s,project,recipient,endpoint,version,event_type,%s,fingerprint,'',
                now()-%s::interval,now()-%s::interval+interval '7 days' FROM events WHERE id=%s""",
             (event,key,age,age,ids["event_id"]))
        l.db("INSERT INTO payloads VALUES (%s,'{}')", (event,))
        l.db("""INSERT INTO deliveries(id,event,project,recipient,endpoint,version,state,terminal_at,deadline,budget,
                base_ms,cap_ms,generation) SELECT %s,id,project,recipient,endpoint,version,%s,now()-%s::interval,
                payload_expires,3,100,200,1 FROM events WHERE id=%s""",
             (delivery, "acknowledged" if terminal_age else "blocked", terminal_age,event))
        l.db("INSERT INTO attempts(id,delivery,generation) VALUES (%s,%s,1)", (uuid4(),delivery))
        return dict(event_id=event, delivery_id=delivery)
    before = seed("before","6 days 23 hours","6 days")
    past = seed("past","7 days 1 hour","7 days")
    expired = seed("expired","8 days")
    attempt = seed("detail","15 days","13 days 23 hours")
    gone = seed("gone","15 days","14 days 1 hour")
    held = seed("held","29 days 23 hours","29 days")
    old = seed("old","30 days 1 hour","30 days")
    version = l.http("/v1/deliveries/"+before["delivery_id"])[1]["version_id"]
    limited = l.op("redrive",l.project,before["delivery_id"],version,"limited","remaining")
    view = l.http("/v1/deliveries/"+limited)[1]
    assert view["deadline"] == view["payload_expires"]
    def clean(mode):
        return json.loads(l.op("cleanup",l.project,mode))
    preview = clean("preview")
    assert preview == dict(attempts=3,expire=1,payloads=5,tombstones=0),preview
    assert clean("apply")==preview
    assert clean("apply")==dict(attempts=0,expire=0,payloads=1,tombstones=1)
    for key, record in (("past",past),("expired",expired),("held",held)):
        assert l.submit(key,body)[1] == record
        assert not l.http("/v1/events/"+record["event_id"])[1]["payload_available"]
    assert l.http("/v1/events/"+before["event_id"])[1]["payload_available"]
    rejected(l,"redrive",l.project,past["delivery_id"],version,"late","expired")
    assert l.http("/v1/deliveries/"+attempt["delivery_id"])[1]["attempts"]
    assert not l.http("/v1/deliveries/"+gone["delivery_id"])[1]["attempts"]
    assert l.http("/v1/events/"+old["event_id"])[0]==404
    assert l.submit("old",body)[1]!=old

    # Even after 30 days, preserve an entire family while linked audit is young.
    family = seed("family","31 days","30 days")
    recovery = str(uuid4())
    l.db("""INSERT INTO deliveries(id,event,project,recipient,endpoint,version,state,terminal_at,deadline,budget,
            base_ms,cap_ms,origin,source,recovery_key,recovery_fingerprint)
            SELECT %s,event,project,recipient,endpoint,version,'cancelled',now()-interval '26 days',deadline,budget,
            base_ms,cap_ms,'recovery',id,'historical','test' FROM deliveries WHERE id=%s""",
         (recovery,family["delivery_id"]))
    l.db("""INSERT INTO operator_audit(project,actor,action,target,event,reason,at)
            VALUES (%s,'fixture','redrive',%s,%s,'historical',now()-interval '26 days')""",
         (l.project,recovery,family["event_id"]))
    assert clean("apply")["payloads"] == 1
    assert clean("apply")["tombstones"] == 0
    assert l.submit("family",body)[1] == family
    assert l.http("/v1/deliveries/"+recovery)[1]["source"] == family["delivery_id"]
