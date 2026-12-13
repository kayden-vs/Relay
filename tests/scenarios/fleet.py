"""Fixed burst, signed loopback receiver and independent accounting."""
import base64
import hashlib
import hmac
import json
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

import psycopg

from lab import BIN, payload, port, stopped, wait


def replica(l, role, **env):
    addr = f"127.0.0.1:{port()}"
    proc = l.start([BIN, role], dict(RELAY_LISTEN_ADDR=addr, **env))
    url = "http://" + addr
    if env.get("RELAY_CHECKPOINT"):
        return proc, url
    wait(lambda: l.probe(url + "/readyz"))
    return proc, url


def v3(l):
    l.env["RELAY_PROFILE"] = json.dumps(json.loads(l.env["RELAY_PROFILE"]) | dict(
        RecipientOutstanding=4, EndpointLeases=1, RecipientLeases=2, ProjectLeases=3, LeaseMS=5000))
    l.role("api")
    _, second = replica(l, "api")
    m = l.merchants[0]
    path = f"/v1/recipients/{m['recipient']}/endpoints/{m['endpoint']}/events"
    from copy import copy
    other = copy(l)
    other.url = second
    body = payload(m)
    with ThreadPoolExecutor(8) as pool:
        responses = list(pool.map(lambda i: (l if i % 2 else other).http(path, body, str(i)), range(16)))
    assert Counter(r[0] for r in responses) == {202: 4, 429: 12}
    for i, (code, record, headers) in enumerate(responses):
        if code == 202:
            assert other.http(path, body, str(i))[1] == record
        else:
            assert headers["Retry-After"] == "5"
    for i in range(4):
        assert l.submit("more" + str(i), payload(l.merchants[1]), 1)[0] == 202
    for i in range(2):
        worker, _ = replica(l, "worker", RELAY_CHECKPOINT="claimed",
                            RELAY_PROFILE=json.dumps(json.loads(l.env["RELAY_PROFILE"]) | {"Slots": 1}))
        stopped(worker)
        l.worker = worker
    third, _ = replica(l, "worker")
    wait(lambda: l.db("SELECT grant_number FROM scheduler") == [(2,)])
    usage = json.loads(l.op("reconcile"))
    assert usage["reservations"] == 2 and not usage["over_limit_groups"] and not usage["missing_attempts"]
    l.stop(l.worker)
    l.stop(third)
    l.merchant(0, "fast")
    l.merchant(1, "fast")
    # Start both recipients on their first turn with a due unknown outcome apiece.
    l.db("UPDATE recipients SET next_class=0")
    l.db("UPDATE deliveries SET lease_until=now() WHERE state='leased'")
    l.role("worker")
    l.drain()
    assert l.db("SELECT count(*) FROM observations WHERE kind='expiry'") == [(2,)]
    assert l.db("SELECT count(*) FROM deliveries WHERE state='acknowledged'") == [(8,)]
    assert json.loads(l.op("reconcile"))["reservations"] == 0
    assert l.db("""SELECT array_agg(attempts.generation ORDER BY allocated_at)
                 FROM attempts JOIN deliveries d ON delivery=d.id JOIN events e ON event=e.id
                 GROUP BY d.recipient""") == [([1,1,1,2,1],)]*2
    # Saturate the API pool with four blocked admissions. Another merchant waits too.
    with ThreadPoolExecutor(5) as pool, psycopg.connect(l.dsns["relay"]) as db:
        db.execute("SELECT pg_advisory_xact_lock(731426)")
        waiting = [pool.submit(l.submit, "stable-"+str(i), body) for i in range(4)]
        wait(lambda: l.db("SELECT count(*) FROM pg_stat_activity WHERE wait_event='advisory'") == [(4,)])
        modest = pool.submit(l.submit, "modest", payload(l.merchants[1]), 1)
        assert not modest.done()
        db.commit()
        assert all(f.result()[0] == 202 for f in waiting + [modest])
    l.drain()
    l.stop(l.worker)
    missing_signer(l)
    group_caps(l)
    print(json.dumps(dict(stage="V3", accepted=4, rejected=12, recovered=2)), flush=True)


def missing_signer(l):
    broken, healthy = l.merchants
    signer = next(p for p in (l.tmp / "keys" / l.project).iterdir()
                  if p.read_bytes() == Path(broken["env"]["DEMO_SIGNING_FILE"]).read_bytes())
    signer.rename(signer.with_suffix(".saved"))
    for i in range(4):
        assert l.submit("broken-"+str(i), payload(broken))[0] == 202
    l.db("UPDATE deliveries SET state='blocked',reason='authority_changed' WHERE state='pending'")
    l.db("UPDATE recipients SET last_grant=0 WHERE id=%s", (broken["recipient"],))
    assert l.submit("healthy",payload(healthy),1)[0] == 202
    single = json.dumps(json.loads(l.env["RELAY_PROFILE"]) | {"Slots": 1})
    worker, _ = replica(l,"worker",RELAY_CHECKPOINT="claimed",RELAY_PROFILE=single)
    stopped(worker)
    # One unsuccessful signer check must yield the next opportunity.
    assert l.db("SELECT count(*) FROM deliveries WHERE reason='key_unavailable'") == [(1,)]
    assert l.db("SELECT recipient::text FROM reservations") == [(healthy["recipient"],)]
    l.stop(worker)
    signer.with_suffix(".saved").rename(signer)
    l.db("UPDATE deliveries SET lease_until=now() WHERE state='leased'")
    l.role("worker")
    l.drain()


def group_caps(l):
    m = l.merchants[0]
    key = next(p.name for p in (l.tmp / "keys" / l.project).iterdir()
               if p.read_bytes() == Path(m["env"]["DEMO_SIGNING_FILE"]).read_bytes())
    sibling = l.op("endpoint", l.project, m["recipient"], key, f"http://127.0.0.1:{l.ports[0]}/hook")
    for limit in ("ProjectLeases", "RecipientLeases"):
        l.stop(l.worker)
        profile = json.dumps(json.loads(l.env["RELAY_PROFILE"]) | {"Slots": 1, limit: 1})
        assert l.submit(limit, payload(m))[0] == 202
        if limit == "ProjectLeases":
            assert l.submit(limit+"-second", payload(l.merchants[1]), 1)[0] == 202
        else:
            path = f"/v1/recipients/{m['recipient']}/endpoints/{sibling}/events"
            assert l.http(path, payload(m), limit+"-second")[0] == 202
        holder, _ = replica(l, "worker", RELAY_CHECKPOINT="claimed", RELAY_PROFILE=profile)
        stopped(holder)
        contender, url = replica(l, "worker", RELAY_PROFILE=profile)

        def polled():
            with urlopen(url+"/metrics", timeout=3) as response:
                return b'relay_delivery_seconds_count{measurement="claim"}' in response.read()

        wait(polled)
        assert l.db("SELECT count(*) FROM deliveries WHERE state='pending' AND generation=0") == [(1,)]
        assert l.db("SELECT count(*) FROM reservations") == [(1,)]
        l.stop(contender)
        l.stop(holder)
        l.db("UPDATE deliveries SET lease_until=now() WHERE state='leased'")
        l.role("worker", RELAY_PROFILE=profile)
        l.drain()


class Peer(BaseHTTPRequestHandler):
    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        event = self.headers["Webhook-Id"]
        message = (event + "." + self.headers["Webhook-Timestamp"] + ".").encode() + raw
        sig = "v1," + base64.b64encode(hmac.digest(self.server.key, message, hashlib.sha256)).decode()
        assert hmac.compare_digest(sig, self.headers["Webhook-Signature"])
        assert json.loads(raw)["id"] == event
        with self.server.lock:
            self.server.received[event] += 1
        time.sleep(.060 if self.path == "/slow" else .004)
        self.send_response(204)
        self.end_headers()

    def log_message(self, *args):
        pass


def compare(l, mode, replicas):
    with ThreadingHTTPServer(("127.0.0.1", l.ports[0]), Peer) as server:
        server.key = b"test" * 8
        server.received = Counter()
        server.lock = threading.Lock()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            burst(l, server, mode, replicas)
        finally:
            server.shutdown()


def burst(l, server, mode, replicas):
    l.env["RELAY_PROFILE"] = json.dumps(json.loads(l.env["RELAY_PROFILE"]) | dict(
        ProjectOutstanding=100, ProjectEvents=100, ProjectLeases=3, RecipientLeases=2,
        EndpointLeases=1, Slots=4 // replicas, PollMS=5))
    l.role("api")
    expected = {}
    small = l.op("project")
    for group, project, counts in (("slow", l.project, [12, 12]), ("fast", l.project, [10]),
                                   ("fast2", l.project, [10]), ("modest", small, [8])):
        recipient = l.op("recipient", project)
        token = l.op("issue", project)
        key = str(uuid4())
        directory = Path(l.env["RELAY_SIGNING_ROOT"]) / project
        directory.mkdir(exist_ok=True)
        (directory / key).write_bytes(base64.b64encode(server.key))
        for count in counts:
            endpoint = l.op("endpoint", project, recipient, key, f"http://127.0.0.1:{l.ports[0]}/{group}")
            for _ in range(count):
                status, result, _ = l.http(f"/v1/recipients/{recipient}/endpoints/{endpoint}/events",
                                           payload(dict(recipient=recipient)), str(uuid4()), token)
                assert status == 202
                expected[result["event_id"]] = group
    start = time.monotonic()
    workers = [replica(l, "worker", RELAY_LAB_SCHEDULER=mode) for _ in range(replicas)]
    l.drain()
    elapsed = time.monotonic() - start
    assert server.received == Counter(expected.keys())
    rows = l.db("""SELECT event,extract(epoch FROM allocated_at-created_at)*1000 FROM deliveries
                 JOIN attempts ON delivery=deliveries.id JOIN events ON event=events.id
                 WHERE state='acknowledged' ORDER BY allocated_at""")
    assert Counter(str(r[0]) for r in rows) == server.received
    delays = sorted(float(delay) for event, delay in rows if expected[str(event)] != "slow")
    groups = [expected[str(r[0])] for r in rows]
    if mode == "fair":
        assert groups.index("modest") < 2 and max(map(groups.index, expected.values())) < 7
    metrics = Counter()
    for proc, url in workers:
        with urlopen(url + "/metrics", timeout=3) as response:
            for line in response.read().decode().splitlines():
                if line.startswith("relay_delivery_seconds_") and '{measurement="claim"}' in line:
                    metrics[line.split("{")[0]] += float(line.split()[-1])
        l.stop(proc)
    peak = l.db("""WITH points AS (
       SELECT allocated_at AS t,1 AS n FROM attempts UNION ALL SELECT at,-1 FROM observations)
       SELECT max(n) FROM (SELECT sum(n) OVER(ORDER BY t) AS n FROM points) s""")[0][0]
    print(json.dumps(dict(stage="comparison", mode=mode, replicas=replicas, events=len(rows),
                          healthy_p95_ms=round(delays[int(.95*(len(delays)-1))]),
                          oldest_wait_ms=round(max(r[1] for r in rows)), modest_position=groups.index("modest")+1,
                          events_s=round(len(rows)/elapsed, 1), peak_allocated=peak,
                          mean_claim_ms=round(1000*metrics["relay_delivery_seconds_sum"] /
                                              metrics["relay_delivery_seconds_count"], 2),
                          durability=l.db("SELECT current_setting('fsync'),current_setting('synchronous_commit')"))),
          flush=True)
