"""Disposable native PostgreSQL lab. All database and process faults target this cluster."""
import base64
import contextlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess as sp
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]
BIN = str(ROOT / "bin/relay-lab")
DEMO = ROOT / "demo"


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait(fn, seconds=12):
    start = time.monotonic()
    while time.monotonic() - start < seconds:
        if result := fn():
            return result
        time.sleep(.02)
    raise AssertionError(f"condition exceeded {seconds}s: {fn}")


class Lab:
    def __init__(self, tmp, cleanup):
        self.tmp, self.cleanup = Path(tmp), cleanup
        self.procs = []
        self.dbport, self.apiport, self.workerport = port(), port(), port()
        self.ports = [port(), port()]
        self.password = secrets.token_hex(32)
        passwordfile = self.tmp / "password"
        passwordfile.write_text(self.password)
        passwordfile.chmod(0o600)
        self.env = dict(os.environ, RELAY_DB_PORT=str(self.dbport), RELAY_DB_PASSWORD_FILE=str(passwordfile),
                        RELAY_SIGNING_ROOT=str(self.tmp / "keys"),
                        RELAY_FIXTURE_PEERS=",".join("127.0.0.1:" + str(p) for p in self.ports),
                        RELAY_PROFILE=json.dumps(dict(Slots=2, Attempts=3, PollMS=20, LeaseMS=950, WriteMS=250,
                                                      AttemptMS=600, DialMS=200, TLSMS=200, HeadersMS=500,
                                                      BaseMS=100, CapMS=200, ProjectOutstanding=36,
                                                      ProjectEvents=50)))
        self.url = "http://127.0.0.1:" + str(self.apiport)
        cluster = self.tmp / "cluster"
        self.run("initdb", "-D", cluster, "-U", "admin", "-A", "scram-sha-256", "--pwfile", passwordfile)
        self.run("pg_ctl", "-D", cluster, "-l", self.tmp / "postgres.log", "-o",
                 f"-p {self.dbport} -k {self.tmp} -h 127.0.0.1", "start")
        cleanup.callback(self.run, "pg_ctl", "-D", cluster, "-m", "immediate", "stop")
        cleanup.callback(self.stop_all)
        self.dsns = {}
        self.admin = self.dsn("admin", "postgres", self.password)
        with psycopg.connect(self.admin, autocommit=True) as db:
            for name in ("relay", "producer", "merchant0", "merchant1"):
                password = self.password if name == "relay" else secrets.token_hex(32)
                ident = sql.Identifier(name)
                db.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(ident, sql.Literal(password)))
                db.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(ident, ident))
                db.execute(sql.SQL("REVOKE CONNECT ON DATABASE {} FROM PUBLIC").format(ident))
                self.dsns[name] = self.dsn(name, name, password)
        self.run(BIN, "migrate")
        self.run(BIN, "migrate")
        self.project = self.op("project")
        self.token = self.op("issue", self.project)
        self.publisher = dict(DEMO_DATABASE_URL=self.dsns["producer"], DEMO_PUBLISHER_TOKEN=self.token,
                              DEMO_RELAY_URL=self.url)
        self.demo("producer", "init", env=self.publisher)
        self.merchants = []
        for i, peer in enumerate(self.ports):
            recipient, key = self.op("recipient", self.project), str(uuid4())
            keyfile = Path(self.env["RELAY_SIGNING_ROOT"]) / self.project / key
            keyfile.parent.mkdir(parents=True, exist_ok=True)
            keyfile.write_text(base64.b64encode(secrets.token_bytes(32)).decode())
            keyfile.chmod(0o600)
            url = f"http://127.0.0.1:{peer}/hook"
            endpoint = self.op("endpoint", self.project, recipient, key, url)
            trust = self.tmp / f"merchant-key-{i}"
            trust.write_bytes(keyfile.read_bytes())
            trust.chmod(0o600)
            env = dict(DEMO_DATABASE_URL=self.dsns[f"merchant{i}"], DEMO_SIGNING_FILE=str(trust),
                       DEMO_MERCHANT=recipient, DEMO_PORT=str(peer))
            self.demo("merchant", "init", env=env)
            self.merchants.append(dict(recipient=recipient, endpoint=endpoint, env=env, proc=None))
        self.api = self.worker = None

    def dsn(self, role, name, password):
        return f"postgresql://{role}:{password}@127.0.0.1:{self.dbport}/{name}?sslmode=disable"

    def run(self, *cmd, env=None):
        base = os.environ if str(cmd[0]) == sys.executable else self.env
        p = sp.run(cmd, env=base | (env or {}), capture_output=True, text=True, timeout=40)
        if p.returncode:
            raise RuntimeError(f"{Path(cmd[0]).name} {cmd[1]} failed: {p.stderr[-1800:]}")
        return p.stdout.strip()

    def op(self, *args):
        return self.run(BIN, "operator", *args)

    def demo(self, name, *args, env):
        return self.run(sys.executable, DEMO / (name + ".py"), *args, env=env)

    def start(self, cmd, env):
        log = tempfile.TemporaryFile(dir=self.tmp)
        self.cleanup.callback(log.close)
        base = os.environ if str(cmd[0]) == sys.executable else self.env
        p = sp.Popen(cmd, env=base | env, stdout=log, stderr=log)
        p.lablog = log
        self.procs.append(p)
        return p

    def stop_all(self):
        for p in self.procs:
            self.stop(p)

    def stop(self, p):
        if p and p.poll() is None:
            p.kill()
            p.wait(timeout=5)

    def role(self, name, checkpoint="", **env):
        self.stop(getattr(self, name))
        addr = "127.0.0.1:" + str(self.apiport if name == "api" else self.workerport)
        p = self.start([BIN, name], dict(RELAY_LISTEN_ADDR=addr, RELAY_CHECKPOINT=checkpoint, **env))
        setattr(self, name, p)
        wait(lambda: self.probe("http://" + addr + "/readyz"))
        return p

    def probe(self, url):
        try:
            with urlopen(url, timeout=.4) as r:
                return r.status == 200
        except OSError:
            return False

    def merchant(self, i, mode, **extra):
        m = self.merchants[i]
        self.stop(m["proc"])
        m["proc"] = self.start([sys.executable, DEMO / "merchant.py", "serve"],
                               m["env"] | dict(DEMO_MODE=mode, **extra))
        def listening():
            try:
                with socket.create_connection(("127.0.0.1", self.ports[i]), timeout=.2):
                    return True
            except OSError:
                return False
        wait(listening)

    def http(self, path, body=None, key="", token=None):
        r = Request(self.url + path, data=body, headers={"Authorization": "Bearer " + (token or self.token),
                    "Content-Type": "application/json", "Idempotency-Key": key})
        try:
            resp = urlopen(r, timeout=6)
        except HTTPError as err:
            resp = err
        with resp:
            return resp.status, json.load(resp), resp.headers

    def submit(self, key, body, i=0):
        m = self.merchants[i]
        return self.http(f"/v1/recipients/{m['recipient']}/endpoints/{m['endpoint']}/events", body, key)

    def db(self, stmt, args=(), name="relay"):
        with psycopg.connect(self.dsns[name]) as db:
            cur = db.execute(stmt, args)
            return cur.fetchall() if cur.description else None

    def capture(self, i):
        m = self.merchants[i]
        return json.loads(self.demo("producer", "capture", m["recipient"], m["endpoint"], "2500", "USD",
                                    env=self.publisher))

    def publish(self):
        self.demo("producer", "publish", env=self.publisher)

    def export(self, component, env, *args):
        result, cursor = [], []
        while True:
            page = json.loads(self.demo(component, "export", *args, *cursor, env=env))
            result.extend(page)
            if len(page) < 100:
                return result
            cursor = [page[-1]["id"]]

    def reconcile(self, corrupt=False, projections=None, extra=()):
        intent = self.export("producer", self.publisher) + list(extra)
        exports = {"intent": intent}
        for kind in ("receipts", "effects"):
            exports[kind] = [dict(r, endpoint=m["endpoint"]) for m in (projections or self.merchants)
                             for r in self.export("merchant", m["env"], kind)]
        if corrupt:
            exports["effects"].pop()
        for name, rows in exports.items():
            (self.tmp / (name + ".json")).write_text(json.dumps(rows))
        result = sp.run([sys.executable, DEMO / "reconcile.py", self.tmp],
                        env=dict(os.environ, DEMO_RELAY_URL=self.url, DEMO_PUBLISHER_TOKEN=self.token),
                        capture_output=True, text=True, timeout=20)
        assert result.returncode == int(corrupt), (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def drain(self):
        wait(lambda: self.db("SELECT count(*) FROM deliveries WHERE state IN ('leased','pending','blocked')")[0][0] == 0)


def stopped(p):
    return wait(lambda: p.poll() is None and Path(f"/proc/{p.pid}/status").read_text().split("State:")[1].lstrip().startswith("T"))


def payload(m):
    return json.dumps(dict(type="payment.captured", schema_version="1", occurred_at="2026-12-01T00:00:00Z",
                           data=dict(merchant_id=m["recipient"], payment_id=str(uuid4()), amount=1, currency="USD"))).encode()


def v1(l):
    l.role("api")
    m = l.merchants[0]
    body = payload(m)
    with ThreadPoolExecutor(12) as pool:
        results = list(pool.map(lambda _: l.submit("stable", body), range(24)))
    assert all(r[0] == 202 for r in results), results[0]
    ids = results[0][1]
    assert all(r[1] == ids for r in results) and sum(r[2]["Idempotent-Replay"] == "false" for r in results) == 1
    assert l.submit("stable", body + b" ")[0] == 409
    assert l.submit("large", body.replace(b'"USD"', b'"' + b'x'*65536 + b'"'))[0] == 413
    project2 = l.op("project")
    other = l.op("issue", project2)
    assert l.http("/v1/events/" + ids["event_id"], token=other)[0] == 404
    assert l.http("/v1/deliveries/" + ids["delivery_id"], token=other)[0] == 404
    l.op("revoke", project2, other.split(".")[0])
    assert l.http("/v1/events/" + ids["event_id"], token=other)[0] == 401
    url = f"http://127.0.0.1:{l.ports[0]}/hook"
    l.op("edit", l.project, m["recipient"], m["endpoint"], url + "2")
    assert l.submit("stable", body)[1] == ids
    for args in [("edit", l.project, m["recipient"], m["endpoint"], "http://127.0.0.1:1/hook"),
                 ("endpoint", l.project, m["recipient"], str(uuid4()), url)]:
        try:
            l.op(*args)
        except RuntimeError:
            continue
        raise AssertionError("invalid operator reference accepted")
    small = json.loads(l.env["RELAY_PROFILE"]) | {"ProjectOutstanding": 1, "ProjectEvents": 1}
    l.role("api", RELAY_PROFILE=json.dumps(small))
    assert l.submit("new", body)[0] == 429 and l.submit("stable", body)[1] == ids
    assert l.db("SELECT count(*) FROM events") == [(1,)]
    key = next((l.tmp / "keys" / l.project).glob("*"))
    key = next(k for k in key.parent.iterdir() if k.read_bytes() == Path(m["env"]["DEMO_SIGNING_FILE"]).read_bytes())
    key.rename(key.with_suffix(".saved"))
    l.merchant(0, "fast")
    l.role("worker")
    wait(lambda: l.db("SELECT state FROM deliveries") == [("blocked",)])
    time.sleep(3.3)
    assert l.db("SELECT generation FROM deliveries") == [(1,)]
    key.with_suffix(".saved").rename(key)
    l.drain()
    assert l.db("SELECT state FROM deliveries") == [("acknowledged",)]
    assert l.submit("new", body)[0] == 429
    l.op("edit", l.project, m["recipient"], m["endpoint"], url)
    l.role("api")
    l.stop(l.worker)
    assert l.submit("fence-test", payload(m))[0] == 202
    l.run(ROOT / "bin/relay-tests", "-test.run=TestPostgresFencing", env=dict(RELAY_FENCE_TEST="1"))
    l.role("worker")
    # Stable original URL survived the edit. A healthy cohort now measures complete drain.
    start = time.monotonic()
    for i in range(24):
        assert l.submit(str(i), payload(m))[0] == 202
    accepted = time.monotonic()
    l.drain()
    drained = time.monotonic()
    if tempo := os.getenv("RELAY_LAB_TEMPO"):
        entry = json.loads(os.pread(l.worker.lablog.fileno(), 1 << 20, 0).decode().splitlines()[-1])
        def linked_trace():
            try:
                with urlopen(tempo + "/api/traces/" + entry["trace_id"], timeout=2) as response:
                    data = json.load(response)
                return any(span.get("name") == "dispatch" and span.get("links")
                           for batch in data.get("batches", data.get("resourceSpans", []))
                           for scope in batch["scopeSpans"] for span in scope["spans"])
            except HTTPError as err:
                if err.code != 404:
                    raise
        wait(linked_trace)
        print("Tempo returned dispatch span with asynchronous acceptance link", flush=True)
    print(json.dumps(dict(stage="V1", events=24, bytes=len(body), acceptance_ms=round((accepted-start)*1000),
                          drain_ms=round((drained-start)*1000), backlog=0,
                          durability=l.db("SELECT current_setting('fsync'),current_setting('synchronous_commit')"))), flush=True)


def v2(l):
    l.role("api")
    l.merchant(0, "fast")
    l.merchant(1, "drop_once")
    l.role("worker")
    m = l.merchants[0]
    p = l.start([sys.executable, DEMO / "producer.py", "capture", m["recipient"], m["endpoint"], "127", "INR"],
                l.publisher | dict(DEMO_CHECKPOINT="captured"))
    stopped(p)
    l.stop(p)
    assert l.export("producer", l.publisher)[0]["state"] == "unpublished"
    p = l.start([sys.executable, DEMO / "producer.py", "publish"], l.publisher | dict(DEMO_CHECKPOINT="publisher_accepted"))
    stopped(p)
    l.stop(p)
    def published():
        l.publish()
        return all(r["state"] == "accepted" for r in l.export("producer", l.publisher))
    wait(published)
    l.capture(1)
    l.publish()
    l.drain()
    result = l.reconcile()
    assert result["effects"] == 2 and result["duplicate_receipts"] == 1
    assert l.reconcile(True)["problems"]
    l.role("api", "accepted")
    l.capture(0)
    p = l.start([sys.executable, DEMO / "producer.py", "publish"], l.publisher)
    stopped(l.api)
    l.stop(l.api)
    assert p.wait(timeout=8) == 0
    l.role("api")
    wait(published)
    l.drain()
    # The server committed, but pgx loses contact before receiving CommandComplete.
    proxyport = port()
    marker = l.tmp / "lost-commit"
    proxy = l.start([sys.executable, Path(__file__).with_name("commit_proxy.py"),
                     str(proxyport), str(l.dbport), marker], {})
    l.role("api", RELAY_DB_PORT=str(proxyport))
    l.capture(0)
    l.publish()
    assert marker.exists()
    assert any(r["state"] == "ambiguous" for r in l.export("producer", l.publisher))
    wait(published)
    l.role("api")
    l.stop(proxy)
    l.drain()
    l.role("worker", "claimed")
    l.capture(0)
    l.publish()
    stopped(l.worker)
    l.stop(l.worker)
    recovery = time.monotonic()
    l.role("worker")
    l.drain()
    lease_ms = round(1000 * (time.monotonic()-recovery))
    assert l.db("SELECT count(*) FROM observations WHERE kind='expiry'")[0][0] == 1

    # Resume the worker with the old 2xx only after another process has committed.
    l.role("worker", "observed")
    l.capture(0)
    l.publish()
    old = l.worker
    stopped(old)
    l.worker = None
    l.workerport = port()
    l.role("worker")
    l.drain()
    old.send_signal(signal.SIGCONT)
    try:
        wait(lambda: l.db("SELECT count(*) FROM observations WHERE late")[0][0] >= 1)
    except AssertionError:
        print(l.db("SELECT generation,kind,reason,late FROM attempts a JOIN observations o ON attempt=a.id ORDER BY allocated_at"))
        print(os.pread(old.lablog.fileno(),8192,0).decode())
        raise
    old.terminate()
    old.wait(timeout=3)
    def database_access(enabled):
        with psycopg.connect(l.admin, autocommit=True) as admin:
            admin.execute("ALTER DATABASE relay ALLOW_CONNECTIONS " + ("true" if enabled else "false"))
            if not enabled:
                admin.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='relay'")
    l.role("worker", "observed")
    l.capture(0)
    l.publish()
    stopped(l.worker)
    database_access(False)
    l.worker.send_signal(signal.SIGCONT)
    fault = time.monotonic()
    l.capture(0)
    l.publish()
    assert any(r["state"] == "ambiguous" for r in l.export("producer", l.publisher))
    assert not l.probe(l.url + "/readyz")
    detect_ms = round(1000*(time.monotonic()-fault))
    time.sleep(.3)
    database_access(True)
    wait(published)
    l.drain()
    for mode, expected in (("5xx","exhausted"),("429","exhausted"),("4xx","exhausted"),
                           ("redirect","exhausted"),("huge","acknowledged"),("slow","acknowledged"),
                           ("timeout","exhausted")):
        l.merchant(1, mode, DEMO_DELAY=".7" if mode=="timeout" else ".08", DEMO_REDIRECT_TO=l.url+"/livez")
        key = l.capture(1)
        l.publish()
        l.drain()
        row = next(r for r in l.export("producer", l.publisher) if r["id"] == key)
        delivery = l.http("/v1/deliveries/"+row["delivery"])[1]
        assert delivery["state"] == expected, delivery
        attempts = delivery["attempts"]
        assert len(attempts) == (3 if mode in ("5xx","429","timeout") else 1)
        if mode=="429":
            from datetime import datetime
            times=[datetime.fromisoformat(a["allocated_at"]) for a in attempts]
            assert all((b-a).total_seconds()>=2 for a,b in zip(times,times[1:]))
    l.stop(l.merchants[1]["proc"])
    l.role("worker", "observed")
    offline_key = l.capture(1)
    l.publish()
    stopped(l.worker)
    l.merchant(1, "fast")
    l.worker.send_signal(signal.SIGCONT)
    l.drain()
    offline = next(r for r in l.export("producer", l.publisher) if r["id"] == offline_key)
    assert l.http("/v1/deliveries/"+offline["delivery"])[1]["state"] == "acknowledged"
    l.merchant(0,"fast", DEMO_CHECKPOINT="merchant_committed")
    l.capture(0)
    l.publish()
    stopped(l.merchants[0]["proc"])
    l.worker.terminate()
    assert l.worker.wait(timeout=5) == 0
    l.stop(l.merchants[0]["proc"])
    l.merchant(0,"fast")
    l.role("api", OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:1")
    l.role("worker", OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:1")
    l.drain()
    for _ in range(24):
        l.capture(0)
    start = time.monotonic()
    l.publish()
    accepted = time.monotonic()
    l.drain()
    drained = time.monotonic()
    result = l.reconcile()
    assert result["states"]["exhausted"] == 5 and result["problems"] == [], (result,l.db("SELECT reason,count(*) FROM deliveries GROUP BY reason"))
    assert l.probe(l.url+"/metrics")
    print(json.dumps(dict(stage="V2", healthy_batch=24, publish_ms=round((accepted-start)*1000),
                          baseline_drain_ms=round((drained-start)*1000), lease_recovery_ms=lease_ms,
                          db_outage_detection_ms=detect_ms, reconciliation=result)), flush=True)


if __name__ == "__main__":
    from fleet import compare, v3
    from lifecycle import v4
    from subscriptions import v5
    for stage in (sys.argv[1:] or ["v1", "v2", "v3", "v4", "v5"]):
        if stage == "compare":
            for mode in ("pool", "capped", "fair"):
                for replicas in (1, 2):
                    with tempfile.TemporaryDirectory(prefix="relay-lab-") as tmp, contextlib.ExitStack() as cleanup:
                        compare(Lab(tmp, cleanup), mode, replicas)
            continue
        with tempfile.TemporaryDirectory(prefix="relay-lab-") as tmp, contextlib.ExitStack() as cleanup:
            {"v1": v1, "v2": v2, "v3": v3, "v4": v4, "v5": v5}[stage](Lab(tmp, cleanup))
