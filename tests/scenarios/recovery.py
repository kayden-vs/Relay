"""Exercise the installed service commands with a separate, surviving payment lab."""
import base64
import contextlib
import json
import os
import secrets
import signal
import ssl
import subprocess
import tempfile
import time
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from collections import Counter
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import lab

SERVICE = str(lab.ROOT / "scripts/private")
BRIDGE = str(lab.ROOT / "bin/relay-bridge")
API = "https://127.0.0.1:8080"
WORKER = "http://127.0.0.1:8081"


def drill(l):
    proof = {}
    spans = []

    class Collector(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            assert self.path == "/v1/traces"
            spans.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(200)
            self.end_headers()

    collector = HTTPServer(("127.0.0.1", 4318), Collector)
    threading.Thread(target=collector.serve_forever, daemon=True).start()
    l.cleanup.callback(collector.server_close)
    l.cleanup.callback(collector.shutdown)
    backup = l.tmp / "vault" / "relay.gpg"
    backup.parent.mkdir()
    secret = l.tmp / "passphrase"
    secret.write_text(secrets.token_hex(32))
    home = l.tmp / "primary"
    env = dict(os.environ, RELAY_HOME=str(home), RELAY_BACKUP_KEY=str(secret), RELAY_BINARY=BRIDGE,
               RELAY_LOCAL_TRACING="1", NO_PROXY="127.0.0.1", HTTP_PROXY="http://127.0.0.1:1", HTTPS_PROXY="http://127.0.0.1:1",
               RELAY_DB_PORT=str(lab.port()))

    def run(*args, fail=False):
        p = subprocess.run([SERVICE, *args], env=env, capture_output=True, timeout=40, text=True)
        assert bool(p.returncode) == fail, (args[0], p.returncode, p.stderr[-1000:])
        return p.stdout.strip()

    def sql(query):
        return run("sql", "-Atc", query)

    def op(*args):
        return run("operator", *args)

    def request(path, data=None, key="", auth=None):
        req = Request(API + path, data=data, headers={"Authorization": "Bearer " + (auth or token),
                                                      "Idempotency-Key": key, "Content-Type": "application/json"})
        try:
            response = urlopen(req, timeout=3, context=tls)
        except HTTPError as e:
            response = e
        with response:
            return response.status, response.read()

    def start(role):
        p = l.start([SERVICE, role], env)
        def ready():
            assert p.poll() is None, os.pread(p.lablog.fileno(), 1024, 0)
            if role == "worker":
                return l.probe(WORKER + "/readyz")
            try:
                return request("/readyz")[0] == 200
            except OSError:
                return False
        lab.wait(ready)
        return p

    def terminate(p):
        start = time.monotonic()
        p.terminate()
        assert p.wait(timeout=8) == 0
        proof.setdefault("sigterm_ms", []).append(round((time.monotonic()-start)*1000))

    def signer():
        f = home / "signing" / project / str(uuid4())
        f.parent.mkdir(exist_ok=True)
        f.write_bytes(base64.b64encode(secrets.token_bytes(32)))
        trust = l.tmp / "trust"
        trust.write_bytes(f.read_bytes())
        m["env"]["DEMO_SIGNING_FILE"] = str(trust)
        return f

    def capture():
        key = l.capture(0)
        l.publish()
        body, event = l.db("SELECT body,event FROM outbox WHERE id=%s", (key,), name="producer")[0]
        assert event
        return key, bytes(body), str(event)

    def acknowledged(n):
        lab.wait(lambda: sql("SELECT count(*) FROM deliveries WHERE state='acknowledged'") == str(n), 40)

    run("init")
    try:
        run("migrate")
        run("open")
        tls = ssl.create_default_context(cafile=home / "api.crt")
        project = op("project")
        token = op("issue", project)
        recipient = op("recipient", project)
        m = l.merchants[0]
        m["env"].update(DEMO_PORT="18090", DEMO_MERCHANT=recipient)
        l.ports[0] = 18090
        old = signer()
        endpoint = op("endpoint", project, recipient, old.name, "http://127.0.0.1:18090/hook")
        m.update(recipient=recipient, endpoint=endpoint)
        path = f"/v1/recipients/{recipient}/endpoints/{endpoint}/events"
        l.publisher.update(DEMO_RELAY_URL=API, DEMO_PUBLISHER_TOKEN=token, SSL_CERT_FILE=str(home / "api.crt"))
        assert sql("SELECT has_table_privilege('relay_api','attempts','INSERT') OR "
                   "has_table_privilege('relay_worker','publisher_keys','SELECT') OR "
                   "has_schema_privilege('relay_operator','public','CREATE')") == "f"
        api = start("api")
        assert request("/v1/events", auth="wrong")[0] == 401
        assert request(path, b"x"*131073, "oversize")[0] == 413
        assert not l.probe(API + "/readyz")  # Default trust must reject the private certificate.
        l.merchant(0, "fast")
        worker = start("worker")
        first = capture()
        acknowledged(1)
        terminate(worker)
        queued = capture()
        assert sql("SELECT max(version_id) FROM goose_db_version") == "5"
        env.pop("RELAY_BINARY")
        started = time.monotonic()
        run("migrate")
        proof["migration_ms"] = round((time.monotonic()-started)*1000)
        run("migrate")
        assert sql("SELECT max(version_id) FROM goose_db_version") == "6"
        assert request("/readyz")[0] == 200
        lab.wait(lambda: "no_grants" in run("check", fail=True))
        proof["incident"] = run("check", fail=True).split()
        assert {"no_grants", "worker_unavailable", "ready_delay"} <= set(proof["incident"])
        env["RELAY_BINARY"] = BRIDGE
        worker = start("worker")
        acknowledged(2)
        terminate(api)
        terminate(worker)
        env.pop("RELAY_BINARY")
        api = start("api")
        for key, body, event in (first, queued):
            assert json.loads(request(path, body, key)[1])["event_id"] == event
        assert sql("SELECT count(*) FROM attempts WHERE eligible_at IS NULL") == "2"
        run("sql", "-c", "REVOKE INSERT ON events FROM relay_api")
        assert request("/readyz")[0] == 503
        assert request(path, queued[1], "refused")[0] == 503
        assert "acceptance_failed" in run("check", fail=True)
        run("sql", "-c", "GRANT INSERT ON events TO relay_api")
        run("stop")
        assert request("/livez")[0] == 200 and request("/readyz")[0] == 503
        run("start")
        lab.wait(lambda: request("/readyz")[0] == 200)
        l.merchant(0, "fast", DEMO_CHECKPOINT="merchant_committed")
        worker = start("worker")
        kept = capture()
        lab.stopped(m["proc"])
        assert sql("SELECT count(*) FROM reservations") == "1"
        retained_bytes = int(sql("SELECT sum(octet_length(body)) FROM payloads"))
        proof["backup"] = run("backup", backup)
        assert backup.stat().st_mode & 0o077 == 0 and kept[1] not in backup.read_bytes()
        m["proc"].send_signal(signal.SIGCONT)
        acknowledged(3)
        assert not run("check")
        run("sql", "-c", "INSERT INTO goose_db_version(version_id,is_applied) VALUES(999,true)")
        assert request("/readyz")[0] == 503 and not l.probe(WORKER+"/readyz")
        assert request(path, kept[1], "incompatible")[0] == 503
        run("sql", "-c", "DELETE FROM goose_db_version WHERE version_id=999")
        assert request("/readyz")[0] == 200 and l.probe(WORKER+"/readyz")
        parent = sql(f"SELECT traceparent FROM events WHERE id='{kept[2]}'").split("-")[1]
        def dispatch_link():
            entries = os.pread(worker.lablog.fileno(), 1 << 20, 0).splitlines()
            trace = next((json.loads(row)["trace_id"] for row in entries if b'"attempt":' in row), None)
            if not trace:
                return False
            return any(bytes.fromhex(parent) in span and bytes.fromhex(trace) in span and b"dispatch" in span
                       for span in spans)
        lab.wait(dispatch_link)
        assert all(value not in span for span in spans for value in (token.encode(), old.read_bytes(), kept[1]))
        proof["dispatch_link"] = True
        l.merchant(0, "fast", DEMO_CHECKPOINT="merchant_committed")
        lost = capture()
        lab.stopped(m["proc"])
        terminate(worker)
        l.merchant(0, "fast")
        worker = start("worker")
        acknowledged(4)
        assert sql("SELECT count(*) FROM attempts WHERE eligible_at IS NOT NULL") == "3"
        op("revoke-signing", project, old.name)
        op("revoke", project, token.split(".")[0])
        terminate(worker)
        terminate(api)
        for p in (api, worker):
            log = os.pread(p.lablog.fileno(), 1 << 20, 0)
            assert all(value not in log for value in (token.encode(), old.read_bytes(), kept[1], lost[1]))
        run("fence")
        assert sql("SELECT count(*) FROM pg_stat_activity WHERE usename IN ('relay_api','relay_worker')") == "0"
        proof["recovery_point_age_s"] = round(time.time() - datetime.fromisoformat(
            (home / "last-backup").read_text().strip()).timestamp(), 2)
    finally:
        run("stop")

    start_restore = time.monotonic()
    home = l.tmp / "replacement"
    env["RELAY_HOME"] = str(home)
    env["RELAY_DB_PORT"] = str(lab.port())
    run("init")
    try:
        broken = backup.with_suffix(".broken")
        broken.write_bytes(backup.read_bytes()[:64])
        run("restore", broken, fail=True)
        run("open", fail=True)
        assert sql("SELECT count(*) FROM pg_tables WHERE schemaname='public'") == "0"
        run("restore", backup)
        run("restore", backup, fail=True)
        proof["restored"] = json.loads(op("reconcile"))
        assert proof["restored"] == dict(events=3, outstanding=1, reservations=1, missing_attempts=0,
                                         over_limit_groups=0, payload_bytes=retained_bytes)
        assert sql("SELECT count(*) FROM pg_roles WHERE rolcanlogin AND rolname IN ('relay_api','relay_worker')") == "0"
        assert sql("SELECT count(*) FROM endpoints WHERE enabled OR signing_key IS NOT NULL") == "0"
        assert sql("SELECT count(*) FROM publisher_keys WHERE NOT revoked") == "0"
        assert sql("SELECT count(*) FROM signing_keys WHERE NOT revoked") == "0"
        assert set(sql("SELECT id FROM events").split()) == {first[2], queued[2], kept[2]}
        tls = ssl.create_default_context(cafile=home / "api.crt")
        fresh = signer()
        run("operator", "rotate", project, recipient, endpoint, old.name, fail=True)
        l.merchant(0, "fast")
        op("rotate", project, recipient, endpoint, fresh.name)
        op("enable", project, recipient, endpoint)
        revoked, token = token, op("issue", project)
        run("open")
        api = start("api")
        assert request("/v1/events", auth=revoked)[0] == 401
        assert request("/v1/events/" + lost[2])[0] == 404
        assert json.loads(request(path, kept[1], kept[0])[1])["event_id"] == kept[2]
        worker = start("worker")
        proof["service_restore_s"] = round(time.monotonic() - start_restore, 2)
        recreated = json.loads(request(path, lost[1], lost[0])[1])["event_id"]
        assert recreated != lost[2]
        acknowledged(4)
        proof["restore_through_drain_s"] = round(time.monotonic() - start_restore, 2)
        assert sql("SELECT count(*) FROM observations WHERE kind='expiry' AND reason='outcome_unknown'") == "1"
        assert not json.loads(op("reconcile"))["reservations"]
        receipts = Counter(row["event"] for row in l.export("merchant", m["env"], "receipts"))
        effects = l.export("merchant", m["env"], "effects")
        assert receipts == {first[2]: 1, queued[2]: 1, kept[2]: 2, lost[2]: 2, recreated: 1}
        assert {row["event"] for row in effects} == {first[2], queued[2], kept[2], lost[2]}
        assert {row["payment"] for row in effects} == {row["payment"] for row in l.export("producer", l.publisher)}
        assert len(effects) == 4
        assert request(path, lost[1].replace(b"2500", b"2600"), lost[0])[0] == 409
        proof.update(receipts=receipts.total(), event_ids=len(receipts), effects=len(effects), stale_reclaimed=1)
        terminate(api)
        terminate(worker)
        print(json.dumps(proof, indent=2))
    finally:
        run("stop")


if __name__ == "__main__":
    os.umask(0o077)
    lab.BIN = str(lab.ROOT / "bin/relay")
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as cleanup:
        drill(lab.Lab(tmp, cleanup))
