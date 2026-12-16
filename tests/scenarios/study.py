"""Open-loop V7 study. All servers, databases and generated credentials are local."""
import argparse
import base64
import contextlib
import hashlib
import hmac
import json
import math
import os
import platform
import random
import secrets
import subprocess
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import urlopen
from uuid import UUID, uuid4

import psycopg

from fleet import replica
from lab import Lab, ROOT, wait

SEED = 716
CASES = {"low": [(30, 18)], "medium": [(80, 18)], "high": [(160, 18)],
         "step": [(20, 4), (100, 4), (260, 4)], "burst": [(240, 2), (20, 9)],
         "outage": [(35, 8)], "mixed": [(40, 7)], "two_workers": [(80, 18)],
         "history": [(30, 8)], "crash": [(35, 7)]}
for size in (1, 5, 20):
    CASES[f"fanout{size}"] = [(3, 5)]
for noise in ("merchant", "publisher"):
    for scheduler in ("pool", "capped", "fair"):
        CASES[f"{noise}_{scheduler}"] = [(110, 5)]


def percentiles(values):
    v = sorted(float(x) for x in values)
    return dict(n=len(v)) | ({f"p{p}": round(v[math.ceil(p*len(v)/100)-1], 2)
                               for p in (50, 95, 99)} if v else {})


def manifest(l, case, directory, signing):
    noisy = case.startswith(("merchant", "publisher"))
    fanout = int(case[6:]) if case.startswith("fanout") else 0
    groups = ["a", "b", "c", "d"]
    if case.startswith("merchant"):
        groups = ["slow", "a", "b"]
    if case.startswith("publisher"):
        groups = ["slow1", "slow2", "slow3", "modest"]
    if fanout:
        groups = ["a"]
    main = l.op("project")
    tokens, targets = {}, {}
    for group in groups:
        project = l.op("project") if group == "modest" else main
        if project not in tokens:
            tokens[project] = l.op("issue", project)
        recipient, key = l.op("recipient", project), str(uuid4())
        root = Path(l.env["RELAY_SIGNING_ROOT"]) / project
        root.mkdir(exist_ok=True)
        (root / key).write_bytes(base64.b64encode(signing))
        endpoints = []
        for n in range(fanout or (2 if group.startswith("slow") else 1)):
            endpoint = l.op("endpoint", project, recipient, key, f"http://127.0.0.1:{l.ports[0]}/{group}/{n}")
            endpoints.append(endpoint)
            if fanout:
                l.op("subscribe", project, recipient, endpoint, "payment.captured")
        targets[group] = dict(project=project, recipient=recipient, endpoints=endpoints)

    rng = random.Random(SEED)
    path = directory / "source.jsonl"
    offset = index = 0
    with path.open("x") as stream:
        for phase, (rate, seconds) in enumerate(CASES[case]):
            for i in range(seconds*rate):
                group = groups[index % len(groups)]
                if noisy:
                    if index % 5 == 4:
                        group = "modest" if "modest" in groups else ("a" if index % 10 == 4 else "b")
                    else:
                        group = "slow" if "slow" in groups else f"slow{index % 3 + 1}"
                target = targets[group]
                endpoints = target["endpoints"]
                padding = rng.choice([0, 4096, 61440]) if case == "mixed" else 0
                key = str(UUID(int=rng.getrandbits(128)))
                body = dict(type="payment.captured", occurred_at="2026-12-01T00:00:00Z", schema_version="1",
                            data=dict(payment_id=key, merchant_id=target["recipient"], amount=index+1,
                                      currency="USD", pad="x"*padding))
                row = dict(key=key, group=group, phase=phase, at=offset+i/rate, padding=padding,
                           selector="" if fanout else f"/endpoints/{endpoints[index % len(endpoints)]}",
                           **target, body=json.dumps(body, separators=(",", ":")))
                print(json.dumps(row), file=stream)
                index += 1
            offset += seconds
        stream.flush()
        os.fsync(stream.fileno())
    return [json.loads(line) for line in path.read_text().splitlines()], tokens, targets


class Receiver(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        server = self.server
        group, index = self.path.strip("/").split("/")
        projection = server.targets[group]["endpoints"][int(index)]
        event, stamp = self.headers["Webhook-Id"], self.headers["Webhook-Timestamp"]
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        mac = hmac.digest(server.key, f"{event}.{stamp}.".encode() + raw, hashlib.sha256)
        assert hmac.compare_digest("v1,"+base64.b64encode(mac).decode(), self.headers["Webhook-Signature"])
        body = json.loads(raw)
        assert body.pop("id") == event and abs(time.time()-int(stamp)) <= 300
        payment = body["data"]["payment_id"]
        assert body == server.expected[payment]
        elapsed = time.monotonic()-server.epoch
        ok = server.case != "outage" or elapsed >= 2
        time.sleep(.060 if group.startswith("slow") else .004)
        started = time.monotonic()
        with server.lock, server.db.transaction():
            server.db.execute("INSERT INTO study_receipts VALUES (%s,%s,%s,%s)", (event, projection, payment, ok))
            if ok:
                server.db.execute("INSERT INTO study_effects VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                                  (event, projection, payment))
        server.writes.append(1000*(time.monotonic()-started))
        if server.case == "crash" and elapsed >= 1 and not server.release.is_set():
            server.committed.set()
            server.release.wait(3)
        self.send_response(204 if ok else 503)
        self.end_headers()


@contextlib.contextmanager
def receiver(l, case, key, rows, targets):
    with ThreadingHTTPServer(("127.0.0.1", l.ports[0]), Receiver) as s, psycopg.connect(
            l.dsns["merchant0"], autocommit=True) as db:
        db.execute("""CREATE TABLE study_receipts(event uuid, projection uuid, payment uuid, ok boolean);
                      CREATE TABLE study_effects(event uuid, projection uuid, payment uuid,
                      PRIMARY KEY(event,projection), UNIQUE(projection,payment))""")
        s.targets, s.key, s.db, s.lock, s.case = targets, key, db, threading.Lock(), case
        s.expected = {r["key"]: json.loads(r["body"]) for r in rows}
        s.committed, s.release, s.writes = threading.Event(), threading.Event(), []
        thread = threading.Thread(target=s.serve_forever, args=(.05,))
        thread.start()
        try:
            yield s
        finally:
            s.shutdown()
            thread.join()


def schedule(l, rows, tokens, epoch):
    slots = threading.BoundedSemaphore(32)

    def post(r):
        try:
            start = time.monotonic()
            r["lag_ms"] = (start-epoch-r["at"])*1000
            if r["lag_ms"] > 100:
                return
            path = f"/v1/recipients/{r['recipient']}{r['selector']}/events"
            try:
                code, result, headers = l.http(path, r["body"].encode(), r["key"], tokens[r["project"]])
                r.update(status=code, replay=headers.get("Idempotent-Replay") == "true", result=result)
            except (OSError, ValueError):
                r.update(status=0)
            r["latency"] = 1000*(time.monotonic()-start)
        finally:
            slots.release()

    with ThreadPoolExecutor(max_workers=32) as pool:
        futures = []
        for row in rows:
            time.sleep(max(0, epoch+row["at"]-time.monotonic()))
            if slots.acquire(blocking=False):
                futures.append(pool.submit(post, row))
        for future in futures:
            future.result()


def export(l, token, name):
    after = ""
    while True:
        status, page, _ = l.http(f"/v1/{name}?after={after}", token=token)
        assert status == 200
        if not page:
            return
        yield from page
        after = page[-1]["event_id" if name == "events" else "delivery_id"]


def reconcile(l, rows, tokens, db):
    receipts, deliveries, expected, projects = {}, {}, {}, {}
    for project, token in tokens.items():
        for row in export(l, token, "events"):
            eid = row["event_id"]
            assert eid not in receipts
            receipts[eid], projects[eid] = row, project
        for row in export(l, token, "deliveries"):
            did = row["delivery_id"]
            assert did not in deliveries and projects[row["event_id"]] == project
            deliveries[did] = row
    accepted, uncertain = {}, []
    for r in rows:
        status = r.get("status")
        if status == 202:
            result = r["result"]
        elif status is not None and (status == 0 or status >= 500):
            # Resolve a lost response without introducing new work after the cutoff.
            match = db.execute("SELECT id FROM events WHERE project=%s AND idem_key=%s",
                               (r["project"], r["key"])).fetchone()
            if not match:
                uncertain.append(r["key"])
                continue
            result = receipts[str(match[0])]
        else:
            continue
        event = result["event_id"]
        assert receipts[event] == result and projects[event] == r["project"] and event not in accepted
        accepted[event] = r
        if r["selector"]:
            selected = [(r["selector"].split("/")[-1], result["delivery_id"])]
        else:
            selected = [(t["endpoint_id"], t["delivery_id"]) for t in result["targets"]]
            assert sorted(t[0] for t in selected) == sorted(r["endpoints"])
        for endpoint, did in selected:
            d = deliveries[did]
            assert (d["event_id"], d["recipient_id"], d["endpoint_id"]) == (event, r["recipient"], endpoint)
            expected[event, endpoint, r["key"]] = did
    assert set(accepted) == set(receipts) and set(expected.values()) == set(deliveries)
    observed = Counter((str(e), str(p), str(k)) for e, p, k in l.db(
        "SELECT event,projection,payment FROM study_receipts", name="merchant0"))
    effects = {(str(e), str(p), str(k)) for e, p, k in l.db("SELECT * FROM study_effects", name="merchant0")}
    assert observed.keys() <= expected.keys() and effects <= observed.keys()
    for target, did in expected.items():
        if deliveries[did]["state"] == "acknowledged":
            assert target in effects
    return accepted, dict(receipts=observed.total(), duplicate_receipts=observed.total()-len(observed),
                          effects=len(effects), unresolved=len(uncertain), obligations=len(deliveries))


def snapshot(db, dormant):
    counts = dict.fromkeys(("ready", "scheduled", "leased", "blocked", "acknowledged", "exhausted", "cancelled"), 0)
    counts["oldest_ready_ms"] = 0
    for state, count, age in db.execute("""SELECT CASE WHEN state='pending' THEN
        CASE WHEN due<=now() THEN 'ready' ELSE 'scheduled' END ELSE state END AS class,
        count(*),extract(epoch FROM now()-min(due))*1000 FROM deliveries WHERE project<>%s GROUP BY class""",
                                        (dormant,)):
        counts[state] = count
        if state == "ready":
            counts["oldest_ready_ms"] = round(age)
    counts["incomplete"] = sum(counts[c] for c in ("ready", "scheduled", "leased", "blocked"))
    return counts


def resources(db, procs, previous, stats):
    sessions = db.execute("""SELECT pid,wait_event_type FROM pg_stat_activity
        WHERE datname IN ('merchant0','relay') AND pid<>pg_backend_pid()""").fetchall()
    stats["lock_wait_samples"] += sum(wait == "Lock" for _, wait in sessions)
    stats["db_session_samples"] += len(sessions)
    stats["db_max_sessions"] = max(stats["db_max_sessions"], len(sessions))
    for label, pids in (("go", [p.pid for p in procs]), ("harness", [os.getpid()]),
                        ("db", [pid for pid, _ in sessions])):
        rss = 0
        for pid in pids:
            try:
                fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[-1].split()
            except FileNotFoundError:
                continue
            ticks = int(fields[11])+int(fields[12])
            stats[label+"_cpu_ms"] += round((ticks-previous.get(pid, ticks))*1000/os.sysconf("SC_CLK_TCK"))
            previous[pid] = ticks
            rss += int(fields[21])*os.sysconf("SC_PAGE_SIZE")
        stats[label+"_peak_rss_mib"] = max(stats[label+"_peak_rss_mib"], round(rss/1048576, 1))


def scrape(url):
    with urlopen(url+"/metrics", timeout=3) as response:
        return {line.split()[0]: float(line.split()[1]) for line in response.read().decode().splitlines()
                if line.startswith("relay_")}


def timings(db, accepted, dormant):
    first, healthy, eligibility, attempts, acks = [], [], [], [], []
    expired = 0
    for event, generation, initial, delay, duration, ack, expiry in db.execute("""
        SELECT d.event,a.generation,extract(epoch FROM a.allocated_at-e.created_at)*1000,
          extract(epoch FROM a.allocated_at-a.eligible_at)*1000,extract(epoch FROM o.at-a.allocated_at)*1000,
          CASE WHEN d.state='acknowledged' AND d.generation=a.generation
               THEN extract(epoch FROM d.terminal_at-e.created_at)*1000 END,
          EXISTS(SELECT FROM observations WHERE attempt=a.id AND kind='expiry')
        FROM attempts a JOIN deliveries d ON d.id=a.delivery JOIN events e ON e.id=d.event
        LEFT JOIN observations o ON o.attempt=a.id AND o.kind='result'
        WHERE d.project<>%s""", (dormant,)):
        expired += expiry
        if generation == 1:
            first.append(initial)
            if not accepted[str(event)]["group"].startswith("slow"):
                healthy.append(initial)
        eligibility.append(delay)
        if duration is not None:
            attempts.append(duration)
        if ack is not None:
            acks.append(ack)
    return dict(expired=expired, retries=len(eligibility)-len(first), first=percentiles(first),
                healthy_first=percentiles(healthy), eligible=percentiles(eligibility),
                attempt=percentiles(attempts), completed_ack=percentiles(acks))


def drive(l, db, case, rows, tokens, server, workers, new_worker, directory):
    samples, stats, previous, cleanup = [], Counter(), {}, Counter()
    epoch = server.epoch = time.monotonic()+.15
    duration = sum(seconds for rate, seconds in CASES[case])
    limits = []
    for _, seconds in CASES[case]:
        limits.append((limits[-1] if limits else 0) + seconds)
    phases = []
    start_size, start_wal = db.execute("SELECT pg_database_size('relay'),pg_current_wal_lsn()").fetchone()
    with ThreadPoolExecutor(max_workers=1) as executor:
        submissions = executor.submit(schedule, l, rows, tokens, epoch)
        tick = 0
        while True:
            time.sleep(max(0, epoch+tick*.25-time.monotonic()))
            elapsed = time.monotonic()-epoch
            if server.committed.is_set() and not server.release.is_set():
                l.stop(workers.pop()[0])
                server.release.set()
                workers.append(new_worker())
            counts = snapshot(db, l.project)
            samples.append(dict(t=round(elapsed, 3), **counts))
            if len(phases) < len(limits) and elapsed >= limits[len(phases)]:
                phases.append(samples[-1])
            resources(db, [l.api]+[p for p, _ in workers], previous, stats)
            if tick % 4 == 0:
                for url in [l.url]+[url for _, url in workers]:
                    stats["peak_goroutines_per_process"] = max(stats["peak_goroutines_per_process"],
                                                               scrape(url)["relay_goroutines"])
                if case == "history" and elapsed < duration:
                    cleanup.update(json.loads(l.op("cleanup", l.project, "apply")))
            if elapsed >= duration and submissions.done():
                submissions.result()
                if not counts["incomplete"] or elapsed > duration+45:
                    break
            tick += 1
    with (directory/"queue.json").open("w") as out:
        json.dump(samples, out)
    elapsed = time.monotonic()-epoch
    end_size, wal = db.execute("SELECT pg_database_size('relay'),pg_wal_lsn_diff(pg_current_wal_lsn(),%s)",
                               (start_wal,)).fetchone()
    stats.update(dict(storage_delta_bytes=end_size-start_size, cluster_wal_bytes=int(wal)))
    total = Counter()
    for p, url in workers:
        total.update(scrape(url))
        l.stop(p)
    claim_n = total['relay_delivery_seconds_count{measurement="claim"}']
    stats["mean_claim_ms"] = round(1000*total['relay_delivery_seconds_sum{measurement="claim"}']/claim_n, 2)
    stats["pool_waits"] = int(total["relay_db_pool_waits_total"])
    stats["claim_samples"] = int(claim_n)
    for i, sample in enumerate(phases):
        sample["submissions"] = dict(Counter(r.get("status", "dropped") for r in rows if r["phase"] == i))
    summary = dict(phases=phases, final=snapshot(db, l.project), duration_s=duration, elapsed_s=round(elapsed, 3),
                   mid_incomplete=samples[len([s for s in samples if s["t"] < duration/2])]["incomplete"],
                   peak_ready_age_ms=max(s["oldest_ready_ms"] for s in samples),
                   peak_outstanding=max(s["incomplete"] for s in samples),
                   mean_leased=round(sum(s["leased"] for s in samples)/len(samples), 2),
                   ack_per_s=round(counts["acknowledged"]/elapsed, 2), resources=dict(stats), cleanup=dict(cleanup))
    if case in ("burst", "outage"):
        summary["return_to_four_s"] = next((round(s["t"]-2, 3) for s in samples
                                             if s["t"] >= 2 and s["incomplete"] <= 4), None)
    return summary


def run(l, case, directory):
    replicas = 2 if case == "two_workers" else 1
    mode = case.split("_")[-1] if case.startswith(("merchant_", "publisher_")) else "fair"
    profile = dict(Slots=4//replicas, ProjectLeases=3, RecipientLeases=2, EndpointLeases=1,
                   ProjectOutstanding=240, RecipientOutstanding=100, InstanceOutstanding=320,
                   AttemptMS=1500, HeadersMS=1200, TLSMS=500, DialMS=500, WriteMS=1000, LeaseMS=3500,
                   BaseMS=300, CapMS=1000, PollMS=10)
    l.env["RELAY_PROFILE"] = json.dumps(profile)
    key = secrets.token_bytes(32)
    rows, tokens, targets = manifest(l, case, directory, key)
    with receiver(l, case, key, rows, targets) as server, psycopg.connect(l.dsns["relay"], autocommit=True) as db:
        if case == "history":
            db.execute(Path(__file__).with_name("history.sql").read_text(), (l.merchants[0]["endpoint"],))
            db.execute("VACUUM ANALYZE")
        settings = dict(db.execute("""SELECT name,setting FROM pg_settings WHERE name IN ('fsync',
            'synchronous_commit','max_connections','autovacuum','shared_buffers','server_version',
            'checkpoint_timeout','full_page_writes','work_mem')""").fetchall())
        assert settings["fsync"] == settings["synchronous_commit"] == "on"
        l.role("api")

        def new_worker():
            return replica(l, "worker", RELAY_LAB_SCHEDULER=mode)

        workers = [new_worker() for _ in range(replicas)]
        summary = drive(l, db, case, rows, tokens, server, workers, new_worker, directory)
        with (directory/"outcomes.jsonl").open("w") as stream:
            for r in rows:
                print(json.dumps({k: v for k, v in r.items() if k != "body"}), file=stream)
        accepted, checked = reconcile(l, rows, tokens, db)
        timing = timings(db, accepted, l.project)
        if case == "crash":
            assert timing["expired"] and checked["duplicate_receipts"]
        codes = Counter(str(r.get("status", "dropped")) for r in rows)
        result = dict(case=case, seed=SEED, mode=mode, replicas=replicas, profile=profile, postgres=settings,
                      schema=db.execute("SELECT max(version_id) FROM goose_db_version").fetchone()[0],
                      planned=len(rows), attempted=len(rows)-codes["dropped"], responses=dict(codes),
                      accepted=len(accepted), dropped=codes["dropped"],
                      input_bytes=percentiles(len(r["body"].encode()) for r in rows),
                      repeats=sum(bool(r.get("replay")) for r in rows),
                      ambiguous=sum(n for code, n in codes.items() if code == "0" or code.startswith("5")),
                      generator_lag_ms=percentiles(r["lag_ms"] for r in rows if "lag_ms" in r),
                      acceptance_ms=percentiles(r["latency"] for r in rows if r.get("status") == 202),
                      receiver_write_ms=percentiles(server.writes), timings_ms=timing, **checked, **summary)
        result["padding"] = {str(pad): percentiles(r["latency"] for r in rows if r["padding"] == pad
                             and r.get("status") == 202) for pad in sorted({r["padding"] for r in rows})}
        result["healthy_planned"] = sum(not r["group"].startswith("slow") for r in rows)
        result["healthy_accepted"] = sum(not r["group"].startswith("slow") for r in accepted.values())
        if case == "history":
            result["maintenance"] = db.execute("""SELECT relname,n_live_tup,n_dead_tup,vacuum_count,
                autovacuum_count FROM pg_stat_user_tables WHERE relname IN ('events','attempts','deliveries',
                'payloads') ORDER BY relname""").fetchall()
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeat", type=int, default=2)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("cases", nargs="*")
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=False)
    meta = dict(commit=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                go=subprocess.check_output(["go", "version"], text=True).strip(),
                python=platform.python_version(), psycopg=psycopg.__version__, kernel=platform.release(),
                cpus=len(os.sched_getaffinity(0)), date=time.strftime("%Y-%m-%d"), repetitions=args.repeat)
    for n in range(args.repeat):
        for case in args.cases or CASES:
            directory = args.output/f"{case}-{n+1}"
            directory.mkdir()
            with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as cleanup:
                result = run(Lab(tmp, cleanup), case, directory)
            record = json.dumps(dict(**meta, repetition=n+1, **result), separators=(",", ":"))
            with (args.output/"results.jsonl").open("a") as stream:
                print(record, file=stream)
            print(case, n+1, result["responses"], "ack/s", result["ack_per_s"], "cutoff",
                  result["phases"][-1]["incomplete"], "final", result["final"]["incomplete"], flush=True)


if __name__ == "__main__":
    main()
