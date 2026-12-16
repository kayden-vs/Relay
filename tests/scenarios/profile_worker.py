"""Profile one drain separately from the open-arrival study."""
import contextlib
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time

from lab import Lab, ROOT, wait
from study import manifest, receiver


def profile(l, directory):
    l.env["RELAY_PROFILE"] = json.dumps(dict(Slots=4, ProjectLeases=3, RecipientLeases=2,
                                             EndpointLeases=1, PollMS=10, ProjectOutstanding=240))
    key = secrets.token_bytes(32)
    rows, tokens, targets = manifest(l, "history", directory, key)
    l.db(Path(__file__).with_name("history.sql").read_text(), (l.merchants[0]["endpoint"],))
    l.role("api")
    for r in rows:
        path = f"/v1/recipients/{r['recipient']}{r['selector']}/events"
        assert l.http(path, r["body"].encode(), r["key"], tokens[r["project"]])[0] == 202
    l.db("ANALYZE")
    with receiver(l, "history", key, rows, targets) as server:
        server.epoch = time.monotonic()
        profiles = [f"-test.{name}profile={directory}/{name}" for name in ("cpu", "mem", "mutex", "block")]
        p = l.start([ROOT / "bin/relay-tests", "-test.run=^TestProfileWorker$", "-test.timeout=60s", *profiles],
                    dict(RELAY_PROFILE_WORKER="1"))
        wait(lambda: l.db("SELECT count(*) FROM deliveries WHERE terminal_at IS NULL") == [(0,)], 45)
        p.terminate()
        assert p.wait(timeout=8) == 0
        assert server.db.execute("SELECT count(*) FROM study_effects").fetchone()[0] == len(rows)
        (directory / "plan.txt").write_bytes(os.pread(p.lablog.fileno(), 1 << 20, 0))


if __name__ == "__main__":
    os.umask(0o077)
    directory = Path(sys.argv[1])
    directory.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as cleanup:
        profile(Lab(tmp, cleanup), directory)
