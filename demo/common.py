"""Process-local configuration for the synthetic payment lab."""
import json
import os
import signal
import sys
from urllib import request
from uuid import UUID

import psycopg
from psycopg.rows import dict_row


def database():
    return psycopg.connect(os.environ["DEMO_DATABASE_URL"], connect_timeout=2,
                           options="-c statement_timeout=4000", row_factory=dict_row)


def checkpoint(name):
    if os.environ.get("DEMO_CHECKPOINT") == name:
        print("checkpoint", name, file=sys.stderr, flush=True)
        os.kill(os.getpid(), signal.SIGSTOP)


def emit(value):
    print(json.dumps(value, default=str), flush=True)


def relay(path, data=None, key=None):
    headers = {"Authorization": "Bearer " + os.environ["DEMO_PUBLISHER_TOKEN"]}
    if key:
        headers.update({"Idempotency-Key": str(key), "Content-Type": "application/json"})
    req = request.Request(os.environ["DEMO_RELAY_URL"] + path, data=data, headers=headers)
    class NoRedirect(request.HTTPRedirectHandler):
        def redirect_request(self, *args):
            return None
    with request.build_opener(request.ProxyHandler({}), NoRedirect()).open(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read(1 << 20))


def cursor_id(args):
    return UUID(args[0]) if args else UUID(int=0)
