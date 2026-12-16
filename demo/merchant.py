"""Loopback-only merchant fixture. Fault controls belong to the process owner."""
import base64
import hashlib
import hmac
import json
import os
import sys
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from uuid import UUID, uuid4

from common import checkpoint, cursor_id, database, emit


class Merchant(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(12)

    def empty(self, status, retry=None):
        self.send_response(status)
        if retry:
            self.send_header("Retry-After", retry)
        self.end_headers()

    def do_POST(self):
        if self.path != "/hook":
            return self.empty(404)
        try:
            length = int(self.headers["Content-Length"])
            if not 0 < length <= 65536:
                return self.empty(413)
            raw = self.rfile.read(length)
            event = str(UUID(self.headers["Webhook-Id"]))
            stamp = self.headers["Webhook-Timestamp"]
            if abs(time.time() - int(stamp)) > 300:
                return self.empty(401)
            message = event.encode() + b"." + stamp.encode() + b"." + raw
            def valid(key):
                mac = hmac.digest(key, message, hashlib.sha256)
                return hmac.compare_digest("v1," + base64.b64encode(mac).decode(), self.headers["Webhook-Signature"])
            if not any(valid(key) for key in self.server.keys):
                return self.empty(401)
            body = json.loads(raw)
            data = body["data"]
            merchant = self.server.merchant
            payment = UUID(data["payment_id"])
            if (body["id"] != event or body["type"] != "payment.captured" or body["schema_version"] != "1"
                    or datetime.fromisoformat(body["occurred_at"]).tzinfo is None
                    or data["merchant_id"] != merchant or type(data["amount"]) is not int
                    or not 0 < data["amount"] < 2**63 or len(data["currency"]) != 3
                    or not data["currency"].isascii() or not data["currency"].isalpha()):
                return self.empty(400)
        except (KeyError, TypeError, ValueError):
            return self.empty(400)
        mode = os.environ.get("DEMO_MODE", "fast")
        with database() as db:
            db.execute("INSERT INTO receipts VALUES (%s,%s,%s,now())", (uuid4(), merchant, event))
            if mode not in ("5xx", "429", "4xx", "redirect"):
                inserted = db.execute("""INSERT INTO effects VALUES (%s,%s,%s,%s,%s,now())
                                      ON CONFLICT DO NOTHING RETURNING event""",
                                      (merchant, event, payment, data["amount"], data["currency"])).fetchone()
                if not inserted:
                    match = db.execute("""SELECT payment,amount,currency FROM effects
                                         WHERE merchant=%s AND (event=%s OR payment=%s)""",
                                       (merchant, event, payment)).fetchall()
                    if len(match) != 1 or match[0] != dict(payment=payment, amount=data["amount"], currency=data["currency"]):
                        return self.empty(409)
        checkpoint("merchant_committed")
        if mode == "drop_once" and inserted:
            return
        if mode in ("slow", "timeout"):
            time.sleep(float(os.environ.get("DEMO_DELAY", "0.1" if mode == "slow" else "11")))
        if mode == "huge":
            self.send_response(200)
            self.send_header("Content-Length", str(1 << 30))
            self.end_headers()
            self.wfile.flush()
            time.sleep(1)
            return
        if mode == "redirect":
            self.send_response(307)
            self.send_header("Location", os.environ["DEMO_REDIRECT_TO"])
            self.end_headers()
            return
        self.empty({"5xx": 503, "429": 429, "4xx": 422}.get(mode, 204), "2" if mode == "429" else None)


def main(cmd, *args):
    if cmd == "serve":
        with HTTPServer(("127.0.0.1", int(os.environ["DEMO_PORT"])), Merchant) as server:
            server.merchant = str(UUID(os.environ["DEMO_MERCHANT"]))
            server.keys = []
            for name in ("DEMO_SIGNING_FILE", "DEMO_OVERLAP_FILE"):
                if name == "DEMO_OVERLAP_FILE" and not os.getenv(name):
                    continue
                raw = Path(os.environ[name]).read_text().strip().removeprefix("whsec_")
                key = base64.b64decode(raw, validate=True)
                if len(key) < 32:
                    raise ValueError("invalid signing key")
                server.keys.append(key)
            server.serve_forever()
    with database() as db:
        if cmd == "init":
            db.execute("""CREATE TABLE IF NOT EXISTS receipts(id uuid PRIMARY KEY,merchant uuid NOT NULL,event uuid NOT NULL,at timestamptz NOT NULL);
                          CREATE TABLE IF NOT EXISTS effects(merchant uuid NOT NULL,event uuid NOT NULL,payment uuid NOT NULL,
                          amount bigint NOT NULL,currency text NOT NULL,first_seen timestamptz NOT NULL,PRIMARY KEY(merchant,event));
                          CREATE UNIQUE INDEX IF NOT EXISTS captured_payment ON effects(merchant,payment)""")
        elif cmd == "export":
            merchant = UUID(os.environ["DEMO_MERCHANT"])
            if args[0] == "receipts":
                query = "SELECT id,event,merchant FROM receipts WHERE merchant=%s AND id>%s ORDER BY id LIMIT 100"
            elif args[0] == "effects":
                query = "SELECT event AS id,event,merchant,payment,amount,currency FROM effects WHERE merchant=%s AND event>%s ORDER BY event LIMIT 100"
            else:
                raise SystemExit("expected receipts or effects")
            emit(db.execute(query, (merchant, cursor_id(args[1:]))).fetchall())
        else:
            raise SystemExit("expected init, serve or export")


if __name__ == "__main__":
    main(*sys.argv[1:])
