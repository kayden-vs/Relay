"""V1 raw signed receiver. Configure only through loopback process startup."""
import base64
import hashlib
import hmac
import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.connection.settimeout(10)
        try:
            length = int(self.headers["Content-Length"])
            if not 0 < length <= 65536:
                return self.send_error(413)
            raw = self.rfile.read(length)
            stamp = self.headers["Webhook-Timestamp"]
            msg = self.headers["Webhook-Id"].encode() + b"." + stamp.encode() + b"." + raw
            sig = "v1," + base64.b64encode(hmac.digest(self.server.key, msg, hashlib.sha256)).decode()
            if abs(time.time()-int(stamp)) > 300 or not hmac.compare_digest(sig, self.headers["Webhook-Signature"]):
                return self.send_error(401)
        except (TypeError, ValueError, AttributeError):
            return self.send_error(400)
        time.sleep(float(os.getenv("FIXTURE_DELAY", "0")))
        if not os.getenv("FIXTURE_DROP"):
            self.send_response(int(os.getenv("FIXTURE_STATUS", "204")))
            self.end_headers()


if __name__ == "__main__":
    with HTTPServer(("127.0.0.1", int(os.getenv("DEMO_PORT", "18090"))), Fixture) as server:
        server.key = base64.b64decode(Path(os.environ["DEMO_SIGNING_FILE"]).read_text().strip().removeprefix("whsec_"), validate=True)
        server.serve_forever()
