"""Synthetic captures, a bounded one-pass publisher and a read-only intent export."""
import json
import os
import sys
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from uuid import UUID, uuid4

from common import checkpoint, cursor_id, database, emit, relay


def capture(merchant, endpoint, amount, currency):
    merchant, endpoint = UUID(merchant), None if endpoint == "subscriptions" else UUID(endpoint)
    amount = int(amount)
    if not 0 < amount < 2**63 or len(currency) != 3 or not currency.isascii() or not currency.isalpha():
        raise ValueError("expected positive minor units and a three-letter currency")
    payment, key = uuid4(), uuid4()
    body = json.dumps(dict(type="payment.captured", schema_version="1",
                           occurred_at=datetime.now(timezone.utc).isoformat(),
                           data=dict(payment_id=str(payment), merchant_id=str(merchant),
                                     amount=amount, currency=currency.upper()))).encode()
    with database() as db:
        db.execute("INSERT INTO payments VALUES (%s,%s,%s,%s,'captured')",
                   (payment, merchant, amount, currency.upper()))
        db.execute("INSERT INTO outbox(id,payment,endpoint,body) VALUES (%s,%s,%s,%s)",
                   (key, payment, endpoint, body))
    checkpoint("captured")
    emit(str(key))


def publish():
    # A session lock permits one bounded publisher without holding a transaction during HTTP.
    with database() as db:
        db.autocommit = True
        if not db.execute("SELECT pg_try_advisory_lock(82211) AS ok").fetchone()["ok"]:
            return
        db.execute("""UPDATE outbox SET state='review' WHERE state IN ('unpublished','ambiguous')
                      AND created_at<=now()-interval '7 days'""")
        rows = db.execute("""SELECT o.*,p.merchant FROM outbox o JOIN payments p ON p.id=o.payment
                             WHERE state IN ('unpublished','ambiguous') AND due<=now()
                             AND created_at>now()-interval '7 days' ORDER BY due,id LIMIT 32""").fetchall()
        for row in rows:
            db.execute("UPDATE outbox SET state='ambiguous',due=now()+interval '1 second' WHERE id=%s", (row["id"],))
            selector = f"/endpoints/{row['endpoint']}" if row["endpoint"] else ""
            path = f"/v1/recipients/{row['merchant']}{selector}/events"
            try:
                status, result = relay(path, bytes(row["body"]), row["id"])
                if status != 202:
                    continue
                event = UUID(result["event_id"])
                delivery = UUID(result["delivery_id"]) if row["endpoint"] else None
                routing = None if delivery else json.dumps(result)
            except HTTPError as err:
                if err.code in (400, 404, 409, 413):
                    db.execute("UPDATE outbox SET state='invalid' WHERE id=%s", (row["id"],))
                continue
            except (OSError, URLError, ValueError, KeyError):
                continue
            checkpoint("publisher_accepted")
            db.execute("UPDATE outbox SET state='accepted',event=%s,delivery=%s,routing=%s WHERE id=%s",
                       (event, delivery, routing, row["id"]))


def main(cmd, *args):
    if cmd == "capture":
        return capture(*args)
    if cmd == "publish":
        return publish()
    with database() as db:
        if cmd == "init":
            db.execute("""CREATE TABLE IF NOT EXISTS payments(id uuid PRIMARY KEY, merchant uuid NOT NULL,
                       amount bigint NOT NULL, currency text NOT NULL, payment_state text NOT NULL);
                       CREATE TABLE IF NOT EXISTS outbox(id uuid PRIMARY KEY,payment uuid UNIQUE NOT NULL REFERENCES payments,
                       endpoint uuid,body bytea NOT NULL,state text DEFAULT 'unpublished',event uuid,delivery uuid,
                       due timestamptz DEFAULT now(),created_at timestamptz DEFAULT now());
                       ALTER TABLE outbox ALTER COLUMN endpoint DROP NOT NULL;
                       ALTER TABLE outbox ADD COLUMN IF NOT EXISTS routing jsonb""")
        elif cmd == "export":
            emit(db.execute("""SELECT o.id,payment,merchant,amount,currency,endpoint,state,event,delivery,routing FROM outbox o
                            JOIN payments p ON p.id=o.payment WHERE o.id>%s ORDER BY o.id LIMIT 100""",
                            (cursor_id(args),)).fetchall())
        else:
            raise SystemExit("expected init, capture, publish or export")


if __name__ == "__main__":
    main(*sys.argv[1:])
