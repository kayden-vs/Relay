-- +goose Up
ALTER TABLE signing_keys ADD COLUMN revoked boolean NOT NULL DEFAULT false;

CREATE TABLE payloads (
 event uuid PRIMARY KEY REFERENCES events, body bytea NOT NULL
);
INSERT INTO payloads SELECT id,body FROM events;
CREATE TRIGGER immutable_payload BEFORE UPDATE ON payloads FOR EACH ROW EXECUTE FUNCTION reject_history_update();
ALTER TABLE events DROP COLUMN body, ADD UNIQUE(id,project,recipient);
CREATE INDEX events_retention ON events(created_at);
CREATE INDEX events_expiry ON events(payload_expires);

DROP VIEW reservations;
ALTER TABLE deliveries DROP CONSTRAINT deliveries_event_key,
 ADD COLUMN project uuid, ADD COLUMN recipient uuid, ADD COLUMN endpoint uuid, ADD COLUMN version uuid,
 ADD COLUMN terminal_at timestamptz, ADD COLUMN source uuid,
 ADD COLUMN recovery_key text, ADD COLUMN recovery_fingerprint bytea;
UPDATE deliveries d SET project=e.project,recipient=e.recipient,endpoint=e.endpoint,version=e.version,
 terminal_at=CASE WHEN state IN ('acknowledged','exhausted','cancelled') THEN statement_timestamp() END
 FROM events e WHERE e.id=d.event;
ALTER TABLE deliveries ALTER COLUMN project SET NOT NULL, ALTER COLUMN recipient SET NOT NULL,
 ALTER COLUMN endpoint SET NOT NULL, ALTER COLUMN version SET NOT NULL,
 ADD FOREIGN KEY(event,project,recipient) REFERENCES events(id,project,recipient),
 ADD FOREIGN KEY(project,recipient,endpoint,version) REFERENCES endpoint_versions,
 ADD UNIQUE(id,event,endpoint),
 ADD FOREIGN KEY(source,event,endpoint) REFERENCES deliveries(id,event,endpoint),
 ADD UNIQUE(project,recovery_key),
 ADD CHECK ((state IN ('acknowledged','exhausted','cancelled'))=(terminal_at IS NOT NULL)),
 ADD CHECK ((origin='original' AND source IS NULL AND recovery_key IS NULL AND recovery_fingerprint IS NULL)
 OR (origin='recovery' AND source IS NOT NULL AND recovery_key IS NOT NULL AND recovery_fingerprint IS NOT NULL));
CREATE UNIQUE INDEX original_target ON deliveries(event,endpoint) WHERE origin='original';
CREATE UNIQUE INDEX active_target ON deliveries(event,endpoint) WHERE terminal_at IS NULL;
CREATE INDEX delivery_event ON deliveries(event);
CREATE INDEX delivery_history ON deliveries(project,id);
CREATE INDEX delivery_retention ON deliveries(terminal_at);
CREATE VIEW reservations AS SELECT project,recipient,endpoint,id AS delivery,generation,origin
 FROM deliveries WHERE state='leased';
-- +goose StatementBegin
CREATE FUNCTION mark_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.terminal_at IS NOT NULL THEN RAISE EXCEPTION 'terminal delivery'; END IF;
 IF NEW.state IN ('acknowledged','exhausted','cancelled') THEN NEW.terminal_at=clock_timestamp(); END IF;
 RETURN NEW;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER delivery_terminal BEFORE UPDATE ON deliveries FOR EACH ROW EXECUTE FUNCTION mark_terminal();
ALTER TABLE observations DROP CONSTRAINT observations_attempt_fkey,
 ADD FOREIGN KEY(attempt) REFERENCES attempts ON DELETE CASCADE;
CREATE TABLE operator_audit (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at timestamptz NOT NULL DEFAULT clock_timestamp(),
 project uuid NOT NULL REFERENCES projects, actor text NOT NULL, action text NOT NULL,
 target uuid, related uuid, reason text NOT NULL, event uuid REFERENCES events
);
CREATE INDEX audit_history ON operator_audit(project,id);
CREATE INDEX audit_event ON operator_audit(event);
CREATE TRIGGER immutable_audit BEFORE UPDATE ON operator_audit FOR EACH ROW EXECUTE FUNCTION reject_history_update();
