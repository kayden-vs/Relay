-- +goose Up
CREATE TABLE publisher_keys (
 id uuid PRIMARY KEY, project uuid NOT NULL REFERENCES projects, verifier bytea NOT NULL, revoked boolean NOT NULL DEFAULT false
);
CREATE TABLE recipients (
 project uuid REFERENCES projects, id uuid NOT NULL, PRIMARY KEY(project,id)
);
CREATE TABLE signing_keys (
 project uuid REFERENCES projects, id uuid NOT NULL, PRIMARY KEY(project,id)
);
CREATE TABLE endpoints (
 project uuid NOT NULL, recipient uuid NOT NULL, id uuid NOT NULL, current_version uuid NOT NULL,
 signing_key uuid, enabled boolean NOT NULL DEFAULT true,
 PRIMARY KEY(project,recipient,id), FOREIGN KEY(project,recipient) REFERENCES recipients,
 FOREIGN KEY(project,signing_key) REFERENCES signing_keys
);
CREATE TABLE endpoint_versions (
 project uuid NOT NULL, recipient uuid NOT NULL, endpoint uuid NOT NULL, id uuid NOT NULL, url text NOT NULL,
 PRIMARY KEY(project,recipient,endpoint,id), FOREIGN KEY(project,recipient,endpoint) REFERENCES endpoints
);
ALTER TABLE endpoints ADD CONSTRAINT current_endpoint_version FOREIGN KEY(project,recipient,id,current_version)
 REFERENCES endpoint_versions DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE events (
 id uuid PRIMARY KEY, project uuid NOT NULL, recipient uuid NOT NULL, endpoint uuid NOT NULL, version uuid NOT NULL,
 event_type text NOT NULL, idem_key text NOT NULL, fingerprint bytea NOT NULL, body bytea NOT NULL, created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
 payload_expires timestamptz NOT NULL DEFAULT statement_timestamp()+interval '7 days', traceparent text NOT NULL,
 UNIQUE(project,idem_key), FOREIGN KEY(project,recipient,endpoint,version) REFERENCES endpoint_versions
);
CREATE TABLE deliveries (
 id uuid PRIMARY KEY, event uuid UNIQUE NOT NULL REFERENCES events,
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','leased','blocked','acknowledged','exhausted','cancelled')),
 reason text NOT NULL DEFAULT '', due timestamptz NOT NULL DEFAULT statement_timestamp(), deadline timestamptz NOT NULL,
 generation int NOT NULL DEFAULT 0, lease_until timestamptz, budget int NOT NULL CHECK(budget>0),
 base_ms int NOT NULL, cap_ms int NOT NULL,
 CHECK((state='leased')=(lease_until IS NOT NULL))
);
CREATE INDEX deliveries_due ON deliveries(due) WHERE state IN ('pending','blocked');
CREATE INDEX deliveries_lease ON deliveries(lease_until) WHERE state='leased';
CREATE TABLE attempts (
 id uuid PRIMARY KEY, delivery uuid NOT NULL REFERENCES deliveries, generation int NOT NULL,
 allocated_at timestamptz NOT NULL DEFAULT clock_timestamp(), key_id uuid, UNIQUE(delivery,generation)
);
CREATE TABLE observations (
 attempt uuid REFERENCES attempts, kind text NOT NULL, reason text NOT NULL, status int NOT NULL DEFAULT 0,
 excerpt text NOT NULL DEFAULT '', body_read_failed boolean NOT NULL DEFAULT false, late boolean NOT NULL DEFAULT false, at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(attempt,kind)
);
-- +goose StatementBegin
CREATE FUNCTION reject_history_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'immutable Relay history';
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER immutable_event BEFORE UPDATE ON events FOR EACH ROW EXECUTE FUNCTION reject_history_update();
CREATE TRIGGER immutable_version BEFORE UPDATE ON endpoint_versions FOR EACH ROW EXECUTE FUNCTION reject_history_update();
CREATE TRIGGER immutable_attempt BEFORE UPDATE ON attempts FOR EACH ROW EXECUTE FUNCTION reject_history_update();
CREATE TRIGGER immutable_observation BEFORE UPDATE ON observations FOR EACH ROW EXECUTE FUNCTION reject_history_update();
-- +goose Down
DROP TABLE observations, attempts, deliveries, events;
ALTER TABLE endpoints DROP CONSTRAINT current_endpoint_version;
DROP TABLE endpoint_versions, endpoints, signing_keys, recipients, publisher_keys;
DROP FUNCTION reject_history_update();
