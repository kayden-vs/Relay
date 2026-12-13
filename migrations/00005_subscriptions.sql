-- +goose Up
ALTER TABLE operator_audit ADD COLUMN event_type text;
CREATE TABLE subscriptions (
 project uuid NOT NULL, recipient uuid NOT NULL, endpoint uuid NOT NULL,
 event_type text NOT NULL CHECK(octet_length(event_type) BETWEEN 1 AND 256),
 enabled boolean NOT NULL DEFAULT true,
 PRIMARY KEY(project,recipient,event_type,endpoint),
 FOREIGN KEY(project,recipient,endpoint) REFERENCES endpoints
);
ALTER TABLE events ALTER COLUMN endpoint DROP NOT NULL, ALTER COLUMN version DROP NOT NULL,
 ADD FOREIGN KEY(project,recipient) REFERENCES recipients,
 ADD COLUMN disposition text NOT NULL DEFAULT 'targeted' CHECK(disposition IN ('targeted','no_targets')),
 ADD COLUMN excluded uuid[] NOT NULL DEFAULT '{}',
 ADD CHECK ((endpoint IS NULL)=(version IS NULL)),
 ADD CHECK (endpoint IS NULL OR (disposition='targeted' AND cardinality(excluded)=0));

CREATE VIEW event_receipts AS
 SELECT e.id,e.project,e.idem_key,e.fingerprint,
 CASE WHEN e.endpoint IS NOT NULL THEN
 jsonb_build_object('event_id',e.id,'delivery_id',
   (SELECT id FROM deliveries WHERE event=e.id AND origin='original' AND endpoint=e.endpoint))
 ELSE jsonb_build_object('event_id',e.id,'disposition',e.disposition,'disabled_endpoints',e.excluded,
   'targets',coalesce((SELECT jsonb_agg(jsonb_build_object('delivery_id',id,'endpoint_id',endpoint,
      'version_id',version) ORDER BY endpoint) FROM deliveries WHERE event=e.id AND origin='original'),'[]'))
 END AS receipt FROM events e;
