REVOKE ALL ON DATABASE relay FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE relay TO relay_api, relay_worker, relay_operator;
GRANT SELECT ON goose_db_version, recipients, endpoints, events, deliveries, payloads,
 attempts, observations TO relay_api, relay_worker;
GRANT SELECT ON publisher_keys, subscriptions, event_receipts TO relay_api;
GRANT INSERT ON events, payloads, deliveries TO relay_api;
GRANT SELECT ON projects, scheduler, reservations, endpoint_versions TO relay_worker;
GRANT UPDATE (grant_number) ON scheduler TO relay_worker;
GRANT UPDATE (last_grant) ON projects TO relay_worker;
GRANT UPDATE (last_grant, next_class) ON recipients TO relay_worker;
GRANT UPDATE (state, reason, due, lease_until, generation) ON deliveries TO relay_worker;
GRANT INSERT ON attempts, observations TO relay_worker;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO relay_operator;
GRANT INSERT ON projects, recipients, endpoints, publisher_keys, signing_keys, subscriptions,
 endpoint_versions, deliveries, operator_audit TO relay_operator;
GRANT UPDATE (enabled, signing_key, current_version) ON endpoints TO relay_operator;
GRANT UPDATE (revoked) ON signing_keys, publisher_keys TO relay_operator;
GRANT UPDATE (id) ON signing_keys TO relay_operator;
GRANT UPDATE (enabled) ON subscriptions TO relay_operator;
GRANT UPDATE (state, reason, due) ON deliveries TO relay_operator;
GRANT DELETE ON payloads, attempts, operator_audit, deliveries, events TO relay_operator;
