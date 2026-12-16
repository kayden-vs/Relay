-- A separate dormant publisher owns the synthetic maintenance history.
WITH fixture AS (
 SELECT gen_random_uuid() AS id, n, now()-interval '31 days' AS created
 FROM generate_series(1,6000) n
), retained AS (
 INSERT INTO events(id,project,recipient,endpoint,version,event_type,idem_key,fingerprint,
                    created_at,payload_expires,traceparent)
 SELECT f.id,e.project,e.recipient,e.id,e.current_version,'historical',n::text,
        sha256(n::text::bytea),created,created+interval '7 days',''
 FROM fixture f CROSS JOIN endpoints e WHERE e.id=%s
 RETURNING *
), bodies AS (
 INSERT INTO payloads SELECT id,convert_to(json_build_object('id',id,'data',repeat('x',960))::text,'UTF8')
 FROM retained
), runs AS (
 INSERT INTO deliveries(id,event,project,recipient,endpoint,version,due,deadline,state,generation,
                        budget,base_ms,cap_ms,terminal_at)
 SELECT gen_random_uuid(),id,project,recipient,endpoint,version,created_at,created_at+interval '1 day',
        'acknowledged',1,16,5000,3600000,created_at+interval '1 second' FROM retained
 RETURNING *
), allocations AS (
 INSERT INTO attempts(id,delivery,generation,allocated_at,eligible_at)
 SELECT gen_random_uuid(),id,1,due,due FROM runs RETURNING *
)
INSERT INTO observations(attempt,kind,reason,status,at)
 SELECT id,'result','http_ack',204,allocated_at+interval '1 second' FROM allocations;
