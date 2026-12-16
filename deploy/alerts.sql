WITH queue AS (
 SELECT count(*) FILTER (WHERE state='pending' AND due<=now()) AS ready,
        min(due) FILTER (WHERE state='pending') AS oldest,
        count(*) FILTER (WHERE terminal_at>now()-interval '1 minute' AND state='exhausted') AS failures
 FROM deliveries
)
SELECT 'ready_delay' FROM queue WHERE oldest<now()-interval '2 seconds'
UNION ALL SELECT 'no_grants' FROM queue WHERE oldest<now()-interval '2 seconds' AND ready>0
 AND NOT EXISTS (SELECT FROM attempts WHERE allocated_at>now()-interval '2 seconds')
UNION ALL SELECT 'lease_churn' WHERE (SELECT count(*) FROM observations WHERE (late OR kind='expiry')
 AND at>now()-interval '1 minute')>=3
UNION ALL SELECT 'cleanup_lag' WHERE EXISTS (SELECT FROM events JOIN payloads ON event=id
 WHERE payload_expires<now()-interval '1 hour')
UNION ALL SELECT 'receiver_failures' FROM queue WHERE failures>=5;
