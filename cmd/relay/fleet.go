package main

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
)

// The caller holds the admission lock. Retention and work are different units.
func (p profile) admit(ctx context.Context, tx *sql.Tx, project, recipient string, events, bytes, deliveries int) (bool, error) {
	var fits bool
	err := tx.QueryRowContext(ctx, `WITH storage AS (
 SELECT count(*)+$3 <= $6 AND count(*) FILTER(WHERE project=$1)+$3 <= $7
 AND count(*) FILTER(WHERE project=$1 AND recipient=$2)+$3 <= $8
 AND coalesce(sum(octet_length(body)),0)+$4 <= $9
 AND coalesce(sum(octet_length(body)) FILTER(WHERE project=$1),0)+$4 <= $10
 AND coalesce(sum(octet_length(body)) FILTER(WHERE project=$1 AND recipient=$2),0)+$4 <= $11 AS fits
 FROM events LEFT JOIN payloads ON event=events.id), work AS (
 SELECT count(*)+$5 <= $12 AND count(*) FILTER(WHERE project=$1)+$5 <= $13
 AND count(*) FILTER(WHERE project=$1 AND recipient=$2)+$5 <= $14 AS fits
 FROM deliveries WHERE state IN ('pending','leased','blocked'))
 SELECT storage.fits AND work.fits FROM storage,work`, project, recipient, events, bytes, deliveries,
		p.InstanceEvents, p.ProjectEvents, p.RecipientEvents, p.InstanceBytes, p.ProjectBytes, p.RecipientBytes,
		p.InstanceOutstanding, p.ProjectOutstanding, p.RecipientOutstanding).Scan(&fits)
	return fits, err
}

func (p profile) reconcile(ctx context.Context, tx *sql.Tx) (string, error) {
	var report string
	err := tx.QueryRowContext(ctx, `SELECT json_build_object(
 'events',count(*),'payload_bytes',coalesce(sum(octet_length(body)),0),
 'outstanding',(SELECT count(*) FROM deliveries WHERE state IN ('pending','leased','blocked')),
 'reservations',(SELECT count(*) FROM reservations),
 'missing_attempts',(SELECT count(*) FROM reservations r LEFT JOIN attempts a USING(delivery,generation) WHERE a.id IS NULL),
 'over_limit_groups',(SELECT count(*) FROM (
 SELECT 1 FROM reservations GROUP BY project HAVING count(*)>$1
 UNION ALL SELECT 1 FROM reservations GROUP BY project,recipient HAVING count(*)>$2
 UNION ALL SELECT 1 FROM reservations GROUP BY project,recipient,endpoint HAVING count(*)>$3) violations)
 ) FROM events LEFT JOIN payloads ON event=events.id`, p.ProjectLeases, p.RecipientLeases, p.EndpointLeases).Scan(&report)
	return report, err
}

// Reclaim before counting capacity. SKIP LOCKED lets a competing completion win.
const reclaim = `WITH expired AS (
 SELECT id FROM deliveries WHERE state='leased' AND lease_until<=statement_timestamp()
 ORDER BY lease_until,id LIMIT 32 FOR UPDATE SKIP LOCKED
), released AS (
 UPDATE deliveries d SET state='pending',lease_until=NULL,due=clock_timestamp(),reason='outcome_unknown'
 FROM expired WHERE d.id=expired.id RETURNING d.id,d.generation
)
INSERT INTO observations(attempt,kind,reason)
 SELECT a.id,'expiry','outcome_unknown' FROM released r JOIN attempts a ON a.delivery=r.id AND a.generation=r.generation
 ON CONFLICT DO NOTHING`

const sweep = `WITH due AS (
 SELECT d.id, CASE WHEN deadline<=statement_timestamp() THEN 'deadline'
 WHEN generation>=budget THEN 'attempt_budget'
 WHEN NOT ep.enabled THEN 'disabled' ELSE 'key_unavailable' END AS reason
 FROM deliveries d JOIN events e ON d.event=e.id
 JOIN endpoints ep ON (ep.project,ep.recipient,ep.id)=(e.project,e.recipient,d.endpoint)
 WHERE state IN ('pending','blocked') AND (deadline<=statement_timestamp() OR generation>=budget
 OR (state='pending' AND (NOT ep.enabled OR ep.signing_key IS NULL)))
 ORDER BY deadline,d.id LIMIT 32 FOR UPDATE OF d SKIP LOCKED
)
UPDATE deliveries d SET state=CASE WHEN due.reason IN ('deadline','attempt_budget') THEN 'exhausted' ELSE 'blocked' END,
 reason=due.reason FROM due WHERE d.id=due.id`

// Rank within each recipient by distance to the next turn in [new, new, retry, recovery].
// All reservation identity columns are NOT NULL, including for subscription deliveries.
const candidate = `WITH active AS MATERIALIZED (SELECT * FROM reservations)
SELECT d.id,e.id,e.project,e.recipient,v.url,ep.signing_key,b.body,d.generation,d.budget,
 d.base_ms,d.cap_ms,d.deadline,d.state,e.traceparent,e.created_at,d.due,r.next_class,d.origin
FROM deliveries d JOIN events e ON e.id=d.event JOIN payloads b ON b.event=e.id
 JOIN projects p ON p.id=e.project JOIN recipients r ON (r.project,r.id)=(e.project,e.recipient)
 JOIN endpoints ep ON (ep.project,ep.recipient,ep.id)=(e.project,e.recipient,d.endpoint)
 JOIN endpoint_versions v ON (v.project,v.recipient,v.endpoint,v.id)=(e.project,e.recipient,d.endpoint,d.version)
WHERE state IN ('pending','blocked') AND due<=statement_timestamp() AND deadline>statement_timestamp()
 AND generation<budget AND reason<>'egress_denied' AND ep.enabled AND ep.signing_key IS NOT NULL
 AND (d.origin='original' OR (SELECT count(*) FROM active WHERE origin='recovery') < $5)
 AND ($1='pool' OR (
 e.project NOT IN (SELECT project FROM active GROUP BY project HAVING count(*) >= $2)
 AND (e.project,e.recipient) NOT IN (SELECT project,recipient FROM active GROUP BY project,recipient HAVING count(*) >= $3)
 AND (e.project,e.recipient,d.endpoint) NOT IN (SELECT project,recipient,endpoint FROM active
   GROUP BY project,recipient,endpoint HAVING count(*) >= $4)))
ORDER BY CASE WHEN $1='fair' THEN p.last_grant END, CASE WHEN $1='fair' THEN p.id END,
 CASE WHEN $1='fair' THEN r.last_grant END, CASE WHEN $1='fair' THEN r.id END,
 CASE WHEN $1='fair' THEN
  CASE WHEN d.origin='recovery' THEN (7-r.next_class)%4
       WHEN generation>0 THEN (6-r.next_class)%4
       WHEN r.next_class<2 THEN 0 ELSE 4-r.next_class END END,
 d.due,d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

func (e *engine) claim(ctx context.Context) (j job, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if !compatible(ctx, e.db) {
		return j, errors.New("worker database unavailable or incompatible")
	}
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return j, err
	}
	defer tx.Rollback()
	if schedulerMode != "pool" {
		if _, err = tx.ExecContext(ctx, "SELECT singleton FROM scheduler FOR UPDATE"); err != nil {
			return j, err
		}
	}
	for _, query := range []string{reclaim, sweep} {
		if _, err = tx.ExecContext(ctx, query); err != nil {
			return j, err
		}
	}
	var recipient, state, origin string
	var turn int
	err = tx.QueryRowContext(ctx, candidate, schedulerMode, e.p.ProjectLeases, e.p.RecipientLeases, e.p.EndpointLeases, e.p.RecoveryLeases).Scan(
		&j.id, &j.event, &j.project, &recipient, &j.url, &j.key, &j.body, &j.generation, &j.budget, &j.base, &j.cap, &j.deadline, &state, &j.parent, &j.created, &j.due, &turn, &origin)
	if errors.Is(err, sql.ErrNoRows) {
		if err = tx.Commit(); err != nil {
			return j, err
		}
		return j, sql.ErrNoRows
	}
	if err != nil {
		return j, err
	}
	// Even a failed file recheck takes a turn. Otherwise a backlog of missing
	// keys can keep a group first indefinitely without allocating an attempt.
	if schedulerMode == "fair" {
		switch {
		case origin == "recovery":
			turn = 0
		case j.generation > 0:
			turn = 3
		case turn == 1:
			turn = 2
		default:
			turn = 1
		}
		_, err = tx.ExecContext(ctx, `WITH grant_seq AS (UPDATE scheduler SET grant_number=grant_number+1 RETURNING grant_number),
 granted AS (UPDATE projects SET last_grant=grant_number FROM grant_seq WHERE id=$1 RETURNING last_grant)
 UPDATE recipients r SET last_grant=granted.last_grant,next_class=$3 FROM granted WHERE r.project=$1 AND r.id=$2`, j.project, recipient, turn)
		if err != nil {
			return j, err
		}
	}
	if state == "blocked" {
		if _, err = loadSigner(j.project, j.key); err != nil {
			_, err = tx.ExecContext(ctx, "UPDATE deliveries SET reason='key_unavailable',due=clock_timestamp()+interval '1 second' WHERE id=$1", j.id)
			if err != nil {
				return j, err
			}
			return j, tx.Commit()
		}
	}
	j.generation++
	j.attempt = uuid.NewString()
	res, err := tx.ExecContext(ctx, `WITH claimed AS (
 UPDATE deliveries SET state='leased',reason='',generation=$2,lease_until=clock_timestamp()+$3*interval '1 ms'
 WHERE id=$1 AND deadline>clock_timestamp() RETURNING id)
 INSERT INTO attempts(id,delivery,generation,key_id,eligible_at) SELECT $4,id,$2,$5,$6 FROM claimed`, j.id, j.generation, e.p.LeaseMS, j.attempt, j.key, j.due)
	if err != nil {
		return j, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return job{}, sql.ErrNoRows
	}
	return j, tx.Commit()
}
