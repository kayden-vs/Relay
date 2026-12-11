package main

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
)

type job struct {
	id, event, attempt, project, key, url, parent string
	generation, budget, base, cap                 int
	body                                          []byte
	deadline, created, due                        time.Time
}

func (e *engine) claim(ctx context.Context) (j job, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return j, err
	}
	defer tx.Rollback()
	var state string
	var enabled bool
	err = tx.QueryRowContext(ctx, `SELECT d.id,e.id,e.project,v.url,coalesce(ep.signing_key::text,''),ep.enabled,e.body,d.generation,d.budget,d.base_ms,d.cap_ms,d.deadline,d.state,e.traceparent,e.created_at,d.due
 FROM deliveries d JOIN events e ON e.id=d.event JOIN endpoints ep ON (ep.project,ep.recipient,ep.id)=(e.project,e.recipient,e.endpoint)
 JOIN endpoint_versions v ON (v.project,v.recipient,v.endpoint,v.id)=(e.project,e.recipient,e.endpoint,e.version)
 WHERE (state='leased' AND lease_until<=clock_timestamp()) OR (state IN ('pending','blocked') AND (deadline<=clock_timestamp() OR (due<=clock_timestamp() AND reason<>'egress_denied')))
 ORDER BY d.due,d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`).Scan(&j.id, &j.event, &j.project, &j.url, &j.key, &enabled, &j.body, &j.generation, &j.budget, &j.base, &j.cap, &j.deadline, &state, &j.parent, &j.created, &j.due)
	if err != nil {
		return j, err
	}
	if state == "leased" {
		_, err = tx.ExecContext(ctx, `INSERT INTO observations(attempt,kind,reason) SELECT id,'expiry','outcome_unknown' FROM attempts WHERE delivery=$1 AND generation=$2 ON CONFLICT DO NOTHING`, j.id, j.generation)
		if err != nil {
			return j, err
		}
	}
	var expired bool
	if err = tx.QueryRowContext(ctx, "SELECT $1::timestamptz<=clock_timestamp()", j.deadline).Scan(&expired); err != nil {
		return j, err
	}
	reason := ""
	previous := state
	state = "blocked"
	switch {
	case expired:
		reason = "deadline"
		state = "exhausted"
	case j.generation >= j.budget:
		reason = "attempt_budget"
		state = "exhausted"
	case !enabled:
		reason = "disabled"
	case j.key == "":
		reason = "key_unavailable"
	}
	if previous == "blocked" && reason == "" {
		if _, keyErr := loadSigner(j.project, j.key); keyErr != nil {
			reason = "key_unavailable"
		}
	}
	if reason != "" {
		_, err = tx.ExecContext(ctx, "UPDATE deliveries SET state=$2,reason=$3,lease_until=NULL,due=clock_timestamp()+interval '1 second' WHERE id=$1", j.id, state, reason)
		if err == nil {
			err = tx.Commit()
		}
		return j, err
	}
	j.generation++
	j.attempt = uuid.NewString()
	_, err = tx.ExecContext(ctx, `WITH claimed AS (UPDATE deliveries SET state='leased',reason='',generation=$2,lease_until=clock_timestamp()+$3*interval '1 ms' WHERE id=$1 RETURNING id)
 INSERT INTO attempts(id,delivery,generation,key_id) SELECT $4,id,$2,$5 FROM claimed`, j.id, j.generation, e.p.LeaseMS, j.attempt, j.key)
	if err != nil {
		return j, err
	}
	return j, tx.Commit()
}

func (e *engine) finish(ctx context.Context, j job, o outcome) error {
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current bool
	err = tx.QueryRowContext(ctx, "SELECT state='leased' AND generation=$2 FROM deliveries WHERE id=$1 FOR UPDATE", j.id, j.generation).Scan(&current)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO observations(attempt,kind,reason,status,late,excerpt,body_read_failed) VALUES($1,'result',$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING", j.attempt, o.reason, o.status, !current, o.excerpt, o.bodyReadFailed)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if current && n == 1 {
		delay := min(ms(j.base), ms(j.cap))
		for i := 1; i < j.generation && delay < ms(j.cap); i++ {
			delay = min(delay*2, ms(j.cap))
		}
		delay = delay/2 + time.Duration(rand.Int64N(int64(delay/2)+1))
		if o.state == "blocked" {
			delay = time.Second
		}
		if o.state == "pending" && j.generation >= j.budget {
			o.state = "exhausted"
			o.reason = "attempt_budget"
		}
		_, err = tx.ExecContext(ctx, `WITH next_due AS (SELECT greatest(clock_timestamp()+$4*interval '1 ms',$5::timestamptz) AS t)
 UPDATE deliveries SET state=CASE WHEN $2='pending' AND t>=deadline THEN 'exhausted' ELSE $2 END,reason=CASE WHEN $2='pending' AND t>=deadline THEN 'deadline' ELSE $3 END,due=t,lease_until=NULL FROM next_due WHERE id=$1`, j.id, o.state, o.reason, delay.Milliseconds(), o.after)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (e *engine) dispatch(ctx context.Context, j job) outcome {
	signer, err := loadSigner(j.project, j.key)
	if err != nil {
		return outcome{state: "blocked", reason: "key_unavailable"}
	}
	r, err := approve(j.url)
	if err != nil {
		return outcome{state: "blocked", reason: "egress_denied"}
	}
	// Recheck current authority after claim; a paused, superseded worker must not start a fresh send.
	var ok bool
	err = e.db.QueryRowContext(ctx, `SELECT d.state='leased' AND d.generation=$2 AND d.deadline>clock_timestamp() AND ep.enabled AND ep.signing_key IS NOT DISTINCT FROM $3::uuid FROM deliveries d JOIN events e ON e.id=d.event JOIN endpoints ep ON (ep.project,ep.recipient,ep.id)=(e.project,e.recipient,e.endpoint) WHERE d.id=$1`, j.id, j.generation, j.key).Scan(&ok)
	if err != nil {
		return outcome{state: "pending", reason: "authority_unavailable"}
	}
	if !ok {
		return outcome{state: "blocked", reason: "authority_changed"}
	}
	return e.send(ctx, j, signer, r)
}

func (e *engine) work(ctx context.Context) {
	var wg sync.WaitGroup
	for range e.p.Slots {
		wg.Go(func() {
			for ctx.Err() == nil {
				j, err := e.claim(ctx)
				if err != nil || j.attempt == "" {
					if err != nil && !errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
						e.log.Debug("claim unavailable")
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(ms(e.p.PollMS + rand.IntN(e.p.PollMS))):
					}
					continue
				}
				checkpoint("claimed")
				attemptCtx, span := startAttempt(ctx, j.parent)
				attemptCtx, cancel := context.WithTimeout(attemptCtx, ms(e.p.AttemptMS))
				start := time.Now()
				o := e.dispatch(attemptCtx, j)
				cancel()
				span.End()
				checkpoint("observed")
				persist, done := context.WithTimeout(context.Background(), ms(e.p.WriteMS))
				for {
					err = e.finish(persist, j, o)
					if err == nil || persist.Err() != nil {
						break
					}
					select {
					case <-persist.Done():
					case <-time.After(50 * time.Millisecond):
					}
				}
				done()
				e.meters.observe(j, o, start, err == nil)
				e.log.Info("attempt", "delivery", j.id, "attempt", j.attempt, "generation", j.generation, "outcome", o.reason, "trace_id", span.SpanContext().TraceID().String(), "persisted", err == nil)
			}
		})
	}
	wg.Wait()
}
