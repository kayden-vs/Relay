package main

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

type job struct {
	id, event, attempt, project, key, url, parent string
	generation, budget, base, cap                 int
	body                                          []byte
	deadline, created, due                        time.Time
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
				started := time.Now()
				j, err := e.claim(ctx)
				e.meters.timings.WithLabelValues("claim").Observe(time.Since(started).Seconds())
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
