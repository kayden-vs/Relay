package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
)

type auditEntry struct {
	project, action, target, related, event, reason, eventType string
}

func (a auditEntry) record(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO operator_audit(project,actor,action,target,related,event,reason,event_type)
 VALUES($1,$2,$3,nullif($4,'')::uuid,nullif($5,'')::uuid,nullif($6,'')::uuid,$7,nullif($8,''))`,
		a.project, fmt.Sprintf("uid:%d", os.Geteuid()), a.action, a.target, a.related, a.event, a.reason, a.eventType)
	return err
}

func validReason(s string) bool { return strings.TrimSpace(s) != "" && len(s) <= 256 }

func registerSigner(ctx context.Context, tx *sql.Tx, project, key string) error {
	if _, err := loadSigner(project, key); err != nil {
		return errors.New("scoped signing key unavailable")
	}
	var allowed bool
	err := tx.QueryRowContext(ctx, `INSERT INTO signing_keys(project,id) VALUES($1,$2)
 ON CONFLICT(project,id) DO UPDATE SET id=excluded.id RETURNING NOT revoked`, project, key).Scan(&allowed)
	if err != nil || !allowed {
		return errors.New("cannot activate signing key")
	}
	return nil
}

// The admission lock serializes replay, new runs and retention. The active-target
// unique index also fences competing versions of the same logical endpoint.
func redrive(ctx context.Context, tx *sql.Tx, project, source, version, key, reason string) (string, error) {
	source, version = canonical(source), canonical(version)
	if source == "" || version == "" || !validReason(key) || !validReason(reason) {
		return "", errors.New("invalid redrive arguments")
	}
	sum := fingerprint([]byte(source), []byte(version), []byte(reason))
	var id string
	var prior []byte
	err := tx.QueryRowContext(ctx, "SELECT id,recovery_fingerprint FROM deliveries WHERE project=$1 AND recovery_key=$2", project, key).Scan(&id, &prior)
	if err == nil {
		if !bytes.Equal(sum, prior) {
			return "", errors.New("redrive key conflict")
		}
		return id, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	var recipient, event string
	err = tx.QueryRowContext(ctx, `SELECT d.recipient,d.event FROM deliveries d
 JOIN endpoint_versions v ON (v.project,v.recipient,v.endpoint,v.id)=(d.project,d.recipient,d.endpoint,$3)
 JOIN endpoints ep ON (ep.project,ep.recipient,ep.id)=(d.project,d.recipient,d.endpoint)
 WHERE d.project=$1 AND d.id=$2 AND d.terminal_at IS NOT NULL AND ep.enabled
 AND NOT EXISTS (SELECT 1 FROM deliveries x WHERE x.event=d.event AND x.endpoint=d.endpoint AND x.terminal_at IS NULL)
 AND (SELECT count(*) FROM deliveries x WHERE x.event=d.event AND x.endpoint=d.endpoint AND x.source IS NOT NULL)<8`,
		project, source, version).Scan(&recipient, &event)
	if err != nil {
		return "", errors.New("redrive conflict or ineligible source, endpoint or version")
	}
	p, err := loadProfile()
	if err != nil {
		return "", err
	}
	fits, err := p.admit(ctx, tx, project, recipient, 0, 0, 1)
	if err != nil {
		return "", err
	}
	if !fits {
		return "", errors.New("quota exceeded")
	}
	id = uuid.NewString()
	res, err := tx.ExecContext(ctx, `INSERT INTO deliveries
 (id,event,project,recipient,endpoint,version,source,origin,recovery_key,recovery_fingerprint,deadline,budget,base_ms,cap_ms)
 SELECT $1,d.event,d.project,d.recipient,d.endpoint,$2,d.id,'recovery',$3,$4,
 least(e.payload_expires,statement_timestamp()+$5*interval '1 ms'),$6,$7,$8
 FROM deliveries d JOIN events e ON d.event=e.id JOIN payloads b ON b.event=e.id
 WHERE d.id=$9 AND e.payload_expires>clock_timestamp()`, id, version, key, sum, p.AgeMS, p.Attempts, p.BaseMS, p.CapMS, source)
	if err != nil {
		return "", err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return "", errors.New("payload expired")
	}
	return id, (auditEntry{project: project, action: "redrive", target: id, related: source, event: event, reason: reason}).record(ctx, tx)
}
