package main

import (
	"context"
	"database/sql"
	"encoding/json"
)

const fanoutLimit = 20
const subscriptionSelector = "subscriptions"

type target struct {
	Endpoint string `json:"endpoint"`
	Version  string `json:"version"`
}

type routeDecision struct {
	targets  []target
	excluded []string
}

// Admission and CLI edits share the advisory lock. One SELECT fixes membership,
// disablement and versions together, even at READ COMMITTED.
func resolveTargets(ctx context.Context, tx *sql.Tx, project, recipient, selector, eventType string) (routeDecision, error) {
	decision := routeDecision{targets: []target{}, excluded: []string{}}
	query := `SELECT id,current_version,enabled FROM endpoints WHERE project=$1 AND recipient=$2 AND id=$3`
	arg := selector
	if selector == subscriptionSelector {
		query = `SELECT ep.id,ep.current_version,ep.enabled FROM subscriptions s
 JOIN endpoints ep ON (ep.project,ep.recipient,ep.id)=(s.project,s.recipient,s.endpoint)
 WHERE s.project=$1 AND s.recipient=$2 AND s.event_type=$3 AND s.enabled ORDER BY ep.id`
		arg = eventType
	}
	rows, err := tx.QueryContext(ctx, query, project, recipient, arg)
	if err != nil {
		return decision, err
	}
	defer rows.Close()
	for rows.Next() {
		var t target
		var enabled bool
		if err := rows.Scan(&t.Endpoint, &t.Version, &enabled); err != nil {
			return decision, err
		}
		if enabled {
			decision.targets = append(decision.targets, t)
			if len(decision.targets) > fanoutLimit {
				break
			}
		} else {
			decision.excluded = append(decision.excluded, t.Endpoint)
		}
	}
	return decision, rows.Err()
}

func (p profile) persistAcceptance(ctx context.Context, tx *sql.Tx, project, recipient, selector, key string, sum, encoded []byte, body envelope, decision routeDecision) error {
	var endpoint, version any
	if selector != subscriptionSelector {
		endpoint, version = selector, decision.targets[0].Version
	}
	disposition := "targeted"
	if len(decision.targets) == 0 {
		disposition = "no_targets"
	}
	targets, err := json.Marshal(decision.targets)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `WITH accepted AS (
 INSERT INTO events(id,project,recipient,endpoint,version,idem_key,fingerprint,traceparent,event_type,disposition,excluded)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING id,project,recipient,created_at,payload_expires
 ), payload AS (INSERT INTO payloads VALUES($1,$12))
 INSERT INTO deliveries(id,event,project,recipient,endpoint,version,deadline,budget,base_ms,cap_ms)
 SELECT gen_random_uuid(),a.id,a.project,a.recipient,t.endpoint,t.version,
 least(a.payload_expires,a.created_at+$14*interval '1 ms'),$15,$16,$17
 FROM accepted a CROSS JOIN jsonb_to_recordset($13::jsonb) t(endpoint uuid,version uuid)`,
		body.ID, project, recipient, endpoint, version, key, sum, traceParent(ctx), body.Type, disposition, decision.excluded,
		encoded, targets, p.AgeMS, p.Attempts, p.BaseMS, p.CapMS)
	return err
}
