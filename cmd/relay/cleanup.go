package main

import (
	"context"
	"database/sql"
	"encoding/json"
)

// Select the entire batch before modifying anything. Newly eligible dependants
// wait for the next pass, so a preview describes the same work as an apply.
func cleanup(ctx context.Context, tx *sql.Tx, project string, apply bool) (string, error) {
	steps := []struct {
		name, selectIDs string
		changes         []string
		ids             string
	}{
		{"expire", `SELECT id FROM deliveries WHERE project=$1 AND state IN ('pending','blocked')
 AND deadline<=statement_timestamp() ORDER BY deadline,id LIMIT 32`,
			[]string{"UPDATE deliveries SET state='exhausted',reason='deadline' WHERE state IN ('pending','blocked') AND id"}, ""},
		{"payloads", `SELECT e.id FROM events e JOIN payloads b ON b.event=e.id WHERE project=$1
 AND payload_expires<=statement_timestamp() AND NOT EXISTS
 (SELECT 1 FROM deliveries d WHERE d.event=e.id AND terminal_at IS NULL)
 ORDER BY payload_expires,e.id LIMIT 32`, []string{"DELETE FROM payloads WHERE event"}, ""},
		{"attempts", `SELECT a.id FROM attempts a JOIN deliveries d ON a.delivery=d.id
 WHERE d.project=$1 AND terminal_at<=statement_timestamp()-interval '14 days'
 ORDER BY terminal_at,a.id LIMIT 100`, []string{"DELETE FROM attempts WHERE id"}, ""},
		{"tombstones", `SELECT e.id FROM events e WHERE project=$1
 AND created_at<=statement_timestamp()-interval '30 days'
 AND NOT EXISTS (SELECT 1 FROM payloads WHERE event=e.id)
 AND NOT EXISTS (SELECT 1 FROM deliveries d LEFT JOIN attempts a ON a.delivery=d.id
 WHERE d.event=e.id AND (d.terminal_at IS NULL OR a.id IS NOT NULL))
 AND NOT EXISTS (SELECT 1 FROM operator_audit WHERE event=e.id AND at>statement_timestamp()-interval '30 days')
 ORDER BY created_at,e.id LIMIT 4`,
			[]string{"DELETE FROM operator_audit WHERE event", "DELETE FROM deliveries WHERE event", "DELETE FROM events WHERE id"}, ""},
	}
	counts := map[string]int{}
	for i, step := range steps {
		var n int
		err := tx.QueryRowContext(ctx, "SELECT count(*),coalesce(json_agg(id),'[]') FROM ("+step.selectIDs+") batch", project).Scan(&n, &steps[i].ids)
		if err != nil {
			return "", err
		}
		counts[step.name] = n
	}
	if apply {
		for _, step := range steps {
			if counts[step.name] == 0 {
				continue
			}
			for _, statement := range step.changes {
				res, err := tx.ExecContext(ctx, statement+" IN (SELECT json_array_elements_text($1::json)::uuid)", step.ids)
				if err != nil {
					return "", err
				}
				if step.name == "expire" {
					n, _ := res.RowsAffected()
					counts[step.name] = int(n)
				}
			}
		}
	}
	report, err := json.Marshal(counts)
	return string(report), err
}
