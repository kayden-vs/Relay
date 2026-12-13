package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"

	"github.com/google/uuid"
)

func operator(ctx context.Context, db *sql.DB, args []string) error {
	usage := errors.New("usage: relay operator subscribe|unsubscribe PROJECT RECIPIENT ENDPOINT TYPE | reconcile | audit PROJECT [AFTER] | cleanup PROJECT preview|apply | cancel PROJECT DELIVERY REASON | redrive PROJECT SOURCE VERSION KEY REASON | rotate PROJECT RECIPIENT ENDPOINT KEY | revoke-signing PROJECT KEY | project | recipient PROJECT | issue PROJECT | revoke PROJECT TOKEN_ID | endpoint PROJECT RECIPIENT KEY_ID URL | edit PROJECT RECIPIENT ENDPOINT URL | enable|disable|review PROJECT RECIPIENT ENDPOINT")
	if len(args) == 0 {
		return usage
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(731426)"); err != nil {
		return err
	}
	id := uuid.NewString()
	output := id
	var res sql.Result
	audit := auditEntry{action: args[0], target: id, reason: setting("RELAY_OPERATOR_REASON", args[0])}
	if !validReason(audit.reason) {
		return usage
	}
	if len(args) > 1 {
		audit.project = args[1]
	}
	switch args[0] {
	case "reconcile":
		if len(args) != 1 {
			return usage
		}
		p, err := loadProfile()
		if err != nil {
			return err
		}
		report, err := p.reconcile(ctx, tx)
		if err != nil {
			return err
		}
		_, err = fmt.Println(report)
		return err
	case "audit":
		if len(args) < 2 || len(args) > 3 {
			return usage
		}
		var after int64
		if len(args) == 3 {
			after, err = strconv.ParseInt(args[2], 10, 64)
			if err != nil || after < 0 {
				return usage
			}
		}
		err = tx.QueryRowContext(ctx, `SELECT coalesce(json_agg(a ORDER BY id),'[]') FROM
 (SELECT * FROM operator_audit WHERE project=$1 AND id>$2 ORDER BY id LIMIT 50) a`, args[1], after).Scan(&output)
		if err != nil {
			return err
		}
		_, err = fmt.Println(output)
		return err
	case "cleanup":
		if len(args) != 3 || args[2] != "preview" && args[2] != "apply" {
			return usage
		}
		output, err = cleanup(ctx, tx, args[1], args[2] == "apply")
		if err != nil {
			return err
		}
		if args[2] == "apply" {
			audit.target = ""
			audit.reason = output
			if err = audit.record(ctx, tx); err != nil {
				return err
			}
		}
		return commitOutput(tx, output)
	case "redrive":
		if len(args) != 6 {
			return usage
		}
		output, err = redrive(ctx, tx, args[1], args[2], args[3], args[4], args[5])
		if err != nil {
			return err
		}
		return commitOutput(tx, output)
	case "cancel":
		if len(args) != 4 || !validReason(args[3]) {
			return usage
		}
		audit.target, audit.reason = args[2], args[3]
		err = tx.QueryRowContext(ctx, `UPDATE deliveries SET state='cancelled',reason='operator_cancelled'
 WHERE project=$1 AND id=$2 AND state IN ('pending','blocked') RETURNING event`, args[1], args[2]).Scan(&audit.event)
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New("cancel conflict: requires an owned pending or blocked delivery")
		}
		if err != nil {
			return err
		}
		if err = audit.record(ctx, tx); err != nil {
			return err
		}
		return commitOutput(tx, "cancelled")
	case "subscribe", "unsubscribe":
		if len(args) != 5 || len(args[4]) == 0 || len(args[4]) > 256 {
			return usage
		}
		audit.target, audit.eventType = args[3], args[4]
		if args[0] == "subscribe" {
			res, err = tx.ExecContext(ctx, `INSERT INTO subscriptions(project,recipient,endpoint,event_type) VALUES($1,$2,$3,$4)
 ON CONFLICT(project,recipient,event_type,endpoint) DO UPDATE SET enabled=true`, args[1], args[2], args[3], args[4])
		} else {
			res, err = tx.ExecContext(ctx, "UPDATE subscriptions SET enabled=false WHERE project=$1 AND recipient=$2 AND endpoint=$3 AND event_type=$4", args[1], args[2], args[3], args[4])
		}
		output = args[0]
	case "rotate":
		if len(args) != 5 {
			return usage
		}
		if err = registerSigner(ctx, tx, args[1], args[4]); err != nil {
			return err
		}
		audit.target, audit.related = args[3], args[4]
		res, err = tx.ExecContext(ctx, "UPDATE endpoints SET signing_key=$4 WHERE project=$1 AND recipient=$2 AND id=$3", args[1], args[2], args[3], args[4])
		output = "rotated"
	case "revoke-signing":
		if len(args) != 3 {
			return usage
		}
		audit.target = args[2]
		res, err = tx.ExecContext(ctx, "UPDATE signing_keys SET revoked=true WHERE project=$1 AND id=$2", args[1], args[2])
		if err == nil {
			_, err = tx.ExecContext(ctx, "UPDATE endpoints SET signing_key=NULL WHERE project=$1 AND signing_key=$2", args[1], args[2])
		}
		output = "revoked"
	case "project":
		audit.project = id
		if len(args) != 1 {
			return usage
		}
		res, err = tx.ExecContext(ctx, "INSERT INTO projects(id) SELECT $1 WHERE (SELECT count(*) FROM projects)<10", id)
	case "recipient":
		if len(args) != 2 {
			return usage
		}
		res, err = tx.ExecContext(ctx, "INSERT INTO recipients(project,id) SELECT $1,$2 WHERE (SELECT count(*) FROM recipients WHERE project=$1)<100", args[1], id)
	case "issue":
		if len(args) != 2 {
			return usage
		}
		var secret [32]byte
		rand.Read(secret[:])
		token := base64.RawURLEncoding.EncodeToString(secret[:])
		hash := sha256.Sum256([]byte(token))
		res, err = tx.ExecContext(ctx, "INSERT INTO publisher_keys(id,project,verifier) VALUES($1,$2,$3)", id, args[1], hash[:])
		output = id + "." + token
	case "revoke":
		if len(args) != 3 {
			return usage
		}
		res, err = tx.ExecContext(ctx, "UPDATE publisher_keys SET revoked=true WHERE project=$1 AND id=$2", args[1], args[2])
		audit.target = args[2]
		output = "revoked"
	case "endpoint", "edit":
		if len(args) != 5 {
			return usage
		}
		if _, err := approve(args[4]); err != nil {
			return err
		}
		version := uuid.NewString()
		if args[0] == "endpoint" {
			if err = registerSigner(ctx, tx, args[1], args[3]); err != nil {
				return err
			}
			res, err = tx.ExecContext(ctx, `INSERT INTO endpoints(project,recipient,id,current_version,signing_key)
 SELECT $1,$2,$3,$4,$5 WHERE (SELECT count(*) FROM endpoints WHERE project=$1 AND recipient=$2)<32`,
				args[1], args[2], id, version, args[3])
		} else {
			id = args[3]
			res, err = tx.ExecContext(ctx, "UPDATE endpoints SET current_version=$4 WHERE project=$1 AND recipient=$2 AND id=$3", args[1], args[2], id, version)
			output = version
		}
		if err != nil {
			return err
		}
		audit.target, audit.related = id, version
		n, _ := res.RowsAffected()
		if n == 1 {
			res, err = tx.ExecContext(ctx, "INSERT INTO endpoint_versions VALUES($1,$2,$3,$4,$5)", args[1], args[2], id, version, args[4])
		}
	case "enable", "disable":
		if len(args) != 4 {
			return usage
		}
		res, err = tx.ExecContext(ctx, "UPDATE endpoints SET enabled=$4 WHERE project=$1 AND recipient=$2 AND id=$3", args[1], args[2], args[3], args[0] == "enable")
		audit.target = args[3]
		output = args[0]
	case "review":
		if len(args) != 4 {
			return usage
		}
		res, err = tx.ExecContext(ctx, `UPDATE deliveries d SET state='pending',reason='',due=clock_timestamp() FROM events e WHERE e.id=d.event AND e.project=$1 AND e.recipient=$2 AND d.endpoint=$3 AND d.state='blocked' AND d.reason='egress_denied'`, args[1], args[2], args[3])
		audit.target = args[3]
		output = "reviewed"
	default:
		return usage
	}
	if err != nil {
		return errors.New("provisioning failed; verify ownership, schema and credentials")
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errors.New("no eligible resource or provisioning ceiling reached")
	}
	if err = audit.record(ctx, tx); err != nil {
		return err
	}
	return commitOutput(tx, output)
}

func commitOutput(tx *sql.Tx, output string) error {
	if err := tx.Commit(); err != nil {
		return err
	}
	_, err := fmt.Fprintln(os.Stdout, output)
	return err
}
