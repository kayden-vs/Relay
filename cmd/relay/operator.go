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

	"github.com/google/uuid"
)

func operator(ctx context.Context, db *sql.DB, args []string) error {
	usage := errors.New("usage: relay operator project | recipient PROJECT | issue PROJECT | revoke PROJECT TOKEN_ID | endpoint PROJECT RECIPIENT KEY_ID URL | edit PROJECT RECIPIENT ENDPOINT URL | enable|disable|review PROJECT RECIPIENT ENDPOINT")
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
	case "project":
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
			if _, err := loadSigner(args[1], args[3]); err != nil {
				return errors.New("scoped signing key unavailable")
			}
			_, err = tx.ExecContext(ctx, "INSERT INTO signing_keys VALUES($1,$2) ON CONFLICT DO NOTHING", args[1], args[3])
			if err != nil {
				return err
			}
			res, err = tx.ExecContext(ctx, "INSERT INTO endpoints(project,recipient,id,current_version,signing_key) SELECT $1,$2,$3,$4,$5 WHERE (SELECT count(*) FROM endpoints WHERE project=$1 AND recipient=$2)<10", args[1], args[2], id, version, args[3])
		} else {
			id = args[3]
			res, err = tx.ExecContext(ctx, "UPDATE endpoints SET current_version=$4 WHERE project=$1 AND recipient=$2 AND id=$3", args[1], args[2], id, version)
			output = version
		}
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n == 1 {
			res, err = tx.ExecContext(ctx, "INSERT INTO endpoint_versions VALUES($1,$2,$3,$4,$5)", args[1], args[2], id, version, args[4])
		}
	case "enable", "disable":
		if len(args) != 4 {
			return usage
		}
		res, err = tx.ExecContext(ctx, "UPDATE endpoints SET enabled=$4 WHERE project=$1 AND recipient=$2 AND id=$3", args[1], args[2], args[3], args[0] == "enable")
		output = args[0]
	case "review":
		if len(args) != 4 {
			return usage
		}
		res, err = tx.ExecContext(ctx, `UPDATE deliveries d SET state='pending',reason='',due=clock_timestamp() FROM events e WHERE e.id=d.event AND e.project=$1 AND e.recipient=$2 AND e.endpoint=$3 AND d.state='blocked' AND d.reason='egress_denied'`, args[1], args[2], args[3])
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
	if err = tx.Commit(); err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, output)
	return err
}
