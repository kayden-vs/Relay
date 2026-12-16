package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
)

// Run the actual claim query and worker on the isolated study fixture.
// Go test writes local profiles without adding a diagnostic listener.
func TestProfileWorker(t *testing.T) {
	if os.Getenv("RELAY_PROFILE_WORKER") != "1" {
		t.Skip("run make profile with the study fixture")
	}
	cfg, err := loadConfig("worker")
	if err != nil {
		t.Fatal(err)
	}
	p, err := loadProfile()
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg.db)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT singleton FROM scheduler FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.QueryContext(ctx, "EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) "+candidate,
		schedulerMode, p.ProjectLeases, p.RecipientLeases, p.EndpointLeases, p.RecoveryLeases)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		fmt.Println(line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	work, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stop()
	if err := run(work, "worker", slog.New(slog.NewJSONHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
}
