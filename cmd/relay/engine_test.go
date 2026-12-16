package main

import (
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestDestinationPolicy(t *testing.T) {
	t.Setenv("RELAY_FIXTURE_PEERS", "127.0.0.1:8099")
	t.Setenv("RELAY_HTTPS_PEERS", "approved.example:443=8.8.8.8")
	for _, url := range []string{"http://127.0.0.1:8098", "http://localhost:8099", "http://[::1]:8099", "https://other.example", "http://169.254.169.254/", "https://user@approved.example"} {
		if _, err := approve(url); err == nil {
			t.Fatal("accepted", url)
		}
	}
	for _, url := range []string{"http://127.0.0.1:8099/hook", "https://approved.example/hook"} {
		if _, err := approve(url); err != nil {
			t.Fatal(err)
		}
	}
	for _, ip := range []string{"::ffff:127.0.0.1", "fe80::1", "2001:db8::1", "2002::1", "100.64.0.1", "224.0.0.1", "168.63.129.16"} {
		if publicIP(netip.MustParseAddr(ip)) {
			t.Fatal("public", ip)
		}
	}
}
func TestSignerOwnership(t *testing.T) {
	root := t.TempDir()
	t.Setenv("RELAY_SIGNING_ROOT", root)
	project, key := uuid.NewString(), uuid.NewString()
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, key), []byte("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, filepath.Join(root, project)); err != nil {
		t.Fatal(err)
	}
	if _, err := loadSigner(project, key); err == nil {
		t.Fatal("followed project symlink")
	}
}
func TestProfileValidation(t *testing.T) {
	for _, s := range []string{`{"WriteMS":0}`, `{"LeaseMS":15000}`, `{"Slots":65}`, `{"CaptureBytes":1025}`, `{"ProjectBytes":300000000}`, `{"unknown":1}`, "{} {}"} {
		t.Setenv("RELAY_PROFILE", s)
		if _, err := loadProfile(); err == nil {
			t.Fatal(s)
		}
	}
}

// The scenario harness supplies exactly one newly accepted pending delivery in its private DB.
func TestPostgresFencing(t *testing.T) {
	if os.Getenv("RELAY_FENCE_TEST") != "1" {
		t.Skip("run make lab to supply a disposable PostgreSQL database")
	}
	cfg, err := loadConfig("worker")
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg.db)
	defer db.Close()
	p, err := loadProfile()
	if err != nil {
		t.Fatal(err)
	}
	e := engine{db: db, p: p}
	ctx, c := context.WithTimeout(t.Context(), 5*time.Second)
	defer c()
	j, err := e.claim(ctx)
	if err != nil || j.generation != 1 {
		t.Fatal("initial claim", err)
	}
	expire := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, "UPDATE deliveries SET lease_until=clock_timestamp() WHERE id=$1", j.id); err != nil {
			t.Fatal(err)
		}
	}
	expire()
	next, err := e.claim(ctx)
	if err != nil || next.id != j.id || next.generation != 2 {
		t.Fatal("reclaim", err)
	}
	o := outcome{state: "acknowledged", reason: "http_ack", status: 204}
	for range 2 {
		if err := e.finish(ctx, j, o); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	var state string
	if err := db.QueryRow("SELECT state FROM deliveries WHERE id=$1", j.id).Scan(&state); err != nil || state != "leased" {
		t.Fatal(state, err)
	}
	if err := db.QueryRow("SELECT count(*) FROM observations WHERE attempt=$1 AND late", j.attempt).Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	expire()
	// Passing the deadline alone cannot invalidate the still-current result.
	for range 2 {
		if err := e.finish(ctx, next, o); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = e.claim(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("completed lease reclaimed", err)
	}
	if err := db.QueryRow("SELECT count(*) FROM observations WHERE attempt=$1 AND kind='result' AND NOT late", next.attempt).Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}

	stalled, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Rollback()
	if _, err = stalled.Exec("SELECT singleton FROM scheduler FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	// The database must release the lock even if the client never resumes.
	if _, err = db.ExecContext(ctx, "SELECT singleton FROM scheduler FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	if err = stalled.Commit(); err == nil {
		t.Fatal("idle grant transaction survived")
	}
}

func TestDialRefusesChangedAddress(t *testing.T) {
	t.Setenv("RELAY_HTTPS_PEERS", "localhost:443=8.8.8.8")
	r, err := approve("https://localhost/hook")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.dial(t.Context(), "tcp", r.address); !errors.Is(err, denied) {
		t.Fatal("allowed resolution outside current pin", err)
	}
	if _, err := r.dial(t.Context(), "tcp", "other.example:443"); !errors.Is(err, denied) {
		t.Fatal("allowed authority change", err)
	}
}
