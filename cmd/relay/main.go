package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/kayden-vs/Relay/migrations"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
	"golang.org/x/net/netutil"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if len(os.Args) < 2 || (os.Args[1] != "operator" && len(os.Args) != 2) {
		log.Error("usage: relay api|worker|migrate|operator")
		os.Exit(2)
	}
	role := os.Args[1]
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, role, log); err != nil {
		log.Error("relay stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, role string, log *slog.Logger) error {
	if role != "api" && role != "worker" && role != "migrate" && role != "operator" {
		return errors.New("expected api, worker, operator or migrate")
	}
	log = log.With("role", role)
	cfg, err := loadConfig(role)
	if err != nil {
		return err
	}
	db := stdlib.OpenDB(*cfg.db)
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	if role == "operator" {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return operator(ctx, db, os.Args[2:])
	}
	if role == "migrate" {
		locker, err := lock.NewPostgresSessionLocker()
		if err != nil {
			return errors.New("cannot configure migration lock")
		}
		p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.Files, goose.WithSessionLocker(locker))
		if err != nil {
			return errors.New("cannot initialize embedded migrations")
		}
		mctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		results, err := p.Up(mctx)
		if err != nil {
			return errors.New("migration failed; check database availability, credentials and schema history")
		}
		log.Info("schema migrated", "applied", len(results))
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		probe, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if !ready(probe, db) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return errors.New("cannot bind RELAY_LISTEN_ADDR; check the address and port")
	}
	p, err := loadProfile()
	if err != nil {
		listener.Close()
		return err
	}
	meters, stop, err := newTelemetry(ctx, role, db)
	if err != nil {
		listener.Close()
		return err
	}
	defer stop()
	e := engine{db, p, log, meters}
	mux.Handle("GET /metrics", meters.handler())
	workCtx, stopWork := context.WithCancel(ctx)
	finished := make(chan struct{})
	if role == "api" {
		mux.HandleFunc("POST /v1/recipients/{recipientID}/events", meters.acceptance(e.authorized(e.accept)))
		mux.HandleFunc("POST /v1/recipients/{recipientID}/endpoints/{endpointID}/events", meters.acceptance(e.authorized(e.accept)))
		mux.HandleFunc("GET /v1/events/{id}", e.authorized(e.inspect(eventView)))
		mux.HandleFunc("GET /v1/events", e.authorized(e.exportEvents))
		mux.HandleFunc("GET /v1/deliveries", e.authorized(e.inspect(deliveryList)))
		mux.HandleFunc("GET /v1/deliveries/{id}", e.authorized(e.inspect(deliveryView)))
		close(finished)
	} else {
		go func() { defer close(finished); e.work(workCtx) }()
	}
	defer func() { stopWork(); <-finished }()
	done := make(chan error, 1)
	go func() { done <- server.Serve(netutil.LimitListener(listener, 64)) }()
	log.Info("listening", "address", listener.Addr().String())
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	case err := <-done:
		return err
	}
}

func ready(ctx context.Context, db *sql.DB) bool {
	const query = `SELECT version_id = 5 AND is_applied AND to_regclass('public.deliveries') IS NOT NULL
		FROM public.goose_db_version ORDER BY id DESC LIMIT 1`
	var compatible bool
	return db.QueryRowContext(ctx, query).Scan(&compatible) == nil && compatible
}
