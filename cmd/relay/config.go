package main

import (
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

type config struct {
	addr string
	db   *pgx.ConnConfig
}

func setting(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func validPort(port string) bool {
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}

func loadConfig(role string) (config, error) {
	var cfg config
	if role != "migrate" && role != "operator" {
		defaultAddr := "127.0.0.1:8080"
		if role == "worker" {
			defaultAddr = "127.0.0.1:8081"
		}
		cfg.addr = setting("RELAY_LISTEN_ADDR", defaultAddr)
		host, port, err := net.SplitHostPort(cfg.addr)
		if err != nil || !net.ParseIP(host).IsLoopback() || !validPort(port) {
			return cfg, errors.New("RELAY_LISTEN_ADDR requires a loopback IP and port 1–65535")
		}
	}
	port := setting("RELAY_DB_PORT", "55432")
	if !validPort(port) {
		return cfg, errors.New("RELAY_DB_PORT must be 1–65535")
	}
	raw, err := os.ReadFile(setting("RELAY_DB_PASSWORD_FILE", ".dev/postgres-password"))
	if err != nil {
		return cfg, errors.New("cannot read RELAY_DB_PASSWORD_FILE (run scripts/dev-init for local development)")
	}
	password := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\n"), "\r")
	if password == "" || strings.ContainsAny(password, "\r\n\x00") {
		return cfg, errors.New("RELAY_DB_PASSWORD_FILE requires one nonempty password line")
	}
	user := setting("RELAY_DB_USER", "relay")
	if user != "relay" && user != "relay_"+role {
		return cfg, errors.New("invalid RELAY_DB_USER for role")
	}
	dsn := url.URL{Scheme: "postgres", User: url.UserPassword(user, password), Host: net.JoinHostPort("127.0.0.1", port), Path: "/relay", RawQuery: "sslmode=disable&connect_timeout=2&search_path=public"}
	cfg.db, err = pgx.ParseConfig(dsn.String())
	if err != nil {
		return cfg, errors.New("invalid PostgreSQL connection configuration")
	}
	cfg.db.RuntimeParams["synchronous_commit"] = "on"
	cfg.db.RuntimeParams["statement_timeout"] = "5000"
	if role == "migrate" {
		cfg.db.RuntimeParams["lock_timeout"] = "1500"
	} else {
		// A stopped process cannot cancel its transaction or release fleet locks.
		cfg.db.RuntimeParams["transaction_timeout"] = "5000"
		cfg.db.RuntimeParams["idle_in_transaction_session_timeout"] = "2000"
	}
	return cfg, nil
}
