package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadConfig(t *testing.T) {
	file := filepath.Join(t.TempDir(), "password")
	const secret = "private:p@ss/word?#"
	if err := os.WriteFile(file, []byte(secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RELAY_DB_PASSWORD_FILE", file)
	t.Setenv("RELAY_DB_PORT", "55432")
	t.Setenv("RELAY_LISTEN_ADDR", "127.0.0.1:8080")
	cfg, err := loadConfig("api")
	if err != nil || cfg.db.Password != secret || cfg.db.Database != "relay" {
		t.Fatal("valid configuration rejected or password corrupted")
	}
	for _, tc := range []struct{ key, value string }{
		{"RELAY_LISTEN_ADDR", "0.0.0.0:8080"}, {"RELAY_LISTEN_ADDR", "127.0.0.1:0"},
		{"RELAY_DB_PORT", "65536"}, {"RELAY_DB_PORT", secret}, {"RELAY_DB_PASSWORD_FILE", secret},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := loadConfig("worker")
			if err == nil || !strings.Contains(err.Error(), tc.key) || strings.Contains(err.Error(), secret) {
				t.Fatal("expected a redacted field-specific error")
			}
		})
	}
	if err := os.WriteFile(file, []byte("\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig("migrate"); err == nil {
		t.Fatal("accepted empty credential")
	}
}

func TestRuntimeUserSeparation(t *testing.T) {
	password := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(password, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RELAY_DB_PASSWORD_FILE", password)
	t.Setenv("RELAY_DB_USER", "relay_worker")
	if cfg, err := loadConfig("worker"); err != nil || cfg.db.User != "relay_worker" {
		t.Fatal("worker user rejected")
	}
	if _, err := loadConfig("api"); err == nil {
		t.Fatal("API accepted worker user")
	}
	t.Setenv("RELAY_DB_USER", "relay_migrate")
	if cfg, err := loadConfig("migrate"); err != nil || cfg.db.RuntimeParams["lock_timeout"] == "" {
		t.Fatal("missing migration lock timeout")
	}
}
