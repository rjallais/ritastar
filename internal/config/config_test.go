package config

import (
	"os"
	"strings"
	"testing"
)

func clearRitaEnv(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		k, _, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(k, "RITA_") {
			continue
		}
		t.Setenv(k, "")
		if err := os.Unsetenv(k); err != nil {
			t.Fatalf("unset %s: %v", k, err)
		}
	}
}

func TestParseDefaultsAndOverrides(t *testing.T) {
	clearRitaEnv(t)
	t.Setenv("RITA_ENV", "prod")
	t.Setenv("RITA_HOST", "0.0.0.0")
	t.Setenv("RITA_PORT", "9090")
	t.Setenv("RITA_DATA_DIR", "/var/lib/ritastar")

	cfg, err := Parse(nil)
	if err != nil {
		t.Fatalf("Parse(nil): %v", err)
	}

	if cfg.IsDev() {
		t.Fatalf("expected IsDev() false when RITA_ENV=prod")
	}
	if cfg.Addr() != "0.0.0.0:9090" {
		t.Fatalf("unexpected Addr %q", cfg.Addr())
	}
	if cfg.BaseURL != "http://127.0.0.1:9090" {
		t.Fatalf("unexpected BaseURL %q", cfg.BaseURL)
	}
	if cfg.LogLevel != "info" || cfg.LogFormat != "json" {
		t.Fatalf("expected prod info/json logging defaults, got %s/%s", cfg.LogLevel, cfg.LogFormat)
	}
	if cfg.SQLitePath() != "/var/lib/ritastar/ritastar.sqlite" {
		t.Fatalf("unexpected SQLitePath %q", cfg.SQLitePath())
	}
	if cfg.NATSStoreDir() != "/var/lib/ritastar/nats" {
		t.Fatalf("unexpected NATSStoreDir %q", cfg.NATSStoreDir())
	}
	if cfg.Telemetry {
		t.Fatalf("expected Telemetry false by default in prod")
	}
}

func TestParseFlagPrecedence(t *testing.T) {
	clearRitaEnv(t)
	t.Setenv("RITA_PORT", "9090")

	cfg, err := Parse([]string{"--env=dev", "--port=4321", "--clear-read-model", "--trust-proxy"})
	if err != nil {
		t.Fatalf("Parse flags: %v", err)
	}

	if !cfg.IsDev() || cfg.Port != 4321 || !cfg.ClearReadModel || !cfg.TrustProxy || !cfg.Telemetry {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
	if cfg.LogLevel != "debug" || cfg.LogFormat != "text" {
		t.Fatalf("expected dev debug/text logging defaults, got %s/%s", cfg.LogLevel, cfg.LogFormat)
	}

	offInDev, err := Parse([]string{"--env=dev", "--telemetry=false"})
	if err != nil {
		t.Fatalf("Parse --telemetry=false: %v", err)
	}
	if offInDev.Telemetry {
		t.Fatalf("expected explicit --telemetry=false in dev to override default")
	}

	onInProd, err := Parse([]string{"--env=prod", "--telemetry"})
	if err != nil {
		t.Fatalf("Parse --telemetry in prod: %v", err)
	}
	if !onInProd.Telemetry {
		t.Fatalf("expected explicit --telemetry in prod to enable telemetry")
	}
}

func TestParseBootstrapAdminCredentials(t *testing.T) {
	clearRitaEnv(t)

	if _, err := Parse([]string{"--admin-email=admin@example.com"}); err == nil {
		t.Fatal("expected error when admin-email is set without admin-password")
	}
	if _, err := Parse([]string{"--admin-password=secretpass"}); err == nil {
		t.Fatal("expected error when admin-password is set without admin-email")
	}

	t.Setenv("RITA_ADMIN_EMAIL", " admin@example.com ")
	t.Setenv("RITA_ADMIN_PASSWORD", "supersecretpass")
	cfg, err := Parse(nil)
	if err != nil {
		t.Fatalf("Parse paired admin credentials: %v", err)
	}
	if cfg.AdminEmail != "admin@example.com" || cfg.AdminPassword != "supersecretpass" {
		t.Fatalf("unexpected admin config: email=%q", cfg.AdminEmail)
	}
}
