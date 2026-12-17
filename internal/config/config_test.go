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

// TestParsePrecedenceDecisionTable covers the precedence interactions that
// single-input partitions miss: flag > env > built-in default, per setting,
// further crossed with dev/prod mode defaults for log level/format and
// telemetry. Each row is one decision rule; see docs/TEST_DESIGN.md.
func TestParsePrecedenceDecisionTable(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		args        []string
		wantDev     bool
		wantPort    int
		wantTelem   bool
		wantLevel   string
		wantFormat  string
		wantErrPart string // substring of expected error; "" means success
	}{
		{
			name: "rule=default-mode-is-dev", wantDev: true, wantPort: 8080,
			wantTelem: true, wantLevel: "debug", wantFormat: "text",
		},
		{
			name: "rule=env-selects-prod", env: map[string]string{"RITA_ENV": "prod"},
			wantDev: false, wantPort: 8080, wantTelem: false, wantLevel: "info", wantFormat: "json",
		},
		{
			name: "rule=env-sets-port-when-no-flag", env: map[string]string{"RITA_ENV": "prod", "RITA_PORT": "9090"},
			wantDev: false, wantPort: 9090, wantTelem: false, wantLevel: "info", wantFormat: "json",
		},
		{
			name: "rule=flag-port-beats-env-port", env: map[string]string{"RITA_ENV": "prod", "RITA_PORT": "9090"},
			args:    []string{"--port=4321"},
			wantDev: false, wantPort: 4321, wantTelem: false, wantLevel: "info", wantFormat: "json",
		},
		{
			name: "rule=flag-env-beats-env-env", env: map[string]string{"RITA_ENV": "dev"},
			args:    []string{"--env=prod"},
			wantDev: false, wantPort: 8080, wantTelem: false, wantLevel: "info", wantFormat: "json",
		},
		{
			name: "rule=prod-flag-telemetry-beats-mode-default", env: map[string]string{"RITA_ENV": "prod"},
			args:    []string{"--telemetry"},
			wantDev: false, wantPort: 8080, wantTelem: true, wantLevel: "info", wantFormat: "json",
		},
		{
			name:    "rule=dev-flag-telemetry-off-beats-mode-default",
			args:    []string{"--telemetry=false"},
			wantDev: true, wantPort: 8080, wantTelem: false, wantLevel: "debug", wantFormat: "text",
		},
		{
			name: "rule=env-telemetry-on-in-prod", env: map[string]string{"RITA_ENV": "prod", "RITA_TELEMETRY": "true"},
			wantDev: false, wantPort: 8080, wantTelem: true, wantLevel: "info", wantFormat: "json",
		},
		{
			name: "rule=env-telemetry-off-in-dev", env: map[string]string{"RITA_TELEMETRY": "false"},
			wantDev: true, wantPort: 8080, wantTelem: false, wantLevel: "debug", wantFormat: "text",
		},
		{
			name: "rule=explicit-log-settings-beat-mode-defaults", env: map[string]string{"RITA_ENV": "prod"},
			args:    []string{"--log-level=warn", "--log-format=text"},
			wantDev: false, wantPort: 8080, wantTelem: false, wantLevel: "warn", wantFormat: "text",
		},
		{
			name: "rule=invalid-env-port-rejected", env: map[string]string{"RITA_PORT": "not-a-port"},
			wantErrPart: "parse configuration",
		},
		{
			name: "rule=invalid-env-value-rejected", env: map[string]string{"RITA_ENV": "staging"},
			wantErrPart: "parse configuration",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearRitaEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			cfg, err := Parse(tc.args)
			if tc.wantErrPart != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrPart) {
					t.Fatalf("Parse(%v) err = %v, want error containing %q", tc.args, err, tc.wantErrPart)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%v): %v", tc.args, err)
			}
			if cfg.IsDev() != tc.wantDev || cfg.Port != tc.wantPort || cfg.Telemetry != tc.wantTelem ||
				cfg.LogLevel != tc.wantLevel || cfg.LogFormat != tc.wantFormat {
				t.Fatalf("Parse(%v) = dev=%v port=%d telemetry=%v log=%s/%s, want dev=%v port=%d telemetry=%v log=%s/%s",
					tc.args, cfg.IsDev(), cfg.Port, cfg.Telemetry, cfg.LogLevel, cfg.LogFormat,
					tc.wantDev, tc.wantPort, tc.wantTelem, tc.wantLevel, tc.wantFormat)
			}
		})
	}
}
