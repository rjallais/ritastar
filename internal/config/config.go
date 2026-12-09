package config

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/peterbourgon/ff/v4"
	"github.com/peterbourgon/ff/v4/ffhelp"
)

// Env selects development or production runtime behavior.
type Env string

const (
	EnvDev  Env = "dev"
	EnvProd Env = "prod"
)

// Config holds runtime application configuration populated from flags, RITA_* env vars, or a config file.
type Config struct {
	Env            string
	Host           string
	Port           int
	DataDir        string
	BaseURL        string
	LogLevel       string
	LogFormat      string
	NATSPort       int
	ClearReadModel bool
	TrustProxy     bool
	Telemetry      bool
	AdminEmail     string
	AdminPassword  string
	ConfigFile     string
}

// Parse parses configuration from args, environment variables (prefixed with RITA_), and optional config file.
func Parse(args []string) (Config, error) {
	cfg := Config{
		Env:       string(EnvDev),
		Host:      "127.0.0.1",
		Port:      8080,
		DataDir:   "./data",
		NATSPort:  -1,
		LogLevel:  "",
		LogFormat: "",
	}

	fs := ff.NewFlagSet("ritastar")
	fs.StringEnumVar(&cfg.Env, 'e', "env", "runtime environment: dev or prod", string(EnvDev), string(EnvProd))
	fs.StringVar(&cfg.Host, 0, "host", cfg.Host, "HTTP listen host")
	fs.IntVar(&cfg.Port, 'p', "port", cfg.Port, "HTTP listen port")
	fs.StringVar(&cfg.DataDir, 'd', "data-dir", cfg.DataDir, "directory for embedded NATS JetStream and SQLite files")
	fs.StringVar(&cfg.BaseURL, 0, "base-url", "", "public base URL (defaults to http://<host>:<port>)")
	fs.StringVar(&cfg.LogLevel, 'l', "log-level", "", "log level: debug, info, warn, error")
	fs.StringVar(&cfg.LogFormat, 0, "log-format", "", "log format: text or json")
	fs.IntVar(&cfg.NATSPort, 0, "nats-port", cfg.NATSPort, "embedded NATS TCP port (-1 for random free port)")
	fs.BoolVarDefault(&cfg.ClearReadModel, 0, "clear-read-model", false, "wipe SQLite read-model projections on startup (replay from JetStream, preserves sessions)")
	fs.BoolVarDefault(&cfg.TrustProxy, 0, "trust-proxy", false, "trust rightmost X-Forwarded-For IP for rate and stream limits")
	telemetryFlag := fs.BoolVarDefault(&cfg.Telemetry, 0, "telemetry", false, "enable /debug/telemetry JSON endpoint (defaults to true in dev)")
	fs.StringVar(&cfg.AdminEmail, 0, "admin-email", "", "optional bootstrap admin email (must pair with --admin-password)")
	fs.StringVar(&cfg.AdminPassword, 0, "admin-password", "", "optional bootstrap admin password (must pair with --admin-email)")
	fs.StringVar(&cfg.ConfigFile, 'c', "config", "", "optional plain 'key value' config file")

	err := ff.Parse(fs, args,
		ff.WithEnvVarPrefix("RITA"),
		ff.WithConfigFileFlag("config"),
		ff.WithConfigFileParser(ff.PlainParser),
	)
	if err != nil {
		if errors.Is(err, ff.ErrHelp) {
			return cfg, fmt.Errorf("%w\n%s", err, ffhelp.Flags(fs).String())
		}
		return cfg, fmt.Errorf("parse configuration: %w", err)
	}
	if extra := fs.GetArgs(); len(extra) > 0 {
		return cfg, fmt.Errorf("unexpected arguments: %s", strings.Join(extra, " "))
	}

	if cfg.IsDev() {
		cfg.LogLevel = cmp.Or(cfg.LogLevel, "debug")
		cfg.LogFormat = cmp.Or(cfg.LogFormat, "text")
	} else {
		cfg.LogLevel = cmp.Or(cfg.LogLevel, "info")
		cfg.LogFormat = cmp.Or(cfg.LogFormat, "json")
	}
	if !telemetryFlag.IsSet() {
		cfg.Telemetry = cfg.IsDev()
	}

	if cfg.BaseURL == "" {
		displayHost := cfg.Host
		if displayHost == "0.0.0.0" || displayHost == "::" {
			displayHost = "127.0.0.1"
		}
		cfg.BaseURL = "http://" + net.JoinHostPort(displayHost, strconv.Itoa(cfg.Port))
	}

	cfg.AdminEmail = strings.TrimSpace(cfg.AdminEmail)
	if (cfg.AdminEmail == "") != (cfg.AdminPassword == "") {
		return cfg, errors.New("admin-email and admin-password must both be set together")
	}

	return cfg, nil
}

// IsDev reports whether the application runs in development mode.
func (c Config) IsDev() bool {
	return c.Env == string(EnvDev)
}

// Addr returns the host:port HTTP listen address.
func (c Config) Addr() string {
	return net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
}

// SQLitePath returns the path to the SQLite read-model file.
func (c Config) SQLitePath() string {
	return filepath.Join(c.DataDir, "ritastar.sqlite")
}

// NATSStoreDir returns the directory used for embedded JetStream storage.
func (c Config) NATSStoreDir() string {
	return filepath.Join(c.DataDir, "nats")
}
