package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"uuid"

	"ritastar/internal/config"
	"ritastar/internal/datastarstream"
	"ritastar/internal/db"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
	"ritastar/internal/router"
	"ritastar/internal/static"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/alexedwards/scs/v2"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/peterbourgon/ff/v4"
	"github.com/peterbourgon/ff/v4/ffhelp"
	"github.com/synadia-labs/rita"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, ff.ErrHelp) {
			fmt.Fprintln(os.Stdout, err)
			return
		}
		_, _ = fmt.Fprintf(os.Stderr, "ritastar: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdin io.Reader, stdout, _ io.Writer) error {
	if len(args) == 0 {
		return runServe(nil)
	}
	switch args[0] {
	case "serve":
		return runServe(args[1:])
	case "routes":
		return runRoutes(args[1:], stdout)
	case "replay":
		return runReplay(args[1:], stdout)
	case "admin":
		return runAdmin(args[1:], stdin, stdout)
	case "help", "-h", "--help":
		printHelp(stdout)
		return nil
	default:
		if strings.HasPrefix(args[0], "-") {
			return runServe(args)
		}
		return fmt.Errorf("unknown subcommand %q (run 'ritastar help' for usage)", args[0])
	}
}

func printHelp(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: ritastar [subcommand] [flags]

Subcommands:
  serve         Start the HTTP server (default when no subcommand is given)
  routes        Print mounted HTTP routes and rate-limit classes
  replay        Rebuild the SQLite read model from NATS JetStream
  admin create  Provision an admin user in SQLite
  help          Show this help message

Run 'ritastar serve --help', 'ritastar admin create --help', or 'ritastar replay --help' for flags.`)
}

func runServe(args []string) error {
	cfg, err := config.Parse(args)
	if err != nil {
		return err
	}

	log := logger.New(logger.Options{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
	})
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// --clear-read-model resets only projection tables via boardSvc.Start(ctx, true)
	// so durable operational state such as active SQLite sessions and users survives replays.
	store, err := db.Open(ctx, cfg.SQLitePath(), false)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			log.Error("close sqlite store", slog.Any("error", closeErr))
		}
	}()

	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         cfg.NATSPort,
		StoreDir:     cfg.NATSStoreDir(),
		ReadyTimeout: 10 * time.Second,
		Logger:       log,
	})
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := natsSrv.Close(); closeErr != nil {
			log.Error("close embedded NATS", slog.Any("error", closeErr))
		}
	}()

	reg, err := board.RegisterEvents()
	if err != nil {
		return fmt.Errorf("register rita events: %w", err)
	}

	mgr, err := rita.New(natsSrv.Conn(),
		rita.WithRegistry(reg),
		rita.WithLogger(log),
	)
	if err != nil {
		return fmt.Errorf("create rita manager: %w", err)
	}

	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:        "ritastar",
		Description: "ritastar application event store",
		Storage:     jetstream.FileStorage,
	})
	if err != nil {
		return err
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		return fmt.Errorf("create jetstream context: %w", err)
	}
	boardSvc := board.NewService(es, store, log, board.WithStreamIdentity(js, "ES_ritastar"))
	if err := boardSvc.Start(ctx, cfg.ClearReadModel); err != nil {
		return err
	}
	boardClosed := false
	defer func() {
		if !boardClosed {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = boardSvc.Close(closeCtx)
		}
	}()

	authSvc := auth.NewService(store, log)
	if cfg.AdminEmail != "" && cfg.AdminPassword != "" {
		created, err := authSvc.EnsureAdmin(ctx, cfg.AdminEmail, "", cfg.AdminPassword)
		if err != nil {
			return fmt.Errorf("bootstrap admin user: %w", err)
		}
		if created {
			log.Info("bootstrapped admin user", slog.String("email", cfg.AdminEmail))
		}
	}

	sessionStore := db.NewSessionStore(ctx, store, 5*time.Minute, log)
	defer sessionStore.Close()

	sessions := scs.New()
	sessions.Store = sessionStore
	sessions.HashTokenInStore = true
	sessions.Lifetime = 24 * time.Hour
	sessions.Cookie.Name = "ritastar_session"
	sessions.Cookie.HttpOnly = true
	sessions.Cookie.SameSite = http.SameSiteLaxMode
	sessions.Cookie.Secure = !cfg.IsDev()
	sessions.ErrorFunc = func(w http.ResponseWriter, r *http.Request, err error) {
		log.ErrorContext(r.Context(), "session middleware error", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	}

	g, gctx := errgroup.WithContext(ctx)

	bootID := uuid.New().String()[:8]
	handler, err := router.New(router.Options{
		Config:      cfg,
		BootID:      bootID,
		Board:       boardSvc,
		Auth:        authSvc,
		Sessions:    sessions,
		Logger:      log,
		ShutdownCtx: gctx,
		ReadyChecks: []router.ReadyCheck{
			{Name: "sqlite", Check: store.Ping},
			{Name: "nats", Check: func(context.Context) error { return natsSrv.Ready() }},
			{Name: "board", Check: boardSvc.Ready},
		},
	})
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:              cfg.Addr(),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	g.Go(func() error {
		st := static.CurrentStats()
		log.Info("HTTP server listening",
			slog.String("url", cfg.BaseURL),
			slog.String("env", cfg.Env),
			slog.String("nats_url", natsSrv.ClientURL()),
			slog.String("sqlite", store.Path()),
			slog.Bool("telemetry", cfg.Telemetry),
			slog.Int("static_assets", st.Assets),
			slog.Int64("static_raw_bytes", st.RawBytes),
			slog.Int64("static_br_bytes", st.BrotliBytes),
			slog.Int64("static_zstd_bytes", st.ZstdBytes),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http listen: %w", err)
		}
		return nil
	})

	g.Go(func() error {
		<-gctx.Done()
		log.Info("shutting down gracefully")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var errs []error
		if err := srv.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown http server: %w", err))
		}
		boardClosed = true
		if err := boardSvc.Close(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("unbind board reactor: %w", err))
		}

		sseStats := datastarstream.Stats()
		bStats := boardSvc.Broadcaster().Stats()
		log.Info("hypermedia telemetry summary",
			slog.Uint64("streams_opened", sseStats.StreamsOpened),
			slog.Uint64("sse_raw_bytes", sseStats.RawBytes),
			slog.Uint64("sse_wire_bytes", sseStats.WireBytes),
			slog.Float64("sse_savings_ratio", sseStats.SavingsRatio),
			slog.Uint64("broadcaster_publishes", bStats.Publishes),
			slog.Uint64("broadcaster_releases", bStats.Releases),
			slog.Uint64("broadcaster_coalesced", bStats.Coalesced),
		)
		return errors.Join(errs...)
	})

	return g.Wait()
}

func runRoutes(args []string, stdout io.Writer) error {
	cfg, err := config.Parse(args)
	if err != nil {
		return err
	}

	discard := slog.New(slog.DiscardHandler)
	handler, err := router.New(router.Options{
		Config:   cfg,
		BootID:   "routes",
		Board:    board.NewService(nil, nil, discard),
		Auth:     auth.NewService(nil, discard, auth.WithHashParams(auth.TestHashParams())),
		Sessions: scs.New(),
		Logger:   discard,
	})
	if err != nil {
		return fmt.Errorf("build router for inspection: %w", err)
	}

	routes, err := router.InspectRoutes(handler)
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "METHOD\tPATH\tLIMIT")
	for _, rt := range routes {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\n", rt.Method, rt.Path, rt.Class.String())
	}
	return tw.Flush()
}

func runAdmin(args []string, stdin io.Reader, stdout io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(stdout, "Usage: ritastar admin create --email <email> (--password <pw> | --password-stdin) [--name <name>] [--data-dir <dir>]")
		return nil
	}
	if args[0] != "create" {
		return fmt.Errorf("unknown admin subcommand %q (expected 'create')", args[0])
	}

	var (
		dataDir       = "./data"
		email         string
		name          = "Admin"
		password      string
		passwordStdin bool
	)
	fs := ff.NewFlagSet("ritastar admin create")
	fs.StringVar(&dataDir, 'd', "data-dir", dataDir, "directory containing ritastar.sqlite")
	fs.StringVar(&email, 0, "email", "", "admin email address")
	fs.StringVar(&name, 0, "name", name, "admin display name")
	fs.StringVar(&password, 0, "password", "", "admin password (prefer --password-stdin in scripts)")
	fs.BoolVarDefault(&passwordStdin, 0, "password-stdin", false, "read admin password from standard input")

	if err := ff.Parse(fs, args[1:], ff.WithEnvVarPrefix("RITA")); err != nil {
		if errors.Is(err, ff.ErrHelp) {
			return fmt.Errorf("%w\n%s", err, ffhelp.Flags(fs).String())
		}
		return fmt.Errorf("parse admin create flags: %w", err)
	}

	if strings.TrimSpace(email) == "" {
		return errors.New("admin create requires --email")
	}
	if password != "" && passwordStdin {
		return errors.New("specify either --password or --password-stdin, not both")
	}
	if passwordStdin {
		line, err := bufio.NewReader(stdin).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("read password from stdin: %w", err)
		}
		password = strings.TrimRight(line, "\r\n")
	}
	if password == "" {
		return errors.New("admin create requires --password or --password-stdin")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := db.Open(ctx, filepath.Join(dataDir, "ritastar.sqlite"), false)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	authSvc := auth.NewService(store, slog.New(slog.DiscardHandler))
	created, err := authSvc.EnsureAdmin(ctx, email, name, password)
	if err != nil {
		return err
	}
	if created {
		_, _ = fmt.Fprintf(stdout, "created admin user %s\n", strings.ToLower(strings.TrimSpace(email)))
	} else {
		_, _ = fmt.Fprintf(stdout, "admin user %s already exists\n", strings.ToLower(strings.TrimSpace(email)))
	}
	return nil
}

func runReplay(args []string, stdout io.Writer) error {
	var (
		dataDir   = "./data"
		natsPort  = -1
		logLevel  = "info"
		logFormat = "text"
	)
	fs := ff.NewFlagSet("ritastar replay")
	fs.StringVar(&dataDir, 'd', "data-dir", dataDir, "directory for embedded NATS JetStream and SQLite files")
	fs.IntVar(&natsPort, 0, "nats-port", natsPort, "embedded NATS TCP port (-1 for random free port)")
	fs.StringVar(&logLevel, 'l', "log-level", logLevel, "log level: debug, info, warn, error")
	fs.StringVar(&logFormat, 0, "log-format", logFormat, "log format: text or json")

	if err := ff.Parse(fs, args, ff.WithEnvVarPrefix("RITA")); err != nil {
		if errors.Is(err, ff.ErrHelp) {
			return fmt.Errorf("%w\n%s", err, ffhelp.Flags(fs).String())
		}
		return fmt.Errorf("parse replay flags: %w", err)
	}

	log := logger.New(logger.Options{
		Level:  logLevel,
		Format: logFormat,
		Output: io.Discard,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	store, err := db.Open(ctx, filepath.Join(dataDir, "ritastar.sqlite"), false)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         natsPort,
		StoreDir:     filepath.Join(dataDir, "nats"),
		ReadyTimeout: 10 * time.Second,
		Logger:       log,
	})
	if err != nil {
		return err
	}
	defer func() { _ = natsSrv.Close() }()

	reg, err := board.RegisterEvents()
	if err != nil {
		return fmt.Errorf("register rita events: %w", err)
	}
	mgr, err := rita.New(natsSrv.Conn(), rita.WithRegistry(reg), rita.WithLogger(log))
	if err != nil {
		return fmt.Errorf("create rita manager: %w", err)
	}
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:        "ritastar",
		Description: "ritastar application event store",
		Storage:     jetstream.FileStorage,
	})
	if err != nil {
		return err
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		return fmt.Errorf("create jetstream context: %w", err)
	}
	boardSvc := board.NewService(es, store, log, board.WithStreamIdentity(js, "ES_ritastar"))
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer closeCancel()
		_ = boardSvc.Close(closeCtx)
	}()

	if err := boardSvc.Replay(ctx); err != nil {
		return err
	}
	snap, err := boardSvc.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("snapshot after replay: %w", err)
	}
	_, _ = fmt.Fprintf(stdout, "replayed board read model: items=%d events=%d checkpoint_seq=%d\n",
		len(snap.Items), len(snap.Events), snap.CheckpointSeq)
	return nil
}
