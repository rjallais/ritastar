package main

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"ritastar/internal/db"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

func TestRunRoutesAndHelp(t *testing.T) {
	var helpOut bytes.Buffer
	if err := run([]string{"help"}, strings.NewReader(""), &helpOut, io.Discard); err != nil {
		t.Fatalf("run(help): %v", err)
	}
	if !strings.Contains(helpOut.String(), "admin create") || !strings.Contains(helpOut.String(), "routes") {
		t.Fatalf("unexpected help output: %q", helpOut.String())
	}

	if err := run([]string{"bogus"}, strings.NewReader(""), io.Discard, io.Discard); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}

	var devRoutes bytes.Buffer
	if err := run([]string{"routes", "--env=dev"}, strings.NewReader(""), &devRoutes, io.Discard); err != nil {
		t.Fatalf("run(routes dev): %v", err)
	}
	for _, want := range []string{"GET", "/debug/telemetry", "/login", "auth", "/board/replay", "admin"} {
		if !strings.Contains(devRoutes.String(), want) {
			t.Errorf("dev routes output missing %q:\n%s", want, devRoutes.String())
		}
	}

	var prodRoutes bytes.Buffer
	if err := run([]string{"routes", "--env=prod"}, strings.NewReader(""), &prodRoutes, io.Discard); err != nil {
		t.Fatalf("run(routes prod): %v", err)
	}
	if strings.Contains(prodRoutes.String(), "/debug/telemetry") {
		t.Fatalf("prod routes without --telemetry unexpectedly listed /debug/telemetry:\n%s", prodRoutes.String())
	}
}

func TestRunAdminCreateAndReplay(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	// 1. Seed JetStream event + SQLite item, then corrupt projected title.
	store, err := db.Open(ctx, filepath.Join(dataDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         -1,
		StoreDir:     filepath.Join(dataDir, "nats"),
		ReadyTimeout: 5 * time.Second,
		Logger:       log,
	})
	if err != nil {
		t.Fatalf("embeddednats.Start: %v", err)
	}
	reg, err := board.RegisterEvents()
	if err != nil {
		t.Fatalf("RegisterEvents: %v", err)
	}
	mgr, err := rita.New(natsSrv.Conn(), rita.WithRegistry(reg), rita.WithLogger(log))
	if err != nil {
		t.Fatalf("rita.New: %v", err)
	}
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    "ritastar",
		Storage: jetstream.FileStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	svc := board.NewService(es, store, log, board.WithStreamIdentity(js, "ES_ritastar"))
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "CLI replay survived", "ops"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	if err := store.WriteTX(ctx, func(tx *sqlite.Conn) error {
		return sqlitex.ExecuteTransient(tx, "UPDATE items SET title = 'Corrupted'", nil)
	}); err != nil {
		t.Fatalf("corrupt item: %v", err)
	}
	_ = svc.Close(ctx)
	_ = natsSrv.Close()
	_ = store.Close()

	// 2. Provision admin via `admin create --password-stdin`, verify idempotency & validation.
	if err := run([]string{"admin", "create", "--data-dir", dataDir, "--email", "ops@example.com"}, strings.NewReader(""), io.Discard, io.Discard); err == nil {
		t.Fatal("expected error when no password is provided")
	}
	if err := run([]string{"admin", "create", "--data-dir", dataDir, "--email", "ops@example.com", "--password", "abc12345", "--password-stdin"}, strings.NewReader("abc12345\n"), io.Discard, io.Discard); err == nil {
		t.Fatal("expected error when both --password and --password-stdin are set")
	}

	var createOut bytes.Buffer
	if err := run([]string{"admin", "create", "--data-dir", dataDir, "--email", "ops@example.com", "--name", "Ops", "--password-stdin"}, strings.NewReader("ops-pass-123\n"), &createOut, io.Discard); err != nil {
		t.Fatalf("admin create: %v", err)
	}
	if !strings.Contains(createOut.String(), "created admin user ops@example.com") {
		t.Fatalf("unexpected admin create output: %q", createOut.String())
	}

	var dupOut bytes.Buffer
	if err := run([]string{"admin", "create", "--data-dir", dataDir, "--email", "ops@example.com", "--password-stdin"}, strings.NewReader("ops-pass-123\n"), &dupOut, io.Discard); err != nil {
		t.Fatalf("duplicate admin create: %v", err)
	}
	if !strings.Contains(dupOut.String(), "already exists") {
		t.Fatalf("unexpected duplicate admin output: %q", dupOut.String())
	}

	memberStore, err := db.Open(ctx, filepath.Join(dataDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("reopen sqlite for member seed: %v", err)
	}
	if _, err := auth.NewService(memberStore, log, auth.WithHashParams(auth.TestHashParams())).Register(ctx, "member@example.com", "Member", "member-pass-123"); err != nil {
		_ = memberStore.Close()
		t.Fatalf("Register member: %v", err)
	}
	_ = memberStore.Close()

	var memberOut bytes.Buffer
	err = run([]string{"admin", "create", "--data-dir", dataDir, "--email", "member@example.com", "--password-stdin"}, strings.NewReader("member-pass-123\n"), &memberOut, io.Discard)
	if !errors.Is(err, auth.ErrAccountNotAdmin) || memberOut.Len() != 0 {
		t.Fatalf("admin create for existing member = (out=%q, err=%v), want empty stdout and ErrAccountNotAdmin", memberOut.String(), err)
	}

	// 3. Run `ritastar replay` and verify items are rebuilt while users remain intact.
	var replayOut bytes.Buffer
	if err := run([]string{"replay", "--data-dir", dataDir}, strings.NewReader(""), &replayOut, io.Discard); err != nil {
		t.Fatalf("run(replay): %v", err)
	}
	if !strings.Contains(replayOut.String(), "items=1 events=1 checkpoint_seq=1") {
		t.Fatalf("unexpected replay output: %q", replayOut.String())
	}

	verifyStore, err := db.Open(ctx, filepath.Join(dataDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("reopen sqlite: %v", err)
	}
	defer func() { _ = verifyStore.Close() }()

	authSvc := auth.NewService(verifyStore, log)
	u, err := authSvc.Authenticate(ctx, "ops@example.com", "ops-pass-123")
	if err != nil || !u.IsAdmin() || u.DisplayName != "Ops" {
		t.Fatalf("admin user did not survive replay: user=%+v err=%v", u, err)
	}
}
