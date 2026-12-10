package board

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"ritastar/internal/db"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
)

func TestServiceReplayTimeoutRecoversReadinessOnLateCatchup(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         -1,
		StoreDir:     filepath.Join(tmpDir, "nats"),
		ReadyTimeout: 5 * time.Second,
		Logger:       log,
	})
	if err != nil {
		t.Fatalf("embeddednats.Start: %v", err)
	}
	t.Cleanup(func() { _ = natsSrv.Close() })

	reg, err := RegisterEvents()
	if err != nil {
		t.Fatalf("RegisterEvents: %v", err)
	}
	mgr, err := rita.New(natsSrv.Conn(), rita.WithRegistry(reg), rita.WithLogger(log))
	if err != nil {
		t.Fatalf("rita.New: %v", err)
	}
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    "ritastar-replay-timeout",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log)
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})

	const totalItems = 3
	for i := range totalItems {
		if _, err := svc.CreateItem(ctx, fmt.Sprintf("Item %d", i), "alice"); err != nil {
			t.Fatalf("CreateItem %d: %v", i, err)
		}
	}

	// Deterministically gate reactor projection until Replay returns its catch-up timeout.
	releaseProjection := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseProjection) }) }
	t.Cleanup(func() {
		svc.beforeProject.Store(nil)
		release()
	})

	gate := func(pctx context.Context) {
		select {
		case <-releaseProjection:
		case <-pctx.Done():
		}
	}
	svc.beforeProject.Store(&gate)
	svc.replayWaitTimeout = 20 * time.Millisecond

	if err := svc.Replay(ctx); err == nil {
		t.Fatal("expected Replay catch-up timeout error while projection is gated")
	}
	if err := svc.Ready(ctx); err == nil {
		t.Fatal("expected svc.Ready(ctx) to fail before gated catch-up completes")
	}

	svc.beforeProject.Store(nil)
	release()

	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == totalItems && svc.Ready(ctx) == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected late catch-up to restore readiness and %d items (readyErr=%v, snapErr=%v, items=%d)",
				totalItems, svc.Ready(ctx), snapErr, len(snap.Items))
		}
		time.Sleep(15 * time.Millisecond)
	}

	svc.replayWaitTimeout = defaultReplayWaitTimeout
	if err := svc.Replay(ctx); err != nil {
		t.Fatalf("second Replay after catch-up: %v", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("expected svc.Ready(ctx) nil after clean second Replay, got %v", err)
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := svc.Close(closeCtx); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}
	if err := svc.Ready(ctx); err == nil {
		t.Fatal("expected svc.Ready(ctx) to fail after Close")
	}
}

func TestServiceCloseUnderLifecycleLock(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         -1,
		StoreDir:     filepath.Join(tmpDir, "nats"),
		ReadyTimeout: 5 * time.Second,
		Logger:       log,
	})
	if err != nil {
		t.Fatalf("embeddednats.Start: %v", err)
	}
	t.Cleanup(func() { _ = natsSrv.Close() })

	reg, err := RegisterEvents()
	if err != nil {
		t.Fatalf("RegisterEvents: %v", err)
	}
	mgr, err := rita.New(natsSrv.Conn(), rita.WithRegistry(reg), rita.WithLogger(log))
	if err != nil {
		t.Fatalf("rita.New: %v", err)
	}
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    "ritastar-close-lock",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log)
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("initial svc.Start: %v", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("svc.Ready after Start: %v", err)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}
	if err := svc.Ready(ctx); err == nil {
		t.Fatal("expected svc.Ready to fail after Close")
	}

	for i := range 5 {
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := svc.Start(ctx, false); err != nil {
				t.Errorf("iter %d Start: %v", i, err)
			}
		})
		wg.Go(func() {
			if err := svc.Close(ctx); err != nil {
				t.Errorf("iter %d Close: %v", i, err)
			}
		})
		wg.Wait()

		if err := svc.Close(ctx); err != nil {
			t.Fatalf("iter %d final Close: %v", i, err)
		}
		if err := svc.Ready(ctx); err == nil {
			t.Fatalf("iter %d: Ready unexpectedly succeeded after Close when reactor is nil", i)
		}
	}
}
