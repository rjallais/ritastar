package board

import (
	"context"
	"errors"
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
	// Captured before any Close: after a later restart this subscription
	// must stay closed instead of resuming against the reopened hub.
	preCloseSub := svc.Broadcaster().Subscribe(DefaultScope)
	_, preCloseGen := preCloseSub.State()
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

	// A successful restart after Close reopens notification publishing and
	// invalidates pre-restart render revisions, while subscriptions created
	// before the Close stay closed.
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("restart Start after Close: %v", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("svc.Ready after restart: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, 2*time.Second)
	_, _, waitErr := preCloseSub.WaitAfterGen(waitCtx, preCloseGen)
	cancelWait()
	if !errors.Is(waitErr, ErrBroadcasterClosed) {
		t.Fatalf("pre-close subscription WaitAfterGen after restart = %v, want ErrBroadcasterClosed", waitErr)
	}
	preCloseSub.Close()

	// CreateItem's own projection wait is bounded (2s) and can expire
	// before a healthy reactor commits, so subscribe first and wait for
	// the publication explicitly instead of asserting revision/snapshot
	// state immediately after the create returns.
	revBefore := svc.Broadcaster().Revision()
	restartSub := svc.Broadcaster().Subscribe(DefaultScope)
	_, restartGen := restartSub.State()
	if _, err := svc.CreateItem(ctx, "After restart", "alice"); err != nil {
		t.Fatalf("CreateItem after restart: %v", err)
	}
	waitCtx, cancelWait = context.WithTimeout(ctx, 5*time.Second)
	_, _, waitErr = restartSub.WaitAfterGen(waitCtx, restartGen)
	cancelWait()
	if waitErr != nil {
		t.Fatalf("post-restart subscription wait: %v", waitErr)
	}
	restartSub.Close()
	if revAfter := svc.Broadcaster().Revision(); revAfter <= revBefore {
		t.Fatalf("render revision after post-restart item = %d, want > %d", revAfter, revBefore)
	}

	deadline := time.Now().Add(5 * time.Second)
	found := false
	for !found {
		snap, err := svc.Snapshot(ctx)
		if err != nil {
			t.Fatalf("Snapshot after restart: %v", err)
		}
		for _, item := range snap.Items {
			if item.Title == "After restart" {
				found = true
			}
		}
		if !found {
			if time.Now().After(deadline) {
				t.Fatalf("expected post-restart item in snapshot within 5s, got %d items", len(snap.Items))
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	if err := svc.Close(ctx); err != nil {
		t.Fatalf("final svc.Close after restart: %v", err)
	}
	if err := svc.Ready(ctx); err == nil {
		t.Fatal("expected svc.Ready to fail after final Close")
	}
}
