package board

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ritastar/internal/db"
	"ritastar/internal/db/zz"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
	"zombiezen.com/go/sqlite"
)

func streamIdentityOption(t *testing.T, conn *nats.Conn, eventStore string) ServiceOption {
	t.Helper()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	return WithStreamIdentity(js, "ES_"+eventStore)
}

func TestReactorConfigAllowsRejectedBindingsToRetry(t *testing.T) {
	cfg := reactorConfig()
	if cfg.MaxAckPending != 1 {
		t.Fatalf("reactor MaxAckPending = %d, want serial delivery (1)", cfg.MaxAckPending)
	}
	if cfg.MaxDeliver != -1 {
		t.Fatalf("reactor MaxDeliver = %d, want unlimited retries (-1)", cfg.MaxDeliver)
	}
}

func TestServiceReplayTimeoutRecoversReadinessOnLateCatchup(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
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

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-replay-timeout"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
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
		if _, _, err := svc.CreateItem(ctx, fmt.Sprintf("Item %d", i), "alice"); err != nil {
			t.Fatalf("CreateItem %d: %v", i, err)
		}
	}

	// An idempotent retry with the same submission identity reuses the
	// original actor when the actor was resolved from mutable preference,
	// but an explicit actor/title change under that identity still conflicts.
	const retryID = "client-retry-1"
	epoch := svc.StreamEpoch()
	if res, err := svc.CreateItemWithID(ctx, retryID, "Retry item", "alice", true, new(epoch)); err != nil || !res.Appended {
		t.Fatalf("initial client-ID append = (%+v, err=%v), want (appended=true, nil)", res, err)
	}
	if res, err := svc.CreateItemWithID(ctx, retryID, "Retry item", "bob", false, new(epoch)); err != nil || res.Appended || res.ID != retryID {
		t.Fatalf("retry with changed implicit preference = (%+v, err=%v), want original id, appended=false, nil", res, err)
	}
	if _, err := svc.CreateItemWithID(ctx, retryID, "Retry item", "bob", true, new(epoch)); !errors.Is(err, ErrItemAlreadyExists) {
		t.Fatalf("retry with explicit actor change err = %v, want ErrItemAlreadyExists", err)
	}
	if _, err := svc.CreateItemWithID(ctx, retryID, "Changed title", "alice", false, new(epoch)); !errors.Is(err, ErrItemAlreadyExists) {
		t.Fatalf("retry with changed title err = %v, want ErrItemAlreadyExists", err)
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
		if snapErr == nil && len(snap.Items) == totalItems+1 && svc.Ready(ctx) == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected late catch-up to restore readiness and %d items (readyErr=%v, snapErr=%v, items=%d)",
				totalItems+1, svc.Ready(ctx), snapErr, len(snap.Items))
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

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-close-lock"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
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
	if _, _, err := svc.CreateItem(ctx, "After restart", "alice"); err != nil {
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

func TestReplayPreClearProvisionFailurePreservesProjectionSeq(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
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
		Name:    "ritastar-preclear-fail",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-preclear-fail"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})

	if _, _, err := svc.CreateItem(ctx, "Item A", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	var seqBefore uint64
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, err := svc.Snapshot(ctx)
		seqBefore, _ = svc.Broadcaster().State()
		if err == nil && snap.CheckpointSeq >= 1 && seqBefore >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for initial item projection")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Shut down NATS so Replay fails during reactor provisioning BEFORE clearing SQLite.
	_ = natsSrv.Close()

	replayCtx, cancelReplay := context.WithTimeout(ctx, 2*time.Second)
	defer cancelReplay()
	err = svc.Replay(replayCtx)
	if err == nil {
		t.Fatal("expected Replay to fail when JetStream is unavailable")
	}
	if !strings.Contains(err.Error(), "provision reactor") {
		t.Fatalf("expected Replay to fail during reactor provisioning, got: %v", err)
	}

	// SQLite and the broadcaster sequence must both retain their pre-failure position.
	snap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after failed Replay: %v", err)
	}
	if snap.CheckpointSeq != seqBefore || len(snap.Items) != 1 {
		t.Fatalf("expected intact SQLite projection (seq=%d, items=1), got seq=%d items=%d", seqBefore, snap.CheckpointSeq, len(snap.Items))
	}
	if seqAfter, _ := svc.Broadcaster().State(); seqAfter != seqBefore {
		t.Fatalf("broadcaster sequence after pre-clear Replay failure = %d, want preserved %d", seqAfter, seqBefore)
	}
	waitCtx, cancelWait := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelWait()
	if err := svc.Broadcaster().WaitAtLeast(waitCtx, seqBefore); err != nil {
		t.Fatalf("WaitAtLeast(%d) after pre-clear Replay failure = %v, want nil", seqBefore, err)
	}
}

func TestReplayRejectsTruncatedStreamHistory(t *testing.T) {
	t.Parallel()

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
		Name:    "ritastar-truncated-replay",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-truncated-replay"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem 1: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 2", "alice"); err != nil {
		t.Fatalf("CreateItem 2: %v", err)
	}

	var baseline Snapshot
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 2 {
			baseline = snap
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for both items to project (last len=%d, err=%v)", len(snap.Items), snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Discard sequence 1 from the stream so JetStream no longer has full history.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-truncated-replay")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("stream.Purge(keep=1): %v", err)
	}

	err = svc.Replay(ctx)
	if err == nil || !strings.Contains(err.Error(), "stream history") {
		t.Fatalf("Replay with truncated history err = %v, want stream history error", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after rejected Replay = %v, want incumbent projector intact", err)
	}
	snap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after rejected Replay: %v", err)
	}
	if !reflect.DeepEqual(snap, baseline) {
		t.Fatalf("Snapshot after rejected Replay = %+v, want unchanged baseline %+v", snap, baseline)
	}

	// Forced Start must also reject truncated history without disturbing the incumbent.
	err = svc.Start(ctx, true)
	if err == nil || !strings.Contains(err.Error(), "stream history") {
		t.Fatalf("Start(true) with truncated history err = %v, want stream history error", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after rejected Start(true) = %v, want incumbent projector intact", err)
	}
	snapDuringIncumbent, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after rejected Start(true) = %v, want incumbent readable", err)
	}
	if !reflect.DeepEqual(snapDuringIncumbent, baseline) {
		t.Fatalf("Snapshot after rejected Start(true) = %+v, want unchanged baseline %+v", snapDuringIncumbent, baseline)
	}

	// Retained Start must also reject when a live row lacks recoverable command-side history.
	err = svc.Start(ctx, false)
	if err == nil || !strings.Contains(err.Error(), "stream history") {
		t.Fatalf("Start(false) with unrecoverable live row err = %v, want stream history error", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after rejected Start(false) = %v, want incumbent projector intact", err)
	}
	snapAfterStart, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after rejected Start(false): %v", err)
	}
	if !reflect.DeepEqual(snapAfterStart, baseline) {
		t.Fatalf("Snapshot after rejected Start(false) = %+v, want unchanged baseline %+v", snapAfterStart, baseline)
	}
}

func TestRetainedStartSucceedsWhenTruncationAffectsOnlyDeletedItems(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-deleted-only-truncation",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-deleted-only-truncation"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	deletedID, _, err := svc.CreateItem(ctx, "Deleted Item", "alice")
	if err != nil {
		t.Fatalf("CreateItem deleted: %v", err)
	}
	if _, _, err := svc.DeleteItem(ctx, deletedID, "alice", nil); err != nil {
		t.Fatalf("DeleteItem: %v", err)
	}
	liveID, _, err := svc.CreateItem(ctx, "Live Item", "alice")
	if err != nil {
		t.Fatalf("CreateItem live: %v", err)
	}

	var baseline Snapshot
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 1 && snap.Items[0].Id == liveID {
			baseline = snap
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for live item projection (last len=%d, err=%v)", len(snap.Items), snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Purge sequences 1..2 (Deleted Item create+delete), keeping sequence 3 (Live Item).
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-deleted-only-truncation")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("stream.Purge(keep=1): %v", err)
	}

	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("Start(false) when truncation affects only deleted items err = %v, want nil", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after retained Start(false) = %v, want nil", err)
	}
	snapAfterStart, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after retained Start(false): %v", err)
	}
	if !reflect.DeepEqual(snapAfterStart, baseline) {
		t.Fatalf("Snapshot after retained Start(false) = %+v, want unchanged baseline %+v", snapAfterStart, baseline)
	}
}

func TestRetainedStartRejectsUnappliedGapPreservingSnapshot(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-unapplied-gap",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-unapplied-gap"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem 1: %v", err)
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 1 {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for Item 1 to project (err=%v)", snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}

	// Append two events while stopped, then purge seq 1..2 so unapplied seq 2 is lost.
	if _, err := es.Append(ctx, []*rita.Event{{Entity: EntityID("item-unapplied-2"), Type: EventItemCreated, Data: &ItemCreated{Title: "Item 2", CreatedBy: "alice"}}}); err != nil {
		t.Fatalf("es.Append 2: %v", err)
	}
	if _, err := es.Append(ctx, []*rita.Event{{Entity: EntityID("item-unapplied-3"), Type: EventItemCreated, Data: &ItemCreated{Title: "Item 3", CreatedBy: "alice"}}}); err != nil {
		t.Fatalf("es.Append 3: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-unapplied-gap")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("stream.Purge(keep=1): %v", err)
	}

	svc2 := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-unapplied-gap"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc2.Close(cctx)
	})
	err = svc2.Start(ctx, false)
	if err == nil || !strings.Contains(err.Error(), "stream history") {
		t.Fatalf("Start(false) with lost unapplied event err = %v, want stream history error", err)
	}
	if rebuilding, _ := svc2.rebuildState(); !rebuilding {
		t.Fatal("rebuildState() = false after Start(false) failed unapplied coverage, want true")
	}
	var count int
	if err := store.ReadTX(ctx, func(tx *sqlite.Conn) error {
		stmt := tx.Prep(`SELECT COUNT(*) FROM items`)
		defer func() { _ = stmt.Finalize() }()
		if hasRow, stepErr := stmt.Step(); stepErr != nil {
			return stepErr
		} else if hasRow {
			count = stmt.ColumnInt(0)
		}
		return nil
	}); err != nil {
		t.Fatalf("read items count: %v", err)
	}
	if count != 1 {
		t.Fatalf("SQLite items count = %d, want 1 (preserved snapshot)", count)
	}
}

func TestClearReplayIncompleteRejectsMidRebuildTruncation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-midrebuild-eviction",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-midrebuild-eviction"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem 1: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 2", "alice"); err != nil {
		t.Fatalf("CreateItem 2: %v", err)
	}

	// Simulate an active rebuild marker, then evict seq 1 before marker cleanup.
	if err := svc.resetReactorCursor(ctx); err != nil {
		t.Fatalf("resetReactorCursor: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-midrebuild-eviction")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("stream.Purge(keep=1): %v", err)
	}

	if err := svc.clearReplayIncomplete(ctx); err == nil || !strings.Contains(err.Error(), "stream history") {
		t.Fatalf("clearReplayIncomplete with mid-rebuild truncation err = %v, want stream history error", err)
	}
	incomplete, err := svc.replayIncomplete(ctx)
	if err != nil {
		t.Fatalf("replayIncomplete: %v", err)
	}
	if !incomplete {
		t.Fatal("incomplete marker was cleared despite mid-rebuild stream truncation")
	}
}

func TestCreateItemWithIDRejectsPrunedDeletedID(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-pruned-client-id",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-pruned-client-id"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	// Genuinely unused client ID succeeds on intact stream.
	epoch := svc.StreamEpoch()
	if res, err := svc.CreateItemWithID(ctx, "deleted-client-id", "To Delete", "alice", true, new(epoch)); err != nil || !res.Appended || res.ID != "deleted-client-id" {
		t.Fatalf("CreateItemWithID(deleted-client-id) = (%+v, %v), want created", res, err)
	}
	if _, _, err := svc.DeleteItem(ctx, "deleted-client-id", "alice", nil); err != nil {
		t.Fatalf("DeleteItem: %v", err)
	}
	survivingID, _, err := svc.CreateItem(ctx, "Surviving Item", "alice")
	if err != nil {
		t.Fatalf("CreateItem surviving: %v", err)
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		preSnap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && preSnap.CheckpointSeq >= 3 && len(preSnap.Items) == 1 && preSnap.Items[0].Id == survivingID {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for checkpoint 3 projection (checkpoint=%d, len=%d, err=%v)", preSnap.CheckpointSeq, len(preSnap.Items), snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Prune the deleted item's create+delete events, keeping only the surviving item.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-pruned-client-id")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("stream.Purge(keep=1): %v", err)
	}

	// Retrying the pruned deleted item's client ID must be rejected and leave it deleted.
	if _, err := svc.CreateItemWithID(ctx, "deleted-client-id", "To Delete", "alice", true, new(epoch)); !errors.Is(err, ErrItemAlreadyExists) {
		t.Fatalf("CreateItemWithID(pruned deleted-client-id) err = %v, want ErrItemAlreadyExists", err)
	}
	// A genuinely fresh client ID must still be accepted after the same purge.
	if res, err := svc.CreateItemWithID(ctx, "fresh-client-id", "Fresh Item", "alice", true, new(epoch)); err != nil || !res.Appended || res.ID != "fresh-client-id" {
		t.Fatalf("CreateItemWithID(fresh-client-id) after purge = (%+v, %v), want created", res, err)
	}
	snap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	for _, item := range snap.Items {
		if item.Id == "deleted-client-id" {
			t.Fatalf("deleted-client-id was recreated after pruning")
		}
	}
}

func TestRetainedStartAllowsPendingDeleteOnTruncatedStream(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-pending-delete-start",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-pending-delete-start"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	oldDeletedID, _, err := svc.CreateItem(ctx, "Old Deleted", "alice")
	if err != nil {
		t.Fatalf("CreateItem oldDeleted: %v", err)
	}
	if _, _, err := svc.DeleteItem(ctx, oldDeletedID, "alice", nil); err != nil {
		t.Fatalf("DeleteItem oldDeleted: %v", err)
	}
	pendingDeleteID, _, err := svc.CreateItem(ctx, "Pending Delete", "alice")
	if err != nil {
		t.Fatalf("CreateItem pendingDelete: %v", err)
	}

	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 1 && snap.Items[0].Id == pendingDeleteID && snap.CheckpointSeq >= 3 {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for seq 3 projection (err=%v)", snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}

	// Append delete for pendingDeleteID while stopped, and purge seq 1..2 (oldDeletedID).
	if _, err := es.Append(ctx, []*rita.Event{{Entity: EntityID(pendingDeleteID), Type: EventItemDeleted, Data: &ItemDeleted{DeletedBy: "alice"}}}); err != nil {
		t.Fatalf("es.Append ItemDeleted: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-pending-delete-start")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(2)); err != nil {
		t.Fatalf("stream.Purge(keep=2): %v", err)
	}

	svc2 := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-pending-delete-start"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc2.Close(cctx)
	})
	if err := svc2.Start(ctx, false); err != nil {
		t.Fatalf("Start(false) with replayable pending delete err = %v, want nil", err)
	}
	if err := svc2.Ready(ctx); err != nil {
		t.Fatalf("Ready after Start(false) = %v, want nil", err)
	}
	snap, err := svc2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snap.Items) != 0 {
		t.Fatalf("len(snap.Items) = %d, want 0 after pending delete applies", len(snap.Items))
	}
}

func TestRetainedStartRejectsLiveStateMismatch(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-state-mismatch",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-state-mismatch"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	deletedID, _, err := svc.CreateItem(ctx, "Deleted", "alice")
	if err != nil {
		t.Fatalf("CreateItem deleted: %v", err)
	}
	if _, _, err := svc.DeleteItem(ctx, deletedID, "alice", nil); err != nil {
		t.Fatalf("DeleteItem: %v", err)
	}
	liveID, _, err := svc.CreateItem(ctx, "Live Item", "alice")
	if err != nil {
		t.Fatalf("CreateItem live: %v", err)
	}

	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 1 && snap.Items[0].Id == liveID {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for live item projection (err=%v)", snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}

	// Purge deleted item (seq 1..2), then corrupt SQLite's projected title for liveID.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-state-mismatch")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("stream.Purge(keep=1): %v", err)
	}
	if err := store.WriteTX(ctx, func(tx *sqlite.Conn) error {
		stmt := tx.Prep(`UPDATE items SET title = 'Diverged Title' WHERE id = ?`)
		defer func() { _ = stmt.Finalize() }()
		stmt.BindText(1, liveID)
		_, stepErr := stmt.Step()
		return stepErr
	}); err != nil {
		t.Fatalf("corrupt SQLite title: %v", err)
	}

	svc2 := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-state-mismatch"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc2.Close(cctx)
	})
	if err := svc2.Start(ctx, false); err == nil || !strings.Contains(err.Error(), "stream history") {
		t.Fatalf("Start(false) with live state mismatch err = %v, want stream history error", err)
	}
}

func TestReplayRejectsEvictingStreamRetention(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-evicting-retention",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-evicting-retention"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		info, infoErr := svc.reactor.Info(ctx)
		if snapErr == nil && snap.CheckpointSeq >= 1 && len(snap.Items) == 1 &&
			infoErr == nil && info != nil && info.NumPending == 0 && info.NumAckPending == 0 {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for Item 1 projection+ack (snapErr=%v, infoErr=%v)", snapErr, infoErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Reconfigure stream with MaxAge so events can expire mid-replay.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-evicting-retention")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info: %v", err)
	}
	cfg := info.Config
	cfg.MaxAge = time.Hour
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		t.Fatalf("js.UpdateStream: %v", err)
	}

	if err := svc.Replay(ctx); err == nil || !strings.Contains(err.Error(), "stream history incomplete") {
		t.Fatalf("Replay with evicting MaxAge err = %v, want stream history incomplete error", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after rejected Replay = %v, want incumbent intact", err)
	}
}

func TestReplayReturnsErrReplayPendingWhileCleanupWorkerActive(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-cleanup-pending",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-cleanup-pending"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		info, infoErr := svc.reactor.Info(ctx)
		if snapErr == nil && snap.CheckpointSeq >= 1 && len(snap.Items) == 1 &&
			infoErr == nil && info != nil && info.NumPending == 0 && info.NumAckPending == 0 {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for Item 1 projection+ack (snapErr=%v, infoErr=%v)", snapErr, infoErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Simulate caught-up projection (NumPending == 0, NumAckPending == 0) with
	// an active marker-cleanup retry worker in backoff.
	enteredBackoff := make(chan struct{})
	var once sync.Once
	releaseTimer := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(releaseTimer) })
	t.Cleanup(releaseOnce)

	afterFn := func(time.Duration) (<-chan time.Time, func()) {
		once.Do(func() { close(enteredBackoff) })
		ch := make(chan time.Time)
		return ch, func() {}
	}
	svc.replayRetryAfter.Store(&afterFn)

	gen := svc.replayGen.Load()
	svc.readyMu.Lock()
	svc.bound.Store(true)
	svc.ready.Store(false)
	svc.replayTarget.Store(1)
	svc.readyMu.Unlock()
	svc.hub.Seed(1)
	svc.launchReplayRetry(1, gen)

	select {
	case <-enteredBackoff:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cleanup worker to enter backoff")
	}

	if err := svc.Replay(ctx); !errors.Is(err, ErrReplayPending) {
		t.Fatalf("Replay while cleanup worker active err = %v, want ErrReplayPending", err)
	}
	svc.replayRetryMu.Lock()
	stillActive := svc.replayRetryActive && svc.replayRetryGen == gen
	svc.replayRetryMu.Unlock()
	if !stillActive {
		t.Fatal("cleanup worker was canceled despite returning ErrReplayPending")
	}

	// If the backing stream is replaced, Replay must take ownership and rebuild
	// instead of remaining stuck returning ErrReplayPending.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	if err := js.DeleteStream(ctx, "ES_ritastar-cleanup-pending"); err != nil {
		t.Fatalf("js.DeleteStream: %v", err)
	}
	if _, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    "ritastar-cleanup-pending",
		Storage: jetstream.MemoryStorage,
	}); err != nil {
		t.Fatalf("recreate EnsureEventStore: %v", err)
	}
	if err := svc.Replay(ctx); err != nil {
		t.Fatalf("Replay after stream replacement err = %v, want nil", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after replacement Replay = %v, want nil", err)
	}
}

func TestCloseHonorsContextAndRetainsRebindRetryJoin(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	workerStarted := make(chan struct{})
	releaseWorker := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(releaseWorker) })
	t.Cleanup(releaseOnce)

	svc.rebindRetryMu.Lock()
	svc.rebindRetryActive = true
	svc.rebindRetryWG.Go(func() {
		close(workerStarted)
		<-releaseWorker
	})
	svc.rebindRetryMu.Unlock()

	<-workerStarted

	ctx1, cancel1 := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel1()
	if err := svc.Close(ctx1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Close with held rebind worker err = %v, want context.DeadlineExceeded", err)
	}

	releaseOnce()

	ctx2, cancel2 := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel2()
	if err := svc.Close(ctx2); err != nil {
		t.Fatalf("second Close after rebind worker exit err = %v, want nil", err)
	}
	if err := svc.reopenRebindRetry(t.Context()); err != nil {
		t.Fatalf("reopenRebindRetry after Close err = %v, want nil", err)
	}
	svc.rebindRetryMu.Lock()
	reopened := !svc.rebindRetryClosed && svc.rebindRetryJoin == nil
	svc.rebindRetryMu.Unlock()
	if !reopened {
		t.Fatal("rebind retry admission was not reopened after prior worker joined")
	}
}

func TestRebindRetrySkipsWhenExplicitRecoveryRestoredProjector(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	failedGen := svc.rebindLifecycleGen.Add(1)

	// Simulate an explicit Start/Replay advancing the lifecycle generation
	// and restoring bound state before the rebind retry attempt executes.
	svc.rebindLifecycleGen.Add(1)
	svc.bound.Store(true)

	done, err := svc.tryRebindRetryAttempt(t.Context(), failedGen)
	if err != nil {
		t.Fatalf("tryRebindRetryAttempt after explicit recovery err = %v, want nil", err)
	}
	if !done {
		t.Fatal("tryRebindRetryAttempt = false, want true (skip retry after explicit recovery)")
	}

	// A non-nil unverified cleanup handle (s.reactor != nil with activeReactor == nil)
	// must NOT suppress rebind retries.
	type stubReactor struct{ rita.Reactor }
	svc2 := NewService(nil, nil, nil)
	failedGen2 := svc2.rebindLifecycleGen.Add(1)
	svc2.reactor = stubReactor{}
	done2, err2 := svc2.tryRebindRetryAttempt(t.Context(), failedGen2)
	if done2 || err2 == nil {
		t.Fatalf("tryRebindRetryAttempt without verified activeReactor = (%v, %v), want (false, preflight err)", done2, err2)
	}

	// An explicit Start/Replay that fails preflight must NOT advance rebindLifecycleGen,
	// so the queued retry remains eligible.
	if err := svc2.Start(t.Context(), false); err == nil {
		t.Fatal("Start without stream config unexpectedly succeeded")
	}
	if err := svc2.Replay(t.Context()); err == nil {
		t.Fatal("Replay without stream config unexpectedly succeeded")
	}
	if gotGen := svc2.rebindLifecycleGen.Load(); gotGen != failedGen2 {
		t.Fatalf("rebindLifecycleGen after preflight failures = %d, want unchanged %d", gotGen, failedGen2)
	}

	// When a newer generation fails and calls launchRebindRetry while an older
	// worker is still active, it must supersede the old worker and take over.
	svc3 := NewService(nil, nil, nil)
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc3.Close(cctx)
	})
	gen1 := svc3.rebindLifecycleGen.Add(1)
	svc3.launchRebindRetry()
	gen2 := svc3.rebindLifecycleGen.Add(1)
	svc3.launchRebindRetry()
	svc3.rebindRetryMu.Lock()
	active := svc3.rebindRetryActive
	curGen := svc3.rebindRetryGen
	svc3.rebindRetryMu.Unlock()
	if !active || curGen != gen2 || curGen == gen1 {
		t.Fatalf("launchRebindRetry successor state = (active=%v, gen=%d), want (true, %d)", active, curGen, gen2)
	}

	// An already-canceled Close must not disable or cancel an active rebind worker.
	canceledCtx, cancelCanceled := context.WithCancel(t.Context())
	cancelCanceled()
	if err := svc3.Close(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close with already-canceled ctx err = %v, want context.Canceled", err)
	}
	svc3.rebindRetryMu.Lock()
	stillActive := svc3.rebindRetryActive && !svc3.rebindRetryClosed
	svc3.rebindRetryMu.Unlock()
	if !stillActive {
		t.Fatal("already-canceled Close disabled or stopped active rebind worker")
	}

	// A Close that expires waiting for the lifecycle gate must also leave
	// the active rebind worker uncanceled.
	releaseGate, err := svc3.lockLifecycle(t.Context())
	if err != nil {
		t.Fatalf("lockLifecycle: %v", err)
	}
	waitGateCtx, cancelWaitGate := context.WithTimeout(t.Context(), 20*time.Millisecond)
	closeErr := svc3.Close(waitGateCtx)
	cancelWaitGate()
	releaseGate()
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("Close waiting on lifecycle gate err = %v, want context.DeadlineExceeded", closeErr)
	}
	svc3.rebindRetryMu.Lock()
	stillActiveAfterGateTimeout := svc3.rebindRetryActive && !svc3.rebindRetryClosed && svc3.rebindRetryCancel != nil
	svc3.rebindRetryMu.Unlock()
	if !stillActiveAfterGateTimeout {
		t.Fatal("abandoned Close canceled active rebind worker before taking lifecycle ownership")
	}
}

func TestClearReplayIncompleteRejectsReplacedStreamDuringReplay(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-replaced-completion",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-replaced-completion"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		info, infoErr := svc.reactor.Info(ctx)
		if snapErr == nil && snap.CheckpointSeq >= 1 && len(snap.Items) == 1 &&
			infoErr == nil && info != nil && info.NumPending == 0 && info.NumAckPending == 0 {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for Item 1 projection+ack (snapErr=%v, infoErr=%v)", snapErr, infoErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Simulate active rebuild marker bound to original streamIdentityNS,
	// then delete and recreate the stream before marker cleanup.
	if err := svc.resetReactorCursor(ctx); err != nil {
		t.Fatalf("resetReactorCursor: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	if err := js.DeleteStream(ctx, "ES_ritastar-replaced-completion"); err != nil {
		t.Fatalf("js.DeleteStream: %v", err)
	}
	if _, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    "ritastar-replaced-completion",
		Storage: jetstream.MemoryStorage,
	}); err != nil {
		t.Fatalf("recreate EnsureEventStore: %v", err)
	}

	err = svc.clearReplayIncomplete(ctx)
	if err == nil || !strings.Contains(err.Error(), "stream replaced during replay") {
		t.Fatalf("clearReplayIncomplete after stream replacement err = %v, want stream replaced during replay", err)
	}
	incomplete, err := svc.replayIncomplete(ctx)
	if err != nil {
		t.Fatalf("replayIncomplete: %v", err)
	}
	if !incomplete {
		t.Fatal("incomplete marker was cleared despite stream replacement during replay")
	}
}

func TestReplayRejectsNonContiguousStreamHistory(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
		Name:    "ritastar-gap-replay",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-gap-replay"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	for _, title := range []string{"Item 1", "Item 2", "Item 3"} {
		if _, _, err := svc.CreateItem(ctx, title, "alice"); err != nil {
			t.Fatalf("CreateItem %s: %v", title, err)
		}
	}

	var baseline Snapshot
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 3 {
			baseline = snap
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for 3 items to project (last len=%d, err=%v)", len(snap.Items), snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Delete interior sequence 2 so FirstSeq remains 1 while Msgs < LastSeq.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-gap-replay")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if err := stream.DeleteMsg(ctx, 2); err != nil {
		t.Fatalf("stream.DeleteMsg(2): %v", err)
	}

	err = svc.Replay(ctx)
	if err == nil || !strings.Contains(err.Error(), "stream history incomplete") {
		t.Fatalf("Replay with non-contiguous history err = %v, want stream history incomplete error", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("Ready after rejected Replay = %v, want incumbent projector intact", err)
	}
	snap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after rejected Replay: %v", err)
	}
	if !reflect.DeepEqual(snap, baseline) {
		t.Fatalf("Snapshot after rejected Replay = %+v, want unchanged baseline %+v", snap, baseline)
	}
}

func TestInitialStartPreflightFailureClosesReads(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	if err := svc.Start(t.Context(), false); err == nil {
		t.Fatal("Start(false) without stream config unexpectedly succeeded")
	}
	rebuilding, _ := svc.rebuildState()
	if !rebuilding {
		t.Fatal("rebuildState() = false after initial Start preflight failure, want true to keep unverified reads closed")
	}

	svcReplay := NewService(nil, nil, nil)
	if err := svcReplay.Replay(t.Context()); err == nil {
		t.Fatal("Replay without stream config unexpectedly succeeded")
	}
	rebuildingReplay, _ := svcReplay.rebuildState()
	if !rebuildingReplay {
		t.Fatal("rebuildState() = false after initial Replay preflight failure, want true to keep unverified reads closed")
	}
}

func TestBroadcasterDoesNotRetainOrdinaryLiveSequences(t *testing.T) {
	t.Parallel()

	b := NewBroadcaster(0)
	defer b.Close()

	b.Seed(10)
	for seq := uint64(11); seq <= 50; seq++ {
		b.Publish(seq)
	}
	b.Seed(50)
	b.RecordDelivery(50)
	if got := b.Replayed(); got != 40 {
		t.Fatalf("Replayed after Seed(10) + Publish(11..50) + Seed(50) + RecordDelivery(50) = %d, want 40", got)
	}
	b.mu.Lock()
	retained := len(b.recordedDeliveries)
	b.mu.Unlock()
	if retained != 0 {
		t.Fatalf("len(recordedDeliveries) = %d, want 0 for ordinary ordered live sequences", retained)
	}

	b.BeginReplay()
	b.Publish(1)
	b.Publish(2)
	b.EndReplay()
	b.mu.Lock()
	retainedAfterReplay := len(b.recordedDeliveries)
	b.mu.Unlock()
	if retainedAfterReplay != 0 {
		t.Fatalf("len(recordedDeliveries) after EndReplay = %d, want 0", retainedAfterReplay)
	}

	// After a Seed jump ahead of a live-applied range, subsequent increasing
	// publishes advance the new range without growing recordedDeliveries.
	b.Publish(11)
	b.Seed(15)
	for seq := uint64(16); seq <= 50; seq++ {
		b.Publish(seq)
	}
	b.RecordDelivery(11)
	b.RecordDelivery(16)
	b.mu.Lock()
	retainedAfterJump := len(b.recordedDeliveries)
	b.mu.Unlock()
	if retainedAfterJump != 0 {
		t.Fatalf("len(recordedDeliveries) after Seed jump + Publish(16..50) = %d, want 0", retainedAfterJump)
	}
}

func TestDecideRejectsWhenProjectorUnavailable(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	if _, _, _, err := svc.decide(t.Context(), "item-1", &CmdToggleItem{Actor: "alice"}, nil); !errors.Is(err, ErrProjectorUnavailable) {
		t.Fatalf("decide without verified projector err = %v, want ErrProjectorUnavailable", err)
	}

	svc.projectorStopped.Store(true)
	if _, _, _, err := svc.decide(t.Context(), "item-1", &CmdToggleItem{Actor: "alice"}, nil); !errors.Is(err, ErrProjectorUnavailable) {
		t.Fatalf("decide with stopped projector err = %v, want ErrProjectorUnavailable", err)
	}
}

func TestStopReplayRetryForRestartJoinsCanceledWorker(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	retryCtx, cancelRetry := context.WithCancel(t.Context())
	retryCanceled := make(chan struct{})
	releaseWorker := make(chan struct{})
	workerExited := make(chan struct{})
	releaseGate := sync.OnceFunc(func() { close(releaseWorker) })
	t.Cleanup(func() {
		cancelRetry()
		releaseGate()
	})

	svc.replayRetryMu.Lock()
	svc.replayRetryActive = true
	svc.replayRetryGen = 7
	svc.replayRetryCancel = cancelRetry
	svc.replayRetryWG.Go(func() {
		defer close(workerExited)
		<-retryCtx.Done()
		close(retryCanceled)
		<-releaseWorker
	})
	svc.replayRetryMu.Unlock()

	stopCtx, cancelStop := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelStop()
	result := make(chan error, 1)
	go func() {
		result <- svc.stopReplayRetryForRestart(stopCtx)
	}()
	select {
	case <-retryCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stopReplayRetryForRestart to cancel retry worker")
	}
	select {
	case err := <-result:
		t.Fatalf("replacement returned before canceled worker exited: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	releaseGate()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("stopReplayRetryForRestart: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stopReplayRetryForRestart after releasing worker gate")
	}
	select {
	case <-workerExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled retry worker to exit")
	}

	svc.replayRetryMu.Lock()
	active, closed, cancel := svc.replayRetryActive, svc.replayRetryClosed, svc.replayRetryCancel
	svc.replayRetryMu.Unlock()
	if active || closed || cancel != nil {
		t.Fatalf("retry state after replacement = (active=%t closed=%t cancel=%v), want inactive/open/nil", active, closed, cancel)
	}
}

func TestServiceCloseStopsAndJoinsReplayRetry(t *testing.T) {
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
		Name:    "ritastar-close-retry",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-close-retry"))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	// Simulate an active marker-clear retry worker sleeping in backoff with a
	// controllable timer that cannot expire during the test, and hold its
	// post-cancellation cleanup behind a gate so the test proves Service.Close
	// cancels the worker out of backoff, blocks until the worker actually exits
	// (not merely until cancellation flips replayRetryActive), and rejects late
	// retries.
	backoffEntered := make(chan struct{})
	var backoffOnce sync.Once
	var timerStopped atomic.Bool
	neverFire := make(chan time.Time)
	retryAfter := func(time.Duration) (<-chan time.Time, func()) {
		backoffOnce.Do(func() { close(backoffEntered) })
		return neverFire, func() { timerStopped.Store(true) }
	}
	svc.replayRetryAfter.Store(&retryAfter)

	cleanupEntered := make(chan struct{})
	releaseCleanup := make(chan struct{})
	var cleanupOnce sync.Once
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(releaseCleanup) }) }
	var workerExited atomic.Bool
	hook := func() {
		cleanupOnce.Do(func() { close(cleanupEntered) })
		<-releaseCleanup
		workerExited.Store(true)
	}
	svc.replayRetryCleanupHook.Store(&hook)
	t.Cleanup(func() {
		releaseGate()
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})

	svc.readyMu.Lock()
	svc.bound.Store(true)
	svc.replayTarget.Store(1)
	svc.replayGen.Store(1)
	svc.readyMu.Unlock()
	svc.launchReplayRetry(1, 1)

	select {
	case <-backoffEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry worker to enter backoff")
	}
	select {
	case <-cleanupEntered:
		t.Fatal("retry worker entered cleanup before Service.Close canceled it")
	default:
	}

	closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	closeErrCh := make(chan error, 1)
	go func() {
		closeErrCh <- svc.Close(closeCtx)
	}()

	select {
	case <-cleanupEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry worker to enter cleanup after cancellation")
	}
	if !timerStopped.Load() {
		t.Fatal("expected Service.Close cancellation to stop the backoff timer before cleanup")
	}

	// Wait until Close has disabled retry admission before injecting a late retry.
	admissionDeadline := time.Now().Add(2 * time.Second)
	for {
		svc.replayRetryMu.Lock()
		closed := svc.replayRetryClosed
		svc.replayRetryMu.Unlock()
		if closed {
			break
		}
		if time.Now().After(admissionDeadline) {
			t.Fatal("timed out waiting for Close to disable replay retry admission")
		}
		time.Sleep(time.Millisecond)
	}

	// Late retries arriving after Close disabled admission must be rejected
	// instead of registering on replayRetryWG while Close is joining.
	svc.launchReplayRetry(1, 2)
	svc.replayRetryMu.Lock()
	gotGen := svc.replayRetryGen
	gotActive := svc.replayRetryActive
	svc.replayRetryMu.Unlock()
	if gotGen != 1 || gotActive {
		t.Fatalf("late retry should be rejected while Close is joining: gen=%d active=%v, want gen=1 active=false", gotGen, gotActive)
	}

	select {
	case err := <-closeErrCh:
		t.Fatalf("Service.Close returned before retry worker exited cleanup: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	releaseGate()
	select {
	case err := <-closeErrCh:
		if err != nil {
			t.Fatalf("svc.Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Service.Close after releasing retry worker gate")
	}
	if !workerExited.Load() {
		t.Fatal("expected Service.Close to return only after retry worker exited")
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close after Service.Close: %v", err)
	}
}

type fakeReactor struct {
	created time.Time
	infoErr error
}

func (f *fakeReactor) Bind(_ context.Context, _ rita.ReactorHandler) error { return nil }
func (f *fakeReactor) Unbind(_ context.Context) error                      { return nil }
func (f *fakeReactor) Name() string                                        { return "fake" }
func (f *fakeReactor) Info(_ context.Context) (*rita.ReactorInfo, error) {
	if f.infoErr != nil {
		return nil, f.infoErr
	}
	return &rita.ReactorInfo{Created: f.created}, nil
}

func TestReadyLatchesProjectorFailedUntilVerifiedRebind(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, slog.New(slog.DiscardHandler))
	svc.ready.Store(true)
	expected := time.Unix(1_700_000_000, 0)
	svc.consumerCreatedNS.Store(expected.UnixNano())
	fake := &fakeReactor{created: expected, infoErr: context.DeadlineExceeded}
	var reactor rita.Reactor = fake
	svc.activeReactor.Store(&reactor)

	if rebuilding, _ := svc.rebuildState(); rebuilding {
		t.Fatal("precondition: read gate should be open before Ready detects consumer loss")
	}
	// An Info timeout must fail that readiness probe without latching
	// terminal projector failure.
	if err := svc.Ready(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ready with Info timeout err = %v, want context.DeadlineExceeded", err)
	}
	if svc.projectorFailed.Load() {
		t.Fatal("Info timeout must not latch projectorFailed")
	}
	if rebuilding, _ := svc.rebuildState(); rebuilding {
		t.Fatal("read gate should remain open after transient Info timeout")
	}

	// Confirmed consumer loss (ErrReactorNotFound) latches projectorFailed.
	fake.infoErr = rita.ErrReactorNotFound
	if err := svc.Ready(context.Background()); err == nil {
		t.Fatal("Ready with unavailable consumer succeeded, want error")
	}
	if rebuilding, _ := svc.rebuildState(); !rebuilding {
		t.Fatal("read gate should close after Ready detects consumer loss")
	}

	// A later successful Info on the same handle is not proof that the
	// consumer was recreated and rebound; the failure remains latched.
	fake.infoErr = nil
	_ = svc.Ready(context.Background())
	if rebuilding, _ := svc.rebuildState(); !rebuilding {
		t.Fatal("read gate reopened from Ready alone; want verified rebind to clear failure")
	}

	// Mirror the verified-bind publication path, which is the only path
	// that clears projectorFailed after a replacement consumer passes its
	// post-bind identity check.
	svc.bindMu.Lock()
	svc.projectorFailed.Store(false)
	svc.bindMu.Unlock()
	if rebuilding, _ := svc.rebuildState(); rebuilding {
		t.Fatal("read gate remained closed after verified-bind failure clear")
	}
}

func TestApplyEventProjectionRejectsMutationForMissingItem(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "missing-item.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	const itemID = "item-missing-history"
	apply := func(e *rita.Event, seq int64) error {
		return store.WriteTX(ctx, func(tx *sqlite.Conn) error {
			_, err := applyEventProjection(tx, itemID, seq, "alice", "2026-12-16T00:00:00Z", e)
			return err
		})
	}

	// Mutations without a preceding create in the projected history must
	// fail (insufficient retained history), not silently no-op.
	for name, e := range map[string]*rita.Event{
		"toggle": {Type: "ItemToggled", Data: &ItemToggled{Completed: true, ToggledBy: "alice"}},
		"rename": {Type: "ItemRenamed", Data: &ItemRenamed{Title: "New", RenamedBy: "alice"}},
		"delete": {Type: "ItemDeleted", Data: &ItemDeleted{DeletedBy: "alice"}},
	} {
		if err := apply(e, 7); !errors.Is(err, ErrItemNotFound) {
			t.Fatalf("%s on missing item err = %v, want ErrItemNotFound", name, err)
		}
	}

	// With the create projected, mutations apply, and an already-covered
	// duplicate (seq <= last_seq) remains a no-op success.
	if err := apply(&rita.Event{Type: "ItemCreated", Data: &ItemCreated{Title: "Alpha", CreatedBy: "alice"}}, 1); err != nil {
		t.Fatalf("apply create: %v", err)
	}
	if err := apply(&rita.Event{Type: "ItemToggled", Data: &ItemToggled{Completed: true, ToggledBy: "alice"}}, 2); err != nil {
		t.Fatalf("apply toggle after create: %v", err)
	}
	if err := apply(&rita.Event{Type: "ItemToggled", Data: &ItemToggled{Completed: false, ToggledBy: "alice"}}, 2); err != nil {
		t.Fatalf("apply already-covered toggle duplicate: %v", err)
	}

	// The covered duplicate must not overwrite the applied toggle or
	// advance the item's last_seq.
	var found *zz.ItemModel
	if err := store.ReadTX(ctx, func(tx *sqlite.Conn) error {
		items, err := zz.OnceReadAllItems(tx)
		if err != nil {
			return err
		}
		for _, it := range items {
			if it.Id == itemID {
				found = it
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("read projected items: %v", err)
	}
	if found == nil {
		t.Fatal("expected projected item after create+toggle")
	}
	if found.Completed != 1 || found.LastSeq != 2 {
		t.Fatalf("after duplicate toggle: Completed=%d LastSeq=%d, want 1/2", found.Completed, found.LastSeq)
	}
}

func TestStartSeparatesStreamAndConsumerIdentity(t *testing.T) {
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
	const storeName = "ritastar-stream-vs-consumer"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}

	svc := NewService(es, store, log, WithStreamIdentity(js, "ES_"+storeName))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("initial svc.Start: %v", err)
	}

	if _, _, err := svc.CreateItem(ctx, "Retained item", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	var initialSnap Snapshot
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, err := svc.Snapshot(ctx)
		if err == nil && len(snap.Items) == 1 && snap.CheckpointSeq >= 1 {
			initialSnap = snap
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for initial projection")
		}
		time.Sleep(15 * time.Millisecond)
	}

	initialEpoch := svc.streamEpoch.Load()
	initialStreamNS := svc.streamIdentityNS.Load()
	initialConsumerNS := svc.consumerCreatedNS.Load()
	initialReplayGen := svc.replayGen.Load()
	if initialStreamNS == 0 || initialConsumerNS == 0 {
		t.Fatalf("expected non-zero stream/consumer identities, got stream=%d consumer=%d", initialStreamNS, initialConsumerNS)
	}

	// Delete ONLY the durable consumer while keeping the backing stream intact.
	// Ready must detect the lost consumer binding, and Start(false) must rebind
	// a new durable without discarding the retained checkpoint or advancing
	// streamEpoch.
	if err := es.DeleteReactor(ctx, ReactorName); err != nil {
		t.Fatalf("DeleteReactor: %v", err)
	}
	if err := svc.Ready(ctx); err == nil {
		t.Fatal("expected Ready to fail after durable consumer deletion")
	}
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start(false) after durable-only recreation: %v", err)
	}
	if err := svc.Ready(ctx); err != nil {
		t.Fatalf("svc.Ready after durable-only rebind: %v", err)
	}
	if got := svc.streamEpoch.Load(); got != initialEpoch {
		t.Fatalf("streamEpoch after durable-only recreation = %d, want unchanged %d", got, initialEpoch)
	}
	if got := svc.streamIdentityNS.Load(); got != initialStreamNS {
		t.Fatalf("streamIdentityNS after durable-only recreation = %d, want unchanged %d", got, initialStreamNS)
	}
	if got := svc.consumerCreatedNS.Load(); got == initialConsumerNS || got == 0 {
		t.Fatalf("consumerCreatedNS after durable-only recreation = %d, want new non-zero value != %d", got, initialConsumerNS)
	}
	if got := svc.replayGen.Load(); got != initialReplayGen {
		t.Fatalf("replayGen after durable-only recreation = %d, want unchanged %d (retained checkpoint must not be reset)", got, initialReplayGen)
	}
	afterDurableSnap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after durable-only rebind: %v", err)
	}
	if afterDurableSnap.CheckpointSeq != initialSnap.CheckpointSeq || len(afterDurableSnap.Items) != 1 {
		t.Fatalf("snapshot after durable-only rebind = (seq=%d items=%d), want (seq=%d items=1)",
			afterDurableSnap.CheckpointSeq, len(afterDurableSnap.Items), initialSnap.CheckpointSeq)
	}
	if !svc.waitSynced(ctx, initialSnap.CheckpointSeq, initialEpoch) {
		t.Fatal("expected waitSynced on original streamEpoch to succeed after durable-only recreation")
	}

	// Replacing the backing JetStream stream externally while the service is
	// still bound to the predecessor stream must reject commands without
	// appending to the replacement stream, and a subsequent Start(false) must
	// advance streamEpoch, rebuild from the new stream, and fence waits from
	// the predecessor epoch.
	if err := js.DeleteStream(ctx, "ES_"+storeName); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	// Ensure the recreated stream receives a strictly newer Created timestamp.
	time.Sleep(2 * time.Millisecond)
	replacementES, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("recreate EventStore: %v", err)
	}
	// Seed an item with the same ID on the replacement stream so a stale
	// sequence expectation would otherwise match if the append were unfenced.
	itemID := initialSnap.Items[0].Id
	if _, err := replacementES.Append(ctx, []*rita.Event{{
		Entity: EntityID(itemID),
		Data:   &ItemCreated{Title: "Replacement item", CreatedBy: "bob"},
		Meta:   map[string]string{"actor": "bob"},
		Expect: rita.ExpectSequence(0),
	}}); err != nil {
		t.Fatalf("seed replacement stream item: %v", err)
	}
	if _, err := svc.ToggleItem(ctx, itemID, nil, "alice", nil); !errors.Is(err, ErrProjectorUnavailable) {
		t.Fatalf("ToggleItem against externally replaced stream err = %v, want ErrProjectorUnavailable", err)
	}
	replStream, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("lookup replacement stream: %v", err)
	}
	replInfo, err := replStream.Info(ctx)
	if err != nil {
		t.Fatalf("inspect replacement stream: %v", err)
	}
	if replInfo.State.Msgs != 1 {
		t.Fatalf("replacement stream message count = %d, want 1 (rejected command must not append)", replInfo.State.Msgs)
	}
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start(false) after stream replacement: %v", err)
	}
	if got := svc.streamEpoch.Load(); got == initialEpoch || got == 0 {
		t.Fatalf("streamEpoch after stream replacement = %d, want distinct non-zero epoch from %d", got, initialEpoch)
	}
	if got := svc.streamIdentityNS.Load(); got == initialStreamNS || got == 0 {
		t.Fatalf("streamIdentityNS after stream replacement = %d, want new non-zero value != %d", got, initialStreamNS)
	}
	afterStreamSnap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after stream replacement: %v", err)
	}
	if afterStreamSnap.CheckpointSeq != 1 || len(afterStreamSnap.Items) != 1 || afterStreamSnap.Items[0].Title != "Replacement item" || afterStreamSnap.Items[0].Completed != 0 {
		t.Fatalf("snapshot after stream replacement = (seq=%d items=%d), want 1 uncompleted replacement item",
			afterStreamSnap.CheckpointSeq, len(afterStreamSnap.Items))
	}
	if svc.waitSynced(ctx, 1, initialEpoch) {
		t.Fatal("expected waitSynced with predecessor streamEpoch to be fenced after stream replacement")
	}
}

func TestUnappliedRangeCoveredByState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		state       jetstream.StreamState
		checkpoint  uint64
		wantCovered bool
		wantDecided bool
	}{
		{
			name:        "contiguous unapplied range",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 10},
			checkpoint:  5,
			wantCovered: true,
			wantDecided: true,
		},
		{
			name:        "last sequence at or below checkpoint",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 5, Msgs: 5},
			checkpoint:  5,
			wantCovered: true,
			wantDecided: true,
		},
		{
			name:        "first sequence past checkpoint plus one",
			state:       jetstream.StreamState{FirstSeq: 7, LastSeq: 10, Msgs: 4},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: true,
		},
		{
			name:        "unsorted deleted sequences all at or below checkpoint",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 8, Deleted: []uint64{4, 2}},
			checkpoint:  5,
			wantCovered: true,
			wantDecided: true,
		},
		{
			name:        "duplicate deleted sequences accounting for all missing",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 8, Deleted: []uint64{2, 2, 4}},
			checkpoint:  5,
			wantCovered: true,
			wantDecided: true,
		},
		{
			name:        "duplicate deleted sequences leaving missing count short",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 8, Deleted: []uint64{2, 2}},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: false,
		},
		{
			name:        "deleted sequence inside unapplied range",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 9, Deleted: []uint64{6}},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: true,
		},
		{
			name:        "deleted sequence at tail",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 9, Deleted: []uint64{10}},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: true,
		},
		{
			name: "lost sequence inside unapplied range",
			state: jetstream.StreamState{
				FirstSeq: 1,
				LastSeq:  10,
				Msgs:     9,
				Lost:     &jetstream.LostStreamData{Msgs: []uint64{7}},
			},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: true,
		},
		{
			name:        "partial deleted list without all missing accounted for",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 8, Deleted: []uint64{2}},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: false,
		},
		{
			name:        "missing messages with empty deleted details",
			state:       jetstream.StreamState{FirstSeq: 1, LastSeq: 10, Msgs: 8},
			checkpoint:  5,
			wantCovered: false,
			wantDecided: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotCovered, gotDecided := unappliedRangeCoveredByState(tc.state, tc.checkpoint)
			if gotCovered != tc.wantCovered || gotDecided != tc.wantDecided {
				t.Fatalf("unappliedRangeCoveredByState(%+v, %d) = (covered=%t, decided=%t), want (%t, %t)",
					tc.state, tc.checkpoint, gotCovered, gotDecided, tc.wantCovered, tc.wantDecided)
			}
		})
	}
}

func TestUnappliedEventsCoveredSparseStream(t *testing.T) {
	t.Parallel()

	storages := []struct {
		name    string
		storage jetstream.StorageType
	}{
		{name: "memory", storage: jetstream.MemoryStorage},
		{name: "file", storage: jetstream.FileStorage},
	}

	for _, st := range storages {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()

			newSparseStream := func(t *testing.T, suffix string) (*Service, jetstream.Stream) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				t.Cleanup(cancel)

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
				esName := "ritastar-sparse-" + st.name + "-" + suffix
				es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
					Name:    esName,
					Storage: st.storage,
				})
				if err != nil {
					t.Fatalf("EnsureEventStore: %v", err)
				}
				for i := 1; i <= 30; i++ {
					if _, err := es.Append(ctx, []*rita.Event{{
						Entity: EntityID(fmt.Sprintf("sparse-%d", i)),
						Data:   &ItemCreated{Title: fmt.Sprintf("Item %d", i), CreatedBy: "alice"},
						Meta:   map[string]string{"actor": "alice"},
						Expect: rita.ExpectSequence(0),
					}}); err != nil {
						t.Fatalf("Append %d: %v", i, err)
					}
				}
				js, err := jetstream.New(natsSrv.Conn())
				if err != nil {
					t.Fatalf("jetstream.New: %v", err)
				}
				stream, err := js.Stream(ctx, "ES_"+esName)
				if err != nil {
					t.Fatalf("js.Stream: %v", err)
				}
				svc := NewService(es, store, log, WithStreamIdentity(js, "ES_"+esName))
				t.Cleanup(func() {
					cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
					defer cc()
					_ = svc.Close(cctx)
				})
				return svc, stream
			}

			t.Run("deleted_before_checkpoint_covered_then_interior_deleted", func(t *testing.T) {
				ctx := t.Context()
				svc, stream := newSparseStream(t, "interior")
				for _, seq := range []uint64{2, 7} {
					if err := stream.DeleteMsg(ctx, seq); err != nil {
						t.Fatalf("DeleteMsg(%d): %v", seq, err)
					}
				}
				covered, err := svc.unappliedEventsCoveredAt(ctx, 10)
				if err != nil || !covered {
					t.Fatalf("unappliedEventsCoveredAt(10) with deleted {2,7} = (%t, %v), want (true, nil)", covered, err)
				}
				if err := stream.DeleteMsg(ctx, 25); err != nil {
					t.Fatalf("DeleteMsg(25): %v", err)
				}
				covered, err = svc.unappliedEventsCoveredAt(ctx, 10)
				if err != nil || covered {
					t.Fatalf("unappliedEventsCoveredAt(10) with deleted {2,7,25} = (%t, %v), want (false, nil)", covered, err)
				}
			})

			t.Run("deleted_tail_not_covered", func(t *testing.T) {
				ctx := t.Context()
				svc, stream := newSparseStream(t, "tail")
				for _, seq := range []uint64{2, 7, 30} {
					if err := stream.DeleteMsg(ctx, seq); err != nil {
						t.Fatalf("DeleteMsg(%d): %v", seq, err)
					}
				}
				covered, err := svc.unappliedEventsCoveredAt(ctx, 10)
				if err != nil || covered {
					t.Fatalf("unappliedEventsCoveredAt(10) with deleted {2,7,30} = (%t, %v), want (false, nil)", covered, err)
				}
			})
		})
	}
}

func TestLargeRebuildClearsIncompleteMarkerAcrossDecodeTimeouts(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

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
	const esName = "ritastar-large-rebuild-watermark"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    esName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), esName))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	const totalItems = 25
	for i := range totalItems {
		if _, _, err := svc.CreateItem(ctx, fmt.Sprintf("Item %d", i+1), "alice"); err != nil {
			t.Fatalf("CreateItem %d: %v", i+1, err)
		}
	}

	releaseProjection := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseProjection) }) }
	t.Cleanup(func() {
		svc.decodeCheckHook.Store(nil)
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
	svc.replayWaitTimeout = 40 * time.Millisecond
	svc.replayRetryOpTimeout = 120 * time.Millisecond

	if err := svc.Replay(ctx); !errors.Is(err, ErrReplayPending) {
		t.Fatalf("svc.Replay err = %v, want ErrReplayPending", err)
	}

	// Reset the watermark acquired during Replay's preflight so catch-up
	// verification must walk the full stream across a decode timeout.
	svc.clearDecodeVerified(0)

	var mu sync.Mutex
	var firstScanSeqs []uint64
	var resumedSeqs []uint64
	var blockedOnce atomic.Bool
	var timedOut atomic.Bool

	hook := func(hctx context.Context, seq uint64) error {
		if !timedOut.Load() {
			if seq == 10 && blockedOnce.CompareAndSwap(false, true) {
				<-hctx.Done()
				timedOut.Store(true)
				return hctx.Err()
			}
			mu.Lock()
			firstScanSeqs = append(firstScanSeqs, seq)
			mu.Unlock()
			return nil
		}
		mu.Lock()
		resumedSeqs = append(resumedSeqs, seq)
		mu.Unlock()
		return nil
	}
	svc.decodeCheckHook.Store(&hook)

	svc.beforeProject.Store(nil)
	release()

	deadline := time.Now().Add(5 * time.Second)
	for {
		incomplete, incErr := svc.replayIncomplete(ctx)
		if incErr == nil && !incomplete && svc.Ready(ctx) == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for large rebuild marker clear (incomplete=%t, incErr=%v, readyErr=%v)",
				incomplete, incErr, svc.Ready(ctx))
		}
		time.Sleep(10 * time.Millisecond)
	}

	if !timedOut.Load() {
		t.Fatal("expected first decode scan to hit deadline on seq 10")
	}
	mu.Lock()
	gotFirst := append([]uint64(nil), firstScanSeqs...)
	gotResumed := append([]uint64(nil), resumedSeqs...)
	mu.Unlock()

	if len(gotFirst) != 9 || gotFirst[0] != 1 || gotFirst[len(gotFirst)-1] != 9 {
		t.Fatalf("first scan seqs = %v, want [1..9]", gotFirst)
	}
	// Resumed scan must start at seq 10 (no rescan of 1..9) and post-delete
	// verify must not rescan already-verified seqs 1..25.
	if len(gotResumed) != totalItems-9 || gotResumed[0] != 10 || gotResumed[len(gotResumed)-1] != totalItems {
		t.Fatalf("resumed scan seqs = %v, want [10..%d] exactly once", gotResumed, totalItems)
	}

	// Appending an undecodable raw item message past the watermark must still
	// fail verifyReplayHistory with errStreamUndecodable.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	if _, err := js.Publish(ctx, "$ES."+esName+".item.bad-after-watermark.created", []byte("{not-json")); err != nil {
		t.Fatalf("js.Publish undecodable event: %v", err)
	}
	if err := svc.verifyReplayHistory(ctx); !errors.Is(err, errStreamUndecodable) {
		t.Fatalf("verifyReplayHistory after appending undecodable event err = %v, want errStreamUndecodable", err)
	}
}

func TestReplayRetryExitsEarlyWhenSupersededByNewerMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
	const esName = "ritastar-retry-superseded"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    esName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), esName))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Item 1", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}

	if err := store.WriteTX(ctx, func(tx *sqlite.Conn) error {
		return markReplayIncompleteTx(tx, 2)
	}); err != nil {
		t.Fatalf("markReplayIncompleteTx(2): %v", err)
	}

	var hookCalled atomic.Bool
	hook := func(context.Context, uint64) error {
		hookCalled.Store(true)
		return nil
	}
	svc.decodeCheckHook.Store(&hook)

	immediate := make(chan time.Time)
	close(immediate)
	retryAfter := func(time.Duration) (<-chan time.Time, func()) {
		return immediate, func() {}
	}
	svc.replayRetryAfter.Store(&retryAfter)

	workerExited := make(chan struct{})
	var exitOnce sync.Once
	cleanupHook := func() { exitOnce.Do(func() { close(workerExited) }) }
	svc.replayRetryCleanupHook.Store(&cleanupHook)
	t.Cleanup(func() {
		svc.decodeCheckHook.Store(nil)
		svc.replayRetryAfter.Store(nil)
		svc.replayRetryCleanupHook.Store(nil)
	})

	svc.readyMu.Lock()
	svc.bound.Store(true)
	svc.replayTarget.Store(1)
	svc.replayGen.Store(1)
	svc.readyMu.Unlock()
	svc.launchReplayRetry(1, 1)

	select {
	case <-workerExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for superseded retry worker to exit")
	}
	if hookCalled.Load() {
		t.Fatal("superseded retry worker invoked decodeCheckHook")
	}
	gen, exists, err := svc.replayMarkerGen(ctx)
	if err != nil {
		t.Fatalf("replayMarkerGen: %v", err)
	}
	if !exists || gen != 2 {
		t.Fatalf("replayMarkerGen = (gen=%d, exists=%t), want (2, true)", gen, exists)
	}
}

func TestVerifyReplayHistoryReservesDeadlineForIdentityProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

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
	const esName = "ritastar-verify-deadline-reserve"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    esName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), esName))
	t.Cleanup(func() {
		svc.decodeCheckHook.Store(nil)
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	const totalItems = 20
	for i := range totalItems {
		if _, _, err := svc.CreateItem(ctx, fmt.Sprintf("Item %d", i+1), "alice"); err != nil {
			t.Fatalf("CreateItem %d: %v", i+1, err)
		}
	}

	svc.clearDecodeVerified(0)
	streamNS, err := svc.liveStreamCreatedNS(ctx)
	if err != nil {
		t.Fatalf("liveStreamCreatedNS: %v", err)
	}

	// Case A: bounded caller deadline returns DeadlineExceeded before the
	// caller's context expires while still recording progress via reserved headroom.
	blockAt10 := func(hctx context.Context, seq uint64) error {
		if seq == 10 {
			<-hctx.Done()
			return hctx.Err()
		}
		return nil
	}
	svc.decodeCheckHook.Store(&blockAt10)

	deadlineCtx, cancelDeadline := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancelDeadline()
	if err := svc.verifyReplayHistory(deadlineCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("verifyReplayHistory(deadlineCtx) err = %v, want context.DeadlineExceeded", err)
	}
	if err := deadlineCtx.Err(); err != nil {
		t.Fatalf("caller deadlineCtx expired before verifyReplayHistory returned: %v", err)
	}
	if got := svc.decodeVerifiedSeqFor(streamNS); got != 9 {
		t.Fatalf("decodeVerifiedSeqFor after deadline = %d, want 9", got)
	}

	// Case B: parent context cancellation skips the identity probe and does not
	// advance the watermark.
	cancelCtx, cancelParent := context.WithCancel(ctx)
	cancelAt15 := func(hctx context.Context, seq uint64) error {
		if seq == 15 {
			cancelParent()
			return hctx.Err()
		}
		return nil
	}
	svc.decodeCheckHook.Store(&cancelAt15)

	if err := svc.verifyReplayHistory(cancelCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("verifyReplayHistory(cancelCtx) err = %v, want context.Canceled", err)
	}
	if got := svc.decodeVerifiedSeqFor(streamNS); got != 9 {
		t.Fatalf("decodeVerifiedSeqFor after cancel = %d, want 9", got)
	}

	// Case C: subsequent verify resumes at seq 10..20 and advances watermark to 20.
	var mu sync.Mutex
	var visited []uint64
	recordHook := func(_ context.Context, seq uint64) error {
		mu.Lock()
		visited = append(visited, seq)
		mu.Unlock()
		return nil
	}
	svc.decodeCheckHook.Store(&recordHook)

	if err := svc.verifyReplayHistory(ctx); err != nil {
		t.Fatalf("verifyReplayHistory resume err = %v, want nil", err)
	}
	mu.Lock()
	gotVisited := append([]uint64(nil), visited...)
	mu.Unlock()
	if len(gotVisited) != totalItems-9 || gotVisited[0] != 10 || gotVisited[len(gotVisited)-1] != totalItems {
		t.Fatalf("resumed visited seqs = %v, want [10..%d]", gotVisited, totalItems)
	}
	if got := svc.decodeVerifiedSeqFor(streamNS); got != totalItems {
		t.Fatalf("decodeVerifiedSeqFor after resume = %d, want %d", got, totalItems)
	}
}

func TestCreateItemWithIDCrossStreamEpochContract(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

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
	const storeName = "ritastar-create-epoch-contract"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}

	svc := NewService(es, store, log, WithStreamIdentity(js, "ES_"+storeName))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	epochA := svc.StreamEpoch()
	if epochA == 0 {
		t.Fatal("expected non-zero initial StreamEpoch")
	}

	// Missing epoch with non-empty clientID must be rejected; invalid ID takes precedence.
	if _, err := svc.CreateItemWithID(ctx, "cid-no-epoch", "Title", "alice", true, nil); !errors.Is(err, ErrEpochRequired) {
		t.Fatalf("CreateItemWithID(nil epoch) err = %v, want ErrEpochRequired", err)
	}
	if _, err := svc.CreateItemWithID(ctx, "bad.id", "Title", "alice", true, nil); !errors.Is(err, ErrInvalidItemID) {
		t.Fatalf("CreateItemWithID(invalid id, nil epoch) err = %v, want ErrInvalidItemID", err)
	}

	// Create cid-1 and cid-del on stream A, delete cid-del, and purge its history
	// while keeping a surviving item so cid-del lives only in projection_used_item_ids.
	res, err := svc.CreateItemWithID(ctx, "cid-1", "First Stream Item", "alice", true, new(epochA))
	if err != nil || !res.Appended || res.ID != "cid-1" || res.Epoch != epochA {
		t.Fatalf("initial cid-1 create = (%+v, %v), want appended at epoch %d", res, err, epochA)
	}
	retryRes, err := svc.CreateItemWithID(ctx, "cid-1", "First Stream Item", "alice", true, new(epochA))
	if err != nil || retryRes.Appended || retryRes.ID != "cid-1" || retryRes.Epoch != epochA {
		t.Fatalf("same-stream cid-1 retry = (%+v, %v), want idempotent ack at epoch %d", retryRes, err, epochA)
	}
	// Durable-only consumer recreation keeps StreamEpoch unchanged and preserves
	// idempotent retry for cid-1.
	if err := es.DeleteReactor(ctx, ReactorName); err != nil {
		t.Fatalf("DeleteReactor: %v", err)
	}
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start(false) after durable-only deletion: %v", err)
	}
	if got := svc.StreamEpoch(); got != epochA {
		t.Fatalf("StreamEpoch after durable-only rebind = %d, want unchanged %d", got, epochA)
	}
	if retryAfterRebind, err := svc.CreateItemWithID(ctx, "cid-1", "First Stream Item", "alice", true, new(epochA)); err != nil || retryAfterRebind.Appended || retryAfterRebind.ID != "cid-1" {
		t.Fatalf("cid-1 retry after durable-only rebind = (%+v, %v), want idempotent ack", retryAfterRebind, err)
	}

	// Now create cid-del, delete it, and purge its history while keeping a
	// surviving item so cid-del lives only in projection_used_item_ids.
	if delRes, err := svc.CreateItemWithID(ctx, "cid-del", "To Delete", "alice", true, new(epochA)); err != nil || !delRes.Appended {
		t.Fatalf("cid-del create = (%+v, %v), want appended", delRes, err)
	}
	if _, _, err := svc.DeleteItem(ctx, "cid-del", "alice", new(epochA)); err != nil {
		t.Fatalf("DeleteItem(cid-del): %v", err)
	}
	survivingID, _, err := svc.CreateItem(ctx, "Survivor", "alice")
	if err != nil {
		t.Fatalf("CreateItem survivor: %v", err)
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && snap.CheckpointSeq >= 4 && len(snap.Items) == 2 {
			foundSurvivor := false
			for _, it := range snap.Items {
				if it.Id == survivingID {
					foundSurvivor = true
				}
			}
			if foundSurvivor {
				break
			}
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for stream A checkpoint 4 projection (err=%v)", snapErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	streamA, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("js.Stream(stream A): %v", err)
	}
	if err := streamA.Purge(ctx, jetstream.WithPurgeKeep(1)); err != nil {
		t.Fatalf("streamA.Purge(keep=1): %v", err)
	}
	if _, err := svc.CreateItemWithID(ctx, "cid-del", "To Delete", "alice", true, new(epochA)); !errors.Is(err, ErrItemAlreadyExists) {
		t.Fatalf("pruned cid-del retry at epochA err = %v, want ErrItemAlreadyExists", err)
	}

	// Externally replace stream A -> B BEFORE Start(false): retrying with epochA
	// must fail with ErrProjectorUnavailable and append 0 messages to stream B.
	if err := js.DeleteStream(ctx, "ES_"+storeName); err != nil {
		t.Fatalf("DeleteStream(stream A): %v", err)
	}
	time.Sleep(2 * time.Millisecond)
	if _, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	}); err != nil {
		t.Fatalf("EnsureEventStore(stream B): %v", err)
	}
	if _, err := svc.CreateItemWithID(ctx, "cid-1", "First Stream Item", "alice", true, new(epochA)); !errors.Is(err, ErrProjectorUnavailable) {
		t.Fatalf("cid-1 retry against unverified replacement stream err = %v, want ErrProjectorUnavailable", err)
	}
	streamB, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("js.Stream(stream B): %v", err)
	}
	if info, err := streamB.Info(ctx); err != nil || info.State.Msgs != 0 {
		t.Fatalf("stream B before Start(false) info=(%+v, %v), want 0 msgs", info, err)
	}

	// Start(false) verifies replacement stream B, advances StreamEpoch, and
	// atomically clears predecessor used-ID reservations.
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start(false) on stream B: %v", err)
	}
	epochB := svc.StreamEpoch()
	if epochB == 0 || epochB == epochA {
		t.Fatalf("stream B StreamEpoch = %d, want distinct non-zero epoch from %d", epochB, epochA)
	}

	// Stale cross-stream retries (existing ID, unused ID, and empty-clientID fenced create)
	// using epochA must all fail with ErrStaleEpoch and append 0 messages.
	for _, tc := range []struct {
		name     string
		clientID string
		title    string
	}{
		{name: "predecessor cid-1", clientID: "cid-1", title: "First Stream Item"},
		{name: "predecessor cid-del", clientID: "cid-del", title: "To Delete"},
		{name: "unused id", clientID: "cid-unused", title: "Unused"},
		{name: "empty clientID fenced", clientID: "", title: "Fenced"},
	} {
		staleRes, err := svc.CreateItemWithID(ctx, tc.clientID, tc.title, "alice", true, new(epochA))
		if !errors.Is(err, ErrStaleEpoch) || staleRes.Epoch != epochB {
			t.Fatalf("stale %s create = (%+v, %v), want ErrStaleEpoch with epoch %d", tc.name, staleRes, err, epochB)
		}
	}
	if info, err := streamB.Info(ctx); err != nil || info.State.Msgs != 0 {
		t.Fatalf("stream B after stale epochA creates info=(%+v, %v), want 0 msgs", info, err)
	}

	// Fresh creates on stream B with epochB (including reusing predecessor cid-1
	// and cid-del) succeed because reservations were cleared on replacement.
	fresh1, err := svc.CreateItemWithID(ctx, "cid-1", "Replacement Stream Item", "bob", true, new(epochB))
	if err != nil || !fresh1.Appended || fresh1.ID != "cid-1" || fresh1.Epoch != epochB {
		t.Fatalf("fresh cid-1 on stream B = (%+v, %v), want appended at epoch %d", fresh1, err, epochB)
	}
	freshDel, err := svc.CreateItemWithID(ctx, "cid-del", "Reused Deleted ID", "bob", true, new(epochB))
	if err != nil || !freshDel.Appended || freshDel.ID != "cid-del" || freshDel.Epoch != epochB {
		t.Fatalf("fresh cid-del on stream B = (%+v, %v), want appended at epoch %d", freshDel, err, epochB)
	}
	fresh2, err := svc.CreateItemWithID(ctx, "cid-2", "New ID On B", "bob", true, new(epochB))
	if err != nil || !fresh2.Appended || fresh2.ID != "cid-2" || fresh2.Epoch != epochB {
		t.Fatalf("fresh cid-2 on stream B = (%+v, %v), want appended at epoch %d", fresh2, err, epochB)
	}
	if _, _, err := svc.CreateItem(ctx, "Unfenced On B", "bob"); err != nil {
		t.Fatalf("unfenced CreateItem on stream B: %v", err)
	}
	if info, err := streamB.Info(ctx); err != nil || info.State.Msgs != 4 {
		t.Fatalf("stream B after 4 fresh creates info=(%+v, %v), want 4 msgs", info, err)
	}
}
