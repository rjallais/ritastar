package board

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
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

	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
	"zombiezen.com/go/sqlite"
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
	if _, _, appended, err := svc.CreateItemWithID(ctx, retryID, "Retry item", "alice", true); err != nil || !appended {
		t.Fatalf("initial client-ID append = (appended=%t, err=%v), want (true, nil)", appended, err)
	}
	if id, _, appended, err := svc.CreateItemWithID(ctx, retryID, "Retry item", "bob", false); err != nil || appended || id != retryID {
		t.Fatalf("retry with changed implicit preference = (%q, appended=%t, err=%v), want original id, false, nil", id, appended, err)
	}
	if _, _, _, err := svc.CreateItemWithID(ctx, retryID, "Retry item", "bob", true); !errors.Is(err, ErrItemAlreadyExists) {
		t.Fatalf("retry with explicit actor change err = %v, want ErrItemAlreadyExists", err)
	}
	if _, _, _, err := svc.CreateItemWithID(ctx, retryID, "Changed title", "alice", false); !errors.Is(err, ErrItemAlreadyExists) {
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

	svc := NewService(es, store, log)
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

	svc := NewService(es, store, log)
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

func TestDecideRejectsWhenProjectorUnavailable(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	if _, _, _, err := svc.decide(t.Context(), "item-1", &CmdToggleItem{Actor: "alice"}); !errors.Is(err, ErrProjectorUnavailable) {
		t.Fatalf("decide without verified projector err = %v, want ErrProjectorUnavailable", err)
	}

	svc.projectorStopped.Store(true)
	if _, _, _, err := svc.decide(t.Context(), "item-1", &CmdToggleItem{Actor: "alice"}); !errors.Is(err, ErrProjectorUnavailable) {
		t.Fatalf("decide with stopped projector err = %v, want ErrProjectorUnavailable", err)
	}
}

func TestStopReplayRetryForRestartJoinsCanceledWorker(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, nil)
	retryCtx, cancelRetry := context.WithCancel(context.Background())
	retryCanceled := make(chan struct{})
	releaseWorker := make(chan struct{})
	workerExited := make(chan struct{})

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

	result := make(chan error, 1)
	go func() {
		result <- svc.stopReplayRetryForRestart(context.Background())
	}()
	<-retryCanceled
	select {
	case err := <-result:
		t.Fatalf("replacement returned before canceled worker exited: %v", err)
	default:
	}
	close(releaseWorker)
	if err := <-result; err != nil {
		t.Fatalf("stopReplayRetryForRestart: %v", err)
	}
	<-workerExited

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

	svc := NewService(es, store, log)
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	// Simulate an active marker-clear retry worker sleeping in backoff and
	// hold its post-cancellation cleanup behind a gate so the test proves
	// Service.Close blocks until the worker actually exits (not merely
	// until cancellation flips replayRetryActive) and rejects late retries.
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
	svc.streamCreatedNS.Store(expected.UnixNano())
	fake := &fakeReactor{created: expected, infoErr: errors.New("consumer unavailable")}
	var reactor rita.Reactor = fake
	svc.activeReactor.Store(&reactor)

	if rebuilding, _ := svc.rebuildState(); rebuilding {
		t.Fatal("precondition: read gate should be open before Ready detects consumer loss")
	}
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
