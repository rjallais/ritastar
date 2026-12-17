package db

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"zombiezen.com/go/sqlite"
)

func TestAcquireOpenRLockCancellationBoundsAdmissionWait(t *testing.T) {
	t.Parallel()

	store := &Store{}
	readerAcquired := make(chan struct{}, 1)
	store.readerCleanupAcquired = func() {
		select {
		case readerAcquired <- struct{}{}:
		default:
		}
	}

	// Uncontended admission succeeds and releases cleanly.
	release, err := store.acquireOpenRLock(context.Background())
	if err != nil {
		t.Fatalf("uncontended acquire: %v", err)
	}
	release()

	// Hold the read lock and queue a writer: with Go's writer-preferring
	// RWMutex a new reader then blocks in RLock until the writer has run,
	// which is where a plain RLock would ignore ctx cancellation.
	store.closeMu.RLock()
	releaseHolder := sync.OnceFunc(store.closeMu.RUnlock)
	defer releaseHolder()
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		store.closeMu.Lock()
		store.closeMu.Unlock()
	}()
	// Confirm the writer is actually queued before testing cancellation:
	// while it is merely scheduled, TryRLock still succeeds (shared with
	// the holder); once queued, TryRLock fails. Release every probe.
	deadline := time.Now().Add(2 * time.Second)
	for store.closeMu.TryRLock() {
		store.closeMu.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("writer did not queue on closeMu")
		}
		time.Sleep(time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		rel, err := store.acquireOpenRLock(ctx)
		if rel != nil {
			rel()
		}
		errCh <- err
	}()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked acquire err = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked acquire did not return after ctx deadline")
	}

	// Drain the queued writer, confirm the canceled reader actually
	// reached acquisition (its cleanup signal), then verify its release:
	// a fresh writer must acquire promptly. Without the cleanup release
	// this blocks (the leaked read lock is never granted), so the
	// deadline distinguishes a leak from a completed drain.
	releaseHolder()
	select {
	case <-writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("queued writer did not finish after releasing read lock")
	}
	select {
	case <-readerAcquired:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled reader never acquired the read lock")
	}
	acquired := make(chan struct{})
	go func() {
		defer close(acquired)
		store.closeMu.Lock()
		store.closeMu.Unlock()
	}()
	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled reader leaked its read lock")
	}
}

func TestStoreOperationsRejectCanceledContextBeforeEnteringDB(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "test.sqlite"), false)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()

	entered := false
	txFn := func(*sqlite.Conn) error {
		entered = true
		return nil
	}
	if err := store.ReadTX(canceledCtx, txFn); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadTX with canceled ctx err = %v, want context.Canceled", err)
	}
	if err := store.WriteTX(canceledCtx, txFn); !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteTX with canceled ctx err = %v, want context.Canceled", err)
	}
	if err := store.WriteBatchTX(canceledCtx, txFn); !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteBatchTX with canceled ctx err = %v, want context.Canceled", err)
	}
	if err := store.Ping(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Ping with canceled ctx err = %v, want context.Canceled", err)
	}
	if entered {
		t.Fatal("database callback ran despite canceled context")
	}
}
