package db

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAcquireOpenRLockCancellationBoundsAdmissionWait(t *testing.T) {
	t.Parallel()

	store := &Store{}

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
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		store.closeMu.Lock()
		store.closeMu.Unlock()
	}()
	// Give the writer goroutine time to queue on the lock.
	time.Sleep(100 * time.Millisecond)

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

	// Drain the queued writer and the abandoned reader's cleanup path.
	store.closeMu.RUnlock()
	<-writerDone
}
