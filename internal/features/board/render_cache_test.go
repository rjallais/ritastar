package board

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFlightCacheCoalescesConcurrentCallers(t *testing.T) {
	t.Parallel()

	cache := newFlightCache[uint64, string]()
	const callers = 16

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseWorkers)
	var calls atomic.Int32

	// Deadline-bearing context for all callers so a blocked follower or
	// leader cannot hang the test past the bounded completion waits.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	results := make([]string, callers)
	errs := make([]error, callers)

	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.get(ctx, 42, func(context.Context) (string, error) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-release
				return "rendered-gen-42", nil
			})
		}(i)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader flight to start")
	}
	deadline := time.Now().Add(2 * time.Second)
	for cache.stats().Waits < callers-1 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d followers to enter wait, got %+v", callers-1, cache.stats())
		}
		runtime.Gosched()
	}
	releaseWorkers()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coalesced callers to finish")
	}

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 single-flight execution, got %d", got)
	}
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d unexpected error: %v", i, errs[i])
		}
		if results[i] != "rendered-gen-42" {
			t.Fatalf("caller %d got %q, want %q", i, results[i], "rendered-gen-42")
		}
	}

	stats := cache.stats()
	if stats.Misses != 1 || stats.Hits != callers-1 || stats.Waits != callers-1 {
		t.Fatalf("unexpected cache stats %+v (want misses=1, hits=%d, waits=%d)", stats, callers-1, callers-1)
	}

	// Subsequent hit on the completed generation reuses the cached value without calling fn again.
	cached, err := cache.get(t.Context(), 42, func(context.Context) (string, error) {
		calls.Add(1)
		return "unexpected-recompute", nil
	})
	if err != nil || cached != "rendered-gen-42" {
		t.Fatalf("subsequent hit got (%q, %v)", cached, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected cached hit to avoid recompute, calls=%d", got)
	}
}

func TestFlightCacheEvictsCompletedPreservingActiveFlights(t *testing.T) {
	t.Parallel()

	cache := newFlightCache[uint64, string]()

	// Hold an active in-flight execution for key 0.
	activeStarted := make(chan struct{})
	releaseActive := make(chan struct{})
	var releaseActiveOnce sync.Once
	releaseActiveFlight := func() { releaseActiveOnce.Do(func() { close(releaseActive) }) }
	t.Cleanup(releaseActiveFlight)
	var key0Calls atomic.Int32
	type flightRes struct {
		val string
		err error
	}
	activeDone := make(chan flightRes, 1)
	go func() {
		v, err := cache.get(t.Context(), 0, func(context.Context) (string, error) {
			key0Calls.Add(1)
			close(activeStarted)
			<-releaseActive
			return "key-0", nil
		})
		activeDone <- flightRes{val: v, err: err}
	}()
	select {
	case <-activeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for active key 0 flight to start")
	}

	// Fill remaining cache capacity with completed entries, then add one more to trigger eviction.
	for k := uint64(1); k <= maxCachedBoardRenders; k++ {
		if _, err := cache.get(t.Context(), k, func(context.Context) (string, error) {
			return "completed", nil
		}); err != nil {
			t.Fatalf("populate key %d: %v", k, err)
		}
	}

	// Crossing the cap must have evicted at least one completed entry: the
	// cache holds key 0 (active) plus maxCachedBoardRenders completed
	// entries, so a retained total above the cap means no eviction ran.
	cache.mu.Lock()
	retained := len(cache.m)
	cache.mu.Unlock()
	if retained > maxCachedBoardRenders {
		t.Fatalf("expected completed entries to be evicted down to the cap %d, retained %d", maxCachedBoardRenders, retained)
	}

	// A follower arriving for key 0 must still join the active flight rather than re-running fn.
	followerCtx, cancelFollower := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelFollower()
	followerDone := make(chan flightRes, 1)
	go func() {
		v, err := cache.get(followerCtx, 0, func(context.Context) (string, error) {
			key0Calls.Add(1)
			return "duplicate-key-0", nil
		})
		followerDone <- flightRes{val: v, err: err}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for cache.stats().Waits < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for active key 0 follower")
		}
		runtime.Gosched()
	}

	releaseActiveFlight()
	select {
	case got := <-activeDone:
		if got.err != nil {
			t.Fatalf("active key 0 unexpected error: %v", got.err)
		}
		if got.val != "key-0" {
			t.Fatalf("leader got %q, want key-0", got.val)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader key 0 completion")
	}
	select {
	case got := <-followerDone:
		if got.err != nil {
			t.Fatalf("follower key 0 unexpected error: %v", got.err)
		}
		if got.val != "key-0" {
			t.Fatalf("follower got %q, want key-0", got.val)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for follower key 0 completion")
	}
	if got := key0Calls.Load(); got != 1 {
		t.Fatalf("expected active flight key 0 to remain single-flight across eviction, calls=%d", got)
	}
}

func TestFlightCacheDoesNotCacheErrorsOrCancelFollowers(t *testing.T) {
	t.Parallel()

	cache := newFlightCache[uint64, string]()
	errBoom := errors.New("sqlite busy")
	var attempts atomic.Int32

	// 1. Failing flight is evicted so the next caller retries cleanly.
	if _, err := cache.get(t.Context(), 7, func(context.Context) (string, error) {
		attempts.Add(1)
		return "", errBoom
	}); !errors.Is(err, errBoom) {
		t.Fatalf("expected %v, got %v", errBoom, err)
	}

	got, err := cache.get(t.Context(), 7, func(context.Context) (string, error) {
		attempts.Add(1)
		return "recovered", nil
	})
	if err != nil || got != "recovered" || attempts.Load() != 2 {
		t.Fatalf("expected retry recovery after failure; got=(%q, %v) attempts=%d", got, err, attempts.Load())
	}

	// 2. Canceling the leader context or a single follower does not poison other waiters.
	leaderCtx, cancelLeader := context.WithCancel(t.Context())
	followerCtx, cancelFollower := context.WithCancel(t.Context())
	defer cancelLeader()
	defer cancelFollower()

	leaderStarted := make(chan struct{})
	releaseLeader := make(chan struct{})
	var releaseLeaderOnce sync.Once
	unblockLeader := func() { releaseLeaderOnce.Do(func() { close(releaseLeader) }) }
	t.Cleanup(unblockLeader)

	type outcome struct {
		val string
		err error
	}
	leaderCh := make(chan outcome, 1)
	followerCanceledCh := make(chan outcome, 1)
	followerSurvivorCh := make(chan outcome, 1)

	go func() {
		v, err := cache.get(leaderCtx, 8, func(readCtx context.Context) (string, error) {
			close(leaderStarted)
			<-releaseLeader
			if err := readCtx.Err(); err != nil {
				return "", err
			}
			return "shared-value", nil
		})
		leaderCh <- outcome{v, err}
	}()

	select {
	case <-leaderStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader flight to start")
	}
	cancelLeader()

	go func() {
		v, err := cache.get(followerCtx, 8, func(context.Context) (string, error) {
			return "", errors.New("should coalesce")
		})
		followerCanceledCh <- outcome{v, err}
	}()

	survivorCtx, cancelSurvivor := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelSurvivor()
	go func() {
		v, err := cache.get(survivorCtx, 8, func(context.Context) (string, error) {
			return "", errors.New("should coalesce")
		})
		followerSurvivorCh <- outcome{v, err}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for cache.stats().Waits < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for followers, stats=%+v", cache.stats())
		}
		runtime.Gosched()
	}
	cancelFollower()

	select {
	case canceledOut := <-followerCanceledCh:
		if !errors.Is(canceledOut.err, context.Canceled) {
			t.Fatalf("expected canceled follower to receive context.Canceled, got %+v", canceledOut)
		}
	case <-time.After(2 * time.Second):
		unblockLeader()
		t.Fatal("timed out waiting for canceled follower to exit")
	}

	select {
	case leaderOut := <-leaderCh:
		// The initiating request stops waiting as soon as its own context is
		// canceled, while the shared fill (run without its cancellation)
		// still runs for the surviving follower below.
		if !errors.Is(leaderOut.err, context.Canceled) {
			t.Fatalf("expected canceled leader to receive context.Canceled, got %+v", leaderOut)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled leader outcome before releasing shared fill")
	}
	unblockLeader()
	select {
	case survivorOut := <-followerSurvivorCh:
		if survivorOut.err != nil || survivorOut.val != "shared-value" {
			t.Fatalf("expected surviving follower to receive shared result, got %+v", survivorOut)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for surviving follower")
	}
}
