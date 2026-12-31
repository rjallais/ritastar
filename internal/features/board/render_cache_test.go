package board

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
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

type sizedCacheVal struct {
	key     int
	attempt int
	payload []byte
}

func (v sizedCacheVal) cachedBytes() int { return len(v.payload) }

func TestFlightCacheModelSequences(t *testing.T) {
	t.Parallel()

	const (
		cacheCap = 4
		numKeys  = 8
	)
	errSentinel := errors.New("wave failure")

	// Nil cache passthrough keeps hit=false and zero stats.
	var nilCache *flightCache[int, sizedCacheVal]
	if val, hit, err := nilCache.getWithHit(t.Context(), 1, func(context.Context) (sizedCacheVal, error) {
		return sizedCacheVal{key: 1, attempt: 1, payload: []byte("ok")}, nil
	}); err != nil || hit || val.key != 1 || nilCache.stats() != (RenderCacheStats{}) {
		t.Fatalf("nil cache passthrough = (%+v, hit=%t, err=%v, stats=%+v)", val, hit, err, nilCache.stats())
	}

	for seed := uint64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewPCG(seed, seed*41+11))
		cache := newFlightCacheWithCap[int, sizedCacheVal](cacheCap)

		var stateMu sync.Mutex
		active := make([]int, numKeys)
		attempts := make([]int, numKeys)
		var dupFlights int
		lastNonCacheable := make(map[int]bool)

		for wave := range 25 {
			waveCtx, cancelWave := context.WithTimeout(t.Context(), 5*time.Second)
			mode := rng.IntN(6)

			if mode == 5 {
				// Mid-flight cancel wave: pick an uncached key so the leader
				// always enters fn and followers join the active flight.
				key := -1
				startOffset := rng.IntN(numKeys)
				cache.mu.Lock()
				for i := range numKeys {
					cand := (startOffset + i) % numKeys
					if _, present := cache.m[cand]; !present {
						key = cand
						break
					}
				}
				cache.mu.Unlock()
				if key < 0 {
					cancelWave()
					t.Fatalf("seed=%d wave=%d expected at least one uncached key (numKeys=%d, cap=%d)", seed, wave, numKeys, cacheCap)
				}
				started := make(chan struct{})
				release := make(chan struct{})
				var releaseOnce sync.Once
				unblock := func() { releaseOnce.Do(func() { close(release) }) }

				leaderCtx, cancelLeader := context.WithCancel(waveCtx)
				followerCancelCtx, cancelFollower := context.WithCancel(waveCtx)

				type res struct {
					val sizedCacheVal
					hit bool
					err error
				}
				leaderCh := make(chan res, 1)
				canceledFollowerCh := make(chan res, 1)
				survivorCh := make(chan res, 1)

				go func() {
					v, hit, err := cache.getWithHit(leaderCtx, key, func(context.Context) (sizedCacheVal, error) {
						stateMu.Lock()
						active[key]++
						cur := active[key]
						attempts[key]++
						att := attempts[key]
						stateMu.Unlock()
						if cur > 1 {
							dupFlights++
							unblock()
							stateMu.Lock()
							active[key]--
							stateMu.Unlock()
							return sizedCacheVal{}, fmt.Errorf("concurrent flight for key %d", key)
						}
						close(started)
						<-release
						stateMu.Lock()
						active[key]--
						stateMu.Unlock()
						return sizedCacheVal{key: key, attempt: att, payload: []byte("shared")}, nil
					})
					leaderCh <- res{val: v, hit: hit, err: err}
				}()

				select {
				case <-started:
				case <-time.After(2 * time.Second):
					unblock()
					cancelLeader()
					cancelFollower()
					cancelWave()
					t.Fatalf("seed=%d wave=%d timed out waiting for gated leader", seed, wave)
				}
				waitsBefore := cache.stats().Waits
				go func() {
					v, hit, err := cache.getWithHit(followerCancelCtx, key, func(context.Context) (sizedCacheVal, error) {
						return sizedCacheVal{}, errors.New("unexpected duplicate fill")
					})
					canceledFollowerCh <- res{val: v, hit: hit, err: err}
				}()
				go func() {
					v, hit, err := cache.getWithHit(waveCtx, key, func(context.Context) (sizedCacheVal, error) {
						return sizedCacheVal{}, errors.New("unexpected duplicate fill")
					})
					survivorCh <- res{val: v, hit: hit, err: err}
				}()

				deadline := time.Now().Add(2 * time.Second)
				for cache.stats().Waits < waitsBefore+2 {
					if time.Now().After(deadline) {
						unblock()
						cancelLeader()
						cancelFollower()
						cancelWave()
						t.Fatalf("seed=%d wave=%d timed out waiting for 2 followers to wait (got %d, want %d)",
							seed, wave, cache.stats().Waits, waitsBefore+2)
					}
					runtime.Gosched()
				}
				cancelLeaderSide := rng.IntN(2) == 0
				var lead, foll res
				if cancelLeaderSide {
					cancelLeader()
					select {
					case lead = <-leaderCh:
					case <-time.After(2 * time.Second):
						unblock()
						cancelFollower()
						cancelWave()
						t.Fatalf("seed=%d wave=%d timed out waiting for canceled leader", seed, wave)
					}
					unblock()
					foll = <-canceledFollowerCh
				} else {
					cancelFollower()
					select {
					case foll = <-canceledFollowerCh:
					case <-time.After(2 * time.Second):
						unblock()
						cancelLeader()
						cancelWave()
						t.Fatalf("seed=%d wave=%d timed out waiting for canceled follower", seed, wave)
					}
					unblock()
					lead = <-leaderCh
				}
				surv := <-survivorCh
				cancelLeader()
				cancelFollower()
				stateMu.Lock()
				dups := dupFlights
				stateMu.Unlock()
				if dups > 0 {
					cancelWave()
					t.Fatalf("seed=%d wave=%d detected %d duplicate concurrent flight(s)", seed, wave, dups)
				}
				if surv.err != nil || !surv.hit || surv.val.key != key || string(surv.val.payload) != "shared" {
					cancelWave()
					t.Fatalf("seed=%d wave=%d survivor = (%+v, hit=%t, err=%v), want key=%d payload=shared hit=true err=nil",
						seed, wave, surv.val, surv.hit, surv.err, key)
				}
				if cancelLeaderSide {
					if !errors.Is(lead.err, context.Canceled) {
						cancelWave()
						t.Fatalf("seed=%d wave=%d canceled leader err = %v, want context.Canceled", seed, wave, lead.err)
					}
					if foll.err != nil || !foll.hit || foll.val.key != key || foll.val.attempt != surv.val.attempt || string(foll.val.payload) != "shared" {
						cancelWave()
						t.Fatalf("seed=%d wave=%d non-canceled follower = (%+v, hit=%t, err=%v), want key=%d attempt=%d payload=shared hit=true err=nil",
							seed, wave, foll.val, foll.hit, foll.err, key, surv.val.attempt)
					}
				} else {
					if !errors.Is(foll.err, context.Canceled) {
						cancelWave()
						t.Fatalf("seed=%d wave=%d canceled follower err = %v, want context.Canceled", seed, wave, foll.err)
					}
					if lead.err != nil || lead.hit || lead.val.key != key || lead.val.attempt != surv.val.attempt || string(lead.val.payload) != "shared" {
						cancelWave()
						t.Fatalf("seed=%d wave=%d non-canceled leader = (%+v, hit=%t, err=%v), want key=%d attempt=%d payload=shared hit=false err=nil",
							seed, wave, lead.val, lead.hit, lead.err, key, surv.val.attempt)
					}
				}
				delete(lastNonCacheable, key)
				cancelWave()
			} else {
				// Concurrent mixed-key wave: normal, oversized, error, panic, or pre-canceled.
				callers := 4 + rng.IntN(7)
				waveKeys := make([]int, callers)
				waveModes := make(map[int]int)
				for i := range callers {
					k := rng.IntN(numKeys)
					waveKeys[i] = k
					if _, exists := waveModes[k]; !exists {
						switch rng.IntN(5) {
						case 0, 1:
							waveModes[k] = 0 // normal
						case 2:
							waveModes[k] = 1 // oversized
						case 3:
							waveModes[k] = 2 // error
						case 4:
							waveModes[k] = 3 // panic
						}
					}
				}
				preCanceledIdx := -1
				if mode == 4 {
					preCanceledIdx = rng.IntN(callers)
				}

				wasCached := make(map[int]bool, numKeys)
				cache.mu.Lock()
				for k := range cache.m {
					wasCached[k] = true
				}
				cache.mu.Unlock()
				stateMu.Lock()
				attemptsBefore := append([]int(nil), attempts...)
				stateMu.Unlock()

				var wg sync.WaitGroup
				errs := make([]error, callers)
				vals := make([]sizedCacheVal, callers)
				hits := make([]bool, callers)
				ranFill := make([]bool, callers)
				preCanceled := make([]bool, callers)
				for i := range callers {
					wg.Add(1)
					go func(idx int) {
						defer wg.Done()
						k := waveKeys[idx]
						cctx := waveCtx
						if idx == preCanceledIdx {
							var cfn context.CancelFunc
							cctx, cfn = context.WithCancel(waveCtx)
							cfn()
							preCanceled[idx] = true
						}
						v, hit, err := cache.getWithHit(cctx, k, func(context.Context) (sizedCacheVal, error) {
							ranFill[idx] = true
							stateMu.Lock()
							active[k]++
							cur := active[k]
							if cur > 1 {
								dupFlights++
							}
							attempts[k]++
							att := attempts[k]
							stateMu.Unlock()
							defer func() {
								stateMu.Lock()
								active[k]--
								stateMu.Unlock()
							}()
							if cur > 1 {
								return sizedCacheVal{}, fmt.Errorf("concurrent flight for key %d", k)
							}
							switch waveModes[k] {
							case 1:
								return sizedCacheVal{key: k, attempt: att, payload: make([]byte, maxCachedPageBytes+1)}, nil
							case 2:
								return sizedCacheVal{}, errSentinel
							case 3:
								panic("boom")
							default:
								return sizedCacheVal{key: k, attempt: att, payload: []byte("small")}, nil
							}
						})
						vals[idx] = v
						hits[idx] = hit
						errs[idx] = err
					}(i)
				}
				wg.Wait()
				cancelWave()

				stateMu.Lock()
				dups := dupFlights
				attemptsAfter := append([]int(nil), attempts...)
				stateMu.Unlock()
				if dups > 0 {
					t.Fatalf("seed=%d wave=%d detected %d duplicate concurrent flight(s)", seed, wave, dups)
				}

				for i := range callers {
					k := waveKeys[i]
					if preCanceled[i] {
						if !errors.Is(errs[i], context.Canceled) || ranFill[i] || hits[i] {
							t.Fatalf("seed=%d wave=%d pre-canceled caller %d = (err=%v, ranFill=%t, hit=%t), want context.Canceled, ranFill=false, hit=false",
								seed, wave, i, errs[i], ranFill[i], hits[i])
						}
						continue
					}
					switch waveModes[k] {
					case 0, 1:
						wantHit := !ranFill[i]
						if errs[i] != nil || vals[i].key != k || hits[i] != wantHit {
							t.Fatalf("seed=%d wave=%d caller %d mode=%d = (%+v, hit=%t, ranFill=%t, err=%v), want key=%d hit=%t err=nil",
								seed, wave, i, waveModes[k], vals[i], hits[i], ranFill[i], errs[i], k, wantHit)
						}
						if waveModes[k] == 1 && (ranFill[i] || !wasCached[k]) && len(vals[i].payload) != maxCachedPageBytes+1 {
							t.Fatalf("seed=%d wave=%d oversized caller %d payload len = %d (ranFill=%t, wasCached=%t), want %d",
								seed, wave, i, len(vals[i].payload), ranFill[i], wasCached[k], maxCachedPageBytes+1)
						}
					case 2:
						if errs[i] == nil {
							if !wasCached[k] || !hits[i] || ranFill[i] || vals[i].key != k {
								t.Fatalf("seed=%d wave=%d error-mode caller %d unexpectedly succeeded: (%+v, hit=%t, ranFill=%t, wasCached=%t)",
									seed, wave, i, vals[i], hits[i], ranFill[i], wasCached[k])
							}
						} else if hits[i] || !errors.Is(errs[i], errSentinel) {
							t.Fatalf("seed=%d wave=%d error-mode caller %d = (hit=%t, err=%v), want hit=false err=%v",
								seed, wave, i, hits[i], errs[i], errSentinel)
						}
					case 3:
						if errs[i] == nil {
							if !wasCached[k] || !hits[i] || ranFill[i] || vals[i].key != k {
								t.Fatalf("seed=%d wave=%d panic-mode caller %d unexpectedly succeeded: (%+v, hit=%t, ranFill=%t, wasCached=%t)",
									seed, wave, i, vals[i], hits[i], ranFill[i], wasCached[k])
							}
						} else if hits[i] || !strings.Contains(errs[i].Error(), "render cache panic: boom") {
							t.Fatalf("seed=%d wave=%d panic-mode caller %d = (hit=%t, err=%v), want hit=false err containing render cache panic: boom",
								seed, wave, i, hits[i], errs[i])
						}
					}
				}
				for k, km := range waveModes {
					if km == 0 {
						delete(lastNonCacheable, k)
					} else if attemptsAfter[k] > attemptsBefore[k] {
						lastNonCacheable[k] = true
					}
				}
			}

			// Post-wave invariants: bounded cap, only closed error-free in-size entries cached.
			cache.mu.Lock()
			if len(cache.m) > cacheCap {
				n := len(cache.m)
				cache.mu.Unlock()
				t.Fatalf("seed=%d wave=%d cache size %d exceeds cap %d", seed, wave, n, cacheCap)
			}
			cachedSnapshot := make(map[int]sizedCacheVal, len(cache.m))
			for k, e := range cache.m {
				select {
				case <-e.ready:
				default:
					cache.mu.Unlock()
					t.Fatalf("seed=%d wave=%d cached key %d has open ready channel", seed, wave, k)
				}
				if e.err != nil {
					cache.mu.Unlock()
					t.Fatalf("seed=%d wave=%d cached key %d retained error %v", seed, wave, k, e.err)
				}
				if e.val.key != k || e.val.cachedBytes() > maxCachedPageBytes {
					cache.mu.Unlock()
					t.Fatalf("seed=%d wave=%d cached key %d invalid entry key=%d bytes=%d", seed, wave, k, e.val.key, e.val.cachedBytes())
				}
				if lastNonCacheable[k] {
					cache.mu.Unlock()
					t.Fatalf("seed=%d wave=%d non-cacheable key %d remained cached", seed, wave, k)
				}
				cachedSnapshot[k] = e.val
			}
			cache.mu.Unlock()

			// Cached keys must serve hits without invoking fn.
			for k, wantVal := range cachedSnapshot {
				fnCalled := false
				got, hit, err := cache.getWithHit(t.Context(), k, func(context.Context) (sizedCacheVal, error) {
					fnCalled = true
					return sizedCacheVal{}, errors.New("unexpected recompute on hit")
				})
				if err != nil || !hit || fnCalled || got.key != wantVal.key || got.attempt != wantVal.attempt {
					t.Fatalf("seed=%d wave=%d hit check key %d = (%+v, hit=%t, fnCalled=%t, err=%v), want %+v",
						seed, wave, k, got, hit, fnCalled, err, wantVal)
				}
			}
		}

		// Verify an uncached/evicted key invokes fn on next lookup.
		cache.mu.Lock()
		uncachedKey := -1
		for k := range numKeys {
			if _, ok := cache.m[k]; !ok {
				uncachedKey = k
				break
			}
		}
		cache.mu.Unlock()
		if uncachedKey >= 0 {
			fnCalled := false
			got, hit, err := cache.getWithHit(t.Context(), uncachedKey, func(context.Context) (sizedCacheVal, error) {
				fnCalled = true
				return sizedCacheVal{key: uncachedKey, attempt: 999, payload: []byte("miss")}, nil
			})
			if err != nil || hit || !fnCalled || got.attempt != 999 {
				t.Fatalf("seed=%d miss check key %d = (%+v, hit=%t, fnCalled=%t, err=%v), want miss fill",
					seed, uncachedKey, got, hit, fnCalled, err)
			}
		}
	}
}
