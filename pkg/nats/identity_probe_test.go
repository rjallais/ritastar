package nats

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Regression (CodeRabbit 6516903756 Major 5062653369): stalled
// cross-store identity probes must time out and fail closed promptly
// both during alias resolution and during reservation release cleanup.
func TestCrossStoreIdentityProbeTimeoutFailsClosedAndBoundsCleanup(t *testing.T) {
	// Not parallel: mutates process-wide probe timeout and hook.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "store-a")
	storeB := filepath.Join(tmp, "store-b")
	jsA := filepath.Join(storeA, "jetstream")
	jsB := filepath.Join(storeB, "jetstream")
	if err := os.MkdirAll(jsA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsB, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jsA + "\x00."
	aliasKey := jsB + "\x00."

	origTimeout := identityProbeTimeout
	origLive := sameLiveFilesystemTargetFn
	unblock := make(chan struct{})
	var mu sync.Mutex
	closed := false
	var wg sync.WaitGroup
	identityProbeTimeout = 40 * time.Millisecond
	sameLiveFilesystemTargetFn = func(pathA, pathB string) (bool, error) {
		mu.Lock()
		if closed {
			mu.Unlock()
			return false, nil
		}
		wg.Add(1)
		mu.Unlock()
		defer wg.Done()
		<-unblock
		return false, nil
	}
	t.Cleanup(func() {
		mu.Lock()
		closed = true
		close(unblock)
		mu.Unlock()
		wg.Wait()
		sameLiveFilesystemTargetFn = origLive
		identityProbeTimeout = origTimeout
		storeReserveMu.Lock()
		delete(storeReservations, aliasKey)
		if storePublicationWatchers[publishKey] > 0 {
			unwatchPublicationAliasesLocked([]string{publishKey})
		}
		storeReserveMu.Unlock()
	})

	aliasRes := &storeReservation{
		done:          make(chan struct{}),
		tail:          ".",
		root:          jsB,
		storeDir:      storeB,
		jetstreamPath: jsB,
	}
	storeReserveMu.Lock()
	storeReservations[aliasKey] = aliasRes
	storeReserveMu.Unlock()

	start := time.Now()
	_, err := publicationAliasKeys(publishKey, storeA, jsA)
	if !errors.Is(err, errIdentityProbeTimeout) {
		t.Fatalf("publicationAliasKeys err = %v, want errIdentityProbeTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("publicationAliasKeys took %v, want < 1s", elapsed)
	}

	storeReserveMu.Lock()
	watchPublicationAliasesLocked([]string{publishKey}, jsA)
	storeReserveMu.Unlock()

	start = time.Now()
	releaseReservation(aliasKey, aliasRes)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("releaseReservation took %v, want < 1s", elapsed)
	}
	select {
	case <-aliasRes.done:
	default:
		t.Fatal("releaseReservation did not close aliasRes.done")
	}
	storeReserveMu.Lock()
	_, stillStored := storeReservations[aliasKey]
	epoch := storePublicationEpochs[publishKey]
	storeReserveMu.Unlock()
	if stillStored {
		t.Fatal("releaseReservation left alias reservation stored")
	}
	if epoch == 0 {
		t.Fatal("releaseReservation timeout did not advance watched key epoch (must fail closed)")
	}
}

// Regression (CodeRabbit 6517211915 Major 5062927714): timed-out probes
// keep their identityProbeSem slot until fn returns, so repeated probes
// of the same stalled path must coalesce onto one in-flight call instead
// of consuming every slot. A caller that cannot get a slot for a new
// target gets errIdentityProbeBusy, distinct from errStoreBusy.
func TestBoundedIdentityProbeCoalescesStalledTarget(t *testing.T) {
	// Not parallel: mutates process-wide probe timeout/semaphore.
	origTimeout := identityProbeTimeout
	identityProbeTimeout = 60 * time.Millisecond
	t.Cleanup(func() { identityProbeTimeout = origTimeout })

	var calls atomic.Int64
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enterOnce sync.Once
	var mu sync.Mutex
	closed := false
	var wg sync.WaitGroup
	fn := func() (bool, error) {
		calls.Add(1)
		mu.Lock()
		if closed {
			mu.Unlock()
			return true, nil
		}
		wg.Add(1)
		mu.Unlock()
		defer wg.Done()
		enterOnce.Do(func() { close(entered) })
		<-unblock
		return true, nil
	}
	t.Cleanup(func() {
		mu.Lock()
		if !closed {
			closed = true
			close(unblock)
		}
		mu.Unlock()
		wg.Wait()
	})

	deadline := time.Now().Add(10 * time.Second)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := runBoundedIdentityProbe("live\x00/a\x00/b", deadline, fn)
		leaderDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("leader probe never entered fn")
	}

	// A follower for the same target (even with swapped pair order, which
	// identityProbeKey normalizes) must coalesce: bounded by its own
	// short deadline it times out without running fn again or taking a
	// second semaphore slot.
	_, err := runBoundedIdentityProbe(identityProbeKey("live", "/b", "/a"), time.Now().Add(120*time.Millisecond), fn)
	if !errors.Is(err, errIdentityProbeTimeout) {
		t.Fatalf("follower err = %v, want errIdentityProbeTimeout", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("fn invocations = %d, want 1 (coalesced)", got)
	}

	// Saturate the remaining semaphore slots with distinct stalled
	// targets; a new distinct target must then fail with
	// errIdentityProbeBusy rather than errIdentityProbeTimeout.
	// identityProbeSem capacity is 16 and the leader holds one slot.
	// Hold the rest directly so the test stays fast and deterministic.
	held := 0
semFill:
	for {
		select {
		case identityProbeSem <- struct{}{}:
			held++
		default:
			break semFill
		}
	}
	defer func() {
		for i := 0; i < held; i++ {
			<-identityProbeSem
		}
	}()
	_, err = runBoundedIdentityProbe("live\x00/c\x00/d", time.Now().Add(120*time.Millisecond), func() (bool, error) {
		return true, nil
	})
	if !errors.Is(err, errIdentityProbeBusy) {
		t.Fatalf("saturated probe err = %v, want errIdentityProbeBusy", err)
	}
	if errors.Is(err, errStoreBusy) {
		t.Fatal("probe-budget exhaustion must not masquerade as errStoreBusy")
	}

	// Release the leader; it observes fn's result.
	mu.Lock()
	if !closed {
		closed = true
		close(unblock)
	}
	mu.Unlock()
	select {
	case err := <-leaderDone:
		if err != nil {
			t.Fatalf("leader err = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader probe never returned")
	}
	wg.Wait()
	// The coalesced key must be cleared so later probes run fresh.
	identityProbeInflightMu.Lock()
	_, still := identityProbeInflight["live\x00/a\x00/b"]
	identityProbeInflightMu.Unlock()
	if still {
		t.Fatal("in-flight probe entry leaked after completion")
	}
}

// Regression (CodeRabbit 6517800171 Major 5063345668): when the probe
// semaphore is full, a leader that times out acquiring a slot closes
// the shared completion channel. Followers coalesced on the same call
// must receive errIdentityProbeBusy, not the zero result, which
// reserveStore would cache as a confirmed nonmatch and could admit a
// second caller over a resetting store.
func TestBoundedIdentityProbeSemaphoreFullPublishesErrorToFollower(t *testing.T) {
	// Not parallel: mutates process-wide probe state.
	// Prove the follower joined the leader's call via the join hook:
	// without it, a follower delayed past the leader's deadline would
	// become a second leader, time out on the full semaphore itself,
	// and pass without ever exercising the shared-result branch.
	var joins atomic.Int64
	origJoinHook := identityProbeJoinHook
	identityProbeJoinHook = func() { joins.Add(1) }
	t.Cleanup(func() { identityProbeJoinHook = origJoinHook })
	// Fill every semaphore slot directly so the leader deterministically
	// times out acquiring one.
	held := 0
semFill2:
	for {
		select {
		case identityProbeSem <- struct{}{}:
			held++
		default:
			break semFill2
		}
	}
	defer func() {
		for i := 0; i < held; i++ {
			<-identityProbeSem
		}
	}()

	key := identityProbeKey("live", "/probe-busy-a", "/probe-busy-b")
	leaderDeadline := time.Now().Add(120 * time.Millisecond)
	followerDeadline := time.Now().Add(2 * time.Second)

	// Leader: times out on the full semaphore and returns busy.
	type probeOutcome struct {
		same bool
		err  error
	}
	leaderDone := make(chan probeOutcome, 1)
	go func() {
		same, err := runBoundedIdentityProbe(key, leaderDeadline, func() (bool, error) {
			return true, nil
		})
		leaderDone <- probeOutcome{same: same, err: err}
	}()

	// Follower for the same key joins while the leader is still waiting
	// for a slot. Its later deadline must not rescue it into a zero
	// (false, nil) nonmatch once the leader publishes the busy error.
	// Poll until the in-flight entry exists so the follower coalesces
	// rather than becoming a second leader.
	deadlinePoll := time.Now().Add(2 * time.Second)
	for {
		identityProbeInflightMu.Lock()
		_, ok := identityProbeInflight[key]
		identityProbeInflightMu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadlinePoll) {
			t.Fatal("leader never registered its in-flight probe call")
		}
		time.Sleep(time.Millisecond)
	}
	followerDone := make(chan probeOutcome, 1)
	go func() {
		same, err := runBoundedIdentityProbe(key, followerDeadline, func() (bool, error) {
			return true, nil
		})
		followerDone <- probeOutcome{same: same, err: err}
	}()

	select {
	case out := <-leaderDone:
		if !errors.Is(out.err, errIdentityProbeBusy) {
			t.Fatalf("leader err = %v, want errIdentityProbeBusy", out.err)
		}
		if out.same {
			t.Fatal("leader same = true, want false")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("leader probe never returned")
	}
	select {
	case out := <-followerDone:
		if !errors.Is(out.err, errIdentityProbeBusy) {
			t.Fatalf("follower err = %v (same=%v), want errIdentityProbeBusy; a nil error reads as a confirmed nonmatch", out.err, out.same)
		}
		if out.same {
			t.Fatal("follower same = true, want false")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("follower probe never returned")
	}
	if got := joins.Load(); got != 1 {
		t.Fatalf("follower joins = %d, want 1: the shared-result branch was not exercised", got)
	}
	identityProbeInflightMu.Lock()
	_, still := identityProbeInflight[key]
	identityProbeInflightMu.Unlock()
	if still {
		t.Fatal("in-flight probe entry leaked after semaphore-full close")
	}
}

// Regression (CodeRabbit 6518726306 Minor 5064076706): one stalled
// path must not consume every global probe slot through distinct
// partners. Outstanding leader probes involving the same path are
// bounded per path; a further distinct probe touching the capped
// path fails busy before taking a global slot, while an unrelated
// pair still runs.
// waitIdentityProbePathsDrained polls until no per-path probe holds
// remain, bounded by timeout. runBoundedIdentityProbe releases holds in
// its leader goroutine after fn returns, so waiting for fn completion
// (e.g. a WaitGroup Done inside fn) is not sufficient: the cleanup
// check can run between fn returning and the deferred release.
func waitIdentityProbePathsDrained(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		identityProbeInflightMu.Lock()
		n := len(identityProbePathInflight)
		identityProbeInflightMu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			identityProbeInflightMu.Lock()
			t.Errorf("per-path probe holds leaked: %v", identityProbePathInflight)
			identityProbeInflightMu.Unlock()
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func TestBoundedIdentityProbeCapsPerPath(t *testing.T) {
	// Not parallel: mutates process-wide probe state.
	entered := make(chan struct{}, 1)
	unblock := make(chan struct{})
	var unblockOnce sync.Once
	closeUnblock := func() { unblockOnce.Do(func() { close(unblock) }) }
	var wg sync.WaitGroup
	fn := func() (bool, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-unblock
		return true, nil
	}
	t.Cleanup(func() {
		closeUnblock()
		wg.Wait()
		waitIdentityProbePathsDrained(t, 2*time.Second)
	})
	stalled := "/stalled-path"
	deadline := time.Now().Add(10 * time.Second)
	// Fill the per-path cap with distinct partners, all stalled.
	for i := 0; i < identityProbeMaxPerPath; i++ {
		partner := fmt.Sprintf("/partner-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = runBoundedIdentityProbe(identityProbeKey("live", stalled, partner), deadline, fn)
		}()
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled leader probe never entered fn")
	}
	// Poll until the per-path cap is reached deterministically.
	pollDeadline := time.Now().Add(2 * time.Second)
	for {
		identityProbeInflightMu.Lock()
		n := identityProbePathInflight[stalled]
		identityProbeInflightMu.Unlock()
		if n >= identityProbeMaxPerPath {
			break
		}
		if time.Now().After(pollDeadline) {
			t.Fatalf("per-path count = %d, want cap %d", n, identityProbeMaxPerPath)
		}
		time.Sleep(time.Millisecond)
	}
	// A further distinct partner touching the stalled path is
	// refused busy without running fn.
	var extraCalls atomic.Int64
	_, err := runBoundedIdentityProbe(identityProbeKey("live", stalled, "/partner-extra"), time.Now().Add(2*time.Second), func() (bool, error) {
		extraCalls.Add(1)
		return true, nil
	})
	if !errors.Is(err, errIdentityProbeBusy) {
		t.Fatalf("capped-path probe err = %v, want errIdentityProbeBusy", err)
	}
	if got := extraCalls.Load(); got != 0 {
		t.Fatalf("capped-path probe ran fn %d times, want 0", got)
	}
	// An unrelated pair is unaffected by the cap.
	same, err := runBoundedIdentityProbe(identityProbeKey("live", "/unrelated-a", "/unrelated-b"), time.Now().Add(2*time.Second), func() (bool, error) {
		return true, nil
	})
	if err != nil || !same {
		t.Fatalf("unrelated probe = (%v, %v), want (true, nil)", same, err)
	}
	closeUnblock()
	wg.Wait()
	waitIdentityProbePathsDrained(t, 2*time.Second)
}

// TestLiveTargetProbeDoesNotCoalesceWithNonLive ensures a caller needing
// live resolutions cannot receive the result of a non-Live leader.
func TestLiveTargetProbeDoesNotCoalesceWithNonLive(t *testing.T) {
	// This test changes the package-wide identity probe seam.
	root := t.TempDir()
	candidate := &storeReservation{tail: ".", root: root, storeDir: root, jetstreamPath: filepath.Join(root, "jetstream")}
	callStore := filepath.Join(root, "caller")
	callJS := filepath.Join(callStore, "jetstream")
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	old := sameReservationTargetFn
	sameReservationTargetFn = func(*storeReservation, string, string) (bool, error) {
		entered <- struct{}{}
		<-release
		return false, nil
	}
	var wg sync.WaitGroup
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		wg.Wait()
		sameReservationTargetFn = old
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = sameReservationTargetBounded(candidate, callStore, callJS, time.Now().Add(5*time.Second))
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("non-Live probe did not start")
	}
	type outcome struct {
		store, child string
		err          error
	}
	result := make(chan outcome, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, store, child, err := sameReservationTargetBoundedLive(candidate, callStore, callJS, time.Now().Add(5*time.Second))
		result <- outcome{store, child, err}
	}()
	select {
	case <-entered:
	// The live variant started a distinct worker, as required.
	case <-time.After(time.Second):
		t.Fatal("Live probe joined the non-Live leader")
	}
	// Release both workers here, leaving cleanup responsible for waiting.
	releaseOnce.Do(func() { close(release) })
	select {
	case got := <-result:
		if got.err != nil || got.store == "" || got.child == "" {
			t.Fatalf("Live result store=%q child=%q err=%v", got.store, got.child, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("Live probe did not return")
	}
}

// TestIdentityHandleGateBlocksAndDrains exercises the Windows
// identity-handle gate mechanics (review 6521143448 architecture finding):
// an exclusive lease drains readers and blocks new ones until released;
// a reader lease times out while the writer holds the gate. Off Windows
// the gate is a no-op, so only the lease shapes are exercised.
func TestIdentityHandleGateBlocksAndDrains(t *testing.T) {
	if runtime.GOOS != "windows" {
		// No-op off Windows: leases must still round-trip.
		release, ok := identityHandleGateEnter()
		if !ok || release == nil {
			t.Fatal("non-Windows gate enter failed")
		}
		release()
		releaseW, ok := identityHandleGateAcquireExclusive(time.Second)
		if !ok || releaseW == nil {
			t.Fatal("non-Windows gate exclusive failed")
		}
		releaseW()
		return
	}
	releaseReader, ok := identityHandleGateEnter()
	if !ok {
		t.Fatal("reader enter failed")
	}
	// Exclusive acquisition must time out (bounded) while a reader holds.
	if _, ok := identityHandleGateAcquireExclusive(50 * time.Millisecond); ok {
		t.Fatal("exclusive lease granted while reader held the gate")
	}
	releaseReader()
	releaseWriter, ok := identityHandleGateAcquireExclusive(2 * time.Second)
	if !ok {
		t.Fatal("exclusive lease not granted after reader drained")
	}
	// New readers must not enter while the writer holds (bounded wait).
	start := time.Now()
	if _, ok := identityHandleGateEnter(); ok {
		t.Fatal("reader entered while writer held the gate")
	}
	if elapsed := time.Since(start); elapsed < 500*time.Millisecond {
		t.Fatalf("reader gave up too early after %v, want bounded wait", elapsed)
	}
	releaseWriter()
	releaseReader2, ok := identityHandleGateEnter()
	if !ok {
		t.Fatal("reader enter failed after writer released")
	}
	releaseReader2()
}

// TestGatedStatFailsClosedWhileGateHeld verifies the gated live-identity
// stat returns errIdentityProbeBusy (fail-closed) while a reset holds the
// gate exclusively on Windows, and succeeds otherwise.
func TestGatedStatFailsClosedWhileGateHeld(t *testing.T) {
	// Not parallel: mutates process-wide identityProbeTimeout and
	// holds the process-wide identity gate (review 6522499400 Major
	// 5067356909).
	dir := t.TempDir()
	info, err := statDirForIdentityGated(dir)
	if err != nil || info == nil {
		t.Fatalf("gated stat = (%v, %v), want directory info", info, err)
	}
	if runtime.GOOS != "windows" {
		return
	}
	releaseWriter, ok := identityHandleGateAcquireExclusive(2 * time.Second)
	if !ok {
		t.Fatal("exclusive lease not granted")
	}
	defer releaseWriter()
	// Shrink the reader wait so the test stays fast; restore after.
	oldTimeout := identityProbeTimeout
	identityProbeTimeout = 100 * time.Millisecond
	defer func() { identityProbeTimeout = oldTimeout }()
	if _, err := statDirForIdentityGated(dir); !errors.Is(err, errIdentityProbeBusy) {
		t.Fatalf("gated stat under writer err = %v, want errIdentityProbeBusy", err)
	}
}

// TestIdentityGateUnrelatedReaderDoesNotBlockReset (review
// 6522499400 architecture Minor): a stalled gated reader on an
// unrelated directory must not delay an exclusive reset lease for a
// different store directory. Windows-only mechanics; off Windows the
// gate is a no-op and only lease shapes round-trip.
func TestIdentityGateUnrelatedReaderDoesNotBlockReset(t *testing.T) {
	if runtime.GOOS != "windows" {
		release, ok := identityHandleGateEnterFor(t.TempDir())
		if !ok || release == nil {
			t.Fatal("non-Windows gate enter failed")
		}
		release()
		return
	}
	unrelated := t.TempDir()
	storeDir := t.TempDir()
	// Reader on an unrelated directory.
	releaseReader, ok := identityHandleGateEnterFor(unrelated)
	if !ok {
		t.Fatal("unrelated reader enter failed")
	}
	defer releaseReader()
	// Exclusive lease for a different directory must still grant
	// promptly despite the unrelated reader.
	releaseWriter, ok := identityHandleGateAcquireExclusiveFor(storeDir, 2*time.Second)
	if !ok {
		t.Fatal("exclusive lease blocked by unrelated-directory reader")
	}
	// Overlapping reader must wait while the writer holds.
	if _, ok := identityHandleGateEnterFor(storeDir); ok {
		releaseWriter()
		t.Fatal("overlapping reader entered while writer held the gate")
	}
	releaseWriter()
	// After release the overlapping reader proceeds.
	release2, ok := identityHandleGateEnterFor(storeDir)
	if !ok {
		t.Fatal("reader enter failed after writer released")
	}
	release2()
}

// TestSameLiveStoreTargetBoundedExcludesProbeKindFromAccounting
// (review 6523227813 Major 5068006424): four stalled livestore
// comparisons on distinct paths must not exhaust the shared
// per-path entry for a fifth healthy pair. The probe kind is
// excluded from accounting (identityProbePaths) and the caller
// passes only the two filesystem paths.
func TestSameLiveStoreTargetBoundedExcludesProbeKindFromAccounting(t *testing.T) {
	// Not parallel: swaps the process-wide live-target hook and
	// occupies identity-probe slots.
	base := t.TempDir()
	mkPair := func(name string) (string, string) {
		a := filepath.Join(base, name+"-a")
		b := filepath.Join(base, name+"-b")
		for _, p := range []string{a, b} {
			if err := os.MkdirAll(p, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		return a, b
	}
	origFn := sameLiveFilesystemTargetFn
	release := make(chan struct{})
	entered := make(chan struct{}, identityProbeMaxPerPath)
	sameLiveFilesystemTargetFn = func(pathA, pathB string) (bool, error) {
		if strings.HasPrefix(filepath.Base(pathA), "stall") {
			entered <- struct{}{}
			<-release
			return false, nil
		}
		return sameLiveFilesystemTargetE(pathA, pathB)
	}
	var stallWG sync.WaitGroup
	t.Cleanup(func() {
		close(release)
		stallWG.Wait()
		waitIdentityProbePathsDrained(t, 2*time.Second)
		sameLiveFilesystemTargetFn = origFn
	})
	for i := 0; i < identityProbeMaxPerPath; i++ {
		a, b := mkPair(fmt.Sprintf("stall%d", i))
		stallWG.Add(1)
		go func() {
			defer stallWG.Done()
			_, _ = sameLiveStoreTargetBounded(a, b, time.Now().Add(10*time.Second))
		}()
	}
	for i := 0; i < identityProbeMaxPerPath; i++ {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("stalled comparison %d did not enter the probe", i)
		}
	}
	// The healthy pair must complete despite the four stalled
	// comparisons occupying distinct paths (and 4 of 16 global
	// slots). Before the fix every livestore comparison charged
	// the shared "livestore" accounting entry, so the fifth
	// returned errIdentityProbeBusy immediately.
	ha, hb := mkPair("healthy")
	same, err := sameLiveStoreTargetBounded(ha, hb, time.Now().Add(5*time.Second))
	if err != nil {
		t.Fatalf("healthy comparison err = %v, want nil (probe-kind accounting leaked)", err)
	}
	if same {
		t.Fatal("healthy distinct pair reported same target")
	}
	// Control: an aliased pair still reports same.
	alias := filepath.Join(base, "healthy-alias")
	if err := os.Symlink(ha, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	same, err = sameLiveStoreTargetBounded(alias, ha, time.Now().Add(5*time.Second))
	if err != nil {
		t.Fatalf("alias comparison err = %v, want nil", err)
	}
	if !same {
		t.Fatal("alias pair not reported same target")
	}
}

// TestIdentityGateDisjointWritersConcurrent (review 6523227813
// architecture Minor): Windows ClearData resets on independent
// stores must not share a single writer lease. A second reset on a
// disjoint directory acquires its exclusive lease while the first
// writer still holds; overlapping writers/readers still contend.
func TestIdentityGateDisjointWritersConcurrent(t *testing.T) {
	if runtime.GOOS != "windows" {
		release, ok := identityHandleGateAcquireExclusiveFor(t.TempDir(), time.Second)
		if !ok || release == nil {
			t.Fatal("non-Windows gate exclusive failed")
		}
		release()
		return
	}
	storeA := t.TempDir()
	storeB := t.TempDir()
	releaseA, ok := identityHandleGateAcquireExclusiveFor(storeA, 2*time.Second)
	if !ok {
		t.Fatal("writer A lease not granted")
	}
	defer releaseA()
	// Disjoint writer B must grant promptly despite A holding.
	releaseB, ok := identityHandleGateAcquireExclusiveFor(storeB, 500*time.Millisecond)
	if !ok {
		t.Fatal("disjoint writer B blocked by writer A (single shared writer lease)")
	}
	// Overlapping writer (same directory) must still wait/time out.
	if _, ok := identityHandleGateAcquireExclusiveFor(storeA, 100*time.Millisecond); ok {
		releaseB()
		t.Fatal("overlapping writer granted while writer A held the lease")
	}
	releaseB()
	// After B releases, a disjoint reader still enters while A holds.
	releaseReader, ok := identityHandleGateEnterFor(storeB)
	if !ok {
		t.Fatal("disjoint reader blocked by writer A")
	}
	releaseReader()
}

// Regression (CodeRabbit 6523594301 Major 5068333653): when per-path
// probe capacity is temporarily full, additional probes must wait
// within their deadline without spawning extra concurrent leaders, and
// fail closed with errIdentityProbeBusy only if the deadline expires.
func TestIdentityProbePerPathCapWaitsWithinDeadline(t *testing.T) {
	// Not parallel: occupies per-path probe slots and mutates reservation maps.
	t.Run("DirectWaitAndExpire", func(t *testing.T) {
		shared := "/per-path-wait-shared"
		release := make([]chan struct{}, identityProbeMaxPerPath)
		for i := range release {
			release[i] = make(chan struct{})
		}
		var mu sync.Mutex
		active := 0
		peak := 0
		var wg sync.WaitGroup
		entered := make(chan int, identityProbeMaxPerPath)

		makeLeader := func(idx int) func() (bool, error) {
			return func() (bool, error) {
				mu.Lock()
				active++
				if active > peak {
					peak = active
				}
				mu.Unlock()
				entered <- idx
				<-release[idx]
				mu.Lock()
				active--
				mu.Unlock()
				return false, nil
			}
		}

		t.Cleanup(func() {
			for _, ch := range release {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
			wg.Wait()
			waitIdentityProbePathsDrained(t, 2*time.Second)
		})

		for i := 0; i < identityProbeMaxPerPath; i++ {
			idx := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = runBoundedIdentityProbe(identityProbeKey("live", shared, fmt.Sprintf("/p-%d", idx)), time.Now().Add(10*time.Second), makeLeader(idx))
			}()
		}
		for i := 0; i < identityProbeMaxPerPath; i++ {
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("leader %d never entered probe", i)
			}
		}

		// While all 4 stay full past a short deadline, the 5th fails
		// closed with errIdentityProbeBusy without running fn.
		var refusedCalls atomic.Int64
		_, err := runBoundedIdentityProbe(identityProbeKey("live", shared, "/p-short"), time.Now().Add(80*time.Millisecond), func() (bool, error) {
			refusedCalls.Add(1)
			return true, nil
		})
		if !errors.Is(err, errIdentityProbeBusy) {
			t.Fatalf("expired per-path wait err = %v, want errIdentityProbeBusy", err)
		}
		if got := refusedCalls.Load(); got != 0 {
			t.Fatalf("expired probe invoked fn %d times, want 0", got)
		}

		// Releasing one leader within a generous deadline lets the 5th
		// proceed without exceeding identityProbeMaxPerPath.
		go func() {
			time.Sleep(30 * time.Millisecond)
			close(release[0])
		}()
		var fifthCalls atomic.Int64
		same, err := runBoundedIdentityProbe(identityProbeKey("live", shared, "/p-wait"), time.Now().Add(2*time.Second), func() (bool, error) {
			mu.Lock()
			active++
			if active > peak {
				peak = active
			}
			mu.Unlock()
			defer func() {
				mu.Lock()
				active--
				mu.Unlock()
			}()
			fifthCalls.Add(1)
			return true, nil
		})
		if err != nil || !same {
			t.Fatalf("waited probe = (%v, %v), want (true, nil)", same, err)
		}
		if got := fifthCalls.Load(); got != 1 {
			t.Fatalf("waited probe ran fn %d times, want 1", got)
		}
		mu.Lock()
		gotPeak := peak
		mu.Unlock()
		if gotPeak > identityProbeMaxPerPath {
			t.Fatalf("peak concurrent leaders = %d, want <= %d", gotPeak, identityProbeMaxPerPath)
		}
		for i := 1; i < identityProbeMaxPerPath; i++ {
			close(release[i])
		}
		wg.Wait()
		waitIdentityProbePathsDrained(t, 2*time.Second)
	})

	t.Run("ConcurrentReserveStoreHealthyAdmissions", func(t *testing.T) {
		tmp := t.TempDir()
		resetStore := filepath.Join(tmp, "resetting")
		if err := os.MkdirAll(filepath.Join(resetStore, "jetstream"), 0o700); err != nil {
			t.Fatal(err)
		}
		kR, iR := storeReservationKey(resetStore)
		rR, releaseR, _, err := reserveStore(kR, iR, time.Second, resetStore)
		if err != nil {
			t.Fatalf("reserve resetting store: %v", err)
		}
		defer releaseR()
		storeReserveMu.Lock()
		rR.resetting = true
		storeReserveMu.Unlock()
		clearResetIdentity(kR, rR)

		const nStores = 6
		stores := make([]string, nStores)
		for i := 0; i < nStores; i++ {
			s := filepath.Join(tmp, fmt.Sprintf("healthy-%d", i))
			if err := os.MkdirAll(filepath.Join(s, "jetstream"), 0o700); err != nil {
				t.Fatal(err)
			}
			stores[i] = s
		}

		for round := 0; round < 5; round++ {
			errs := make([]error, nStores)
			var wg sync.WaitGroup
			for i := 0; i < nStores; i++ {
				idx := i
				wg.Add(1)
				go func() {
					defer wg.Done()
					k, info := storeReservationKey(stores[idx])
					_, rel, _, rerr := reserveStore(k, info, 5*time.Second, stores[idx])
					if rel != nil {
						rel()
					}
					errs[idx] = rerr
				}()
			}
			wg.Wait()
			for i, rerr := range errs {
				if rerr != nil {
					t.Fatalf("round %d healthy store %d err = %v, want nil", round, i, rerr)
				}
			}
		}
	})
}

// Regression (CodeRabbit 6526214930 Minor 5070568004): ancestor-only
// reader leases must not block a child store reset (and vice versa),
// while same-dir/descendant readers, parent writers, writer-to-writer
// overlaps, and process-wide leases continue to contend.
func TestIdentityGateDirectionalReaderWriterConflicts(t *testing.T) {
	g := newIdentityHandleGate()
	parent := t.TempDir()
	storeA := filepath.Join(parent, "storeA")
	storeAJS := filepath.Join(storeA, "jetstream")
	storeB := filepath.Join(parent, "storeB")

	// Ancestor reader does not block child writer, and child writer
	// does not block ancestor reader.
	relParentReader, ok := g.enterFor(parent, time.Second)
	if !ok {
		t.Fatal("ancestor reader enter failed")
	}
	relChildWriter, ok := g.acquireExclusiveFor(storeA, 200*time.Millisecond)
	if !ok {
		relParentReader()
		t.Fatal("ancestor-only reader blocked child writer")
	}
	relParentReader()
	relParentReader2, ok := g.enterFor(parent, 200*time.Millisecond)
	if !ok {
		relChildWriter()
		t.Fatal("child writer blocked ancestor-only reader")
	}
	relParentReader2()

	// Same-dir and descendant readers are blocked by child writer,
	// and sibling writers run concurrently while parent writer
	// overlaps child writer symmetrically.
	if _, ok := g.enterFor(storeA, 50*time.Millisecond); ok {
		relChildWriter()
		t.Fatal("same-dir reader entered while child writer held gate")
	}
	if _, ok := g.enterFor(storeAJS, 50*time.Millisecond); ok {
		relChildWriter()
		t.Fatal("descendant reader entered while child writer held gate")
	}
	if _, ok := g.acquireExclusiveFor(parent, 50*time.Millisecond); ok {
		relChildWriter()
		t.Fatal("parent writer acquired while child writer held gate")
	}
	relSiblingWriter, ok := g.acquireExclusiveFor(storeB, 200*time.Millisecond)
	if !ok {
		relChildWriter()
		t.Fatal("sibling writer blocked by disjoint child writer")
	}
	relSiblingWriter()
	relChildWriter()

	// Same-dir and descendant readers block child writer until released.
	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "same-dir", path: storeA},
		{name: "descendant", path: storeAJS},
	} {
		relR, ok := g.enterFor(tc.path, time.Second)
		if !ok {
			t.Fatalf("%s reader enter failed", tc.name)
		}
		if _, ok := g.acquireExclusiveFor(storeA, 50*time.Millisecond); ok {
			relR()
			t.Fatalf("%s reader failed to block child writer", tc.name)
		}
		relR()
		relW, ok := g.acquireExclusiveFor(storeA, 200*time.Millisecond)
		if !ok {
			t.Fatalf("child writer blocked after %s reader released", tc.name)
		}
		relW()
	}

	// Parent writer and child reader mutually block each other.
	relParentWriter, ok := g.acquireExclusiveFor(parent, time.Second)
	if !ok {
		t.Fatal("parent writer acquire failed")
	}
	if _, ok := g.enterFor(storeA, 50*time.Millisecond); ok {
		relParentWriter()
		t.Fatal("child reader entered while parent writer held gate")
	}
	if _, ok := g.acquireExclusiveFor(storeA, 50*time.Millisecond); ok {
		relParentWriter()
		t.Fatal("child writer acquired while parent writer held gate")
	}
	relParentWriter()

	relChildReader, ok := g.enterFor(storeA, time.Second)
	if !ok {
		t.Fatal("child reader enter failed")
	}
	if _, ok := g.acquireExclusiveFor(parent, 50*time.Millisecond); ok {
		relChildReader()
		t.Fatal("child reader failed to block parent writer")
	}
	// Process-wide writer waits on path-scoped reader.
	if _, ok := g.acquireExclusiveGlobal(50 * time.Millisecond); ok {
		relChildReader()
		t.Fatal("process-wide writer acquired while path-scoped reader held gate")
	}
	relChildReader()

	// Process-wide reader blocks path-scoped and process-wide writers.
	relGlobalReader, ok := g.enterGlobal(time.Second)
	if !ok {
		t.Fatal("process-wide reader enter failed")
	}
	if _, ok := g.acquireExclusiveFor(storeA, 50*time.Millisecond); ok {
		relGlobalReader()
		t.Fatal("process-wide reader failed to block path-scoped writer")
	}
	if _, ok := g.acquireExclusiveGlobal(50 * time.Millisecond); ok {
		relGlobalReader()
		t.Fatal("process-wide reader failed to block process-wide writer")
	}
	relGlobalReader()

	// Process-wide writer blocks path-scoped and process-wide leases.
	relGlobalWriter, ok := g.acquireExclusiveGlobal(time.Second)
	if !ok {
		t.Fatal("process-wide writer acquire failed")
	}
	if _, ok := g.enterFor(storeA, 50*time.Millisecond); ok {
		relGlobalWriter()
		t.Fatal("path-scoped reader entered while process-wide writer held gate")
	}
	if _, ok := g.enterGlobal(50 * time.Millisecond); ok {
		relGlobalWriter()
		t.Fatal("process-wide reader entered while process-wide writer held gate")
	}
	if _, ok := g.acquireExclusiveFor(storeA, 50*time.Millisecond); ok {
		relGlobalWriter()
		t.Fatal("path-scoped writer acquired while process-wide writer held gate")
	}
	if _, ok := g.acquireExclusiveGlobal(50 * time.Millisecond); ok {
		relGlobalWriter()
		t.Fatal("second process-wide writer acquired while process-wide writer held gate")
	}
	relGlobalWriter()
}

// TestTargetProbeResetRevSeparatesCoalescing is a regression for review
// 6530242459 Major 5073785996: a follower that snapshots a newer resetRev
// must not join a probe leader started during the previous revision.
// Both target-probe variants must run their own execution when resetRev
// differs, and must still coalesce when resetRev matches.
func TestTargetProbeResetRevSeparatesCoalescing(t *testing.T) {
	// Not parallel: swaps the process-wide sameReservationTargetFn seam.
	root := t.TempDir()
	candidate := func(rev uint64) *storeReservation {
		return &storeReservation{tail: ".", resetting: true, resetRev: rev, root: root, storeDir: root, jetstreamPath: filepath.Join(root, "jetstream")}
	}
	callStore := filepath.Join(root, "caller")
	callJS := filepath.Join(callStore, "jetstream")

	runVariant := func(t *testing.T, live bool) {
		t.Helper()
		entered := make(chan uint64, 4)
		release := make(chan struct{})
		old := sameReservationTargetFn
		sameReservationTargetFn = func(c *storeReservation, _, _ string) (bool, error) {
			entered <- c.resetRev
			<-release
			return false, nil
		}
		var wg sync.WaitGroup
		var releaseOnce sync.Once
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(release) })
			wg.Wait()
			sameReservationTargetFn = old
		})
		probe := func(rev uint64) {
			if live {
				_, _, _, _ = sameReservationTargetBoundedLive(candidate(rev), callStore, callJS, time.Now().Add(5*time.Second))
			} else {
				_, _ = sameReservationTargetBounded(candidate(rev), callStore, callJS, time.Now().Add(5*time.Second))
			}
		}
		// Leader at rev 1 blocks inside the probe.
		wg.Add(1)
		go func() { defer wg.Done(); probe(1) }()
		select {
		case rev := <-entered:
			if rev != 1 {
				t.Fatalf("leader rev = %d, want 1", rev)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("rev-1 leader never entered probe")
		}
		// A rev-2 caller must start its own execution, not join rev 1.
		wg.Add(1)
		go func() { defer wg.Done(); probe(2) }()
		select {
		case rev := <-entered:
			if rev != 2 {
				t.Fatalf("second execution rev = %d, want 2 (resetRev must separate coalescing)", rev)
			}
		case <-time.After(time.Second):
			t.Fatal("rev-2 caller joined the rev-1 leader instead of probing separately")
		}
		// A second rev-2 caller must coalesce onto the rev-2 leader: it
		// enters no new execution before release.
		wg.Add(1)
		go func() { defer wg.Done(); probe(2) }()
		select {
		case rev := <-entered:
			t.Fatalf("same-rev caller started a new execution (rev=%d); want coalescing", rev)
		case <-time.After(300 * time.Millisecond):
		}
		releaseOnce.Do(func() { close(release) })
	}
	t.Run("Bounded", func(t *testing.T) { runVariant(t, false) })
	t.Run("BoundedLive", func(t *testing.T) { runVariant(t, true) })
}
