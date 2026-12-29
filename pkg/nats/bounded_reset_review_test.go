package nats

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// installStalledLogicalPath installs a resolver that blocks until unblock is
// closed. It is deliberately not parallel-safe: logicalJetstreamPathFn and
// identityProbeTimeout are package-wide test seams.
func installStalledLogicalPath(t *testing.T, shouldBlock func(string) bool) (entered <-chan string, unblock func(), wait func()) {
	t.Helper()
	originalResolver := logicalJetstreamPathFn
	originalTimeout := identityProbeTimeout
	identityProbeTimeout = 50 * time.Millisecond
	blocked := make(chan struct{})
	seen := make(chan string, 8)
	var once sync.Once
	var workers sync.WaitGroup
	var mu sync.Mutex
	closed := false
	unblock = func() { once.Do(func() { close(blocked) }) }
	logicalJetstreamPathFn = func(dir string) string {
		blockThisCall := shouldBlock(dir)
		mu.Lock()
		stopBlocking := closed
		if !stopBlocking && blockThisCall {
			workers.Add(1)
		}
		mu.Unlock()
		if stopBlocking || !blockThisCall {
			return logicalJetstreamPath(dir)
		}
		defer workers.Done()
		select {
		case seen <- dir:
		default:
		}
		<-blocked
		return logicalJetstreamPath(dir)
	}
	wait = func() {
		unblock()
		workers.Wait()
		mu.Lock()
		closed = true
		mu.Unlock()
		logicalJetstreamPathFn = originalResolver
		identityProbeTimeout = originalTimeout
	}
	t.Cleanup(wait)
	return seen, unblock, wait
}

func reserveReviewStore(t *testing.T, store string) (string, *storeReservation, os.FileInfo, func()) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	res, release, _, err := reserveStore(key, info, time.Second, store)
	if err != nil {
		t.Fatalf("reserveStore(%q): %v", store, err)
	}
	return key, res, info, release
}

func TestClearResetIdentityBoundedFailurePreservesReservationAndReleases(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	key, res, info, release := reserveReviewStore(t, store)
	released := false
	defer func() {
		if !released {
			release()
		}
	}()

	storeReserveMu.Lock()
	res.resetting = true
	res.jetstreamPath = logicalJetstreamPath(store)
	beforePath := res.jetstreamPath
	beforeIdentity := res.identity
	beforeRev := res.resetRev
	beforeWasReset := res.wasReset
	beforeInfo := res.info
	storeReserveMu.Unlock()

	entered, _, unblockAndRestore := installStalledLogicalPath(t, func(dir string) bool { return dir == store })
	start := time.Now()
	err := clearResetIdentity(key, res)
	if !errors.Is(err, errIdentityProbeTimeout) && !errors.Is(err, errIdentityProbeBusy) {
		t.Fatalf("clearResetIdentity error = %v, want bounded identity-probe error", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("clearResetIdentity took %v, want bounded return", elapsed)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("reset resolver did not enter the stalled probe")
	}

	storeReserveMu.Lock()
	if res.info != beforeInfo || res.identity != beforeIdentity || res.jetstreamPath != beforePath || res.resetRev != beforeRev || res.wasReset != beforeWasReset {
		t.Errorf("failed reset walk mutated reservation: info-preserved=%v identity-preserved=%v path=%q rev=%d wasReset=%v", res.info == beforeInfo, res.identity == beforeIdentity, res.jetstreamPath, res.resetRev, res.wasReset)
	}
	if !res.resetting {
		t.Error("failed reset walk cleared resetting while owner still holds reservation")
	}
	storeReserveMu.Unlock()

	unblockAndRestore()
	release()
	released = true
	if _, againRelease, _, reserveErr := reserveStore(key, info, time.Second, store); reserveErr != nil {
		t.Fatalf("reservation remained unavailable after failed reset cleanup: %v", reserveErr)
	} else {
		againRelease()
	}
}

func TestStartClearDataBoundedResetWalkFailsBeforeRemovalAndCleansUp(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(store, "must-survive-reset-failure")
	if err := os.WriteFile(marker, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)

	var calls atomic.Int32
	entered, _, unblockAndRestore := installStalledLogicalPath(t, func(dir string) bool {
		// reserveStore resolves once before and once after its fresh-root
		// stat; the following resolution is clearResetIdentity, while the
		// exclusive reset lease is held and before RemoveAll.
		return dir == store && calls.Add(1) == 3
	})
	start := time.Now()
	_, err := Start(Config{StoreDir: store, ClearData: true, ReadyTimeout: time.Second})
	if !errors.Is(err, errStoreBusy) || (!errors.Is(err, errIdentityProbeTimeout) && !errors.Is(err, errIdentityProbeBusy)) {
		t.Fatalf("Start(ClearData) error = %v, want busy wrapping bounded reset probe failure", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Start(ClearData) stalled for %v, want bounded failure", elapsed)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatalf("reset-phase resolver did not stall; resolver calls=%d", calls.Load())
	}
	if got, readErr := os.ReadFile(marker); readErr != nil || string(got) != "preserve" {
		t.Fatalf("store marker after failed reset = %q, err=%v; want preserved", got, readErr)
	}

	storeReserveMu.Lock()
	stillReserved := false
	for _, existing := range storeReservations {
		if existing.storeDir == store {
			stillReserved = true
			break
		}
	}
	storeReserveMu.Unlock()
	if stillReserved {
		t.Fatal("Start left a reservation behind after reset resolution failed")
	}
	gateRelease, gateOK := identityHandleGateAcquireExclusiveFor(store, identityProbeTimeout)
	if !gateOK {
		t.Fatal("Start left the exclusive identity gate held after reset resolution failed")
	}
	gateRelease()

	unblockAndRestore()
	if _, releaseAgain, _, reserveErr := reserveStore(key, info, time.Second, store); reserveErr != nil {
		t.Fatalf("reservation unavailable after failed Start cleanup: %v", reserveErr)
	} else {
		releaseAgain()
	}
}

func TestSameKeyResolvedReservationRefreshBoundsLogicalPathWalk(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store")
	key, res, info, release := reserveReviewStore(t, store)
	defer release()
	newInfo, err := statDirForIdentity(filepath.Join(store, "jetstream"))
	if err != nil {
		t.Fatal(err)
	}

	storeReserveMu.Lock()
	res.info = info
	res.identity = identityOf(info)
	res.storeDir = store
	res.jetstreamPath = logicalJetstreamPath(store)
	beforeInfo := res.info
	beforeIdentity := res.identity
	beforePath := res.jetstreamPath
	beforeStoreDir := res.storeDir
	storeReserveMu.Unlock()

	entered, _, unblockAndRestore := installStalledLogicalPath(t, func(dir string) bool { return dir == store })
	start := time.Now()
	err = refreshResolvedReservationIdentity(key, res, newInfo, store, time.Now().Add(time.Second))
	if !errors.Is(err, errIdentityProbeTimeout) && !errors.Is(err, errIdentityProbeBusy) {
		t.Fatalf("same-key refresh error = %v, want bounded identity-probe error", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("same-key refresh took %v, want bounded return", elapsed)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("same-key refresh did not enter the stalled logical-path probe")
	}
	storeReserveMu.Lock()
	if res.info != beforeInfo || res.identity != beforeIdentity || res.jetstreamPath != beforePath || res.storeDir != beforeStoreDir {
		t.Errorf("failed same-key refresh mutated reservation: info-preserved=%v identity-preserved=%v path=%q storeDir=%q", res.info == beforeInfo, res.identity == beforeIdentity, res.jetstreamPath, res.storeDir)
	}
	storeReserveMu.Unlock()
	unblockAndRestore()
}

// TestLiveTargetProbeGenSeparatesCoalescing is a regression for Cubic
// review 6539562503 P1 #1: the live variant's coalescing key omitted
// candidate.gen, so a successor reservation with equal stored
// fields/resetRev could reuse a released owner's live alias capture.
// Gen must separate live executions exactly as resetRev does, while
// equal gen still coalesces.
func TestLiveTargetProbeGenSeparatesCoalescing(t *testing.T) {
	root := t.TempDir()
	candidate := func(gen uint64) *storeReservation {
		return &storeReservation{tail: ".", resetting: true, resetRev: 7, gen: gen, root: root, storeDir: root, jetstreamPath: filepath.Join(root, "jetstream")}
	}
	callStore := filepath.Join(root, "caller")
	callJS := filepath.Join(callStore, "jetstream")
	entered := make(chan uint64, 4)
	release := make(chan struct{})
	old := sameReservationTargetFn
	sameReservationTargetFn = func(c *storeReservation, _, _ string) (bool, error) {
		entered <- c.gen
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
	probe := func(gen uint64) {
		_, _, _, _ = sameReservationTargetBoundedLive(candidate(gen), callStore, callJS, time.Now().Add(5*time.Second))
	}
	wg.Add(1)
	go func() { defer wg.Done(); probe(11) }()
	select {
	case gen := <-entered:
		if gen != 11 {
			t.Fatalf("leader gen = %d, want 11", gen)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gen-11 leader never entered probe")
	}
	wg.Add(1)
	go func() { defer wg.Done(); probe(12) }()
	select {
	case gen := <-entered:
		if gen != 12 {
			t.Fatalf("second execution gen = %d, want 12 (gen must separate coalescing)", gen)
		}
	case <-time.After(time.Second):
		t.Fatal("gen-12 caller joined the gen-11 leader instead of probing separately")
	}
	wg.Add(1)
	go func() { defer wg.Done(); probe(12) }()
	select {
	case gen := <-entered:
		t.Fatalf("same-gen caller started a new execution (gen=%d); want coalescing", gen)
	case <-time.After(300 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
}

// TestPublicationMembershipStillCurrentLocked is a regression for
// Cubic review 6539562503 P1 #2: validation probes candidates outside
// storeReserveMu, so a same-target insertion during those probes is
// absent from the captured slice. The commit-lock re-derivation must
// reject it, while an unrelated post-capture insertion passes.
func TestPublicationMembershipStillCurrentLocked(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
	storeReserveMu.Lock()
	saved := storeReservations
	storeReservations = map[string]*storeReservation{}
	storeReserveMu.Unlock()
	t.Cleanup(func() {
		storeReserveMu.Lock()
		storeReservations = saved
		storeReserveMu.Unlock()
	})
	captured := aliasMutationCapture{genSeq: 100}
	sameKey := "same\x00."
	otherKey := "other\x00."
	sameRes := &storeReservation{done: make(chan struct{}), gen: 101, tail: ".", jetstreamPath: "same"}
	otherRes := &storeReservation{done: make(chan struct{}), gen: 102, tail: ".", jetstreamPath: "other"}
	storeReserveMu.Lock()
	storeReservations[sameKey] = sameRes
	storeReservations[otherKey] = otherRes
	// Unlock via defer so a failing assertion cannot leave the mutex
	// held and deadlock cleanup (Cubic review 6540013761 P2).
	defer storeReserveMu.Unlock()
	sameTarget := map[string]struct{}{sameKey: {}}
	if publicationMembershipStillCurrentLocked(captured, sameTarget) {
		t.Fatal("post-capture same-target insertion must invalidate the snapshot")
	}
	if !publicationMembershipStillCurrentLocked(captured, map[string]struct{}{}) {
		t.Fatal("unrelated post-capture insertion must leave the snapshot valid")
	}
	// A pre-capture same-target reservation leaves it valid.
	sameRes.gen = 100
	if !publicationMembershipStillCurrentLocked(captured, sameTarget) {
		t.Fatal("pre-capture same-target reservation must leave the snapshot valid")
	}
}
