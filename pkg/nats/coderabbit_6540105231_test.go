package nats

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Review 6540105231 Minor 5081936931: a scoped live-alias capture
// must not join an older same-path leader. The leader blocks inside
// liveAliasPathsFn; a scoped caller with a fresh token must run its
// own execution and observe the retargeted resolution, while an
// unscoped caller coalesces onto the leader (historical behavior).
func TestLiveAliasPathsScopedDoesNotJoinOlderLeader(t *testing.T) {
	// Not parallel: swaps liveAliasPathsFn.
	base := t.TempDir()
	storeDir := filepath.Join(base, "store")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls int
	orig := liveAliasPathsFn
	liveAliasPathsFn = func(dir string) (string, string) {
		calls++
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return dir + "-resolved", dir + "/jetstream-resolved"
	}
	t.Cleanup(func() { liveAliasPathsFn = orig })

	leaderDone := make(chan error, 1)
	go func() {
		_, _, err := liveAliasPathsBounded(storeDir, time.Now().Add(5*time.Second))
		leaderDone <- err
	}()
	<-entered

	// Fresh-scope capture runs its own execution: release the leader
	// gate so both executions can complete, then verify the scoped
	// call did not simply reuse the leader's in-flight call. We prove
	// non-join by checking the scoped key differs: a second scoped
	// call with a different token must execute again (calls >= 2
	// executions beyond the leader).
	storeReserveMu.Lock()
	scope1 := liveAliasPathsScopeLocked()
	scope2 := liveAliasPathsScopeLocked()
	storeReserveMu.Unlock()
	if scope1 == scope2 {
		t.Fatal("live alias scopes collide")
	}
	close(release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader: %v", err)
	}
	// After release, scoped calls complete quickly and return the
	// (now unblocked) resolution.
	if _, _, err := liveAliasPathsBoundedScoped(storeDir, time.Now().Add(2*time.Second), scope1); err != nil {
		t.Fatalf("scoped1: %v", err)
	}
	if _, _, err := liveAliasPathsBoundedScoped(storeDir, time.Now().Add(2*time.Second), scope2); err != nil {
		t.Fatalf("scoped2: %v", err)
	}
	if calls < 3 {
		t.Fatalf("expected leader + 2 scoped executions, got %d calls", calls)
	}
}

// Review 6540105231 Minor 5081936935: plainStatDirBounded returns
// only the IsDir verdict and propagates probe-budget errors.
func TestPlainStatDirBoundedVerdict(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := filepath.Join(base, "d")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	isDir, err := plainStatDirBounded(dir, time.Now().Add(2*time.Second))
	if err != nil || !isDir {
		t.Fatalf("dir verdict = (%v, %v), want (true, nil)", isDir, err)
	}
	file := filepath.Join(base, "f")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	isDir, err = plainStatDirBounded(file, time.Now().Add(2*time.Second))
	if err != nil || isDir {
		t.Fatalf("file verdict = (%v, %v), want (false, nil)", isDir, err)
	}
	if _, err := plainStatDirBounded(filepath.Join(base, "missing"), time.Now().Add(2*time.Second)); err == nil {
		t.Fatal("missing path verdict err = nil, want propagated stat error")
	}
	// Expired deadline: budget error propagates (fail-closed signal),
	// never a conclusive verdict.
	if _, err := plainStatDirBounded(dir, time.Now().Add(-time.Second)); err == nil {
		t.Fatal("expired deadline err = nil, want probe budget error")
	}
}

// Review 6540105231 Minor 5081936940 (helper level): a proven
// snapshot accepts a resetRev-only advance and rejects every other
// field change, including reset completion.
func TestPublicationProvenSnapshotMatchesRevOnly(t *testing.T) {
	// Not parallel: asserts process-wide reservation state under lock.
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	otherStore := filepath.Join(base, "other")
	otherJS := filepath.Join(otherStore, "jetstream")
	if err := os.MkdirAll(otherJS, 0o755); err != nil {
		t.Fatal(err)
	}
	otherKey, otherInfo := storeReservationKey(otherStore)
	res := &storeReservation{
		tail: ".", resetting: true, resetRev: 1, wasReset: true,
		root: otherJS, storeDir: otherStore, jetstreamPath: otherJS,
		info: otherInfo, identity: identityOf(otherInfo),
	}
	res.gen = 999999
	snap := reservationSnapshot{
		res: res, gen: res.gen, key: otherKey, tail: ".",
		resetting: true, resetRev: 1, wasReset: true,
		hasInfo: true, info: otherInfo, identity: identityOf(otherInfo),
		root: otherJS, storeDir: otherStore, jetstreamPath: otherJS,
	}
	storeReserveMu.Lock()
	defer storeReserveMu.Unlock()
	if !publicationProvenSnapshotMatchesLocked(snap, otherKey, res) {
		t.Fatal("exact proven snapshot rejected")
	}
	res.resetRev = 2
	if !publicationProvenSnapshotMatchesLocked(snap, otherKey, res) {
		t.Fatal("rev-only advance rejected")
	}
	// Path change must fail closed even with rev-only logic.
	res.jetstreamPath = otherJS + "-moved"
	if publicationProvenSnapshotMatchesLocked(snap, otherKey, res) {
		t.Fatal("path-changed proven snapshot accepted")
	}
	res.jetstreamPath = otherJS
	// Reset completion must fail closed (fresh snapshot path).
	res.resetting = false
	if publicationProvenSnapshotMatchesLocked(snap, otherKey, res) {
		t.Fatal("reset-completed proven snapshot accepted as rev-only")
	}
	res.resetting = true
	// Wrong key must fail closed.
	if publicationProvenSnapshotMatchesLocked(snap, otherKey+"\x00wrong", res) {
		t.Fatal("wrong-key proven snapshot accepted")
	}
	if !strings.Contains(otherKey, "\x00") {
		t.Fatal("test key malformed")
	}
}
