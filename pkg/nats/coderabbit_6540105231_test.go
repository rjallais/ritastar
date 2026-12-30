package nats

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Review 6540105231 Minor 5081936931: a scoped live-alias capture
// must not join an older same-path leader. The leader blocks inside
// liveAliasPathsFn; a scoped caller with a fresh token must run its
// own execution and observe the retargeted resolution, while an
// unscoped caller coalesces onto the leader (historical behavior).
// Review 6540701191 Minor 5082441738: the scoped call must start
// while the leader is still blocked — after the leader completes,
// its in-flight entry is gone and even a path-only key would execute
// separately, so the counter assertion alone could not detect the
// regression. The join hook proves coalescing positively: the scoped
// call must never join, and its probe must enter independently.
func TestLiveAliasPathsScopedDoesNotJoinOlderLeader(t *testing.T) {
	// Not parallel: swaps liveAliasPathsFn.
	base := t.TempDir()
	storeDir := filepath.Join(base, "store")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	orig := liveAliasPathsFn
	liveAliasPathsFn = func(dir string) (string, string) {
		n := calls.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		// Distinct resolution per execution so a joined caller is
		// observable: execution 1 (leader) returns suffix-1, later
		// executions return their own suffix.
		suffix := "-resolved"
		if n > 1 {
			suffix = "-resolved-scoped"
		}
		return dir + suffix, dir + "/jetstream" + suffix[len("-resolved"):]
	}
	var joins atomic.Int32
	origJoinHook := identityProbeJoinHook
	identityProbeJoinHook = func() { joins.Add(1) }
	var releaseOnce atomic.Bool
	releaseLeader := func() {
		if releaseOnce.CompareAndSwap(false, true) {
			close(release)
		}
	}
	leaderDone := make(chan error, 1)
	var leaderDrained atomic.Bool
	var scopedDrained atomic.Bool
	type scopedResult struct {
		liveStoreDir, liveJSPath string
		err                      error
	}
	scopedDone := make(chan scopedResult, 1)
	t.Cleanup(func() {
		// Release and drain any pending probes before restoring the
		// seams so no goroutine observes a half-restored hook
		// (Cubic 6540781101 P2): on a failure path the goroutines may
		// still be in flight when this cleanup runs; restoring the
		// process-wide seams first would let them race the restore
		// and contaminate subsequent tests. Drain both result
		// channels (bounded) before restoring. The channels are
		// buffered-1 and each goroutine sends at most once, so a
		// completed goroutine drains immediately; the timeout only
		// bounds a wedged probe.
		releaseLeader()
		if !leaderDrained.Load() {
			select {
			case <-leaderDone:
			case <-time.After(2 * time.Second):
			}
		}
		if !scopedDrained.Load() {
			select {
			case <-scopedDone:
			case <-time.After(2 * time.Second):
			}
		}
		liveAliasPathsFn = orig
		identityProbeJoinHook = origJoinHook
	})

	go func() {
		_, _, err := liveAliasPathsBounded(storeDir, time.Now().Add(5*time.Second))
		leaderDone <- err
	}()
	<-entered
	if got := calls.Load(); got != 1 {
		t.Fatalf("leader executions = %d, want 1 before scoped call", got)
	}

	// Fresh-scope capture while the leader is still blocked: it must
	// enter its own probe execution (second entry) and never join the
	// leader. entered is buffered-1 and already drained, so poll the
	// counter with a bounded wait.
	storeReserveMu.Lock()
	scope1 := liveAliasPathsScopeLocked()
	scope2 := liveAliasPathsScopeLocked()
	storeReserveMu.Unlock()
	if scope1 == scope2 {
		t.Fatal("live alias scopes collide")
	}
	go func() {
		ls, lj, err := liveAliasPathsBoundedScoped(storeDir, time.Now().Add(5*time.Second), scope1)
		scopedDone <- scopedResult{ls, lj, err}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("scoped call never entered its own probe while leader blocked (calls=%d, joins=%d)", calls.Load(), joins.Load())
		}
		time.Sleep(time.Millisecond)
	}
	if got := joins.Load(); got != 0 {
		t.Fatalf("scoped call joined the older leader (joins=%d)", got)
	}
	releaseLeader()
	if err := <-leaderDone; err != nil {
		leaderDrained.Store(true)
		t.Fatalf("leader: %v", err)
	}
	leaderDrained.Store(true)
	scoped := <-scopedDone
	scopedDrained.Store(true)
	if scoped.err != nil {
		t.Fatalf("scoped1: %v", scoped.err)
	}
	if scoped.liveStoreDir != storeDir+"-resolved-scoped" {
		t.Fatalf("scoped resolution = %q, want its own execution's %q (joined leader?)", scoped.liveStoreDir, storeDir+"-resolved-scoped")
	}
	// A second fresh scope executes again (distinct key), still
	// without joining anything.
	if _, _, err := liveAliasPathsBoundedScoped(storeDir, time.Now().Add(2*time.Second), scope2); err != nil {
		t.Fatalf("scoped2: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected leader + 2 scoped executions, got %d calls", got)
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

// Review 6540701191 Major 5082441742: a fresh-scope logical-path
// recheck must not join an older same-path leader that captured its
// resolution before a retarget. The leader blocks inside
// logicalJetstreamPathFn returning the stale path; the scoped caller
// must execute independently and observe the retargeted path.
func TestLogicalJetstreamPathScopedDoesNotJoinOlderLeader(t *testing.T) {
	// Not parallel: swaps logicalJetstreamPathFn.
	base := t.TempDir()
	storeDir := filepath.Join(base, "store")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	staleJS := filepath.Join(base, "j1")
	freshJS := filepath.Join(base, "j2")
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	orig := logicalJetstreamPathFn
	logicalJetstreamPathFn = func(dir string) string {
		n := calls.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		if n == 1 {
			return staleJS
		}
		return freshJS
	}
	var joins atomic.Int32
	origJoinHook := identityProbeJoinHook
	identityProbeJoinHook = func() { joins.Add(1) }
	var releaseOnce atomic.Bool
	releaseLeader := func() {
		if releaseOnce.CompareAndSwap(false, true) {
			close(release)
		}
	}
	leaderDone := make(chan error, 1)
	scopedDone := make(chan string, 1)
	var leaderDrained atomic.Bool
	var scopedDrained atomic.Bool
	t.Cleanup(func() {
		// Drain in-flight probes before restoring the seams
		// (Cubic 6540781101 P2), as in the live-alias test above.
		releaseLeader()
		if !leaderDrained.Load() {
			select {
			case <-leaderDone:
			case <-time.After(2 * time.Second):
			}
		}
		if !scopedDrained.Load() {
			select {
			case <-scopedDone:
			case <-time.After(2 * time.Second):
			}
		}
		logicalJetstreamPathFn = orig
		identityProbeJoinHook = origJoinHook
	})

	go func() {
		_, err := logicalJetstreamPathBounded(storeDir, time.Now().Add(5*time.Second))
		leaderDone <- err
	}()
	<-entered
	go func() {
		got, err := logicalJetstreamPathBoundedScoped(storeDir, time.Now().Add(5*time.Second), logicalJetstreamPathScope())
		if err != nil {
			scopedDone <- "err:" + err.Error()
			return
		}
		scopedDone <- got
	}()
	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("scoped logical call never entered its own probe while leader blocked (calls=%d, joins=%d)", calls.Load(), joins.Load())
		}
		time.Sleep(time.Millisecond)
	}
	if got := joins.Load(); got != 0 {
		t.Fatalf("scoped logical call joined the older leader (joins=%d)", got)
	}
	releaseLeader()
	if err := <-leaderDone; err != nil {
		leaderDrained.Store(true)
		t.Fatalf("leader: %v", err)
	}
	leaderDrained.Store(true)
	scopedGot := <-scopedDone
	scopedDrained.Store(true)
	if got := scopedGot; got != freshJS {
		t.Fatalf("scoped resolution = %q, want retargeted %q (joined stale leader?)", got, freshJS)
	}
	// Distinct scopes never collide.
	if logicalJetstreamPathScope() == logicalJetstreamPathScope() {
		t.Fatal("logical path scopes collide")
	}
	// The unscoped path-only key still coalesces by storeDir
	// (historical behavior preserved, Cubic 6540781101 P3): a
	// second unscoped caller started while an unscoped leader is
	// blocked must join it (join hook fires, no second probe
	// execution) and observe the leader's resolution. The stub
	// blocks on release2, which only this sub-check closes, so
	// the follower provably overlaps the leader.
	{
		release2 := make(chan struct{})
		var release2Once sync.Once
		release2Fn := func() { release2Once.Do(func() { close(release2) }) }
		var calls2 atomic.Int32
		entered2 := make(chan struct{}, 1)
		prevFn := logicalJetstreamPathFn
		logicalJetstreamPathFn = func(dir string) string {
			calls2.Add(1)
			select {
			case entered2 <- struct{}{}:
			default:
			}
			<-release2
			return freshJS
		}
		joins.Store(0)
		leader2Done := make(chan error, 1)
		var leader2Drained atomic.Bool
		go func() {
			_, err := logicalJetstreamPathBounded(storeDir, time.Now().Add(5*time.Second))
			leader2Done <- err
			close(leader2Done)
		}()
		<-entered2
		followerDone := make(chan error, 1)
		var followerDrained atomic.Bool
		go func() {
			got, err := logicalJetstreamPathBounded(storeDir, time.Now().Add(5*time.Second))
			if err == nil && got != freshJS {
				err = errors.New("unscoped follower resolution mismatch")
			}
			followerDone <- err
			close(followerDone)
		}()
		// Drain both unscoped callers before restoring the hook on
		// every exit path (CodeRabbit 6541344989 Minor): the outer
		// cleanup drains only the initial pair, so register this
		// pair's cleanup before any assertion can fail.
		t.Cleanup(func() {
			release2Fn()
			if !leader2Drained.Load() {
				select {
				case <-leader2Done:
				case <-time.After(2 * time.Second):
				}
			}
			if !followerDrained.Load() {
				select {
				case <-followerDone:
				case <-time.After(2 * time.Second):
				}
			}
			logicalJetstreamPathFn = prevFn
		})
		joinDeadline := time.Now().Add(3 * time.Second)
		for joins.Load() < 1 {
			if time.Now().After(joinDeadline) {
				release2Fn()
				logicalJetstreamPathFn = prevFn
				t.Fatalf("unscoped follower never joined the blocked leader (joins=%d, calls=%d)", joins.Load(), calls2.Load())
			}
			time.Sleep(time.Millisecond)
		}
		if got := calls2.Load(); got != 1 {
			release2Fn()
			logicalJetstreamPathFn = prevFn
			t.Fatalf("unscoped follower started its own probe (calls=%d, want 1 coalesced)", got)
		}
		release2Fn()
		leader2Drained.Store(true)
		if err := <-leader2Done; err != nil {
			t.Fatalf("unscoped leader: %v", err)
		}
		followerDrained.Store(true)
		if err := <-followerDone; err != nil {
			t.Fatalf("unscoped follower: %v", err)
		}
		if got := calls2.Load(); got != 1 {
			t.Fatalf("unscoped executions = %d, want 1 coalesced leader", got)
		}
		logicalJetstreamPathFn = prevFn
	}
}

// Review 6540701191 Major 5082441748 (gate level): the post-proof
// rescan must collect a candidate that newly entered resetting
// during the unlocked proof instead of passing it — the collected
// candidate is proven before publication. At the helper level this
// pins the rescan gate: a resetting candidate absent from
// probedReset fails the gate (so the commit collects it), while the
// probed snapshot still passes.
func TestPublicationRescanCollectsNewlyResetting(t *testing.T) {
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
	res := &storeReservation{
		tail: ".", resetting: true, resetRev: 3,
		root: otherJS, storeDir: otherStore, jetstreamPath: otherJS,
	}
	res.gen = 424242
	key, _ := storeReservationKey(otherStore)
	probedReset := map[*storeReservation]targetProbeState{}
	seen := map[*storeReservation]publicationSeenState{}
	storeReserveMu.Lock()
	defer storeReserveMu.Unlock()
	if publicationResettingRescanPassesLocked(res, key, probedReset, seen, otherJS) {
		t.Fatal("newly resetting candidate passed rescan gate; commit would publish without proving it")
	}
	probedReset[res] = targetProbeState{
		tail: res.tail, resetting: true, resetRev: res.resetRev, gen: res.gen,
		root: res.root, storeDir: res.storeDir, jetstreamPath: res.jetstreamPath,
		hasInfo: false, callLogicalJS: otherJS,
	}
	if !publicationResettingRescanPassesLocked(res, key, probedReset, seen, otherJS) {
		t.Fatal("probed resetting snapshot rejected by rescan gate")
	}
	// A rev advance after the probe must fail the gate again so the
	// candidate is re-collected and re-proven, not published over.
	res.resetRev++
	if publicationResettingRescanPassesLocked(res, key, probedReset, seen, otherJS) {
		t.Fatal("rev-advanced resetting candidate passed rescan gate without re-prove")
	}
}

// Review 6542176080 Minor 5083631730: each independence proof must
// carry its own coalescing scope. A proof that starts after a target
// change must not join a still-running older leader and consume its
// pre-change verdict. The leader pauses inside the status seam; the
// first (pre-change) execution will report "same" once released,
// while a fresh execution after the change reports "different".
// The newer proof must run its own execution and prove unrelated.
func TestPublicationUnrelatedProofScopedDoesNotJoinOlderLeader(t *testing.T) {
	// Not parallel: swaps the process-wide status seam.
	tmp := t.TempDir()
	pubStore := filepath.Join(tmp, "pub")
	pubJS := filepath.Join(pubStore, "jetstream")
	otherStore := filepath.Join(tmp, "other")
	otherJS := filepath.Join(otherStore, "jetstream")
	for _, js := range []string{pubJS, otherJS} {
		if err := os.MkdirAll(js, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	publishKey := pubJS + "\x00."
	pubInfo, err := statDirForIdentity(pubJS)
	if err != nil {
		t.Fatal(err)
	}
	otherInfo, err := statDirForIdentity(otherJS)
	if err != nil {
		t.Fatal(err)
	}
	snap := reservationSnapshot{
		key:           otherJS + "\x00.",
		tail:          ".",
		wasReset:      true,
		hasInfo:       true,
		info:          otherInfo,
		root:          otherJS,
		storeDir:      otherStore,
		jetstreamPath: otherJS,
	}
	origStatus := sameLiveFilesystemTargetStatusFn
	var calls atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseLeader := func() { releaseOnce.Do(func() { close(release) }) }
	sameLiveFilesystemTargetStatusFn = func(a, b string) (bool, bool, error) {
		n := calls.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		if n == 1 {
			// Pre-change verdict: the targets compared equal.
			return true, true, nil
		}
		return false, true, nil
	}
	leaderDone := make(chan bool, 1)
	var leaderDrained atomic.Bool
	var provenDrained atomic.Bool
	provenDone := make(chan bool, 1)
	t.Cleanup(func() {
		releaseLeader()
		if !leaderDrained.Load() {
			select {
			case <-leaderDone:
			case <-time.After(2 * time.Second):
			}
		}
		if !provenDrained.Load() {
			select {
			case <-provenDone:
			case <-time.After(2 * time.Second):
			}
		}
		sameLiveFilesystemTargetStatusFn = origStatus
	})
	deadline := time.Now().Add(10 * time.Second)
	go func() {
		leaderDone <- wasResetCandidatesProvenUnrelated([]reservationSnapshot{snap}, publishKey, ".", pubStore, pubJS, pubInfo, deadline)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("leader proof never entered the status comparison")
	}
	// Newer proof while the leader is still paused: with its own
	// scope it runs a fresh execution (second entry) instead of
	// joining the leader.
	go func() {
		provenDone <- wasResetCandidatesProvenUnrelated([]reservationSnapshot{snap}, publishKey, ".", pubStore, pubJS, pubInfo, deadline)
		close(provenDone)
	}()
	joinDeadline := time.Now().Add(3 * time.Second)
	for calls.Load() < 2 {
		if time.Now().After(joinDeadline) {
			t.Fatalf("newer proof never started its own comparison (calls=%d); it joined the paused leader", calls.Load())
		}
		time.Sleep(time.Millisecond)
	}
	releaseLeader()
	select {
	case proven := <-provenDone:
		provenDrained.Store(true)
		if !proven {
			t.Fatal("newer proof failed; fresh comparison should prove unrelated")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("newer proof never returned")
	}
	leaderDrained.Store(true)
	select {
	case proven := <-leaderDone:
		if proven {
			t.Fatal("paused leader proof unexpectedly proven; its pre-change verdict was same-target")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("leader proof never returned")
	}
}
