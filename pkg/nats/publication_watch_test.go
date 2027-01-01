package nats

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Regression (CodeRabbit 6514931312 Major): the publication watch must be
// registered before the JetStream snapshot is taken, so a concurrent
// replacement publishing in the snapshot window bumps the revision past
// the captured baseline instead of becoming it. A start whose
// reservation was displaced during the window must retry/fail busy
// rather than publish its stale snapshot over the replacement.
func TestPublicationWatchRegisteredBeforeSnapshot(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	key := "pub-watch-order\x00."
	storeReserveMu.Lock()
	before := storePublicationWatchers[key]
	storeReserveMu.Unlock()

	_, release, _, err := reserveStore(key, nil, time.Second, "pub-watch-order")
	if err != nil {
		t.Fatalf("reserveStore: %v", err)
	}
	// Simulate Start's publication sequence: watch first, then snapshot.
	// A concurrent bump between watch and snapshot must be visible as a
	// revision change, which the old stat-then-watch order could not see.
	storeReserveMu.Lock()
	publishRev := watchPublicationRevLocked(key)
	storeReserveMu.Unlock()
	storeReserveMu.Lock()
	bumpReservationsRevLocked(key)
	changed := reservationsRevForKey(key) != publishRev
	storeReserveMu.Unlock()
	if !changed {
		t.Fatal("intervening publication not detected after watch-first registration")
	}
	// Displaced-reservation guard: once our reservation is no longer the
	// map entry for its key, publication must not proceed.
	storeReserveMu.Lock()
	_, stillOurs := storeReservations[key]
	storeReserveMu.Unlock()
	if !stillOurs {
		t.Fatal("reservation missing before displacement check")
	}
	release()
	storeReserveMu.Lock()
	unwatchPublicationRevLocked(key)
	after := storePublicationWatchers[key]
	_, retained := storeReservationsRev[key]
	storeReserveMu.Unlock()
	if after != before {
		t.Fatalf("watcher count leaked: before=%d after=%d", before, after)
	}
	if retained {
		t.Fatal("revision retained after release with no watchers, want retired")
	}
}

// Regression (CodeRabbit 6515410630 Major): a publication snapshot
// must watch every reservation key denoting the same logical target,
// not just the publisher's eventual publish key. A replacement
// reserved and published through an alias spelling (different key,
// same logical JetStream path) bumps only the alias key's revision;
// watching that key makes the intervening publication invalidate
// the stale snapshot. Unrelated stores sharing tail "." are not
// watched, so their churn still leaves the snapshot valid.
func TestPublicationAliasWatchInvalidatesAcrossKeys(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeDir := filepath.Join(tmp, "store")
	jetstreamDir := filepath.Join(storeDir, "jetstream")
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jetstreamDir + "\x00."
	aliasKey := filepath.Join(tmp, "alias-store", "jetstream") + "\x00."
	unrelatedKey := filepath.Join(tmp, "other", "jetstream") + "\x00."

	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	_, releaseAlias, _, err := reserveStore(aliasKey, nil, time.Second, filepath.Join(tmp, "alias-store"))
	if err != nil {
		t.Fatalf("reserve alias: %v", err)
	}
	defer releaseAlias()
	_, releaseOther, _, err := reserveStore(unrelatedKey, nil, time.Second, filepath.Join(tmp, "other"))
	if err != nil {
		t.Fatalf("reserve unrelated: %v", err)
	}
	defer releaseOther()

	// Point the alias reservation at the same logical JetStream
	// target, as a procfs/bind-mount spelling of the store would.
	storeReserveMu.Lock()
	if aliasRes := storeReservations[aliasKey]; aliasRes != nil {
		aliasRes.jetstreamPath = jetstreamDir
	}
	storeReserveMu.Unlock()
	keys, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys: %v", err)
	}
	foundAlias := false
	for _, k := range keys {
		if k == aliasKey {
			foundAlias = true
		}
		if k == unrelatedKey {
			t.Fatal("unrelated store key included in publication alias watch")
		}
	}
	if !foundAlias {
		t.Fatalf("alias key %q missing from watch keys %v", aliasKey, keys)
	}

	storeReserveMu.Lock()
	captured, _ := watchPublicationAliasesLocked(keys, jetstreamDir)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(keys)
		storeReserveMu.Unlock()
	}()

	// Unrelated churn leaves the snapshot valid.
	storeReserveMu.Lock()
	bumpReservationsRevLocked(unrelatedKey)
	unchanged := publicationRevisionsUnchangedLocked(captured)
	storeReserveMu.Unlock()
	if !unchanged {
		t.Fatal("unrelated store churn invalidated publication snapshot")
	}

	// A publication through the alias key invalidates it.
	storeReserveMu.Lock()
	bumpReservationsRevLocked(aliasKey)
	unchanged = publicationRevisionsUnchangedLocked(captured)
	storeReserveMu.Unlock()
	if unchanged {
		t.Fatal("alias-key publication did not invalidate publication snapshot")
	}
}

// Regression (CodeRabbit 6515410630 Major, follow-up): an alias
// reservation created AFTER the publication watch was registered is
// not in the captured watch set, so its publication leaves every
// captured revision unchanged. The snapshot must still be treated
// as invalid: publicationSnapshotValid re-derives the alias
// set and detects the late alias key, while an unrelated late
// reservation leaves the snapshot valid.
func TestPublicationLateAliasReservationInvalidatesSnapshot(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeDir := filepath.Join(tmp, "store")
	jetstreamDir := filepath.Join(storeDir, "jetstream")
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jetstreamDir + "\x00."
	aliasStore := filepath.Join(tmp, "alias-store")
	aliasKey := filepath.Join(aliasStore, "jetstream") + "\x00."

	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()

	aliasKeys, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys: %v", err)
	}
	for _, k := range aliasKeys {
		if k == aliasKey {
			t.Fatal("alias key watched before its reservation existed")
		}
	}
	storeReserveMu.Lock()
	captured, capturedEpochs := watchPublicationAliasesLocked(aliasKeys, jetstreamDir)
	capturedAliasRev := captureAliasMutationLocked(jetstreamDir)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		storeReserveMu.Unlock()
	}()

	// An unrelated late reservation does not invalidate the snapshot.
	unrelatedKey := filepath.Join(tmp, "other", "jetstream") + "\x00."
	_, releaseOther, _, err := reserveStore(unrelatedKey, nil, time.Second, filepath.Join(tmp, "other"))
	if err != nil {
		t.Fatalf("reserve unrelated: %v", err)
	}
	valid := publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if !valid {
		releaseOther()
		t.Fatal("unrelated late reservation invalidated publication snapshot")
	}
	releaseOther()

	// Reserve through the alias spelling after the watch began,
	// pointing it at the same logical JetStream target, then
	// publish through it: the captured revisions all stay equal,
	// yet the snapshot is stale and must not validate.
	_, releaseAlias, _, err := reserveStore(aliasKey, nil, time.Second, aliasStore)
	if err != nil {
		t.Fatalf("reserve late alias: %v", err)
	}
	defer releaseAlias()
	storeReserveMu.Lock()
	if aliasRes := storeReservations[aliasKey]; aliasRes != nil {
		aliasRes.jetstreamPath = jetstreamDir
	}
	bumpReservationsRevLocked(aliasKey)
	unchanged := publicationRevisionsUnchangedLocked(captured)
	storeReserveMu.Unlock()
	valid = publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if !unchanged {
		t.Fatal("late alias publication unexpectedly bumped a watched revision")
	}
	if valid {
		t.Fatal("late alias reservation left stale publication snapshot valid")
	}
}

// Regression (CodeRabbit 6515410630 Major): releasing a reservation
// after partial reset progress (removed and recreated store, then a
// later failure) must invalidate snapshots captured before the
// release, even while the key's revision entry is retained for the
// watcher. The bumped revision is retired when the last watcher
// finishes.
func TestReservationReleaseInvalidatesWatchedSnapshot(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	key := "release-invalidate\x00."
	_, release, _, err := reserveStore(key, nil, time.Second, "release-invalidate")
	if err != nil {
		t.Fatalf("reserveStore: %v", err)
	}
	storeReserveMu.Lock()
	captured, _ := watchPublicationAliasesLocked([]string{key}, "")
	storeReserveMu.Unlock()
	release()
	storeReserveMu.Lock()
	unchanged := publicationRevisionsUnchangedLocked(captured)
	_, retained := storeReservationsRev[key]
	storeReserveMu.Unlock()
	if unchanged {
		t.Fatal("release did not invalidate watched publication snapshot")
	}
	if !retained {
		t.Fatal("watched key revision retired on release, want retained until last watcher finishes")
	}
	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked([]string{key})
	_, retained = storeReservationsRev[key]
	storeReserveMu.Unlock()
	if retained {
		t.Fatal("revision retained after last watcher finished, want retired")
	}
}

// Regression (CodeRabbit 6515816480 Major): a late alias that resets
// the store and then releases (after a startup failure) before the
// publisher validates must still invalidate the snapshot. The alias
// key was never watched and its reservation is gone at validation
// time, so neither the revision check nor the current-alias
// re-derivation can see it; the release-time epoch note is the only
// trace. An unrelated release must not invalidate.
func TestPublicationLateAliasReleaseInvalidatesSnapshot(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeDir := filepath.Join(tmp, "store")
	jetstreamDir := filepath.Join(storeDir, "jetstream")
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jetstreamDir + "\x00."
	aliasStore := filepath.Join(tmp, "alias-store")
	aliasKey := filepath.Join(aliasStore, "jetstream") + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	aliasKeys, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys: %v", err)
	}
	for _, k := range aliasKeys {
		if k == aliasKey {
			t.Fatal("alias key watched before its reservation existed")
		}
	}
	storeReserveMu.Lock()
	captured, capturedEpochs := watchPublicationAliasesLocked(aliasKeys, jetstreamDir)
	capturedAliasRev := captureAliasMutationLocked(jetstreamDir)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		storeReserveMu.Unlock()
	}()
	// An unrelated reservation releasing leaves the snapshot valid.
	unrelatedKey := filepath.Join(tmp, "other", "jetstream") + "\x00."
	_, releaseOther, _, err := reserveStore(unrelatedKey, nil, time.Second, filepath.Join(tmp, "other"))
	if err != nil {
		t.Fatalf("reserve unrelated: %v", err)
	}
	storeReserveMu.Lock()
	if otherRes := storeReservations[unrelatedKey]; otherRes != nil {
		otherRes.jetstreamPath = filepath.Join(tmp, "other", "jetstream")
	}
	storeReserveMu.Unlock()
	releaseOther()
	valid := publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if !valid {
		t.Fatal("unrelated alias release invalidated publication snapshot")
	}
	// A late alias for the same store appears, publishes, then
	// releases after a failure. At validation time it is gone
	// from the reservation map, so the re-derivation alone
	// would accept the retired snapshot.
	_, releaseAlias, _, err := reserveStore(aliasKey, nil, time.Second, aliasStore)
	if err != nil {
		t.Fatalf("reserve late alias: %v", err)
	}
	storeReserveMu.Lock()
	if aliasRes := storeReservations[aliasKey]; aliasRes != nil {
		aliasRes.jetstreamPath = jetstreamDir
	}
	bumpReservationsRevLocked(aliasKey)
	storeReserveMu.Unlock()
	releaseAlias()
	storeReserveMu.Lock()
	unchanged := publicationRevisionsUnchangedLocked(captured)
	storeReserveMu.Unlock()
	valid = publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if !unchanged {
		t.Fatal("late alias unexpectedly bumped a watched revision")
	}
	if valid {
		t.Fatal("late alias release left stale publication snapshot valid")
	}
}

// Regression (CodeRabbit 6516214112 Minor): the shared
// storePublicationAliases union must not suppress a late-alias
// epoch advance. Publisher A watches K alone; overlapping
// publisher B registers K and B (B reset a replacement store), so
// B lands in K's shared alias set. When B then fails and releases,
// A's epoch for K must still advance — B's membership in the union
// does not prove A captured B's revision. Without the advance A's
// snapshot validates over B's replacement.
func TestPublicationLateAliasEpochNotSuppressedByOtherSnapshot(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeDir := filepath.Join(tmp, "store")
	jetstreamDir := filepath.Join(storeDir, "jetstream")
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jetstreamDir + "\x00."
	aliasStore := filepath.Join(tmp, "alias-store")
	aliasKey := filepath.Join(aliasStore, "jetstream") + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	// Publisher A watches only its publish key.
	aliasKeysA, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys A: %v", err)
	}
	storeReserveMu.Lock()
	capturedA, capturedEpochsA := watchPublicationAliasesLocked(aliasKeysA, jetstreamDir)
	capturedAliasRevA := captureAliasMutationLocked(jetstreamDir)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeysA)
		storeReserveMu.Unlock()
	}()
	// Overlapping publisher B reserves through an alias spelling
	// after a reset and registers watches on K and B.
	_, releaseB, _, err := reserveStore(aliasKey, nil, time.Second, aliasStore)
	if err != nil {
		t.Fatalf("reserve B alias: %v", err)
	}
	storeReserveMu.Lock()
	if aliasRes := storeReservations[aliasKey]; aliasRes != nil {
		aliasRes.jetstreamPath = jetstreamDir
	}
	storeReserveMu.Unlock()
	keysB, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys B: %v", err)
	}
	storeReserveMu.Lock()
	_, _ = watchPublicationAliasesLocked(keysB, jetstreamDir)
	// B is now in K's shared alias union (registered by B, not A).
	_, inUnion := storePublicationAliases[publishKey][aliasKey]
	storeReserveMu.Unlock()
	if !inUnion {
		t.Fatal("setup: B alias missing from shared alias union for K")
	}
	// B fails and releases. A's snapshot must invalidate via the
	// epoch even though B was in the shared union.
	releaseB()
	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked(keysB)
	storeReserveMu.Unlock()
	valid := publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeysA, capturedA, capturedEpochsA, capturedAliasRevA)
	if valid {
		t.Fatal("other snapshot's alias membership suppressed epoch advance; stale snapshot validated")
	}
}

// Regression (CodeRabbit 6516214112 Minor): a bind-mount alias
// (same directory, different string) that reserves after the watch,
// finishes its reset, and releases before validation must
// invalidate the snapshot. String equality on jetstreamPath misses
// the alias, so both the re-derived alias set and the release
// epoch must match by live filesystem identity for non-resetting
// reservations. A symlink alias to the same jetstream directory
// stands in for the bind mount (same inode, different spelling).
func TestPublicationBindMountAliasReleaseInvalidatesSnapshot(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeDir := filepath.Join(tmp, "store")
	jetstreamDir := filepath.Join(storeDir, "jetstream")
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Symlink alias spelling of the same jetstream directory.
	aliasJS := filepath.Join(tmp, "alias-js")
	if err := os.Symlink(jetstreamDir, aliasJS); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Fatal(err)
	}
	publishKey := jetstreamDir + "\x00."
	aliasKey := aliasJS + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	aliasKeys, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys: %v", err)
	}
	for _, k := range aliasKeys {
		if k == aliasKey {
			t.Fatal("alias key watched before its reservation existed")
		}
	}
	storeReserveMu.Lock()
	captured, capturedEpochs := watchPublicationAliasesLocked(aliasKeys, jetstreamDir)
	capturedAliasRev := captureAliasMutationLocked(jetstreamDir)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		storeReserveMu.Unlock()
	}()
	// While the alias reservation is live (non-resetting, reset
	// finished), re-derivation must recognise it by live identity
	// despite the different string spelling.
	// Insert the alias reservation directly: reserveStore would
	// (correctly) refuse it as busy against the publisher's live
	// reservation on the same inode, but the publication logic must
	// still recognise the alias if one is ever admitted (e.g. after
	// the publisher's identity refresh). The release closure below
	// mirrors reserveStore's so the epoch note runs identically.
	aliasRes := &storeReservation{done: make(chan struct{}), tail: ".", root: aliasJS, storeDir: filepath.Dir(aliasJS), jetstreamPath: aliasJS}
	storeReserveMu.Lock()
	storeReservations[aliasKey] = aliasRes
	storeReserveMu.Unlock()
	releaseAlias := func() {
		releaseReservation(aliasKey, aliasRes)
	}
	validLive := publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if validLive {
		t.Fatal("live bind-mount alias reservation left stale snapshot valid")
	}
	// Simulate the alias's completed reset replacing the directory:
	// remove and recreate the jetstream dir so the publisher's
	// captured identity is retired, then release the alias. The
	// release-time epoch (live-identity match) is the only trace.
	if err := os.RemoveAll(jetstreamDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	releaseAlias()
	valid := publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if valid {
		t.Fatal("bind-mount alias reset+release left stale snapshot valid")
	}
}

// Regression (CodeRabbit 6516903756 Minor 5062653366): if the last
// watcher on a key finishes while releaseReservation is unlocked inside
// evaluateLateAliasProbes, commitReservationReleaseLocked must not
// recreate an orphan epoch entry for the unwatched key.
func TestReleaseReservationDoesNotRecreateOrphanEpochWhenWatcherEnds(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe hook.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "a")
	storeB := filepath.Join(tmp, "b")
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
	storeReserveMu.Lock()
	watchPublicationAliasesLocked([]string{publishKey}, jsA)
	aliasRes := &storeReservation{
		done:          make(chan struct{}),
		tail:          ".",
		root:          jsB,
		storeDir:      storeB,
		jetstreamPath: jsB,
	}
	storeReservations[aliasKey] = aliasRes
	storeReserveMu.Unlock()

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enterOnce sync.Once
	var mu sync.Mutex
	closed := false
	var wg sync.WaitGroup
	origLive := sameLiveFilesystemTargetFn
	sameLiveFilesystemTargetFn = func(pathA, pathB string) (bool, error) {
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
		sameLiveFilesystemTargetFn = origLive
		storeReserveMu.Lock()
		delete(storeReservations, aliasKey)
		if storePublicationWatchers[publishKey] > 0 {
			unwatchPublicationAliasesLocked([]string{publishKey})
		}
		storeReserveMu.Unlock()
	})

	doneRel := make(chan struct{})
	go func() {
		defer close(doneRel)
		releaseReservation(aliasKey, aliasRes)
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for releaseReservation probe")
	}

	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked([]string{publishKey})
	_, existedBefore := storePublicationEpochs[publishKey]
	storeReserveMu.Unlock()
	if existedBefore {
		t.Fatal("epoch existed immediately after last watcher ended")
	}

	mu.Lock()
	if !closed {
		closed = true
		close(unblock)
	}
	mu.Unlock()
	select {
	case <-doneRel:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for releaseReservation to finish")
	}
	wg.Wait()

	storeReserveMu.Lock()
	_, existsAfter := storePublicationEpochs[publishKey]
	storeReserveMu.Unlock()
	if existsAfter {
		t.Fatal("releaseReservation recreated orphan epoch after last watcher ended")
	}
}

// Regression (CodeRabbit 6516903756 Major 5062653369): initialized
// non-resetting stores with distinct cached FileInfo identities must
// be distinguished in memory during alias resolution, validation, and
// release without invoking cross-store filesystem identity probes.
func TestPublicationAliasResolutionSkipsCrossStoreProbeWhenCachedIdentityDiffers(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe hook.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "store-a")
	storeB := filepath.Join(tmp, "store-b")
	if err := os.MkdirAll(filepath.Join(storeA, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(storeB, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	kA, iA := storeReservationKey(storeA)
	kB, iB := storeReservationKey(storeB)
	_, releaseA, _, err := reserveStore(kA, iA, time.Second, storeA)
	if err != nil {
		t.Fatalf("reserve storeA: %v", err)
	}
	defer releaseA()
	_, releaseB, _, err := reserveStore(kB, iB, time.Second, storeB)
	if err != nil {
		t.Fatalf("reserve storeB: %v", err)
	}
	defer releaseB()

	var calls atomic.Int64
	origLive := sameLiveFilesystemTargetFn
	sameLiveFilesystemTargetFn = func(pathA, pathB string) (bool, error) {
		calls.Add(1)
		return false, fmt.Errorf("unexpected cross-store probe %q vs %q", pathA, pathB)
	}
	t.Cleanup(func() {
		sameLiveFilesystemTargetFn = origLive
	})

	deadline := time.Now().Add(time.Second)
	aliasKeys, publishJS, revs, epochs, aliasRev, freshInfo, freshErr, err := beginPublicationWatch(kA, storeA, deadline)
	if err != nil {
		t.Fatalf("beginPublicationWatch: %v (freshErr=%v)", err, freshErr)
	}
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		storeReserveMu.Unlock()
	}()
	if valid, _ := publicationSnapshotValidWithDeadline(kA, storeA, publishJS, aliasKeys, revs, epochs, aliasRev, freshInfo, deadline); !valid {
		t.Fatal("publicationSnapshotValidWithDeadline returned false for distinct initialized stores")
	}
	releaseB()
	if got := calls.Load(); got != 0 {
		t.Fatalf("cross-store identity probe called %d times, want 0", got)
	}
}

// Regression (CodeRabbit 6518726306 Minor 5064076708): a resetting
// late alias released under a differently spelled jetstreamPath
// matches no epoch (string mismatch, resetting excluded from live
// probes), but its release advances the process-wide alias-mutation
// counter. A snapshot captured before that release must therefore
// validate as stale purely through the captured alias revision.
func TestPublicationResettingLateAliasReleaseInvalidatesViaAliasRev(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeDir := filepath.Join(tmp, "store")
	jetstreamDir := filepath.Join(storeDir, "jetstream")
	if err := os.MkdirAll(jetstreamDir, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jetstreamDir + "\x00."
	aliasStore := filepath.Join(tmp, "alias-store")
	aliasJS := filepath.Join(aliasStore, "jetstream")
	aliasKey := aliasJS + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	aliasKeys, err := publicationAliasKeys(publishKey, storeDir, jetstreamDir)
	if err != nil {
		t.Fatalf("publicationAliasKeys: %v", err)
	}
	storeReserveMu.Lock()
	captured, capturedEpochs := watchPublicationAliasesLocked(aliasKeys, jetstreamDir)
	capturedAliasRev := captureAliasMutationLocked(jetstreamDir)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		storeReserveMu.Unlock()
	}()
	// Late alias still resetting at release, with a differently
	// spelled jetstreamPath: no direct match, no probe, no epoch.
	aliasRes := &storeReservation{done: make(chan struct{}), tail: ".", root: aliasJS, storeDir: aliasStore, jetstreamPath: aliasJS, resetting: true}
	storeReserveMu.Lock()
	storeReservations[aliasKey] = aliasRes
	storeReserveMu.Unlock()
	releaseReservation(aliasKey, aliasRes)
	storeReserveMu.Lock()
	aliasRevMoved := !publicationAliasRevUnchangedLocked(capturedAliasRev, jetstreamDir)
	epochsUnchanged := publicationEpochsUnchangedLocked(capturedEpochs)
	storeReserveMu.Unlock()
	if epochsUnchanged == false {
		t.Fatal("setup: resetting late-alias release unexpectedly advanced a watched epoch")
	}
	if !aliasRevMoved {
		t.Fatal("setup: resetting late-alias release did not advance alias mutation counter")
	}
	valid := publicationSnapshotValid(publishKey, storeDir, jetstreamDir, aliasKeys, captured, capturedEpochs, capturedAliasRev)
	if valid {
		t.Fatal("resetting late-alias release left stale publication snapshot valid via aliasRev")
	}
}

// Regression (CodeRabbit 6519643563 Minor 5064853052): a non-resetting
// wasReset release whose completed probes prove every watched store
// differs must not advance the untied alias-mutation counter, or four
// such releases can exhaust an unrelated publisher's four attempts.
// The untied counter still advances when the target stays unresolved
// (still-resetting differently spelled release; watcher with no
// recorded logical path) and when a probe errors (fail-closed match).
func TestProvenUnrelatedResetReleaseKeepsUntiedRev(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "a")
	storeB := filepath.Join(tmp, "b")
	jsA := filepath.Join(storeA, "jetstream")
	jsB := filepath.Join(storeB, "jetstream")
	if err := os.MkdirAll(jsA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsB, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jsA + "\x00."
	relKey := jsB + "\x00."
	cleanup := func() {
		storeReserveMu.Lock()
		if storePublicationWatchers[publishKey] > 0 {
			unwatchPublicationAliasesLocked([]string{publishKey})
		}
		delete(storeReservations, relKey)
		storeReserveMu.Unlock()
	}
	t.Cleanup(cleanup)
	setup := func(wasReset, resetting bool, watchedJS string) (*storeReservation, uint64) {
		cleanup()
		storeReserveMu.Lock()
		defer storeReserveMu.Unlock()
		watchPublicationAliasesLocked([]string{publishKey}, watchedJS)
		rel := &storeReservation{
			done:          make(chan struct{}),
			tail:          ".",
			root:          jsB,
			storeDir:      storeB,
			jetstreamPath: jsB,
			wasReset:      wasReset,
			resetting:     resetting,
		}
		storeReservations[relKey] = rel
		return rel, storeAliasMutationRevUntied
	}
	// Proven unrelated: non-resetting wasReset release, watcher on a
	// different store. The live probe conclusively differs.
	_, before := setup(true, false, jsA)
	releaseReservation(relKey, storeReservations[relKey])
	storeReserveMu.Lock()
	after := storeAliasMutationRevUntied
	_, bumped := storeAliasMutationRevByTarget[jsB]
	storeReserveMu.Unlock()
	if after != before {
		t.Fatalf("untied rev advanced %d -> %d after proven-unrelated release", before, after)
	}
	if bumped {
		t.Fatal("scoped rev entry retained for proven-unrelated release with no watcher on its target")
	}
	// Still unresolved: still-resetting release spelled differently.
	// No probe may run, so the untied counter must still advance.
	_, before = setup(true, true, jsA)
	releaseReservation(relKey, storeReservations[relKey])
	storeReserveMu.Lock()
	after = storeAliasMutationRevUntied
	storeReserveMu.Unlock()
	if after != before+1 {
		t.Fatalf("untied rev = %d -> %d, want +1 for unresolved resetting release", before, after)
	}
	// Still unresolved: watcher recorded no logical path.
	_, before = setup(true, false, "")
	releaseReservation(relKey, storeReservations[relKey])
	storeReserveMu.Lock()
	after = storeAliasMutationRevUntied
	storeReserveMu.Unlock()
	if after != before+1 {
		t.Fatalf("untied rev = %d -> %d, want +1 for watcher without logical path", before, after)
	}
	// Tied: watcher records the released store's own path. The epoch
	// advances and the untied counter stays put.
	_, before = setup(true, false, jsB)
	releaseReservation(relKey, storeReservations[relKey])
	storeReserveMu.Lock()
	after = storeAliasMutationRevUntied
	epoch := storePublicationEpochs[publishKey]
	storeReserveMu.Unlock()
	if after != before {
		t.Fatalf("untied rev advanced %d -> %d after tied release", before, after)
	}
	if epoch == 0 {
		t.Fatal("tied release did not advance the watcher epoch")
	}
	// Probe error fails closed into a match, never into the untied
	// counter: a timeout/errored comparison is a match, not proof of
	// unrelatedness and not an unresolved target either.
	_, before = setup(true, false, jsA)
	// A stalled probe times out at the bounded layer and fails
	// closed into a match (see evaluateLateAliasProbes): the epoch
	// advances and the untied counter stays put. A plain probe
	// error on provably distinct existing paths is instead a
	// conclusive non-match (candidateSharesPlausibleTarget), so
	// the stall is what exercises the fail-closed path here.
	origTimeout := identityProbeTimeout
	identityProbeTimeout = 40 * time.Millisecond
	unblock := make(chan struct{})
	var probeWG sync.WaitGroup
	var probeMu sync.Mutex
	probeClosed := false
	origLive := sameLiveFilesystemTargetFn
	sameLiveFilesystemTargetFn = func(string, string) (bool, error) {
		probeMu.Lock()
		if probeClosed {
			probeMu.Unlock()
			return false, nil
		}
		probeWG.Add(1)
		probeMu.Unlock()
		defer probeWG.Done()
		<-unblock
		return false, nil
	}
	releaseReservation(relKey, storeReservations[relKey])
	probeMu.Lock()
	if !probeClosed {
		probeClosed = true
		close(unblock)
	}
	probeMu.Unlock()
	probeWG.Wait()
	sameLiveFilesystemTargetFn = origLive
	identityProbeTimeout = origTimeout
	storeReserveMu.Lock()
	after = storeAliasMutationRevUntied
	epoch = storePublicationEpochs[publishKey]
	storeReserveMu.Unlock()
	if after != before {
		t.Fatalf("untied rev advanced %d -> %d after probe-error release", before, after)
	}
	if epoch == 0 {
		t.Fatal("probe-error release did not fail closed into a match")
	}
}

// Regression (CodeRabbit 6519643563 additional comment): scoped
// alias-mutation revision entries retire when the last admission hold
// ends (even if the last watcher already unwatched under the hold) and
// when a resetting release bumps a target no watcher records. A live
// watcher or hold must still pin the entry.
func TestAliasMutationRevRetiresAfterLastHoldAndUnrelatedBump(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "a")
	storeB := filepath.Join(tmp, "b")
	jsA := filepath.Join(storeA, "jetstream")
	jsB := filepath.Join(storeB, "jetstream")
	if err := os.MkdirAll(jsA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsB, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := jsA + "\x00."
	relKey := jsB + "\x00."
	target := jsA
	storeReserveMu.Lock()
	holdAliasMutationAdmissionLocked(target)
	bumpAliasMutationRevForTargetLocked(target)
	watchPublicationAliasesLocked([]string{publishKey}, target)
	storeReserveMu.Unlock()
	// Unwatch while the admission hold is active: the entry must stay.
	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked([]string{publishKey})
	_, pinnedByHold := storeAliasMutationRevByTarget[target]
	storeReserveMu.Unlock()
	if !pinnedByHold {
		t.Fatal("scoped rev retired while admission hold still pins it")
	}
	// Releasing the last hold retires it now.
	storeReserveMu.Lock()
	releaseAliasMutationAdmissionHoldLocked(target)
	_, retainedAfterHold := storeAliasMutationRevByTarget[target]
	storeReserveMu.Unlock()
	if retainedAfterHold {
		t.Fatal("scoped rev retained after last watcher and last hold ended")
	}
	// A live watcher pins the entry past hold release.
	storeReserveMu.Lock()
	holdAliasMutationAdmissionLocked(target)
	bumpAliasMutationRevForTargetLocked(target)
	watchPublicationAliasesLocked([]string{publishKey}, target)
	releaseAliasMutationAdmissionHoldLocked(target)
	_, pinnedByWatcher := storeAliasMutationRevByTarget[target]
	if pinnedByWatcher {
		unwatchPublicationAliasesLocked([]string{publishKey})
	}
	_, retainedAfterUnwatch := storeAliasMutationRevByTarget[target]
	storeReserveMu.Unlock()
	if !pinnedByWatcher {
		t.Fatal("scoped rev retired while a watcher still records the target")
	}
	if retainedAfterUnwatch {
		t.Fatal("scoped rev retained after last watcher unwatched")
	}
	// A resetting release that matched a watcher by a different
	// spelling bumps the released reservation's own target string;
	// with no watcher recording it, the entry retires at once.
	storeReserveMu.Lock()
	watchPublicationAliasesLocked([]string{publishKey}, jsA)
	rel := &storeReservation{
		done:          make(chan struct{}),
		tail:          ".",
		root:          jsB,
		storeDir:      storeB,
		jetstreamPath: jsB,
		wasReset:      true,
		resetting:     true,
	}
	storeReservations[relKey] = rel
	commitReservationReleaseLocked(relKey, []string{publishKey}, false)
	_, retainedB := storeAliasMutationRevByTarget[jsB]
	_, retainedA := storeAliasMutationRevByTarget[jsA]
	unwatchPublicationAliasesLocked([]string{publishKey})
	delete(storeReservations, relKey)
	storeReserveMu.Unlock()
	if retainedB {
		t.Fatal("scoped rev retained for bumped target no watcher records")
	}
	if retainedA {
		t.Fatal("unrelated watcher target rev entry created by release bump")
	}
}

func TestUnresolvedWatcherAdvancesUntiedRevDespiteDirectMatch(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "a")
	storeB := filepath.Join(tmp, "b")
	storeC := filepath.Join(tmp, "c")
	jsA := filepath.Join(storeA, "jetstream")
	jsB := filepath.Join(storeB, "jetstream")
	jsC := filepath.Join(storeC, "jetstream")
	for _, js := range []string{jsA, jsB, jsC} {
		if err := os.MkdirAll(js, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	matchedKey := jsA + "\x00."
	unresolvedKey := jsC + "\x00."
	relKey := jsB + "\x00."
	cleanup := func() {
		storeReserveMu.Lock()
		for _, k := range []string{matchedKey, unresolvedKey} {
			if storePublicationWatchers[k] > 0 {
				unwatchPublicationAliasesLocked([]string{k})
			}
		}
		delete(storeReservations, relKey)
		storeReserveMu.Unlock()
	}
	t.Cleanup(cleanup)
	storeReserveMu.Lock()
	watchPublicationAliasesLocked([]string{matchedKey}, jsB)
	watchPublicationAliasesLocked([]string{unresolvedKey}, "")
	rel := &storeReservation{
		done:          make(chan struct{}),
		tail:          ".",
		root:          jsB,
		storeDir:      storeB,
		jetstreamPath: jsB,
		wasReset:      true,
		resetting:     true,
	}
	storeReservations[relKey] = rel
	beforeUntied := storeAliasMutationRevUntied
	beforeScoped := aliasMutationRevForTargetLocked(jsB)
	storeReserveMu.Unlock()
	releaseReservation(relKey, rel)
	storeReserveMu.Lock()
	afterUntied := storeAliasMutationRevUntied
	afterScoped := aliasMutationRevForTargetLocked(jsB)
	epoch := storePublicationEpochs[matchedKey]
	storeReserveMu.Unlock()
	if epoch == 0 {
		t.Fatal("directly matched watcher did not advance its epoch")
	}
	if afterUntied != beforeUntied+1 {
		t.Fatalf("untied rev = %d -> %d, want +1 when an unresolved watcher coexists with a direct match", beforeUntied, afterUntied)
	}
	if afterScoped != beforeScoped+1 {
		t.Fatalf("scoped rev for released target = %d -> %d, want +1", beforeScoped, afterScoped)
	}
}

// Regression (CodeRabbit 6520792848 Major 5065861042): a candidate that
// was non-resetting at publication validation and then starts and
// completes a reset before the commit lock publishes a new identity
// under a different key/target, so neither the watched revisions nor
// the identity loop can see it. The commit must revalidate the state
// recorded at validation and retry when it differs, while an unchanged
// candidate still matches so unrelated stores do not retry.
func TestPublicationSeenCandidateStateRevalidatedAtCommit(t *testing.T) {
	// Not parallel: asserts process-wide publication watcher state.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "store-a")
	storeB := filepath.Join(tmp, "store-b")
	storeC := filepath.Join(tmp, "store-c")
	jsA := filepath.Join(storeA, "jetstream")
	jsB := filepath.Join(storeB, "jetstream")
	jsC := filepath.Join(storeC, "jetstream")
	for _, js := range []string{jsA, jsB, jsC} {
		if err := os.MkdirAll(js, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	publishKey := jsA + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, storeA)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	aliasKeys, err := publicationAliasKeys(publishKey, storeA, jsA)
	if err != nil {
		t.Fatalf("publicationAliasKeys: %v", err)
	}
	storeReserveMu.Lock()
	captured, capturedEpochs := watchPublicationAliasesLocked(aliasKeys, jsA)
	capturedAliasRev := captureAliasMutationLocked(jsA)
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		storeReserveMu.Unlock()
	}()
	mkCand := func(store, js string) (*storeReservation, string) {
		info, serr := os.Stat(js)
		if serr != nil {
			t.Fatal(serr)
		}
		cand := &storeReservation{
			done:          make(chan struct{}),
			tail:          ".",
			root:          js,
			storeDir:      store,
			jetstreamPath: js,
			info:          info,
			identity:      identityOf(info),
		}
		return cand, js + "\x00."
	}
	resB, keyB := mkCand(storeB, jsB)
	resC, keyC := mkCand(storeC, jsC)
	storeReserveMu.Lock()
	storeReservations[keyB] = resB
	storeReservations[keyC] = resC
	storeReserveMu.Unlock()
	defer func() {
		storeReserveMu.Lock()
		delete(storeReservations, keyB)
		delete(storeReservations, keyC)
		storeReserveMu.Unlock()
	}()
	valid, seen := publicationSnapshotValidWithDeadline(publishKey, storeA, jsA, aliasKeys, captured, capturedEpochs, capturedAliasRev, nil, time.Now().Add(identityProbeTimeout))
	if !valid {
		t.Fatal("snapshot invalid with only unrelated candidates present")
	}
	seenB, ok := seen[resB]
	if !ok {
		t.Fatal("non-resetting candidate B missing from seen states")
	}
	storeReserveMu.Lock()
	if !publicationSeenStateMatches(seenB, keyB, resB) {
		storeReserveMu.Unlock()
		t.Fatal("unchanged candidate B did not match its recorded state")
	}
	storeReserveMu.Unlock()
	// Simulate B starting and completing a reset between validation and
	// the commit lock: it publishes a replacement identity K.
	jsK := filepath.Join(tmp, "k", "jetstream")
	if err := os.MkdirAll(jsK, 0o755); err != nil {
		t.Fatal(err)
	}
	infoK, err := os.Stat(jsK)
	if err != nil {
		t.Fatal(err)
	}
	storeReserveMu.Lock()
	resB.wasReset = true
	resB.info = infoK
	resB.identity = identityOf(infoK)
	resB.jetstreamPath = jsK
	matchesB := publicationSeenStateMatches(seenB, keyB, resB)
	seenC := seen[resC]
	matchesC := publicationSeenStateMatches(seenC, keyC, resC)
	storeReserveMu.Unlock()
	if matchesB {
		t.Fatal("candidate B state changed across its reset publish but still matched recorded state")
	}
	if !matchesC {
		t.Fatal("unchanged candidate C stopped matching recorded state")
	}
}

// TestWasResetCandidatesProvenUnrelatedFilter covers the publication-commit
// filter (review 6521143448 Minor): a changed wasReset candidate on a
// different store is proven unrelated by bounded alias resolution, while a
// same-target candidate or a failing probe fails closed.
func TestWasResetCandidatesProvenUnrelatedFilter(t *testing.T) {
	// Not parallel: mutates process-wide probe seam.
	tmp := t.TempDir()
	pubStore := filepath.Join(tmp, "pub")
	pubJS := filepath.Join(pubStore, "jetstream")
	otherStore := filepath.Join(tmp, "other")
	otherJS := filepath.Join(otherStore, "jetstream")
	aliasStore := filepath.Join(tmp, "alias")
	aliasJS := filepath.Join(aliasStore, "jetstream")
	for _, js := range []string{pubJS, otherJS, aliasJS} {
		if err := os.MkdirAll(js, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	publishKey := pubJS + "\x00."
	pubInfo, err := statDirForIdentity(pubJS)
	if err != nil {
		t.Fatal(err)
	}
	mkSnap := func(store, js string, info os.FileInfo, wasReset bool) reservationSnapshot {
		return reservationSnapshot{
			key:           js + "\x00.",
			tail:          ".",
			wasReset:      wasReset,
			identity:      identityOf(info),
			root:          js,
			storeDir:      store,
			jetstreamPath: js,
			hasInfo:       info != nil,
			info:          info,
		}
	}
	deadline := time.Now().Add(identityProbeTimeout)
	// Distinct live store: proven unrelated.
	otherInfo, err := statDirForIdentity(otherJS)
	if err != nil {
		t.Fatal(err)
	}
	if !wasResetCandidatesProvenUnrelated([]reservationSnapshot{mkSnap(otherStore, otherJS, otherInfo, true)}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("distinct wasReset candidate not proven unrelated")
	}
	// Same logical target string: never unrelated.
	if wasResetCandidatesProvenUnrelated([]reservationSnapshot{mkSnap(pubStore, pubJS, pubInfo, true)}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("same-target candidate proven unrelated")
	}
	// Empty list is vacuously unrelated.
	if !wasResetCandidatesProvenUnrelated(nil, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("empty candidate list not vacuously unrelated")
	}
	// Inconclusive resolution fails closed: a probe error is not proof of
	// independence. Pass nil publishInfo so resolution must run the live
	// probe (the in-memory distinctness fast path needs publishInfo) and
	// stub both live-comparison seams to fail: the proof's status
	// comparison error must reject the candidate even though both
	// directories exist.
	origLive := sameLiveFilesystemTargetFn
	origStatus := sameLiveFilesystemTargetStatusFn
	var calls atomic.Int32
	sameLiveFilesystemTargetFn = func(a, b string) (bool, error) {
		calls.Add(1)
		return false, fmt.Errorf("injected identity failure")
	}
	sameLiveFilesystemTargetStatusFn = func(a, b string) (bool, bool, error) {
		calls.Add(1)
		return false, false, fmt.Errorf("injected identity failure")
	}
	t.Cleanup(func() {
		sameLiveFilesystemTargetFn = origLive
		sameLiveFilesystemTargetStatusFn = origStatus
	})
	if wasResetCandidatesProvenUnrelated([]reservationSnapshot{mkSnap(otherStore, otherJS, otherInfo, true)}, publishKey, ".", pubStore, pubJS, nil, deadline) {
		t.Fatal("candidate with failing identity probe proven unrelated (must fail closed)")
	}
	if calls.Load() == 0 {
		t.Fatal("injected identity failure was not exercised")
	}
}

// Regression (CodeRabbit 6536003015 Minor 5078450339): the
// independence proof must require both directories to exist in the
// comparison itself. If a target disappears after the preliminary
// stats, the status comparison reports bothExisted=false; treating
// that as "different" would prove independence from disappearance
// alone. The stubbed status seam simulates the disappearance: the
// preliminary stats still succeed on the real directories, but the
// comparison reports the target gone.
func TestWasResetCandidatesProvenUnrelatedRequiresBothExisted(t *testing.T) {
	// Not parallel: mutates process-wide probe seam.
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
		identity:      identityOf(otherInfo),
		root:          otherJS,
		storeDir:      otherStore,
		jetstreamPath: otherJS,
		hasInfo:       true,
		info:          otherInfo,
	}
	deadline := time.Now().Add(identityProbeTimeout)
	// Control: with the real comparison the distinct candidate is
	// proven unrelated.
	if !wasResetCandidatesProvenUnrelated([]reservationSnapshot{snap}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("distinct wasReset candidate not proven unrelated (control)")
	}
	origStatus := sameLiveFilesystemTargetStatusFn
	var calls atomic.Int32
	sameLiveFilesystemTargetStatusFn = func(a, b string) (bool, bool, error) {
		calls.Add(1)
		// Simulate a target disappearing after the preliminary
		// stats: not the same, but also not both-existing.
		return false, false, nil
	}
	t.Cleanup(func() { sameLiveFilesystemTargetStatusFn = origStatus })
	if wasResetCandidatesProvenUnrelated([]reservationSnapshot{snap}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("candidate proven unrelated although the comparison reported a missing target (must fail closed)")
	}
	if calls.Load() == 0 {
		t.Fatal("status comparison was not exercised")
	}
}

// TestWatchedTargetsTrackedPerKey (review 6522499400 additional
// comment): two watchers on one key with different logical targets
// must both stay recorded; unwatching retires every target so no
// scoped revision entry leaks for the overwritten target.
func TestWatchedTargetsTrackedPerKey(t *testing.T) {
	storeReserveMu.Lock()
	defer storeReserveMu.Unlock()
	key := filepath.Join(t.TempDir(), "jetstream") + "\x00."
	targetA := filepath.Join(t.TempDir(), "a", "jetstream")
	targetB := filepath.Join(t.TempDir(), "b", "jetstream")
	watchPublicationAliasesLocked([]string{key}, targetA)
	watchPublicationAliasesLocked([]string{key}, targetB)
	if got := storePublicationAliasesJS[key]; len(got) != 2 || got[targetA] == 0 || got[targetB] == 0 {
		t.Fatalf("watched targets = %v, want both %q and %q recorded", got, targetA, targetB)
	}
	storeAliasMutationRevByTarget[targetA] = 7
	storeAliasMutationRevByTarget[targetB] = 9
	unwatchPublicationAliasesLocked([]string{key})
	unwatchPublicationAliasesLocked([]string{key})
	if _, ok := storePublicationAliasesJS[key]; ok {
		t.Fatal("watched targets entry retained after last watcher")
	}
	if _, ok := storeAliasMutationRevByTarget[targetA]; ok {
		t.Fatal("scoped rev for overwritten target retained after last watcher")
	}
	if _, ok := storeAliasMutationRevByTarget[targetB]; ok {
		t.Fatal("scoped rev for last target retained after last watcher")
	}
}

// Regression (CodeRabbit 6525498317 Major 5069974066): Start must fail
// closed when identity lookup fails during symlink transfer or
// publication instead of skipping publication watches and conflict checks.
func TestStartPublicationFailsClosedWhenIdentityUnavailable(t *testing.T) {
	// Not parallel: swaps process-wide statDirForIdentityFn hook.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	origStat := statDirForIdentityFn
	t.Cleanup(func() {
		statDirForIdentityFn = origStat
	})

	t.Run("DirectPublicationNilInfo", func(t *testing.T) {
		var calls atomic.Int64
		var publicationHits atomic.Int64
		statDirForIdentityFn = func(p string) (os.FileInfo, error) {
			if p == storeJS && calls.Add(1) >= 5 {
				// Calls 1-4 succeed: initial key, reserveStore
				// freshRoot, reserveStore re-stat, and the final
				// key lookup before beginPublicationWatch (whose
				// failure also returns errStoreBusy, before any
				// publication watch runs). Injecting from call 5
				// (beginPublicationWatch's child stat, then the
				// commit-window stats) keeps admission and the
				// final key lookup intact so Start actually
				// reaches publication; the wrapped EMFILE
				// assertion below plus the hits check pin that path.
				publicationHits.Add(1)
				return nil, syscall.EMFILE
			}
			return statDirForIdentityGated(p)
		}
		srv, serr := Start(Config{
			StoreDir:     store,
			ReadyTimeout: time.Second,
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if srv != nil {
			_ = srv.Close()
		}
		if publicationHits.Load() == 0 {
			t.Fatal("publication identity fault never injected; Start did not reach publication")
		}
		// Call 5 is beginPublicationWatch's child stat: its
		// failure surfaces as freshJSErr and Start returns
		// the wrapped stat error at the commit-window stat
		// (not errStoreBusy, which a call-4 final-key failure
		// would return before any watch runs). Requiring the
		// wrapped EMFILE proves the fault was injected inside
		// publication, after the watch.
		if !errors.Is(serr, syscall.EMFILE) {
			t.Fatalf("Start with unavailable publication identity err = %v, want wrapped EMFILE from publication stat", serr)
		}
	})

	t.Run("SymlinkTransferLookupFailure", func(t *testing.T) {
		alias := filepath.Join(tmp, "alias")
		if err := os.Symlink(store, alias); err != nil {
			if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
				t.Skipf("symlink creation requires privilege on Windows: %v", err)
			}
			t.Skipf("symlink unavailable: %v", err)
		}
		statDirForIdentityFn = func(p string) (os.FileInfo, error) {
			if p == storeJS {
				return nil, syscall.EMFILE
			}
			return statDirForIdentityGated(p)
		}
		srv, serr := Start(Config{
			StoreDir:     alias,
			ReadyTimeout: time.Second,
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if srv != nil {
			_ = srv.Close()
		}
		if !errors.Is(serr, errStoreBusy) {
			t.Fatalf("Start with unavailable symlink-transfer identity err = %v, want errStoreBusy", serr)
		}
	})
}

// Regression (CodeRabbit 6531185770 architecture Minor): Start must
// fail closed promptly when the final publication identity stat
// stalls, instead of blocking past ReadyTimeout on a synchronous
// handle operation. The reservation is released on the error path
// (deferred release), so a retry after unblocking succeeds.
func TestStartFailsClosedWhenPublicationStatStalls(t *testing.T) {
	// Not parallel: swaps process-wide statDirForIdentityFn hook. The
	// hook gates publication-phase stats on the test's release
	// channel and signals entry; it is never swapped back while a
	// leader may read it.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	origStat := statDirForIdentityFn
	unblock := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(unblock) }) }
	entered := make(chan struct{}, 1)
	var wg sync.WaitGroup
	var mu sync.Mutex
	closed := false
	var calls atomic.Int64
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p != storeJS {
			return statDirForIdentityGated(p)
		}
		n := calls.Add(1)
		mu.Lock()
		isClosed := closed
		if !isClosed {
			wg.Add(1)
		}
		mu.Unlock()
		if isClosed {
			return statDirForIdentityGated(p)
		}
		defer wg.Done()
		// Stall only the watched publication stats: the initial key
		// discovery (call 1), reserveStore freshRoot (call 2),
		// the reserveStore re-stat (call 3), the final publication
		// key lookup in storeReservationKeyBounded (call 4), and
		// beginPublicationWatch's child stat (call 5) proceed so
		// Start reaches the commit-window stat. Call 6 is that
		// watched commit stat (the statDirForIdentityBoundedScoped
		// call in the publication attempt loop); stalling from
		// call 6 onward proves the bound on the watched stat
		// itself, not on the earlier key lookup (call 4), whose
		// probe-budget error would return errStoreBusy before any
		// watch runs.
		if n >= 6 {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-unblock
		}
		return statDirForIdentityGated(p)
	}
	t.Cleanup(func() {
		release()
		wg.Wait()
		mu.Lock()
		closed = true
		mu.Unlock()
		statDirForIdentityFn = origStat
	})
	start := time.Now()
	srv, serr := Start(Config{
		StoreDir:     store,
		ReadyTimeout: 300 * time.Millisecond,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if srv != nil {
		_ = srv.Close()
	}
	if serr == nil {
		t.Fatal("Start with stalled publication stat err = nil, want fail-closed error")
	}
	if !errors.Is(serr, errStoreBusy) && !errors.Is(serr, errIdentityProbeTimeout) && !errors.Is(serr, errIdentityProbeBusy) {
		t.Fatalf("Start with stalled publication stat err = %v, want errStoreBusy or probe budget error", serr)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Start with stalled publication stat took %v, want bounded (< 3s)", elapsed)
	}
	select {
	case <-entered:
	default:
		t.Fatal("stalled publication leader never entered the identity stat hook")
	}
	// Drain stalled leaders; the hook then passes through (closed).
	release()
	wg.Wait()
	mu.Lock()
	closed = true
	mu.Unlock()
}

// Regression (CodeRabbit 6532178308 Minor 5075333523): an unrelated
// resetting candidate whose resetRev advances during the publication
// window must not exhaust the publisher's retries. The changed
// candidate is re-proved unrelated outside the mutex and, when
// revalidated unchanged, publication proceeds; a possible alias
// keeps resetRev validation and fails closed.
func TestPublicationUnrelatedResetRevChurnDoesNotExhaustRetries(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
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
	otherKey := otherJS + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, pubStore)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	otherInfo, err := statDirForIdentity(otherJS)
	if err != nil {
		t.Fatal(err)
	}
	otherRes, releaseOther, _, err := reserveStore(otherKey, otherInfo, time.Second, otherStore)
	if err != nil {
		t.Fatalf("reserve other: %v", err)
	}
	defer releaseOther()
	pubInfo, err := statDirForIdentity(pubJS)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	snapOf := func(res *storeReservation, key, store, js string, info os.FileInfo, rev uint64) reservationSnapshot {
		return reservationSnapshot{
			res:           res,
			key:           key,
			tail:          ".",
			resetting:     true,
			resetRev:      rev,
			wasReset:      true,
			hasInfo:       info != nil,
			info:          info,
			identity:      identityOf(info),
			root:          js,
			storeDir:      store,
			jetstreamPath: js,
		}
	}
	// Unrelated candidate, resetRev advanced past the snapshot: proven.
	storeReserveMu.Lock()
	otherRes.resetting = true
	otherRes.resetRev = 5
	storeReserveMu.Unlock()
	stale := snapOf(otherRes, otherKey, otherStore, otherJS, otherInfo, 1)
	if !resettingCandidatesProvenUnrelated([]reservationSnapshot{stale}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("unrelated changed resetting candidate not proven unrelated")
	}
	// Possible alias (same logical JetStream path): resetRev validation
	// retained, never proven unrelated.
	aliasStale := snapOf(otherRes, otherKey, pubStore, pubJS, pubInfo, 1)
	if resettingCandidatesProvenUnrelated([]reservationSnapshot{aliasStale}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("possible-alias changed candidate proven unrelated (must fail closed)")
	}
	// Unchanged candidate: vacuously fine through the same helper.
	current := snapOf(otherRes, otherKey, otherStore, otherJS, otherInfo, 5)
	if !resettingCandidatesProvenUnrelated([]reservationSnapshot{current}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("unchanged resetting candidate rejected")
	}
}

// Regression (CodeRabbit 6534150863 Minor 5076934500): beginPublicationWatch
// must capture CURRENT snapshots of changed resetting candidates so
// the unrelatedness proof and its revalidation compare the same
// state. With stale snapshots the revalidation always failed and
// unrelated reset churn exhausted the four attempts.
func TestBeginPublicationWatchUnrelatedResetChurnCurrentSnapshot(t *testing.T) {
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
	otherKey := otherJS + "\x00."
	otherInfo, err := statDirForIdentity(otherJS)
	if err != nil {
		t.Fatal(err)
	}
	otherRes, releaseOther, _, err := reserveStore(otherKey, otherInfo, time.Second, otherStore)
	if err != nil {
		t.Fatalf("reserve other: %v", err)
	}
	defer releaseOther()
	storeReserveMu.Lock()
	otherRes.resetting = true
	otherRes.resetRev = 1
	otherRes.wasReset = true
	storeReserveMu.Unlock()
	origTarget := sameReservationTargetFn
	var advanced atomic.Bool
	var comparedRevs []uint64
	var comparedMu sync.Mutex
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		same, targetErr := origTarget(candidate, storeDir, callLogicalJS)
		if candidate.storeDir == otherStore && storeDir == pubStore {
			comparedMu.Lock()
			comparedRevs = append(comparedRevs, candidate.resetRev)
			comparedMu.Unlock()
			// Advance the unrelated candidate's resetRev during
			// EVERY comparison, including the proof comparison
			// itself: each new attempt's proof snapshot is stale
			// by the time revalidation runs, so beginPublicationWatch
			// must accept the proven candidate against its current
			// snapshot instead of exhausting its four attempts.
			// Advancing only on the first comparison (the initial
			// alias resolution, before any candidate snapshot is
			// captured) would never exercise that path.
			storeReserveMu.Lock()
			otherRes.resetRev++
			storeReserveMu.Unlock()
			advanced.Store(true)
		}
		return same, targetErr
	}
	t.Cleanup(func() { sameReservationTargetFn = origTarget })
	deadline := time.Now().Add(5 * time.Second)
	aliasKeys, _, _, _, _, _, _, werr := beginPublicationWatch(publishKey, pubStore, deadline)
	if werr != nil {
		t.Fatalf("beginPublicationWatch with unrelated reset churn err = %v, want nil", werr)
	}
	if len(aliasKeys) == 0 {
		t.Fatal("beginPublicationWatch returned no alias keys")
	}
	comparedMu.Lock()
	gotComparedRevs := append([]uint64(nil), comparedRevs...)
	comparedMu.Unlock()
	if !advanced.Load() {
		t.Fatal("test never advanced the unrelated candidate's resetRev")
	}
	// Exactly two comparisons: the initial alias resolution at the
	// snapshot revision (1), then the unrelatedness proof against the
	// current snapshot (2) — with no retry restart. A third comparison
	// would mean the proof-snapshot revalidation rejected the
	// rev-advanced candidate and restarted the publication window.
	if len(gotComparedRevs) != 2 || gotComparedRevs[0] != 1 || gotComparedRevs[1] != 2 {
		t.Fatalf("candidate comparisons used reset revisions %v, want initial snapshot 1 then current proof snapshot 2 (with no retry)", gotComparedRevs)
	}
	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked(aliasKeys)
	storeReserveMu.Unlock()
}

// Regression (Cubic 6535601243 P1): a proven-unrelated resetting
// candidate that moves to a different reservation key during the
// unrelatedness proof must fail revalidation and restart the
// publication window, not be silently skipped. The rev-only
// acceptance compares the proof snapshot (with the live revision
// restored) against the live reservation and requires the key to
// be unchanged; comparing the current snapshot against itself
// would accept the move.
func TestBeginPublicationWatchProvenCandidateKeyMoveFailsClosed(t *testing.T) {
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
	otherKey := otherJS + "\x00."
	movedKey := otherJS + "\x00moved"
	otherInfo, err := statDirForIdentity(otherJS)
	if err != nil {
		t.Fatal(err)
	}
	otherRes, releaseOther, _, err := reserveStore(otherKey, otherInfo, time.Second, otherStore)
	if err != nil {
		t.Fatalf("reserve other: %v", err)
	}
	// Register cleanup immediately (Cubic 6535762327 P2): every
	// failure path after the simulated key move must restore
	// otherKey and release, so global reservation/watcher state
	// cannot leak into later tests. aliasKeys is populated by
	// beginPublicationWatch below.
	var aliasKeys []string
	var cleanupOnce sync.Once
	doCleanup := func() {
		cleanupOnce.Do(func() {
			storeReserveMu.Lock()
			if len(aliasKeys) > 0 {
				unwatchPublicationAliasesLocked(aliasKeys)
			}
			// Restore the original key so releaseOther, which
			// releases under otherKey, finds and removes the
			// reservation even when the entry moved to movedKey.
			if storeReservations[movedKey] == otherRes {
				delete(storeReservations, movedKey)
				storeReservations[otherKey] = otherRes
			}
			storeReserveMu.Unlock()
			releaseOther()
		})
	}
	t.Cleanup(doCleanup)
	storeReserveMu.Lock()
	otherRes.resetting = true
	otherRes.resetRev = 1
	otherRes.wasReset = true
	storeReserveMu.Unlock()
	origTarget := sameReservationTargetFn
	var moved atomic.Bool
	var comparedRevs []uint64
	var comparedMu sync.Mutex
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		same, targetErr := origTarget(candidate, storeDir, callLogicalJS)
		if candidate.storeDir == otherStore && storeDir == pubStore {
			comparedMu.Lock()
			comparedRevs = append(comparedRevs, candidate.resetRev)
			compareCount := len(comparedRevs)
			comparedMu.Unlock()
			if compareCount == 1 {
				// First comparison (initial alias resolution):
				// advance only the revision, as in the churn
				// regression, so the proof snapshot is captured
				// at revision 2.
				storeReserveMu.Lock()
				otherRes.resetRev++
				storeReserveMu.Unlock()
			} else if compareCount == 2 && moved.CompareAndSwap(false, true) {
				// Second comparison (the unrelatedness proof
				// against the current snapshot at revision 2):
				// move the proven candidate to a different
				// reservation key and advance its revision
				// again. The revalidation must reject the key
				// change and restart the window, where the
				// candidate is resolved again under its new
				// key at revision 3.
				storeReserveMu.Lock()
				delete(storeReservations, otherKey)
				storeReservations[movedKey] = otherRes
				otherRes.resetRev++
				storeReserveMu.Unlock()
			}
		}
		return same, targetErr
	}
	t.Cleanup(func() { sameReservationTargetFn = origTarget })
	deadline := time.Now().Add(5 * time.Second)
	var werr error
	aliasKeys, _, _, _, _, _, _, werr = beginPublicationWatch(publishKey, pubStore, deadline)
	if werr != nil {
		t.Fatalf("beginPublicationWatch with key-moved proven candidate err = %v, want nil after restart", werr)
	}
	if len(aliasKeys) == 0 {
		t.Fatal("beginPublicationWatch returned no alias keys")
	}
	if !moved.Load() {
		t.Fatal("test never moved the proven candidate to a new key")
	}
	comparedMu.Lock()
	gotComparedRevs := append([]uint64(nil), comparedRevs...)
	comparedMu.Unlock()
	// Comparisons: initial resolution (1), proof at the current
	// snapshot (2), then after the restart a fresh resolution
	// under the new key at the advanced revision (3). A key-blind
	// revalidation would accept on the second comparison and stop
	// there, never restarting.
	if len(gotComparedRevs) != 3 || gotComparedRevs[0] != 1 || gotComparedRevs[1] != 2 || gotComparedRevs[2] != 3 {
		t.Fatalf("candidate comparisons used reset revisions %v, want [1 2 3] (proof, rejected revalidation, resolution after restart)", gotComparedRevs)
	}
	// Unwatch, restore otherKey, and release via the registered
	// cleanup (also covers every Fatalf path above).
	doCleanup()
}

// Regression (CodeRabbit 6534150863 Major 5076934511): every logical
// JetStream path walk on the publication path must be bounded. A
// stalled walk inside beginPublicationWatch must fail busy promptly
// instead of blocking Start past its deadline, and must leave no
// pre-watch registered.
func TestBeginPublicationWatchBoundedLogicalPathStallFailsClosed(t *testing.T) {
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	publishKey := storeJS + "\x00."
	origResolve := logicalJetstreamPathFn
	unblock := make(chan struct{})
	var once sync.Once
	releaseResolve := func() { once.Do(func() { close(unblock) }) }
	entered := make(chan struct{}, 1)
	var wg sync.WaitGroup
	var mu sync.Mutex
	closed := false
	logicalJetstreamPathFn = func(dir string) string {
		mu.Lock()
		isClosed := closed
		if !isClosed {
			wg.Add(1)
		}
		mu.Unlock()
		if isClosed {
			return origResolve(dir)
		}
		defer wg.Done()
		select {
		case entered <- struct{}{}:
		default:
		}
		<-unblock
		return origResolve(dir)
	}
	t.Cleanup(func() {
		releaseResolve()
		wg.Wait()
		mu.Lock()
		closed = true
		mu.Unlock()
		logicalJetstreamPathFn = origResolve
	})
	start := time.Now()
	_, _, _, _, _, _, _, err := beginPublicationWatch(publishKey, store, time.Now().Add(120*time.Millisecond))
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("beginPublicationWatch stalled logical path err = %v, want errStoreBusy", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("beginPublicationWatch stalled logical path took %v, want bounded (< 2s)", elapsed)
	}
	select {
	case <-entered:
	default:
		t.Fatal("stalled logical-path leader never entered the resolver hook")
	}
	releaseResolve()
	wg.Wait()
	mu.Lock()
	closed = true
	mu.Unlock()
	storeReserveMu.Lock()
	watchers := storePublicationWatchers[publishKey]
	preWatchers := 0
	if st := storePublicationWatcherInfo[publishKey]; st != nil {
		preWatchers = st.preWatchers
	}
	storeReserveMu.Unlock()
	if watchers != 0 || preWatchers != 0 {
		t.Fatalf("leaked publication watch: watchers=%d preWatchers=%d, want 0/0", watchers, preWatchers)
	}
}

// Regression (CodeRabbit 6536826968 Minor 5079133752): the final
// publication stat must not join a same-path leader started before
// the publication window, and the alias-revision re-check must
// observe the process-wide counter so a replacement published
// through an alias spelling (advancing only its own target revision
// and the global counter) invalidates the snapshot.
// Regression (CodeRabbit 6543157831 Major): a nested ClearData reset
// removes its parent directory — a concurrent publisher's JetStream
// directory — and publishes a different child beneath the recreation.
// Proving only the new child unrelated to the publisher's directory
// misses the removal, so the publisher commits a retired identity
// over the recreation. The bump now records the removal target, and
// the independence proof must clear it as well.
func TestPublicationAliasTargetsNestedResetRemovalNotUnrelated(t *testing.T) {
	// Not parallel: exercises process-wide alias-mutation state.
	tmp := t.TempDir()
	w := filepath.Join(tmp, "W")
	aJS := filepath.Join(w, "jetstream")
	if err := os.MkdirAll(aJS, 0o755); err != nil {
		t.Fatal(err)
	}
	// B resets nested on aJS: removes aJS, recreates it, and creates
	// its own jetstream child beneath the recreation.
	bJS := filepath.Join(aJS, "jetstream")
	if err := os.RemoveAll(aJS); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(bJS, 0o755); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	// The recorded bump: published child bJS, removal target aJS.
	// Against publisher aJS the removal target is string-equal, so
	// independence must fail closed (retry/busy), never proven.
	nested := []aliasMutationLogEntry{{target: bJS, removedTarget: aJS}}
	if publicationAliasTargetsProvenUnrelated(nested, aJS, deadline) {
		t.Fatal("nested reset removal proven unrelated to the removed publisher directory")
	}
	// Same bump spelled through a symlink alias of aJS: the removal
	// target resolves to the publisher's live directory, so the
	// live comparison must fail closed as well.
	aliasRoot := filepath.Join(tmp, "alias")
	if err := os.MkdirAll(aliasRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	aliasJS := filepath.Join(aliasRoot, "jetstream")
	if err := os.Symlink(aJS, aliasJS); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	aliased := []aliasMutationLogEntry{{target: bJS, removedTarget: aliasJS}}
	if publicationAliasTargetsProvenUnrelated(aliased, aJS, deadline) {
		t.Fatal("nested reset removal through an alias proven unrelated to the removed directory")
	}
	// Control: a genuinely unrelated store's reset bump (its own
	// removal target included) still proves unrelated, preserving
	// the fast path.
	otherJS := filepath.Join(tmp, "other", "jetstream")
	if err := os.MkdirAll(otherJS, 0o755); err != nil {
		t.Fatal(err)
	}
	control := []aliasMutationLogEntry{{target: otherJS, removedTarget: otherJS}}
	if !publicationAliasTargetsProvenUnrelated(control, aJS, deadline) {
		t.Fatal("unrelated reset bump not proven unrelated; fast path broken")
	}
	// End-to-end through the global-revision proof: capture, bump
	// with the removal target via the production helper, and require
	// the proof to fail closed.
	storeReserveMu.Lock()
	capture := captureAliasMutationLocked(aJS)
	bumpAliasMutationRevForTargetWithRemovedLocked(bJS, aJS)
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, aJS, deadline); ok {
		t.Fatal("global proof accepted a nested reset that removed the publisher directory")
	}
}

func TestPublicationStatScopeAndGlobalAliasRevRevalidation(t *testing.T) {
	// Not parallel: swaps process-wide stat hook and counters.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o755); err != nil {
		t.Fatal(err)
	}
	publishKey := storeJS + "\x00."
	// Global counter (review 6537590947 Major 5079781142, Cubic
	// 6537013491 P2): a bump scoped to a different live directory is
	// proven unrelated, so the scoped check and the global proof both
	// pass; a bump scoped to publishJS itself fails both; an untied
	// bump fails the proof conservatively; and a bump scoped to a
	// symlink alias of the same live directory fails the proof via
	// the live identity comparison.
	otherJS := filepath.Join(tmp, "other", "jetstream")
	if err := os.MkdirAll(otherJS, 0o755); err != nil {
		t.Fatal(err)
	}
	aliasRoot := filepath.Join(tmp, "alias-store")
	if err := os.MkdirAll(aliasRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	aliasJS := filepath.Join(aliasRoot, "jetstream")
	if err := os.Symlink(storeJS, aliasJS); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	proofDeadline := time.Now().Add(5 * time.Second)
	storeReserveMu.Lock()
	capture := captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(otherJS)
	otherUnchanged := publicationAliasRevUnchangedLocked(capture, storeJS)
	storeReserveMu.Unlock()
	if !otherUnchanged {
		t.Fatal("publication alias rev changed after bump scoped to a different target")
	}
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); !ok {
		t.Fatal("global advance from a different live directory not proven unrelated")
	}
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(storeJS)
	sameUnchanged := publicationAliasRevUnchangedLocked(capture, storeJS)
	storeReserveMu.Unlock()
	if sameUnchanged {
		t.Fatal("publication alias rev still unchanged after bump scoped to publishJS itself")
	}
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); ok {
		t.Fatal("global advance scoped to publishJS itself proven unrelated")
	}
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked("")
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); ok {
		t.Fatal("untied bump proven unrelated; proof must fail closed")
	}
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(aliasJS)
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); ok {
		t.Fatal("global advance from a symlink alias of the same live directory proven unrelated")
	}
	// Cubic 6537736713 P1 (fallback): when the live comparison reports
	// different only because a path is missing, only a confirmed
	// os.ErrNotExist from the bounded stat proves the bumped target
	// gone. Any other stat outcome (error or a still-existing
	// directory) must fail closed.
	goneJS := filepath.Join(tmp, "gone", "jetstream")
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(goneJS)
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); !ok {
		t.Fatal("global advance from a confirmed-absent target not proven unrelated")
	}
	origStat2 := statDirForIdentityFn
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p == goneJS {
			return nil, errors.New("simulated stat failure")
		}
		return origStat2(p)
	}
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(goneJS)
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); ok {
		t.Fatal("global advance with failing fallback stat proven unrelated; proof must fail closed")
	}
	statDirForIdentityFn = origStat2
	// Cubic 6537736713 P1 (atomicity): the proven global revision must
	// be revalidated under the commit lock. A bump after the proof —
	// here scoped to a symlink alias of the same live directory,
	// which the scoped publishJS check cannot see — advances the
	// counter past the proven revision and must fail the recheck.
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(otherJS)
	storeReserveMu.Unlock()
	ok, provenRev := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline)
	if !ok {
		t.Fatal("global advance from a different live directory not proven unrelated")
	}
	storeReserveMu.Lock()
	throughOK := publicationGlobalRevProvenThroughLocked(provenRev)
	storeReserveMu.Unlock()
	if !throughOK {
		t.Fatal("proven global revision rejected before any post-proof bump")
	}
	storeReserveMu.Lock()
	bumpAliasMutationRevForTargetLocked(aliasJS)
	throughAfter := publicationGlobalRevProvenThroughLocked(provenRev)
	storeReserveMu.Unlock()
	if throughAfter {
		t.Fatal("post-proof alias bump accepted against proven global revision")
	}
	// CodeRabbit 6538260095 Minor 5080366567 (pruning): entries a live
	// capture still needs must survive pruning, and the tail must stay
	// exact after the log base advances. A capture at the oldest
	// revision retains its whole tail; once no capture remains, the
	// next prune drops the log and advances the base.
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	// Register the capture as a watched-key retention holder, as
	// beginPublicationWatch does via recordPublicationAliasRevLocked,
	// so pruning must retain its tail.
	watchPublicationAliasesLocked([]string{publishKey}, storeJS)
	recordPublicationAliasRevLocked([]string{publishKey}, capture)
	bumpAliasMutationRevForTargetLocked(otherJS)
	pruneAliasMutationLogLocked()
	_, tailRetained := publicationAliasMutationLogTailLocked(capture)
	storeReserveMu.Unlock()
	if !tailRetained {
		t.Fatal("pruning dropped log entries a live capture still needs")
	}
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); !ok {
		t.Fatal("retained tail not proven unrelated after pruning")
	}
	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked([]string{publishKey})
	pruneAliasMutationLogLocked()
	storeReserveMu.Unlock()
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(otherJS)
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline); !ok {
		t.Fatal("tail after base advance not proven unrelated")
	}
	// CodeRabbit 6538260095 Minor 5080366570 (pre-watch retention): a
	// pre-watch capture's entries survive pruning until the window
	// ends, so registration-time validation can still prove them.
	storeReserveMu.Lock()
	preCapture := capturePreWatchAliasMutationLocked(storeJS)
	watchPublicationPreWatchLocked(publishKey, storeJS, preCapture)
	bumpAliasMutationRevForTargetLocked(otherJS)
	pruneAliasMutationLogLocked()
	_, preTailOK := publicationAliasMutationLogTailLocked(preCapture)
	storeReserveMu.Unlock()
	if !preTailOK {
		t.Fatal("pruning dropped entries a pre-watch capture still needs")
	}
	if ok, _ := publicationGlobalRevProvenUnrelated(preCapture, storeJS, proofDeadline); !ok {
		t.Fatal("pre-watch tail not proven unrelated after retention")
	}
	storeReserveMu.Lock()
	unwatchPublicationPreWatchLocked(publishKey, preCapture)
	storeReserveMu.Unlock()
	// CodeRabbit 6538260095 Minor 5080366586 (incremental proof): a
	// bump after an earlier proof is accepted by proving only the
	// newer entries; a newer bump scoped to an alias of the same live
	// directory fails the incremental proof.
	storeReserveMu.Lock()
	capture = captureAliasMutationLocked(storeJS)
	bumpAliasMutationRevForTargetLocked(otherJS)
	storeReserveMu.Unlock()
	ok, provenRev = publicationGlobalRevProvenUnrelated(capture, storeJS, proofDeadline)
	if !ok {
		t.Fatal("initial proof failed")
	}
	storeReserveMu.Lock()
	bumpAliasMutationRevForTargetLocked(otherJS)
	storeReserveMu.Unlock()
	ok, provenRev = publicationGlobalRevProvenUnrelatedSince(capture, provenRev, storeJS, proofDeadline)
	if !ok {
		t.Fatal("incremental proof rejected an unrelated newer bump")
	}
	storeReserveMu.Lock()
	bumpAliasMutationRevForTargetLocked(aliasJS)
	storeReserveMu.Unlock()
	if ok, _ := publicationGlobalRevProvenUnrelatedSince(capture, provenRev, storeJS, proofDeadline); ok {
		t.Fatal("incremental proof accepted a newer alias-of-same-directory bump")
	}
	// Scoped stat: a stalled unscoped leader must not be joined.
	origStat := statDirForIdentityFn
	var calls atomic.Int64
	entered := make(chan struct{}, 4)
	unblock := make(chan struct{})
	var unblockOnce sync.Once
	releaseStat := func() { unblockOnce.Do(func() { close(unblock) }) }
	var wg sync.WaitGroup
	var mu sync.Mutex
	closed := false
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p != storeJS {
			return statDirForIdentityGated(p)
		}
		n := calls.Add(1)
		mu.Lock()
		isClosed := closed
		if !isClosed {
			wg.Add(1)
		}
		mu.Unlock()
		if isClosed {
			return statDirForIdentityGated(p)
		}
		defer wg.Done()
		select {
		case entered <- struct{}{}:
		default:
		}
		if n == 1 {
			<-unblock
		}
		return statDirForIdentityGated(p)
	}
	t.Cleanup(func() {
		releaseStat()
		wg.Wait()
		mu.Lock()
		closed = true
		mu.Unlock()
		statDirForIdentityFn = origStat
	})
	leaderDone := make(chan error, 1)
	go func() {
		_, lerr := statDirForIdentityBounded(storeJS, time.Now().Add(5*time.Second))
		leaderDone <- lerr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("stale stat leader never entered the identity stat hook")
	}
	// The watch-window stat is scoped and must start fresh.
	watchDone := make(chan error, 1)
	go func() {
		_, _, _, _, _, _, _, werr := beginPublicationWatch(publishKey, store, time.Now().Add(5*time.Second))
		if werr == nil {
			storeReserveMu.Lock()
			unwatchPublicationAliasesLocked([]string{publishKey})
			storeReserveMu.Unlock()
		}
		watchDone <- werr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("scoped publication stat joined the stale leader instead of starting fresh")
	}
	releaseStat()
	select {
	case werr := <-watchDone:
		if werr != nil {
			t.Fatalf("beginPublicationWatch err = %v, want nil", werr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("beginPublicationWatch never returned")
	}
	select {
	case <-leaderDone:
	case <-time.After(2 * time.Second):
		t.Fatal("stale leader never returned")
	}
	if got := calls.Load(); got < 2 {
		t.Fatalf("identity stat executions = %d, want at least 2 (leader + scoped)", got)
	}
}

// Regression (CodeRabbit 6536826968 Minor 5079133756): a resetting
// candidate that finishes its reset during the unlocked proof in
// the resetting-proof rescan must still pass the wasReset
// seen-state check. Absence from seenCandidates (never validated
// as non-resetting) forces a retry instead of publishing over it.
func TestPublicationResettingRescanRequiresWasResetSeenState(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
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
	otherKey := otherJS + "\x00."
	_, releasePub, _, err := reserveStore(publishKey, nil, time.Second, pubStore)
	if err != nil {
		t.Fatalf("reserve publisher: %v", err)
	}
	defer releasePub()
	otherInfo, err := statDirForIdentity(otherJS)
	if err != nil {
		t.Fatal(err)
	}
	otherRes, releaseOther, _, err := reserveStore(otherKey, otherInfo, time.Second, otherStore)
	if err != nil {
		t.Fatalf("reserve other: %v", err)
	}
	defer releaseOther()
	pubInfo, err := statDirForIdentity(pubJS)
	if err != nil {
		t.Fatal(err)
	}
	// Candidate starts resetting (probed, absent from seen which
	// only records non-resetting candidates), then finishes its
	// reset during the proof window: resetting=false, wasReset=true.
	storeReserveMu.Lock()
	otherRes.resetting = true
	otherRes.resetRev = 1
	otherRes.wasReset = true
	seen := map[*storeReservation]publicationSeenState{}
	probedReset := map[*storeReservation]targetProbeState{
		otherRes: {
			tail: ".", resetting: true, resetRev: 1, gen: otherRes.gen,
			root: otherJS, storeDir: otherStore, jetstreamPath: otherJS,
			hasInfo: true, callLogicalJS: pubJS,
		},
	}
	otherRes.resetting = false
	storeReserveMu.Unlock()
	deadline := time.Now().Add(2 * time.Second)
	_ = pubInfo
	_ = deadline
	// The production rescan gate itself: a finished-reset candidate
	// absent from seenCandidates must fail closed.
	storeReserveMu.Lock()
	rescanPasses := publicationResettingRescanPassesLocked(otherRes, otherKey, probedReset, seen, pubJS)
	// A candidate still resetting and matching its probed snapshot passes.
	otherRes.resetting = true
	resettingPasses := publicationResettingRescanPassesLocked(otherRes, otherKey, probedReset, seen, pubJS)
	otherRes.resetting = false
	// With the seen state recorded, the finished-reset candidate passes.
	seen[otherRes] = publicationSeenState{
		key: otherKey, tail: otherRes.tail, resetting: false, wasReset: true,
		identity: otherRes.identity, root: otherRes.root, storeDir: otherRes.storeDir,
		jetstreamPath: otherRes.jetstreamPath, hasInfo: otherRes.info != nil, info: otherRes.info,
	}
	seenPasses := publicationResettingRescanPassesLocked(otherRes, otherKey, probedReset, seen, pubJS)
	// A candidate probed resetting that left that state as neither
	// resetting nor wasReset fails closed.
	otherRes.wasReset = false
	probedLeftPasses := publicationResettingRescanPassesLocked(otherRes, otherKey, probedReset, seen, pubJS)
	otherRes.wasReset = true
	storeReserveMu.Unlock()
	if rescanPasses {
		t.Fatal("production rescan gate passed for wasReset candidate absent from seenCandidates")
	}
	if !resettingPasses {
		t.Fatal("production rescan gate rejected a resetting candidate matching its probed snapshot")
	}
	if !seenPasses {
		t.Fatal("production rescan gate rejected a finished-reset candidate matching its seen state")
	}
	if probedLeftPasses {
		t.Fatal("production rescan gate passed for a probed-reset candidate that left resetting state")
	}
	if !resettingCandidatesProvenUnrelated([]reservationSnapshot{{
		res: otherRes, gen: otherRes.gen, key: otherKey, tail: ".", resetting: true, resetRev: 1,
		wasReset: true, hasInfo: true, info: otherInfo, identity: identityOf(otherInfo),
		root: otherJS, storeDir: otherStore, jetstreamPath: otherJS,
	}}, publishKey, ".", pubStore, pubJS, pubInfo, deadline) {
		t.Fatal("unrelated finished candidate not proven unrelated by snapshot helper")
	}
}

func TestPublicationAliasTargetsFallbackStatIsScoped(t *testing.T) {
	// Not parallel: swaps process-wide stat hook.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pubJS := filepath.Join(tmp, "pub", "jetstream")
	if err := os.MkdirAll(pubJS, 0o755); err != nil {
		t.Fatal(err)
	}
	targetJS := filepath.Join(tmp, "recreated", "jetstream")

	leaderEntered := make(chan struct{})
	releaseLeader := make(chan struct{})
	var calls atomic.Int64
	origStat := statDirForIdentityFn
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p == targetJS {
			if calls.Add(1) == 1 {
				close(leaderEntered)
				<-releaseLeader
				return nil, os.ErrNotExist
			}
			// Simulate target recreated as a live directory before the proof fallback runs.
			if mkErr := os.MkdirAll(targetJS, 0o755); mkErr != nil {
				return nil, mkErr
			}
		}
		return origStat(p)
	}
	var leaderWG sync.WaitGroup
	t.Cleanup(func() {
		select {
		case <-releaseLeader:
		default:
			close(releaseLeader)
		}
		leaderWG.Wait()
		statDirForIdentityFn = origStat
	})

	leaderWG.Go(func() {
		_, _ = statDirForIdentityBounded(targetJS, time.Now().Add(2*time.Second))
	})
	<-leaderEntered

	if ok := publicationAliasTargetsProvenUnrelated([]aliasMutationLogEntry{{target: targetJS}}, pubJS, time.Now().Add(2*time.Second)); ok {
		t.Fatal("publicationAliasTargetsProvenUnrelated joined stale unscoped os.ErrNotExist stat and accepted recreated target")
	}
	if got := calls.Load(); got < 2 {
		t.Fatalf("stat calls for %q = %d, want >= 2 (proof fallback must not coalesce with older unscoped leader)", targetJS, got)
	}
}

func TestBeginPublicationWatchScopesLogicalPathProbe(t *testing.T) {
	// Not parallel: swaps process-wide logicalJetstreamPathFn hook.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(tmp, "store")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	staleJS := filepath.Join(tmp, "stale", "jetstream")
	freshJS := filepath.Join(tmp, "fresh", "jetstream")

	leaderEntered := make(chan struct{})
	releaseLeader := make(chan struct{})
	var calls atomic.Int64
	origLogical := logicalJetstreamPathFn
	logicalJetstreamPathFn = func(p string) string {
		if p == store {
			if calls.Add(1) == 1 {
				close(leaderEntered)
				<-releaseLeader
				return staleJS
			}
			return freshJS
		}
		return origLogical(p)
	}
	var leaderWG sync.WaitGroup
	t.Cleanup(func() {
		select {
		case <-releaseLeader:
		default:
			close(releaseLeader)
		}
		leaderWG.Wait()
		logicalJetstreamPathFn = origLogical
	})

	leaderWG.Go(func() {
		_, _ = logicalJetstreamPathBounded(store, time.Now().Add(2*time.Second))
	})
	<-leaderEntered

	aliasKeys, gotJS, _, _, _, _, _, watchErr := beginPublicationWatch(filepath.Join(store, "jetstream")+"\x00.", store, time.Now().Add(2*time.Second))
	if watchErr != nil {
		t.Fatalf("beginPublicationWatch: %v", watchErr)
	}
	storeReserveMu.Lock()
	unwatchPublicationAliasesLocked(aliasKeys)
	storeReserveMu.Unlock()
	if gotJS != freshJS {
		t.Fatalf("beginPublicationWatch logical path = %q, want fresh %q (not stale %q)", gotJS, freshJS, staleJS)
	}
}

func TestPublicationAliasTargetsRejectsAncestorRemovedTarget(t *testing.T) {
	t.Parallel()

	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(tmp, "data")
	otherChildJS := filepath.Join(dataDir, "jetstream")
	nestedJS := filepath.Join(dataDir, "nested", "jetstream")
	siblingJS := filepath.Join(tmp, "data-other", "jetstream")
	for _, p := range []string{otherChildJS, nestedJS, siblingJS} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)

	// Recursive removal of /data also removes /data/nested/jetstream even though
	// /data != /data/nested/jetstream and /data/jetstream is a different dir.
	if publicationAliasTargetsProvenUnrelated([]aliasMutationLogEntry{{target: otherChildJS, removedTarget: dataDir}}, nestedJS, deadline) {
		t.Fatal("proof accepted removedTarget that is an ancestor of publishJS")
	}
	// Segment boundary check: /data must not match /data-other/jetstream.
	if !publicationAliasTargetsProvenUnrelated([]aliasMutationLogEntry{{target: otherChildJS, removedTarget: dataDir}}, siblingJS, deadline) {
		t.Fatal("proof rejected unrelated sibling directory sharing string prefix")
	}
	// Final symlink pointing at ancestor: os.RemoveAll unlinks only the symlink.
	ancLink := filepath.Join(tmp, "anc-link")
	if err := os.Symlink(dataDir, ancLink); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if !publicationAliasTargetsProvenUnrelated([]aliasMutationLogEntry{{target: otherChildJS, removedTarget: ancLink}}, nestedJS, deadline) {
		t.Fatal("proof rejected final symlink unlinked without removing ancestor target")
	}
	// Exact-match parity: equal non-absolute removedTarget and publishJS must still fail closed.
	if publicationAliasTargetsProvenUnrelated([]aliasMutationLogEntry{{target: otherChildJS, removedTarget: "rel/data/jetstream"}}, "rel/data/jetstream", deadline) {
		t.Fatal("proof accepted exact-match non-absolute removedTarget equal to publishJS")
	}
}

func TestPublicationSnapshotValidChecksPreProbeResettingCandidate(t *testing.T) {
	// Not parallel: swaps process-wide sameReservationTargetFn hook and global storeReservations.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pubStore := filepath.Join(tmp, "pub-store")
	pubJS := filepath.Join(pubStore, "jetstream")
	candStore := filepath.Join(tmp, "cand-store")
	candJS := filepath.Join(candStore, "jetstream")
	aliasRoot := filepath.Join(tmp, "alias-store")
	for _, p := range []string{pubJS, candJS, aliasRoot} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	aliasJS := filepath.Join(aliasRoot, "jetstream")
	if err := os.Symlink(pubJS, aliasJS); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	pubKey, _ := storeReservationKey(pubStore)
	candKey, _ := storeReservationKey(candStore)
	deadline := time.Now().Add(2 * time.Second)

	var candRes *storeReservation
	storeReserveMu.Lock()
	candRes = &storeReservation{
		done:          make(chan struct{}),
		gen:           nextReservationGenLocked(),
		tail:          ".",
		resetting:     true,
		wasReset:      true,
		resetRev:      1,
		root:          candJS,
		storeDir:      candStore,
		jetstreamPath: candJS,
	}
	storeReservations[candKey] = candRes
	storeReserveMu.Unlock()
	aliasKeys, watchJS, revs, epochs, capture, freshInfo, _, err := beginPublicationWatch(pubKey, pubStore, deadline)
	if err != nil {
		storeReserveMu.Lock()
		delete(storeReservations, candKey)
		storeReserveMu.Unlock()
		t.Fatalf("beginPublicationWatch: %v", err)
	}
	t.Cleanup(func() {
		storeReserveMu.Lock()
		unwatchPublicationAliasesLocked(aliasKeys)
		delete(storeReservations, candKey)
		storeReserveMu.Unlock()
	})

	origTarget := sameReservationTargetFn
	var mutated atomic.Bool
	candGen := candRes.gen
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		if candidate.gen == candGen && mutated.CompareAndSwap(false, true) {
			storeReserveMu.Lock()
			candRes.resetRev++
			// Use a distinct symlink alias of pubJS so the string-equality
			// check on c.jetstreamPath == publishJS cannot mask loss of the
			// preProbeCandidates changed-resetting check.
			candRes.jetstreamPath = aliasJS
			storeReserveMu.Unlock()
		}
		return origTarget(candidate, storeDir, callLogicalJS)
	}
	t.Cleanup(func() { sameReservationTargetFn = origTarget })

	valid, _ := publicationSnapshotValidWithDeadline(pubKey, pubStore, watchJS, aliasKeys, revs, epochs, capture, freshInfo, deadline)
	if !mutated.Load() {
		t.Fatal("test hook did not fire during resolvePublicationAliasKeys")
	}
	if valid {
		t.Fatal("publicationSnapshotValidWithDeadline accepted snapshot after resetting candidate advanced resetRev and retargeted to publishJS mid-probe")
	}
}
