package nats

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// parallelNonContentionTimeout gives non-contention reserveStore calls in
// parallel tests enough budget to absorb cross-test admission retries and
// bounded identity probes under -race without flaking on unrelated churn.
const parallelNonContentionTimeout = 5 * time.Second

// reserveStoreUnblocked acquires a reservation that must not contend with any
// existing owner. It must be called on the test goroutine: on unexpected
// wait-boundary entry, the probe fails the test immediately via t.Fatalf
// (reserveStore invokes listeners with no locks held, and runtime.Goexit
// unwinds deferred unnotify and owner releases cleanly) instead of stalling
// for parallelNonContentionTimeout.
func reserveStoreUnblocked(t *testing.T, dir string, info os.FileInfo, storeDir string) (*storeReservation, func(), string, error) {
	t.Helper()
	unnotify := reserveWaitNotify(dir, func() {
		t.Helper()
		t.Fatalf("unexpectedly entered reservation wait boundary for %q", dir)
	})
	defer unnotify()
	return reserveStore(dir, info, parallelNonContentionTimeout, storeDir)
}

func TestStoreReservationKeyUsesDirectoryIdentity(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	child := filepath.Join(base, "jetstream")
	if err := os.Mkdir(child, 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(base, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	keyA, infoA := storeReservationKey(base)
	keyB, infoB := storeReservationKey(alias)
	if keyA == keyB || infoA == nil || infoB == nil || !os.SameFile(infoA, infoB) {
		t.Fatalf("expected distinct spellings with same filesystem identity: (%q,%v) (%q,%v)", keyA, infoA, keyB, infoB)
	}
	_, release, _, err := reserveStoreUnblocked(t, keyA, infoA, keyA)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, _, _, err := reserveStore(keyB, infoB, 10*time.Millisecond, keyB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("aliased reservation error = %v, want errStoreBusy", err)
	}
}

// A reservation held on a store directory that is later removed and
// recreated must not block a new start on the recreated directory: the
// key is path-based and survives the reset, but the inode changes.
func TestStaleReservationDoesNotBlockRecreatedDirectory(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	_, release, _, err := reserveStoreUnblocked(t, key, info, key)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	// Explicit reset: rename the old directory aside so its inode remains
	// allocated while the recreated store receives a distinct inode.
	retired := filepath.Join(base, "retired")
	if err := os.Rename(store, retired); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(retired) })
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	newKey, newInfo := storeReservationKey(store)
	if newKey == key && os.SameFile(info, newInfo) {
		t.Fatalf("recreated store unexpectedly kept the same identity; test would not exercise the reset")
	}
	if _, releaseNew, _, err := reserveStoreUnblocked(t, newKey, newInfo, newKey); err != nil {
		t.Fatalf("new start blocked by stale reservation on old inode: %v", err)
	} else {
		defer releaseNew()
	}
	release()
}

// An alias to the same backing directory must still contend with its reservation.
func TestReservationAliasStillContends(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(store, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	keyA, infoA := storeReservationKey(store)
	_, release, _, err := reserveStoreUnblocked(t, keyA, infoA, keyA)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	keyB, infoB := storeReservationKey(alias)
	if keyA == keyB && os.SameFile(infoA, infoB) {
		t.Fatalf("expected distinct key spellings for alias, got same key %q", keyA)
	}
	if _, _, _, err := reserveStore(keyB, infoB, 10*time.Millisecond, keyB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("aliased reservation error = %v, want errStoreBusy", err)
	}
}

// A reservation acquired without a resolvable identity must still block the
// same key so a live reservation cannot be bypassed by a Stat failure.
func TestReservationNilInfoBlocksSameKey(t *testing.T) {
	t.Parallel()

	_, release, _, err := reserveStoreUnblocked(t, "ns-nil-info-reservation", nil, "ns-nil-info-reservation")
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	if _, _, _, err := reserveStore("ns-nil-info-reservation", nil, 10*time.Millisecond, "ns-nil-info-reservation"); !errors.Is(err, errStoreBusy) {
		t.Fatalf("nil-info reservation error = %v, want errStoreBusy", err)
	}
}

// A non-nil FileInfo whose identity cannot be resolved (unsupported platform)
// must fall back to the exact key so it cannot bypass a live reservation.
func TestUnresolvableIdentityStillBlocks(t *testing.T) {
	t.Parallel()

	// Reserve a key with nil info, then a second start supplying info that
	// resolves to the zero identity on this platform must contend, not bypass.
	_, release, _, err := reserveStoreUnblocked(t, "ns-unresolvable", nil, "ns-unresolvable")
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	if _, _, _, err := reserveStore("ns-unresolvable", nil, 10*time.Millisecond, "ns-unresolvable"); !errors.Is(err, errStoreBusy) {
		t.Fatalf("nil-info reservation error = %v, want errStoreBusy", err)
	}
	// An unrelated store must remain free.
	other := t.TempDir()
	if err := os.MkdirAll(filepath.Join(other, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	k, i := storeReservationKey(other)
	if _, release, _, err := reserveStoreUnblocked(t, k, i, k); err != nil {
		t.Fatalf("unrelated store blocked: %v", err)
	} else {
		defer release()
	}
}

// After waiting behind a releasing reservation, the new owner re-stats and
// records the identity current at grant time instead of the pre-wait one.
// While waiting for a reservation, the store directory may be created,
// changing the key (ancestor child -> new child); the caller must re-acquire
// under the current key rather than the stale ancestor key.
func TestRecomputeKeyAfterWaitOnCreation(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "missing", "nats")
	if err := os.MkdirAll(filepath.Dir(store), 0o700); err != nil {
		t.Fatal(err)
	}
	ancestorKey, ancestorInfo := storeReservationKey(store)
	_, release1, _, err := reserveStoreUnblocked(t, ancestorKey, ancestorInfo, store)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	type result struct {
		res *storeReservation
		rel func()
		key string
		err error
	}
	done := make(chan result, 1)
	waiting := make(chan struct{}, 1)
	unnotify := reserveWaitNotify(ancestorKey, func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	})
	defer unnotify()
	go func() {
		res, rel, grantedKey, rerr := reserveStore(ancestorKey, ancestorInfo, parallelNonContentionTimeout, store)
		done <- result{res: res, rel: rel, key: grantedKey, err: rerr}
	}()
	// Confirm the second caller is blocked on the first owner's reservation
	// before creating the store and releasing.
	select {
	case got := <-done:
		if got.rel != nil {
			got.rel()
		}
		release1()
		t.Fatalf("expected second reserveStore to block on %q, got key=%q err=%v", ancestorKey, got.key, got.err)
	case <-waiting:
	}
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		release1()
		t.Fatal(err)
	}
	expectedKey, _ := storeReservationKey(store)
	if expectedKey == ancestorKey {
		release1()
		t.Fatalf("expected created store key to differ from ancestor key %q", ancestorKey)
	}
	release1()
	got := <-done
	if got.err != nil {
		t.Fatalf("re-reserve after wait: %v", got.err)
	}
	defer got.rel()
	if got.key != expectedKey {
		t.Fatalf("granted key = %q, want recomputed key %q", got.key, expectedKey)
	}
	storeReserveMu.Lock()
	recorded := storeReservations[expectedKey]
	storeReserveMu.Unlock()
	if recorded != got.res {
		t.Fatalf("expected reservation %p under recomputed key %q, got %p", got.res, expectedKey, recorded)
	}
}

func TestRefreshIdentityAfterWait(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	k, i := storeReservationKey(store)
	_, release1, _, err := reserveStoreUnblocked(t, k, i, store)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	// While the first owner holds the reservation, rename the directory aside
	// (keeping the old inode allocated) and recreate it so the waiting caller
	// must re-stat the filesystem path and record the new identity.
	retired := filepath.Join(base, "retired")
	t.Cleanup(func() { _ = os.RemoveAll(retired) })
	waiting := make(chan struct{}, 1)
	unnotify := reserveWaitNotify(k, func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	})
	defer unnotify()
	stop := make(chan struct{})
	workerDone := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		release1()
		<-workerDone
	})
	go func() {
		defer close(workerDone)
		select {
		case <-waiting:
		case <-stop:
			return
		}
		_ = os.Rename(store, retired)
		_ = os.MkdirAll(filepath.Join(store, "jetstream"), 0o700)
		release1()
	}()
	_, release, _, err := reserveStore(k, i, parallelNonContentionTimeout, store)
	if err != nil {
		t.Fatalf("re-reserve after wait: %v", err)
	}
	defer release()
	storeReserveMu.Lock()
	got := storeReservations[k]
	if got == nil {
		// The key may have been recomputed under the refreshed directory.
		for _, v := range storeReservations {
			if v != nil && v.info != nil {
				got = v
				break
			}
		}
	}
	storeReserveMu.Unlock()
	if got == nil {
		t.Fatalf("reservation missing after re-reserve")
	}
	// The granted reservation must reflect the inode current after the
	// wait, not the pre-wait inode the caller passed.
	if prevID := identityOf(i); prevID != (identityKey{}) && got.identity == prevID {
		t.Fatalf("reservation identity not refreshed after inode change: still %+v", got.identity)
	}
}

// While an owner is replacing the directory (resetting), a concurrent
// start must wait for the publish of the new identity rather than overwrite
// the reservation mid-replacement.
// A resetting reservation must not block unrelated stores whose key tails
// are equal (e.g. both are ".") but which live under different roots.
func TestResettingDoesNotBlockUnrelatedStore(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	storeA := filepath.Join(base, "a")
	storeB := filepath.Join(base, "b")
	for _, store := range []string{storeA, storeB} {
		if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, kA)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer releaseA()
	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	// Unrelated store B must not be blocked by A's resetting reservation.
	kB, iB := storeReservationKey(storeB)
	_, releaseB, _, err := reserveStoreUnblocked(t, kB, iB, kB)
	if err != nil {
		t.Fatalf("unrelated store B blocked by unrelated resetting reservation: %v", err)
	}
	defer releaseB()
}

// A resetting owner is matched across key representations: once the directory
// is removed (missing-directory key), a concurrent start for the same store
// must still contend rather than acquire a second reservation.
func TestResettingMatchesAcrossKeyRepresentations(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	k, i := storeReservationKey(store)
	r, release, _, err := reserveStoreUnblocked(t, k, i, store)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	storeReserveMu.Lock()
	if existing := storeReservations[k]; existing == r {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(k, r)
	// Remove the directory so the key changes representation, then request
	// the same store: the resetting owner must still contend.
	if err := os.RemoveAll(store); err != nil {
		t.Fatal(err)
	}
	k2, _ := storeReservationKey(store)
	if _, _, _, err := reserveStore(k2, nil, 10*time.Millisecond, store); !errors.Is(err, errStoreBusy) {
		t.Fatalf("resetting owner not matched across key representations: %v", err)
	}
}

// A resetting reservation must still contend with an alias path that
// resolves to the same backing directory (identity), even though the key
// representation differs.
// Finding: during the removal window, an alias prefix to the removed store
// must compare as the same logical store even though the full path is missing.
func TestResettingAliasMissingStoreStillMatches(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	real := filepath.Join(base, "real")
	link := filepath.Join(base, "link")
	if err := os.MkdirAll(filepath.Join(real, "store", "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	store := filepath.Join(real, "store")
	k, i := storeReservationKey(store)
	r, release, _, err := reserveStoreUnblocked(t, k, i, store)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	storeReserveMu.Lock()
	if existing := storeReservations[k]; existing == r {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(k, r)
	// Remove the store: the alias path is now missing.
	if err := os.RemoveAll(store); err != nil {
		t.Fatal(err)
	}
	// A start of the alias path (missing) must contend via logical-store match.
	kAlias, _ := storeReservationKey(filepath.Join(link, "store"))
	if _, _, _, err := reserveStore(kAlias, nil, 10*time.Millisecond, filepath.Join(link, "store")); !errors.Is(err, errStoreBusy) {
		t.Fatalf("missing alias store bypassed resetting reservation: %v", err)
	}
}

// Unrelated stores sharing a parent must not be blocked by a resetting sibling.
func TestResettingDoesNotBlockSharedParentSibling(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	storeA := filepath.Join(base, "a")
	storeB := filepath.Join(base, "b")
	for _, store := range []string{storeA, storeB} {
		if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, storeA)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer releaseA()
	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	// Both stores share the same parent; B must not be blocked by A.
	kB, iB := storeReservationKey(storeB)
	_, releaseB, _, err := reserveStoreUnblocked(t, kB, iB, storeB)
	if err != nil {
		t.Fatalf("unrelated sibling blocked by resetting reservation: %v", err)
	}
	defer releaseB()
}

func TestResettingAliasStillContends(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	real := filepath.Join(base, "real")
	alias := filepath.Join(base, "alias")
	if err := os.MkdirAll(filepath.Join(real, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	k, i := storeReservationKey(real)
	r, release, _, err := reserveStoreUnblocked(t, k, i, real)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	storeReserveMu.Lock()
	if existing := storeReservations[k]; existing == r {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	// Start through the alias: same backing inode, so it must contend
	// despite the different key spelling.
	// Simulate the removal window: the backing jetstream directory is gone,
	// so the alias key resolves through an ancestor and the backing inode is
	// no longer directly observable; the resetting reservation must still
	clearResetIdentity(k, r)
	// contend via the logical-store match.
	if err := os.RemoveAll(filepath.Join(real, "jetstream")); err != nil {
		t.Fatal(err)
	}
	kAlias, _ := storeReservationKey(alias)
	if _, _, _, err := reserveStore(kAlias, nil, 10*time.Millisecond, alias); !errors.Is(err, errStoreBusy) {
		t.Fatalf("resetting alias bypassed via logical store: %v", err)
	}
}

// The reservation is re-acquired for the resolved store when resolution
// swaps the symlink, so the reservation key tracks the target NATS opens.
func TestReserveUsesResolvedStore(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	real := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(real, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	// reserveStore is keyed by the path; verify a resolved-target reservation
	// is distinct from the pre-resolution key but holds the same identity.
	preKey, preInfo := storeReservationKey(link)
	_, release, _, err := reserveStoreUnblocked(t, preKey, preInfo, link)
	if err != nil {
		t.Fatalf("pre-reserve: %v", err)
	}
	defer release()
	// After resolution the real target's jetstream is the same backing
	// identity, so the resolved reservation must contend (same inode).
	postKey, postInfo := storeReservationKey(real)
	if _, _, _, err := reserveStore(postKey, postInfo, 10*time.Millisecond, real); !errors.Is(err, errStoreBusy) {
		t.Fatalf("resolved-store reservation did not contend on shared identity: %v", err)
	}
}

func TestResettingReservationBlocksConcurrentStart(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	k, i := storeReservationKey(store)
	r, release, _, err := reserveStoreUnblocked(t, k, i, k)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	// Mark the reservation resetting: the owner is mid-ClearData.
	storeReserveMu.Lock()
	if existing := storeReservations[k]; existing == r {
		existing.resetting = true
	} else {
		storeReserveMu.Unlock()
		t.Fatal("reservation missing")
	}
	storeReserveMu.Unlock()
	// A concurrent start must contend (not steal) while the owner resets.
	if _, _, _, err := reserveStore(k, i, 10*time.Millisecond, k); !errors.Is(err, errStoreBusy) {
		t.Fatalf("resetting reservation was bypassed: %v", err)
	}
	// After the owner clears the resetting marker and publishes the new
	// identity, a concurrent start that matches that identity still
	// contends while the owner holds the single reservation for the key.
	// The takeover requires the owner's release, which is the intended
	// exclusivity: only one initialization runs the reset/store at a time.
	storeReserveMu.Lock()
	if existing := storeReservations[k]; existing == r {
		existing.resetting = false
		existing.identity = identityOf(i)
	}
	storeReserveMu.Unlock()
	if _, _, _, err := reserveStore(k, i, 10*time.Millisecond, k); !errors.Is(err, errStoreBusy) {
		t.Fatalf("second reservation should contend while the owner holds the key: %v", err)
	}
}

// During an explicit reset a concurrent start must not steal the reservation
// before the resetting owner publishes its new identity.
func TestResetExclusiveWhileReplacing(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	k, i := storeReservationKey(store)
	r, release, _, err := reserveStoreUnblocked(t, k, i, store)
	if err != nil {
		t.Fatalf("first reserve: %v", err)
	}
	defer release()
	storeReserveMu.Lock()
	if existing := storeReservations[k]; existing == r {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	// Simulate the reset: clear pre-removal identity before RemoveAll so the
	// freed inode cannot collide with unrelated parallel stores, recreate, and
	// publish the new identity in place (as Start does after the refresh block).
	clearResetIdentity(k, r)
	if err := os.RemoveAll(store); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	k2, i2 := storeReservationKey(store)
	storeReserveMu.Lock()
	if existing, ok := storeReservations[k]; ok && existing == r {
		existing.info = i2
		existing.identity = identityOf(i2)
		existing.resetting = false
	}
	storeReserveMu.Unlock()
	// While the owner still holds the key, a concurrent start contends.
	if _, _, _, err := reserveStore(k2, i2, 10*time.Millisecond, k2); !errors.Is(err, errStoreBusy) {
		t.Fatalf("concurrent start stole the reset reservation: %v", err)
	}
	release()
}

func TestStoreReservationBlocksUntilReleased(t *testing.T) {
	reservation, release, _, err := reserveStore("test-store", nil, time.Second, "test-store")
	if err != nil {
		t.Fatalf("reserveStore first: %v", err)
	}
	if reservation == nil {
		t.Fatal("first reservation is nil")
	}
	if _, _, _, err := reserveStore("test-store", nil, 10*time.Millisecond, "test-store"); !errors.Is(err, errStoreBusy) {
		t.Fatalf("second reserveStore err = %v, want errStoreBusy", err)
	}
	release()
	if _, releaseAgain, _, err := reserveStore("test-store", nil, time.Second, "test-store"); err != nil {
		t.Fatalf("reserveStore after release: %v", err)
	} else {
		releaseAgain()
	}
}

// A resetting reservation for a missing store must not block an unrelated
// caller whose jetstream resolves to the reservation's ancestor root: the
// root is an ancestor key, not the complete reset target.
func TestResettingMissingStoreDoesNotBlockAncestorJetstreamAlias(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	parent := filepath.Join(base, "p")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	storeA := filepath.Join(parent, "a")
	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, storeA)
	if err != nil {
		t.Fatalf("reserve missing store: %v", err)
	}
	defer releaseA()

	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()

	// B's jetstream is a symlink to A's ancestor root /data/p. A's reset only
	// removes /data/p/a, so B must be admitted.
	storeB := filepath.Join(base, "b")
	if err := os.MkdirAll(storeB, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(parent, filepath.Join(storeB, "jetstream")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	kB, iB := storeReservationKey(storeB)
	_, releaseB, _, err := reserveStoreUnblocked(t, kB, iB, storeB)
	if err != nil {
		t.Fatalf("ancestor jetstream alias blocked by missing-store reset: %v", err)
	}
	releaseB()
}

// While a reservation is resetting, an unexpected identity-inspection
// error (simulated here by a path whose open fails with a non-NotExist
// error: a path through a regular file yields ENOTDIR) must fail closed
// when the pair could plausibly denote the same store, and must not
// block an unrelated store that cannot denote the same target.
func TestResettingIdentityErrorFailsClosed(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	blocker := filepath.Join(tmp, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	blockedStore := filepath.Join(blocker, "store")
	liveStore := filepath.Join(tmp, "live")
	if err := os.MkdirAll(liveStore, 0o700); err != nil {
		t.Fatal(err)
	}
	candidate := &storeReservation{resetting: true, storeDir: blockedStore, root: blockedStore, tail: "."}
	// Unrelated live store under a different existing prefix: the
	// candidate's uninspectable JetStream path cannot denote it, so
	// no error propagates and the caller is not blocked.
	if same, err := sameReservationTargetE(candidate, liveStore, ""); err != nil || same {
		t.Fatalf("unrelated caller = (%v, %v), want (false, nil)", same, err)
	}
	// Same literal store path: plausibly the same target, so the
	// unexpected inspection error propagates (callers fail busy).
	// On Windows the file-prefix open reports ErrNotExist
	// (ERROR_PATH_NOT_FOUND), which is conclusive, so no error
	// propagates; the exact target match must still report same.
	if same, err := sameReservationTargetE(candidate, blockedStore, ""); err == nil && !same {
		t.Fatal("resetting candidate with uninspectable same store admitted caller, want blocked or propagated identity error")
	}
	// A resetting candidate whose ancestor identity cannot be inspected
	// (prefix is a regular file) must fail closed for a caller whose
	// missing suffix could denote the same store, instead of the
	// ancestor error being misread as proof the stores differ. On
	// Windows opening the file prefix reports ErrInvalid (conclusive),
	// so this sub-case is unix-only.
	if runtime.GOOS != "windows" {
		inconclusive := &storeReservation{resetting: true, storeDir: filepath.Join(blocker, "store"), root: filepath.Join(blocker, "store"), tail: "."}
		if _, err := sameReservationTargetE(inconclusive, filepath.Join(tmp, "store"), ""); err == nil {
			t.Fatal("resetting candidate with uninspectable ancestor admitted matching-suffix caller, want propagated identity error")
		}
	}
	// A genuinely absent resetting target is still a conclusive nonmatch
	// for an unrelated live store.
	absentCandidate := &storeReservation{resetting: true, storeDir: filepath.Join(tmp, "gone"), root: filepath.Join(tmp, "gone"), tail: "."}
	if same, err := sameReservationTargetE(absentCandidate, liveStore, ""); err != nil || same {
		t.Fatalf("absent resetting candidate = (%v, %v), want (false, nil)", same, err)
	}
}

// Publication revisions are scoped per full reservation key: churn on
// unrelated stores must not invalidate a publication snapshot, while
// churn on the same key must still be detected. Scoping by tail alone
// is not enough because every initialized store carries tail ".", so
// distinct initialized stores would still share one revision and could
// exhaust the bounded publication retries (and, for ClearData, fail
// busy after the old store was removed and recreated).
func TestReservationsRevScopedByKey(t *testing.T) {
	// Not parallel: asserts process-wide reservation revision state.
	storeReserveMu.Lock()
	publishKey := "publish-store\x00."
	basePublish := reservationsRevForKey(publishKey)
	storeReserveMu.Unlock()

	// Unrelated-store churn with the same "." tail every initialized
	// store carries: distinct roots, so distinct keys.
	otherRevs := make(map[string]uint64)
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("unrelated-%d\x00.", i)
		storeReserveMu.Lock()
		otherRevs[key] = reservationsRevForKey(key)
		storeReserveMu.Unlock()
		res, release, _, err := reserveStore(key, nil, time.Second, fmt.Sprintf("unrelated-%d", i))
		if err != nil {
			t.Fatalf("reserveStore unrelated %d: %v", i, err)
		}
		if res.tail != "." {
			t.Fatalf("unrelated reservation tail = %q, want %q", res.tail, ".")
		}
		release()
	}

	storeReserveMu.Lock()
	gotPublish := reservationsRevForKey(publishKey)
	storeReserveMu.Unlock()
	if gotPublish != basePublish {
		t.Fatalf("unrelated-store churn (same tail) bumped publish key revision %d -> %d, want unchanged", basePublish, gotPublish)
	}
	for key := range otherRevs {
		// Release retires the key's revision entry, so a key with no live
		// reservation reports 0 and holds no retained map entry.
		storeReserveMu.Lock()
		got := reservationsRevForKey(key)
		_, retained := storeReservationsRev[key]
		storeReserveMu.Unlock()
		if got != 0 || retained {
			t.Fatalf("released key %q retained revision (%d, retained=%v), want retired", key, got, retained)
		}
	}

	// Same-key churn is still detected: while the reservation is live its
	// key's revision has advanced past the pre-reserve baseline.
	_, release, _, err := reserveStore(publishKey, nil, time.Second, "publish-store")
	if err != nil {
		t.Fatalf("reserveStore publish key: %v", err)
	}
	storeReserveMu.Lock()
	gotPublish = reservationsRevForKey(publishKey)
	storeReserveMu.Unlock()
	if gotPublish <= basePublish {
		t.Fatalf("same-key churn did not bump publish key revision %d -> %d, want increase", basePublish, gotPublish)
	}
	release()
	storeReserveMu.Lock()
	_, retained := storeReservationsRev[publishKey]
	storeReserveMu.Unlock()
	if retained {
		t.Fatal("publish key revision retained after release, want retired")
	}
	// A key still watched by an in-flight publication snapshot must not
	// retire on release: deleting its entry would reset the revision to
	// zero and let a stale snapshot captured before a full
	// reserve/reset/release cycle validate again. Retirement runs when
	// the last watcher finishes. Release also advances the revision:
	// a failed reset can leave partial progress (a removed and
	// recreated store) behind before releasing, so a snapshot taken
	// before the release must not validate against the retained
	// pre-release revision.
	watchKey := "watched-store\x00."
	_, releaseW, _, err := reserveStore(watchKey, nil, time.Second, "watched-store")
	if err != nil {
		t.Fatalf("reserveStore watched key: %v", err)
	}
	storeReserveMu.Lock()
	watchRev := watchPublicationRevLocked(watchKey)
	storeReserveMu.Unlock()
	releaseW()
	storeReserveMu.Lock()
	_, retainedW := storeReservationsRev[watchKey]
	storeReserveMu.Unlock()
	if !retainedW {
		t.Fatal("watched key revision retired on release, want deferred until last watcher finishes")
	}
	storeReserveMu.Lock()
	if got := reservationsRevForKey(watchKey); got <= watchRev {
		storeReserveMu.Unlock()
		t.Fatalf("watched key revision %d after release, want greater than snapshot revision %d", got, watchRev)
	}
	unwatchPublicationRevLocked(watchKey)
	_, retainedW = storeReservationsRev[watchKey]
	storeReserveMu.Unlock()
	if retainedW {
		t.Fatal("watched key revision retained after last watcher finished, want retired")
	}
}

// End to end: a ClearData start whose publication window overlaps
// heavy unrelated-store churn must still succeed instead of failing
// busy after the old store was removed and recreated.
func TestStartClearDataSucceedsUnderUnrelatedReservationChurn(t *testing.T) {
	// Not parallel: churns the process-wide reservation map.
	dir := filepath.Join(t.TempDir(), "nats")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			key := fmt.Sprintf("churn-%d\x00.", i)
			if _, release, _, err := reserveStore(key, nil, time.Second, fmt.Sprintf("churn-%d", i)); err == nil {
				release()
			}
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	// Seed data so ClearData has something to remove.
	if err := os.MkdirAll(filepath.Join(dir, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "jetstream", "seed.txt"), []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv, err := Start(Config{StoreDir: dir, ClearData: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("Start(ClearData) under unrelated churn: %v", err)
	}
	defer func() { _ = srv.Close() }()
	if info, err := os.Stat(filepath.Join(dir, "jetstream")); err != nil || !info.IsDir() {
		t.Fatalf("jetstream dir: info=%v err=%v, want existing directory", info, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "jetstream", "seed.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("seed file after ClearData: err=%v, want not-exist (store was cleared)", err)
	}
}

// Regression (CodeRabbit 6516903756 Major 5062653373): resetting-target
// identity probes must execute outside storeReserveMu in both
// reserveStore and Start's publication commit loop so unrelated stores
// can acquire and release reservations while a resetting store stalls.
func TestResettingTargetProbeRunsOutsideReservationMutex(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe hook.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	storeR := filepath.Join(tmp, "resetting")
	storeB := filepath.Join(tmp, "store-b")
	storeC := filepath.Join(tmp, "store-c")
	for _, s := range []string{storeR, storeB, storeC} {
		if err := os.MkdirAll(filepath.Join(s, "jetstream"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	kR, iR := storeReservationKey(storeR)
	rR, releaseR, _, err := reserveStore(kR, iR, time.Second, storeR)
	if err != nil {
		t.Fatalf("reserve resetting store: %v", err)
	}
	defer releaseR()
	storeReserveMu.Lock()
	rR.resetting = true
	storeReserveMu.Unlock()
	clearResetIdentity(kR, rR)

	origResetFn := sameReservationTargetFn
	t.Cleanup(func() {
		sameReservationTargetFn = origResetFn
	})

	t.Run("reserveStore", func(t *testing.T) {
		entered := make(chan struct{})
		unblock := make(chan struct{})
		var enterOnce sync.Once
		var mu sync.Mutex
		closed := false
		var wg sync.WaitGroup
		sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
			if candidate.storeDir == storeR && storeDir == storeB {
				mu.Lock()
				if closed {
					mu.Unlock()
					return false, nil
				}
				wg.Add(1)
				mu.Unlock()
				defer wg.Done()
				enterOnce.Do(func() { close(entered) })
				<-unblock
				return false, nil
			}
			return sameReservationTargetE(candidate, storeDir, callLogicalJS)
		}
		type resOutcome struct {
			release func()
			err     error
		}
		done := make(chan resOutcome, 1)
		var doneDrained atomic.Bool
		defer func() {
			mu.Lock()
			if !closed {
				closed = true
				close(unblock)
			}
			mu.Unlock()
			wg.Wait()
			// Join the outer reserveStore on every exit (CodeRabbit
			// 6543157831 Minor): on an early Goexit the buffered
			// result was never consumed, so a granted reservation
			// stayed live in storeReservations. Drain it here and
			// release before the parent restores the probe seam.
			if !doneDrained.Load() {
				select {
				case out := <-done:
					if out.release != nil {
						out.release()
					}
				case <-time.After(2 * time.Second):
				}
			}
		}()

		kB, iB := storeReservationKey(storeB)
		go func() {
			_, rel, _, rerr := reserveStore(kB, iB, 5*time.Second, storeB)
			done <- resOutcome{release: rel, err: rerr}
			close(done)
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for reserveStore resetting probe")
		}

		kC, iC := storeReservationKey(storeC)
		_, relC, _, errC := reserveStore(kC, iC, 200*time.Millisecond, storeC)
		if errC != nil {
			t.Fatalf("unrelated reserveStore blocked while resetting probe ran: %v", errC)
		}
		relC()

		mu.Lock()
		if !closed {
			closed = true
			close(unblock)
		}
		mu.Unlock()
		select {
		case out := <-done:
			doneDrained.Store(true)
			if out.err != nil {
				t.Fatalf("reserveStore(storeB): %v", out.err)
			}
			out.release()
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for reserveStore(storeB)")
		}
		wg.Wait()
	})

	t.Run("StartPublication", func(t *testing.T) {
		entered := make(chan struct{})
		unblock := make(chan struct{})
		var enterOnce sync.Once
		var probeCount atomic.Int64
		var mu sync.Mutex
		closed := false
		var wg sync.WaitGroup
		sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
			if candidate.storeDir == storeR && storeDir == storeB {
				// Call 1: reserveStore, Call 2: beginPublicationWatch,
				// Call 3: publicationSnapshotValidWithDeadline,
				// Call 4: Start publication commit-prep reset scan.
				if probeCount.Add(1) == 4 {
					mu.Lock()
					if closed {
						mu.Unlock()
						return false, nil
					}
					wg.Add(1)
					mu.Unlock()
					defer wg.Done()
					enterOnce.Do(func() { close(entered) })
					<-unblock
				}
				return false, nil
			}
			return sameReservationTargetE(candidate, storeDir, callLogicalJS)
		}
		type startOutcome struct {
			srv *EmbeddedServer
			err error
		}
		done := make(chan startOutcome, 1)
		var doneDrained atomic.Bool
		defer func() {
			mu.Lock()
			if !closed {
				closed = true
				close(unblock)
			}
			mu.Unlock()
			wg.Wait()
			// Join the outer Start on every exit (CodeRabbit
			// 6543157831 Minor): on an early Goexit the buffered
			// result was never consumed, so a started server
			// stayed live. Drain it here and close it before the
			// parent restores the probe seam.
			if !doneDrained.Load() {
				select {
				case out := <-done:
					if out.srv != nil {
						_ = out.srv.Close()
					}
				case <-time.After(2 * time.Second):
				}
			}
		}()

		go func() {
			srv, serr := Start(Config{
				StoreDir:     storeB,
				ReadyTimeout: 5 * time.Second,
				Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			done <- startOutcome{srv: srv, err: serr}
			close(done)
		}()

		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for Start publication resetting probe (count=%d)", probeCount.Load())
		}

		kC, iC := storeReservationKey(storeC)
		_, relC, _, errC := reserveStore(kC, iC, 200*time.Millisecond, storeC)
		if errC != nil {
			t.Fatalf("unrelated reserveStore blocked while Start publication probe ran: %v", errC)
		}
		relC()

		mu.Lock()
		if !closed {
			closed = true
			close(unblock)
		}
		mu.Unlock()
		select {
		case out := <-done:
			doneDrained.Store(true)
			if out.err != nil {
				t.Fatalf("Start(storeB): %v", out.err)
			}
			if err := out.srv.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Start(storeB)")
		}
		wg.Wait()
	})
}

// Regression: a new resetting reservation inserted into storeReservations
// while reserveStore is unlocked probing an unrelated resetting store must
// not be bypassed when reserveStore reacquires storeReserveMu.
func TestReserveStoreDetectsNewResettingReservationAppearingMidProbe(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe hook.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	storeUnrelated := filepath.Join(tmp, "unrelated-resetting")
	storeTarget := filepath.Join(tmp, "target")
	for _, s := range []string{storeUnrelated, storeTarget} {
		if err := os.MkdirAll(filepath.Join(s, "jetstream"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	kU, iU := storeReservationKey(storeUnrelated)
	rU, releaseU, _, err := reserveStore(kU, iU, time.Second, storeUnrelated)
	if err != nil {
		t.Fatalf("reserve unrelated: %v", err)
	}
	defer releaseU()
	storeReserveMu.Lock()
	rU.resetting = true
	storeReserveMu.Unlock()
	clearResetIdentity(kU, rU)

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var enterOnce sync.Once
	var mu sync.Mutex
	closed := false
	var wg sync.WaitGroup
	origResetFn := sameReservationTargetFn
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		if candidate.storeDir == storeUnrelated && storeDir == storeTarget {
			mu.Lock()
			if closed {
				mu.Unlock()
				return false, nil
			}
			wg.Add(1)
			mu.Unlock()
			defer wg.Done()
			enterOnce.Do(func() { close(entered) })
			<-unblock
			return false, nil
		}
		return sameReservationTargetE(candidate, storeDir, callLogicalJS)
	}

	aliasResetKey := filepath.Join(tmp, "target-alias-key") + "\x00."
	aliasReset := &storeReservation{
		done:          make(chan struct{}),
		tail:          ".",
		resetting:     true,
		wasReset:      true,
		root:          filepath.Join(storeTarget, "jetstream"),
		storeDir:      storeTarget,
		jetstreamPath: filepath.Join(storeTarget, "jetstream"),
	}
	t.Cleanup(func() {
		mu.Lock()
		if !closed {
			closed = true
			close(unblock)
		}
		mu.Unlock()
		wg.Wait()
		sameReservationTargetFn = origResetFn
		releaseReservation(aliasResetKey, aliasReset)
	})

	kT, iT := storeReservationKey(storeTarget)
	errCh := make(chan error, 1)
	go func() {
		_, rel, _, rerr := reserveStore(kT, iT, 120*time.Millisecond, storeTarget)
		if rel != nil {
			rel()
		}
		errCh <- rerr
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for unrelated resetting probe")
	}

	// Insert a brand-new resetting reservation covering storeTarget (with
	// cleared identity and distinct map key) while reserveStore is unlocked.
	storeReserveMu.Lock()
	storeReservations[aliasResetKey] = aliasReset
	storeReserveMu.Unlock()

	mu.Lock()
	if !closed {
		closed = true
		close(unblock)
	}
	mu.Unlock()

	select {
	case rerr := <-errCh:
		if !errors.Is(rerr, errStoreBusy) {
			t.Fatalf("reserveStore bypassed mid-probe resetting reservation: err=%v, want errStoreBusy", rerr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reserveStore outcome")
	}
	wg.Wait()
}

// Regression (CodeRabbit 6517211915 Major 5062927716): the freshRoot stat
// in reserveStore runs outside storeReserveMu, so a concurrent reset that
// completes before the mutex is acquired can leave freshRoot naming a
// retired inode. reserveStore must revalidate the target-scoped revision
// across the stat and retry with a fresh stat instead of granting an
// identity-qualified reservation from the stale snapshot (which would let
// the caller delete the replacement directory another startup still uses).
func TestReserveStoreRevalidatesFreshRootAfterConcurrentReset(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	jsDir := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	key, infoJ := storeReservationKey(store)
	root, tail, _ := strings.Cut(key, "\x00")
	if tail != "." {
		t.Fatalf("tail = %q, want .", tail)
	}

	// Owner B holds a reservation for the current directory (identity J).
	resB, releaseB, _, err := reserveStore(key, infoJ, time.Second, store)
	if err != nil {
		t.Fatalf("reserve B: %v", err)
	}
	defer releaseB()

	// B completes its reset *inside* A's stat window (after A's freshRoot
	// stat of J, before A reacquires the mutex): replace the directory
	// (identity K), publish K on B's reservation, and bump the key
	// revision exactly as the publication path does. B keeps its
	// reservation during init. The replacement must happen inside the
	// window: a between-calls replacement is already visible to A's
	// fresh stat, so the identity scan alone would reject it and the
	// revision revalidation would never be exercised.
	entered := make(chan struct{})
	resume := make(chan struct{})
	var enterOnce sync.Once
	var probeMu sync.Mutex
	probeDone := false
	origStatProbe := storeReserveStatProbe
	storeReserveStatProbe = func() {
		probeMu.Lock()
		if probeDone {
			probeMu.Unlock()
			return
		}
		probeDone = true
		probeMu.Unlock()
		enterOnce.Do(func() { close(entered) })
		<-resume
	}
	type reserveOutcome struct {
		release func()
		key     string
		err     error
	}
	outcome := make(chan reserveOutcome, 1)
	var outcomeDrained atomic.Bool
	var resumeOnce sync.Once
	resumeFn := func() { resumeOnce.Do(func() { close(resume) }) }
	t.Cleanup(func() {
		// Unblock and join the paused admission before restoring
		// the seam (CodeRabbit 6541344989 Minor): probeDone is
		// already true once the hook pauses, so the old guard left
		// resume never closed and the goroutine blocked holding its
		// admission hold/capture (e.g. a Windows symlink skip).
		resumeFn()
		if !outcomeDrained.Load() {
			select {
			case drained := <-outcome:
				if drained.release != nil {
					drained.release()
				}
			case <-time.After(2 * time.Second):
			}
		}
		storeReserveStatProbe = origStatProbe
	})

	go func() {
		_, rel, grantedKey, rerr := reserveStore(key, infoJ, 150*time.Millisecond, store)
		outcome <- reserveOutcome{release: rel, key: grantedKey, err: rerr}
		close(outcome)
	}()

	// Wait until A has taken its (soon-stale) freshRoot stat of J.
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never reached the post-stat seam")
	}

	// Retain the retired directory under another name so its inode
	// cannot be reused for the replacement (which would mask the race).
	retired := filepath.Join(tmp, "retired-store")
	if err := os.Rename(store, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	infoK, err := os.Stat(jsDir)
	if err != nil {
		t.Fatal(err)
	}
	storeReserveMu.Lock()
	resB.info = infoK
	resB.identity = identityOf(infoK)
	resB.resetting = false
	bumpReservationsRevLocked(key)
	storeReserveMu.Unlock()

	resumeFn()

	// A starts with the retired identity J. The stale freshRoot (J) would
	// miss B's K in both scans and grant an identity-qualified key; the
	// revalidation must instead retry, re-stat K, and wait for B (busy
	// within A's short timeout) rather than granting.
	select {
	case out := <-outcome:
		outcomeDrained.Store(true)
		if !errors.Is(out.err, errStoreBusy) {
			if out.release != nil {
				out.release()
			}
			t.Fatalf("reserveStore with stale identity err = %v (grantedKey=%q), want errStoreBusy", out.err, out.key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never returned")
	}

	// Once B releases, a fresh reserveStore for the current directory
	// succeeds and records identity K.
	releaseB()
	resA, releaseA, _, err := reserveStore(key, infoK, time.Second, store)
	if err != nil {
		t.Fatalf("reserve A after B release: %v", err)
	}
	defer releaseA()
	if resA.identity != identityOf(infoK) {
		t.Fatalf("reservation identity = %+v, want current directory identity", resA.identity)
	}
	_ = root
}

// Regression (CodeRabbit 6517800171 Minor 5063345674 + Nitpick): the
// freshRoot revalidation in reserveStore must catch a reset that
// completes *inside* the stat window (after the stat, before the
// mutex) and is published through a different alias key K2, whose
// publication leaves dir's own revision (K1) unchanged. The test-only
// seam pauses A after its stat; B then replaces and publishes the
// directory under K2 exactly as the publication path does (revision +
// alias-mutation bump). Retaining the retired directory under another
// name prevents inode reuse from masking the race. Without the
// alias-visible counter A accepts retired identity X from its stale
// stat; with it A retries, re-stats the replacement, and waits (busy).
func TestReserveStoreRevalidatesFreshRootAcrossAliasReset(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	jsDir := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	keyK1, infoJ := storeReservationKey(store)
	rootK1, tailK1, _ := strings.Cut(keyK1, "\x00")
	if tailK1 != "." {
		t.Fatalf("tail = %q, want .", tailK1)
	}

	// Owner B holds the reservation under alias key K2 for the same
	// logical store, with identity J (the directory A will stat).
	keyK2 := filepath.Join(tmp, "alias-spelling") + "\x00."
	resB, releaseB, _, err := reserveStore(keyK2, infoJ, time.Second, store)
	if err != nil {
		t.Fatalf("reserve B (alias key): %v", err)
	}
	defer releaseB()

	entered := make(chan struct{})
	resume := make(chan struct{})
	var enterOnce sync.Once
	var probeMu sync.Mutex
	probeDone := false
	origStatProbe := storeReserveStatProbe
	storeReserveStatProbe = func() {
		probeMu.Lock()
		if probeDone {
			probeMu.Unlock()
			return
		}
		probeDone = true
		probeMu.Unlock()
		enterOnce.Do(func() { close(entered) })
		<-resume
	}
	type reserveOutcome struct {
		release func()
		key     string
		err     error
	}
	outcome := make(chan reserveOutcome, 1)
	var outcomeDrained atomic.Bool
	var resumeOnce sync.Once
	resumeFn := func() { resumeOnce.Do(func() { close(resume) }) }
	t.Cleanup(func() {
		// Unblock and join the paused admission before restoring
		// the seam (CodeRabbit 6541344989 Minor): probeDone is
		// already true once the hook pauses, so the old guard left
		// resume never closed and the goroutine blocked holding its
		// admission hold/capture (e.g. a Windows symlink skip).
		resumeFn()
		if !outcomeDrained.Load() {
			select {
			case drained := <-outcome:
				if drained.release != nil {
					drained.release()
				}
			case <-time.After(2 * time.Second):
			}
		}
		storeReserveStatProbe = origStatProbe
	})

	go func() {
		_, rel, grantedKey, rerr := reserveStore(keyK1, infoJ, 150*time.Millisecond, store)
		outcome <- reserveOutcome{release: rel, key: grantedKey, err: rerr}
		close(outcome)
	}()

	// Wait until A has taken its (soon-stale) freshRoot stat of J.
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never reached the post-stat seam")
	}

	// B completes its reset inside A's window: retain the retired
	// directory so its inode cannot be reused, recreate the store,
	// and publish the new identity under K2 only (K1's revision is
	// untouched, exactly as a publication through another spelling).
	retired := filepath.Join(tmp, "retired-store")
	if err := os.Rename(store, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	infoK, err := os.Stat(jsDir)
	if err != nil {
		t.Fatal(err)
	}
	storeReserveMu.Lock()
	resB.info = infoK
	resB.identity = identityOf(infoK)
	resB.resetting = false
	bumpReservationsRevLocked(keyK2)
	bumpAliasMutationRevForTargetLocked(logicalJetstreamPath(store))
	storeReserveMu.Unlock()
	_ = rootK1

	resumeFn()

	select {
	case out := <-outcome:
		outcomeDrained.Store(true)
		if !errors.Is(out.err, errStoreBusy) {
			if out.release != nil {
				out.release()
			}
			t.Fatalf("reserveStore across alias reset err = %v (grantedKey=%q), want errStoreBusy", out.err, out.key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never returned")
	}

	// Once B releases, a fresh reserve for the current directory
	// succeeds and records the replacement identity.
	releaseB()
	resA, releaseA, _, err := reserveStore(keyK1, infoK, time.Second, store)
	if err != nil {
		t.Fatalf("reserve A after B release: %v", err)
	}
	defer releaseA()
	if resA.identity != identityOf(infoK) {
		t.Fatalf("reservation identity = %+v, want current directory identity", resA.identity)
	}
}

// Regression (CodeRabbit 6518377231 Major 5063813278): a reset that
// fails before publication recreates the store but never publishes, so
// its release is the only trace of the replacement. If that release
// goes through an alias key K2, a reserveStore caller A that statted
// the root through K1 inside the stat window holds the retired
// identity X; K1's own revision never moves. Before the fix the
// release bumped only K2's revision, A passed revalidation, missed
// holder C (identity K differs from X), and was granted over the live
// store. The seam pauses A after its stat; B (resetting under K2)
// recreates the directory and releases without publishing; C then
// holds the replacement. A must retry with a fresh stat and wait
// (busy), never grant X.
func TestReserveStoreRevalidatesFreshRootAcrossFailedResetRelease(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	jsDir := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	keyK1, infoJ := storeReservationKey(store)
	if _, tailK1, _ := strings.Cut(keyK1, "\x00"); tailK1 != "." {
		t.Fatalf("tail = %q, want .", tailK1)
	}

	// B holds an alias-key reservation in a resetting window.
	keyK2 := filepath.Join(tmp, "alias-spelling") + "\x00."
	resB, releaseB, _, err := reserveStore(keyK2, infoJ, time.Second, store)
	if err != nil {
		t.Fatalf("reserve B (alias key): %v", err)
	}
	storeReserveMu.Lock()
	resB.resetting = true
	resB.wasReset = true
	storeReserveMu.Unlock()

	entered := make(chan struct{})
	resume := make(chan struct{})
	var enterOnce sync.Once
	var probeMu sync.Mutex
	probeDone := false
	origStatProbe := storeReserveStatProbe
	storeReserveStatProbe = func() {
		probeMu.Lock()
		if probeDone {
			probeMu.Unlock()
			return
		}
		probeDone = true
		probeMu.Unlock()
		enterOnce.Do(func() { close(entered) })
		<-resume
	}
	type reserveOutcome struct {
		release func()
		key     string
		err     error
	}
	outcome := make(chan reserveOutcome, 1)
	var outcomeDrained atomic.Bool
	var resumeOnce sync.Once
	resumeFn := func() { resumeOnce.Do(func() { close(resume) }) }
	t.Cleanup(func() {
		// Unblock and join the paused admission before restoring
		// the seam (CodeRabbit 6541344989 Minor): probeDone is
		// already true once the hook pauses, so the old guard left
		// resume never closed and the goroutine blocked holding its
		// admission hold/capture (e.g. a Windows symlink skip).
		resumeFn()
		if !outcomeDrained.Load() {
			select {
			case drained := <-outcome:
				if drained.release != nil {
					drained.release()
				}
			case <-time.After(2 * time.Second):
			}
		}
		storeReserveStatProbe = origStatProbe
	})

	go func() {
		_, rel, grantedKey, rerr := reserveStore(keyK1, infoJ, 300*time.Millisecond, store)
		outcome <- reserveOutcome{release: rel, key: grantedKey, err: rerr}
		close(outcome)
	}()

	// A has taken its (soon-stale) freshRoot stat of J.
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never reached the post-stat seam")
	}

	// B's reset fails before publication: retain the retired
	// directory so its inode cannot be reused, recreate the store,
	// and release under K2 with no publication bump.
	retired := filepath.Join(tmp, "retired-store")
	if err := os.Rename(store, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	infoK, err := os.Stat(jsDir)
	if err != nil {
		t.Fatal(err)
	}
	releaseB()

	// C now holds the replacement under the alias key K2, so no K1
	// revision bump can mask the missing alias-counter advance: A's
	// stale identity X differs from C's K, and only the counter (or
	// the fresh stat it forces) keeps A from granting over C.
	resC, releaseC, _, err := reserveStore(keyK2, infoK, time.Second, store)
	if err != nil {
		t.Fatalf("reserve C (replacement holder): %v", err)
	}
	defer releaseC()
	_ = resC

	resumeFn()

	select {
	case out := <-outcome:
		outcomeDrained.Store(true)
		if !errors.Is(out.err, errStoreBusy) {
			if out.release != nil {
				out.release()
			}
			t.Fatalf("reserveStore across failed-reset release err = %v (grantedKey=%q), want errStoreBusy", out.err, out.key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never returned")
	}
}

// Regression (CodeRabbit 6518126414 Major 5063608455): the
// revision-mismatch retry in reserveStore restarted admission without
// recording that a retry occurred, so repeated alias publications
// landing in the stat window kept the attempt alive past its deadline
// (and a later stable iteration could even grant after it). The seam
// bumps the alias counter inside every stat window; with a short
// timeout the attempt must still return errStoreBusy promptly instead
// of spinning until a quiet window. The initial attempt stays
// immediate: a store with no contention is granted on the first pass.
func TestReserveStoreRevisionRetryEnforcesDeadline(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	jsDir := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)

	origStatProbe := storeReserveStatProbe
	storeReserveStatProbe = func() {
		storeReserveMu.Lock()
		bumpAliasMutationRevForTargetLocked(logicalJetstreamPath(store))
		storeReserveMu.Unlock()
	}
	t.Cleanup(func() { storeReserveStatProbe = origStatProbe })

	start := time.Now()
	_, release, _, err := reserveStore(key, info, 200*time.Millisecond, store)
	elapsed := time.Since(start)
	if release != nil {
		release()
	}
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore under perpetual revision churn err = %v, want errStoreBusy", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("reserveStore under perpetual revision churn took %v, want bounded by its 200ms deadline", elapsed)
	}

	// The initial immediate attempt is preserved: with no churn a
	// zero timeout still grants an uncontended store.
	storeReserveStatProbe = nil
	res, release2, _, err := reserveStore(key, info, 0, store)
	if err != nil {
		t.Fatalf("reserveStore with zero timeout on free store: %v", err)
	}
	defer release2()
	if res == nil {
		t.Fatal("zero-timeout reserve returned a nil reservation")
	}
}

// Regression (CodeRabbit 6519643563 Minor 5064853054): a negative
// candidate probe cached across admission iterations is keyed on
// stored fields, so an external symlink retarget of the candidate's
// storeDir to the caller's store must invalidate it and force a
// re-probe instead of admitting a second reservation for one store.
func TestReserveStoreReprobesAfterCandidateSymlinkRetarget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink retarget fixture needs unprivileged symlinks")
	}
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	realA := filepath.Join(tmp, "real-a")
	realB := filepath.Join(tmp, "real-b")
	if err := os.MkdirAll(filepath.Join(realA, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(realB, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(tmp, "link")
	if err := os.Symlink(realA, link); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Fatal(err)
	}
	callerStore := filepath.Join(tmp, "caller")
	if err := os.MkdirAll(filepath.Join(callerStore, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Tail-mismatched non-resetting candidate: its stored fields never
	// change; only the symlink behind its storeDir moves.
	candKey := filepath.Join(tmp, "cand-root") + "\x00missing"
	cand := &storeReservation{
		done:     make(chan struct{}),
		tail:     "missing",
		root:     filepath.Join(tmp, "cand-root"),
		storeDir: link,
		// The candidate's recorded JetStream path denotes its original
		// real directory, not the symlink spelling: after the retarget the
		// stored string still names the old store, so only a live
		// re-probe (sameStoreDir resolves the moved symlink) can detect
		// the collision. Pinning it under the symlink would make the
		// logical-path string comparison match by itself.
		jetstreamPath: filepath.Join(realA, "jetstream"),
	}
	candInfo, err := os.Stat(filepath.Join(realA, "jetstream"))
	if err != nil {
		t.Fatal(err)
	}
	cand.info = candInfo
	cand.identity = identityOf(candInfo)
	dir, info := storeReservationKey(callerStore)
	if info == nil {
		t.Fatal("caller info is nil")
	}
	storeReserveMu.Lock()
	storeReservations[candKey] = cand
	storeReserveMu.Unlock()
	t.Cleanup(func() {
		storeReserveMu.Lock()
		delete(storeReservations, candKey)
		storeReserveMu.Unlock()
	})
	var probeCalls atomic.Int64
	origFn := sameReservationTargetFn
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		n := probeCalls.Add(1)
		same, serr := sameReservationTargetE(candidate, storeDir, callLogicalJS)
		if n == 1 {
			// Retarget after the first (negative) probe captured its
			// live paths and ran: the cached result now denotes the
			// old directory, so the next admission iteration must
			// re-probe instead of reusing it.
			_ = os.Remove(link)
			_ = os.Symlink(callerStore, link)
		}
		return same, serr
	}
	t.Cleanup(func() { sameReservationTargetFn = origFn })
	res, release, _, err := reserveStore(dir, info, 400*time.Millisecond, callerStore)
	if release != nil {
		release()
	}
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore after retarget err = %v (res=%v), want errStoreBusy", err, res != nil)
	}
	if got := probeCalls.Load(); got < 2 {
		t.Fatalf("candidate probe calls = %d, want re-probe after retarget", got)
	}
}

func TestReserveStoreReleasedCandidateSkipsLiveRevalidation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink fixture needs unprivileged symlinks")
	}
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	realA := filepath.Join(tmp, "real-a")
	if err := os.MkdirAll(filepath.Join(realA, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(tmp, "link")
	if err := os.Symlink(realA, link); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Fatal(err)
	}
	callerStore := filepath.Join(tmp, "caller")
	if err := os.MkdirAll(filepath.Join(callerStore, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	candKey := filepath.Join(tmp, "cand-root") + "\x00missing"
	cand := &storeReservation{
		done:          make(chan struct{}),
		tail:          "missing",
		root:          filepath.Join(tmp, "cand-root"),
		storeDir:      link,
		jetstreamPath: filepath.Join(realA, "jetstream"),
	}
	candInfo, err := os.Stat(filepath.Join(realA, "jetstream"))
	if err != nil {
		t.Fatal(err)
	}
	cand.info = candInfo
	cand.identity = identityOf(candInfo)
	dir, info := storeReservationKey(callerStore)
	if info == nil {
		t.Fatal("caller info is nil")
	}
	storeReserveMu.Lock()
	storeReservations[candKey] = cand
	storeReserveMu.Unlock()
	t.Cleanup(func() {
		storeReserveMu.Lock()
		delete(storeReservations, candKey)
		storeReserveMu.Unlock()
	})
	var probeCalls atomic.Int64
	origFn := sameReservationTargetFn
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		n := probeCalls.Add(1)
		same, serr := sameReservationTargetE(candidate, storeDir, callLogicalJS)
		if n == 1 {
			// Release the candidate after its negative probe: the next
			// iteration must discard it without a live-path walk.
			storeReserveMu.Lock()
			delete(storeReservations, candKey)
			storeReserveMu.Unlock()
			close(cand.done)
		}
		return same, serr
	}
	t.Cleanup(func() { sameReservationTargetFn = origFn })
	origLive := liveAliasPathsFn
	var liveCalls atomic.Int64
	liveAliasPathsFn = func(storeDir string) (string, string) {
		liveCalls.Add(1)
		return origLive(storeDir)
	}
	t.Cleanup(func() { liveAliasPathsFn = origLive })
	res, release, _, err := reserveStore(dir, info, 400*time.Millisecond, callerStore)
	if release != nil {
		release()
	}
	if err != nil {
		t.Fatalf("reserveStore after candidate release err = %v, want admission", err)
	}
	if res == nil {
		t.Fatal("reserveStore returned nil reservation")
	}
	if got := probeCalls.Load(); got != 1 {
		t.Fatalf("candidate probe calls = %d, want exactly 1 (no re-probe after release)", got)
	}
	if got := liveCalls.Load(); got != 1 {
		t.Fatalf("liveAliasPaths calls = %d, want exactly 1 (initial capture only; released candidate skipped)", got)
	}
}

func TestReserveStoreRetriesWhenLogicalJSChangesAcrossStat(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	j1 := filepath.Join(tmp, "j1")
	j2 := filepath.Join(tmp, "j2")
	for _, j := range []string{j1, j2} {
		if err := os.MkdirAll(j, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(tmp, "link")
	if err := os.Symlink(j1, link); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Fatal(err)
	}
	dir, info := storeReservationKey(link)
	if info == nil {
		t.Fatal("info is nil")
	}
	var statCalls atomic.Int64
	origStatProbe := storeReserveStatProbe
	storeReserveStatProbe = func() {
		if statCalls.Add(1) == 1 {
			_ = os.Remove(link)
			_ = os.Symlink(j2, link)
		}
	}
	t.Cleanup(func() { storeReserveStatProbe = origStatProbe })
	res, release, _, err := reserveStore(dir, info, 400*time.Millisecond, link)
	if release != nil {
		release()
	}
	if err != nil {
		t.Fatalf("reserveStore err = %v, want admission after retry with fresh logical path", err)
	}
	if res == nil {
		t.Fatal("reserveStore returned nil reservation")
	}
	wantJS := logicalJetstreamPath(link)
	if res.jetstreamPath != wantJS {
		t.Fatalf("granted jetstreamPath = %q, want fresh %q (stale pre-stat value must not be stored)", res.jetstreamPath, wantJS)
	}
	if got := statCalls.Load(); got < 2 {
		t.Fatalf("stat probe calls = %d, want >= 2 (admission retried after logical path changed)", got)
	}
}

// Regression (CodeRabbit 6520792848 Minor): liveAliasPaths must resolve
// the candidate's jetstream child, not only its existing prefix, so a
// retarget of only "<storeDir>/jetstream" changes the revalidated live
// path and a resetting candidate's cached negative probe is re-run.
func TestReserveStoreReprobesAfterCandidateJetstreamChildRetarget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink fixture needs unprivileged symlinks")
	}
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	realA := filepath.Join(tmp, "real-a")
	if err := os.MkdirAll(filepath.Join(realA, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	callerStore := filepath.Join(tmp, "caller")
	if err := os.MkdirAll(filepath.Join(callerStore, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	wrapper := filepath.Join(tmp, "wrapper")
	if err := os.MkdirAll(wrapper, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(realA, "jetstream"), filepath.Join(wrapper, "jetstream")); err != nil {
		t.Fatal(err)
	}
	candKey := filepath.Join(tmp, "cand-root") + "\x00missing"
	cand := &storeReservation{
		done:          make(chan struct{}),
		tail:          "missing",
		resetting:     true,
		wasReset:      true,
		root:          filepath.Join(tmp, "cand-root"),
		storeDir:      wrapper,
		jetstreamPath: filepath.Join(realA, "jetstream"),
	}
	dir, info := storeReservationKey(callerStore)
	if info == nil {
		t.Fatal("caller info is nil")
	}
	storeReserveMu.Lock()
	storeReservations[candKey] = cand
	storeReserveMu.Unlock()
	t.Cleanup(func() {
		storeReserveMu.Lock()
		delete(storeReservations, candKey)
		storeReserveMu.Unlock()
	})
	var probeCalls atomic.Int64
	origFn := sameReservationTargetFn
	sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
		n := probeCalls.Add(1)
		same, serr := sameReservationTargetE(candidate, storeDir, callLogicalJS)
		if n == 1 {
			_ = os.Remove(filepath.Join(wrapper, "jetstream"))
			_ = os.Symlink(filepath.Join(callerStore, "jetstream"), filepath.Join(wrapper, "jetstream"))
		}
		return same, serr
	}
	t.Cleanup(func() { sameReservationTargetFn = origFn })
	res, release, _, err := reserveStore(dir, info, 400*time.Millisecond, callerStore)
	if release != nil {
		release()
	}
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore after jetstream child retarget err = %v (res=%v), want errStoreBusy", err, res != nil)
	}
	if got := probeCalls.Load(); got < 2 {
		t.Fatalf("candidate probe calls = %d, want re-probe after jetstream child retarget", got)
	}
}

// TestCallerNilIdentityProbesKnownCandidate (review 6523227813 Major
// 5068006428): a caller whose identity lookup failed (info nil) must
// not be admitted past a settled same-tail candidate with known
// identity on spelling alone. The candidate is selected for the
// bounded live-target probe and, because both spellings denote the
// same directory, the caller contends (busy) instead of being
// granted a second reservation.
func TestCallerNilIdentityProbesKnownCandidate(t *testing.T) {
	// Not parallel: inserts a reservation directly into the
	// process-wide reservation map.
	base := t.TempDir()
	store := filepath.Join(base, "real")
	if err := os.MkdirAll(filepath.Join(store, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(store, alias); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Skipf("symlink unavailable: %v", err)
	}
	_, infoA := storeReservationKey(store)
	if infoA == nil {
		t.Skip("platform does not resolve store identity; test needs known-identity info")
	}
	// The owner holds a known-identity reservation under the real
	// spelling. Its storeDir is the real path; the caller arrives
	// through the alias spelling with nil identity.
	owner := &storeReservation{
		done:          make(chan struct{}),
		info:          infoA,
		tail:          ".",
		identity:      identityOf(infoA),
		root:          filepath.Join(store, "jetstream"),
		storeDir:      store,
		jetstreamPath: filepath.Join(store, "jetstream"),
	}
	ownerKey := filepath.Join(store, "jetstream") + "\x00."
	storeReserveMu.Lock()
	storeReservations[ownerKey] = owner
	storeReserveMu.Unlock()
	releaseOwner := func() { releaseReservation(ownerKey, owner) }
	defer releaseOwner()

	keyB, _ := storeReservationKey(alias)
	if keyB == ownerKey {
		t.Fatalf("expected distinct key spellings for alias, got same key %q", keyB)
	}
	if _, _, _, err := reserveStore(keyB, nil, 200*time.Millisecond, alias); !errors.Is(err, errStoreBusy) {
		t.Fatalf("caller-nil-identity reserve err = %v, want errStoreBusy (live probe must match the alias owner)", err)
	}
	// A genuinely different store with nil caller identity must
	// still be admitted: the live probe reports distinct targets.
	other := filepath.Join(base, "other")
	if err := os.MkdirAll(filepath.Join(other, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	keyC, _ := storeReservationKey(other)
	if _, release, _, err := reserveStore(keyC, nil, time.Second, other); err != nil {
		t.Fatalf("unrelated nil-identity reserve: %v", err)
	} else {
		defer release()
	}
}

// Regression (CodeRabbit 6523594301 Minor 5068333655): handle-derived
// FileInfo values that os.SameFile compares in memory must classify
// identities as known even when scalar identityOf returns zero (as on
// Windows), avoiding unnecessary cross-store probes for distinct stores.
func TestReserveStoreComparableFileInfoDistinctWithoutScalarIdentity(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe hook.
	tmp := t.TempDir()
	storeA := filepath.Join(tmp, "store-a")
	storeB := filepath.Join(tmp, "store-b")
	if err := os.MkdirAll(filepath.Join(storeA, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(storeB, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	kA, infoA := storeReservationKey(storeA)
	kB, infoB := storeReservationKey(storeB)
	if infoA == nil || infoB == nil {
		t.Skip("platform did not return handle-derived FileInfo")
	}

	candA := &storeReservation{
		done:          make(chan struct{}),
		info:          infoA,
		tail:          ".",
		identity:      identityKey{}, // simulates Windows where identityOf returns zero
		root:          filepath.Join(storeA, "jetstream"),
		storeDir:      storeA,
		jetstreamPath: filepath.Join(storeA, "jetstream"),
	}
	if !identitiesComparableInMemory(identityKey{}, infoB, candA) {
		t.Fatal("identitiesComparableInMemory returned false for two handle-derived FileInfo values")
	}
	if !identityPositivelyDistinct(identityKey{}, infoB, candA) {
		t.Fatal("identityPositivelyDistinct returned false for distinct handle-derived FileInfo values")
	}
	if identityPositivelyDistinct(identityKey{}, infoA, candA) {
		t.Fatal("identityPositivelyDistinct returned true for identical FileInfo values")
	}
	if identitiesComparableInMemory(identityKey{}, nil, candA) {
		t.Fatal("identitiesComparableInMemory returned true with nil caller FileInfo and zero scalar key")
	}
	if identitiesComparableInMemory(identityKey{}, infoB, &storeReservation{}) {
		t.Fatal("identitiesComparableInMemory returned true with nil candidate FileInfo and zero scalar key")
	}

	storeReserveMu.Lock()
	storeReservations[kA] = candA
	storeReserveMu.Unlock()
	defer releaseReservation(kA, candA)

	var calls atomic.Int64
	origLive := sameLiveFilesystemTargetFn
	sameLiveFilesystemTargetFn = func(pathA, pathB string) (bool, error) {
		calls.Add(1)
		return false, fmt.Errorf("unexpected cross-store probe %q vs %q", pathA, pathB)
	}
	t.Cleanup(func() {
		sameLiveFilesystemTargetFn = origLive
	})

	_, releaseB, _, err := reserveStore(kB, infoB, time.Second, storeB)
	if err != nil {
		t.Fatalf("reserveStore(storeB) with distinct FileInfo: %v", err)
	}
	defer releaseB()
	if got := calls.Load(); got != 0 {
		t.Fatalf("cross-store probe called %d times, want 0", got)
	}
}

// Regression (CodeRabbit 6523594301 Major 5068333657): when a caller
// has no known identity and another reservation holds a wrapper whose
// jetstream child symlinks to the caller's jetstream dir, probing the
// wrapper directories alone falsely reports distinct stores. Compare
// the JetStream targets and fail closed when their identity cannot be
// verified, while still admitting positively distinct stores.
func TestCallerNilIdentityWrapperJetstreamSymlinkFailsClosed(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	wrapper := filepath.Join(tmp, "wrapper")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wrapper, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(storeJS, "sentinel")
	if err := os.WriteFile(sentinel, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(storeJS, filepath.Join(wrapper, "jetstream")); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Skipf("symlink unavailable: %v", err)
	}

	kW, iW := storeReservationKey(wrapper)
	_, releaseW, _, err := reserveStore(kW, iW, time.Second, wrapper)
	if err != nil {
		t.Fatalf("reserve wrapper: %v", err)
	}
	defer releaseW()

	t.Run("ReadableSymlinkNilCallerInfo", func(t *testing.T) {
		kS, _ := storeReservationKey(store)
		if _, _, _, err := reserveStore(kS, nil, 150*time.Millisecond, store); !errors.Is(err, errStoreBusy) {
			t.Fatalf("nil-identity reserve on shared JetStream symlink err = %v, want errStoreBusy", err)
		}
	})

	t.Run("UnreadableJetstreamFailsClosed", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("chmod 0100 test is POSIX-only")
		}
		if err := os.Chmod(storeJS, 0o100); err != nil {
			t.Fatalf("chmod 0100: %v", err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(storeJS, 0o700)
		})
		if f, oerr := os.Open(storeJS); oerr == nil {
			_ = f.Close()
			t.Skip("filesystem/user ignores chmod 0100 (e.g. root)")
		}
		kS, iS := storeReservationKey(store)
		if iS != nil {
			t.Fatalf("expected nil info for unreadable jetstream dir, got %v", iS)
		}
		if _, _, _, err := reserveStore(kS, iS, 150*time.Millisecond, store); !errors.Is(err, errStoreBusy) {
			t.Fatalf("unreadable jetstream reserve err = %v, want errStoreBusy", err)
		}
		if _, serr := os.Stat(sentinel); serr != nil {
			t.Fatalf("sentinel missing or inaccessible: %v", serr)
		}
	})

	t.Run("DistinctReadableStoreAdmitted", func(t *testing.T) {
		other := filepath.Join(tmp, "other")
		if err := os.MkdirAll(filepath.Join(other, "jetstream"), 0o700); err != nil {
			t.Fatal(err)
		}
		kO, _ := storeReservationKey(other)
		_, releaseO, _, err := reserveStore(kO, nil, time.Second, other)
		if err != nil {
			t.Fatalf("distinct nil-identity reserve err = %v, want nil", err)
		}
		releaseO()
	})
}

// Regression (CodeRabbit 6525498317 Major 5069974069): when freshRoot
// lookup fails unexpectedly (e.g. EMFILE), reserveStore must discard
// any previously captured info so an obsolete inode is never treated as
// positively distinct from the live owner.
func TestReserveStoreDiscardsCapturedIdentityOnFreshRootError(t *testing.T) {
	// Not parallel: swaps process-wide statDirForIdentityFn hook and
	// mutates reservation map.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	kA, infoA := storeReservationKey(store)
	if infoA == nil {
		t.Skip("platform did not return handle-derived FileInfo")
	}

	// Replace store/jetstream (keeping the retired dir allocated) so infoA is now obsolete (inode J vs K).
	if err := os.Rename(storeJS, filepath.Join(tmp, "retired-js")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	kB, infoB := storeReservationKey(store)
	if infoB == nil || kA != kB || os.SameFile(infoA, infoB) {
		t.Fatalf("expected recreated store at same key with distinct identity (kA=%q kB=%q)", kA, kB)
	}
	_, releaseB, _, err := reserveStore(kB, infoB, time.Second, store)
	if err != nil {
		t.Fatalf("reserve owner B: %v", err)
	}
	defer releaseB()

	origStat := statDirForIdentityFn
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p == storeJS {
			return nil, syscall.EMFILE
		}
		return statDirForIdentityGated(p)
	}
	t.Cleanup(func() {
		statDirForIdentityFn = origStat
	})

	if _, rel, _, rerr := reserveStore(kA, infoA, 150*time.Millisecond, store); !errors.Is(rerr, errStoreBusy) {
		if rel != nil {
			rel()
		}
		t.Fatalf("reserveStore with EMFILE freshRoot and obsolete info err = %v, want errStoreBusy", rerr)
	}
}

// Regression (CodeRabbit 6525498317 Minor 5069974071): the occupied-key
// branch must admit a recreated directory when handle-derived FileInfo
// values prove it distinct even if scalar identityKey is zero (Windows),
// assigning unique displaced keys instead of colliding on 0:0.
func TestOccupiedKeyAdmitsRecreatedDirectoryWithZeroScalarIdentity(t *testing.T) {
	// Not parallel: mutates process-wide reservation map.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key1, info1 := storeReservationKey(store)
	if info1 == nil {
		t.Skip("platform did not return handle-derived FileInfo")
	}

	res1 := &storeReservation{
		done:          make(chan struct{}),
		info:          info1,
		tail:          ".",
		identity:      identityKey{}, // simulates Windows zero scalar identity
		root:          storeJS,
		storeDir:      store,
		jetstreamPath: storeJS,
	}
	storeReserveMu.Lock()
	storeReservations[key1] = res1
	storeReserveMu.Unlock()
	defer releaseReservation(key1, res1)

	if err := os.Rename(storeJS, filepath.Join(tmp, "retired-js")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key2, info2 := storeReservationKey(store)
	if info2 == nil || key2 != key1 || os.SameFile(info1, info2) {
		t.Fatalf("expected recreated store at same key with distinct FileInfo (key1=%q key2=%q)", key1, key2)
	}

	_, rel2, grantedKey2, err := reserveStore(key1, info2, time.Second, store)
	if err != nil {
		t.Fatalf("reserveStore on recreated dir with zero candidate scalar identity: %v", err)
	}
	if grantedKey2 == key1 {
		rel2()
		t.Fatalf("expected distinct displaced key, got original key %q", grantedKey2)
	}
	storeReserveMu.Lock()
	if storeReservations[key1] != res1 {
		storeReserveMu.Unlock()
		rel2()
		t.Fatal("displaced reservation at original key was overwritten")
	}
	dKeyA := displacedReservationKeyLocked(key1, identityKey{})
	dummyA := &storeReservation{done: make(chan struct{})}
	storeReservations[dKeyA] = dummyA
	dKeyB := displacedReservationKeyLocked(key1, identityKey{})
	delete(storeReservations, dKeyA)
	storeReserveMu.Unlock()
	rel2()
	if dKeyA == key1 || dKeyB == key1 || dKeyA == dKeyB {
		t.Fatalf("displacedReservationKeyLocked returned colliding keys: key1=%q dKeyA=%q dKeyB=%q", key1, dKeyA, dKeyB)
	}

	// Resetting or identity-less owner at occupied key must still block.
	storeReserveMu.Lock()
	res1.resetting = true
	storeReserveMu.Unlock()
	if _, rel, _, rerr := reserveStore(key1, info2, 120*time.Millisecond, store); !errors.Is(rerr, errStoreBusy) {
		if rel != nil {
			rel()
		}
		t.Fatalf("resetting occupied key err = %v, want errStoreBusy", rerr)
	}
	storeReserveMu.Lock()
	res1.resetting = false
	res1.info = nil
	storeReserveMu.Unlock()
	if _, rel, _, rerr := reserveStore(key1, info2, 120*time.Millisecond, store); !errors.Is(rerr, errStoreBusy) {
		if rel != nil {
			rel()
		}
		t.Fatalf("nil-info occupied key err = %v, want errStoreBusy", rerr)
	}
}

// Regression (CodeRabbit 6526214930 Minor 5070568007): if a resetting
// owner recreates jetstream between the four stats inside
// sameAbsentResetTargetE, sameReservationTargetE must re-check live
// identity instead of returning a cached negative match that lets a
// second reservation enter while the resetting reservation is held.
func TestReserveStoreResettingRecreatedBetweenAbsentStats(t *testing.T) {
	// Not parallel: swaps process-wide sameAbsentResetStatFn hook and
	// mutates reservation map.
	setup := func(t *testing.T) (realJS, aliasStore, aliasKey string, aliasInfo os.FileInfo, releaseReset func(), recreated *atomic.Bool) {
		t.Helper()
		tmp := t.TempDir()
		realStore := filepath.Join(tmp, "real-store")
		realJS = filepath.Join(realStore, "jetstream")
		aliasStore = filepath.Join(tmp, "alias-store")
		aliasJS := filepath.Join(aliasStore, "jetstream")
		if err := os.MkdirAll(realJS, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(aliasStore, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realJS, aliasJS); err != nil {
			if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
				t.Skipf("symlink creation requires privilege on Windows: %v", err)
			}
			t.Fatal(err)
		}
		realKey := realJS + "\x00."
		resetRes := &storeReservation{
			done:          make(chan struct{}),
			info:          nil,
			tail:          ".",
			resetting:     true,
			identity:      identityKey{},
			root:          realJS,
			storeDir:      realStore,
			jetstreamPath: filepath.Join(tmp, "mount-spelling", "jetstream"),
		}
		storeReserveMu.Lock()
		storeReservations[realKey] = resetRes
		bumpReservationsRevLocked(realKey)
		storeReserveMu.Unlock()
		releaseReset = func() {
			releaseReservation(realKey, resetRes)
		}
		t.Cleanup(releaseReset)

		if err := os.RemoveAll(realJS); err != nil {
			t.Fatal(err)
		}
		aliasKey, aliasInfo = storeReservationKey(aliasStore)

		recreated = new(atomic.Bool)
		origStat := sameAbsentResetStatFn
		sameAbsentResetStatFn = func(name string) (os.FileInfo, error) {
			info, err := origStat(name)
			if name == realJS && errors.Is(err, os.ErrNotExist) && recreated.CompareAndSwap(false, true) {
				if merr := os.MkdirAll(realJS, 0o700); merr != nil {
					return nil, merr
				}
			}
			return info, err
		}
		t.Cleanup(func() {
			sameAbsentResetStatFn = origStat
		})
		return realJS, aliasStore, aliasKey, aliasInfo, releaseReset, recreated
	}

	t.Run("BusyWhileHeld", func(t *testing.T) {
		_, aliasStore, aliasKey, aliasInfo, _, recreated := setup(t)
		if _, rel, _, err := reserveStore(aliasKey, aliasInfo, 150*time.Millisecond, aliasStore); !errors.Is(err, errStoreBusy) {
			if rel != nil {
				rel()
			}
			t.Fatalf("reserveStore while resetting target recreated between stats err = %v, want errStoreBusy", err)
		}
		if !recreated.Load() {
			t.Fatal("expected sameAbsentResetStatFn hook to recreate realJS")
		}
	})

	t.Run("WaitsUntilRelease", func(t *testing.T) {
		_, aliasStore, aliasKey, aliasInfo, releaseReset, recreated := setup(t)
		waiting := make(chan struct{})
		var waitOnce sync.Once
		l := &reserveWaitListener{fn: func() {
			waitOnce.Do(func() { close(waiting) })
		}}
		reserveWaitProbe.mu.Lock()
		if reserveWaitProbe.fns == nil {
			reserveWaitProbe.fns = map[string]map[*reserveWaitListener]struct{}{}
		}
		if reserveWaitProbe.fns[aliasKey] == nil {
			reserveWaitProbe.fns[aliasKey] = map[*reserveWaitListener]struct{}{}
		}
		reserveWaitProbe.fns[aliasKey][l] = struct{}{}
		reserveWaitProbe.mu.Unlock()
		t.Cleanup(func() {
			reserveWaitProbe.mu.Lock()
			delete(reserveWaitProbe.fns[aliasKey], l)
			if len(reserveWaitProbe.fns[aliasKey]) == 0 {
				delete(reserveWaitProbe.fns, aliasKey)
			}
			reserveWaitProbe.mu.Unlock()
		})

		released := new(atomic.Bool)
		type resOutcome struct {
			rel func()
			err error
		}
		done := make(chan resOutcome, 1)
		go func() {
			_, rel, _, err := reserveStore(aliasKey, aliasInfo, 2*time.Second, aliasStore)
			done <- resOutcome{rel: rel, err: err}
		}()

		// Drain the reservation result on every early exit
		// (CodeRabbit 6544968234 Minor 5085896550; Cubic 6545065815
		// P2): t.Fatal runs Goexit without receiving from done, and
		// setup cleanup then releases the resetting owner, letting the
		// goroutine acquire and send its rel callback to nobody — the
		// reservation would leak in the package-wide map. Every
		// receive from done below sets relConsumed = true, so when
		// !relConsumed on an early exit, done is still unconsumed and
		// blocking on <-done after releaseReset() guarantees the
		// goroutine finishes (bounded by its 2s timeout), releases
		// out.rel, and exits before LIFO cleanup restores
		// sameAbsentResetStatFn.
		relConsumed := false
		t.Cleanup(func() {
			if relConsumed {
				return
			}
			releaseReset()
			out := <-done
			if out.rel != nil {
				out.rel()
			}
		})

		select {
		case <-waiting:
		case out := <-done:
			relConsumed = true
			if out.rel != nil {
				out.rel()
			}
			t.Fatalf("reserveStore completed before waiting on resetting owner: err=%v", out.err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for reserveStore to block on resetting owner")
		}

		select {
		case out := <-done:
			relConsumed = true
			if out.rel != nil {
				out.rel()
			}
			t.Fatalf("reserveStore admitted before reset release: err=%v", out.err)
		default:
		}
		released.Store(true)
		releaseReset()

		select {
		case out := <-done:
			relConsumed = true
			if out.err != nil {
				t.Fatalf("reserveStore after reset release failed: %v", out.err)
			}
			defer out.rel()
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for reserveStore after reset release")
		}
		if !released.Load() || !recreated.Load() {
			t.Fatalf("expected recreation and release before admission (recreated=%v released=%v)", recreated.Load(), released.Load())
		}
	})
}

// Regression (CodeRabbit 6526214930 Minor 5070568007, opt-in Linux
// bind mount): if a resetting owner recreates a bind-mounted store and
// jetstream directory between the stats inside sameAbsentResetTargetE,
// a competing start via the bind mount must remain busy until release.
func TestReserveStoreResettingBindMountRecreatedBetweenStats(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("bind mount fixture is linux-only")
	}
	if os.Getenv("RITASTAR_NATS_MOUNT_TEST") == "" {
		t.Skip("bind mount test requires RITASTAR_NATS_MOUNT_TEST opt-in (uses sudo mount --bind)")
	}
	tmp := t.TempDir()
	src := filepath.Join(tmp, "src")
	dst := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	if mountErr := exec.Command("sudo", "-n", "mount", "--bind", src, dst).Run(); mountErr != nil {
		t.Skipf("bind mount unavailable: %v", mountErr)
	}
	defer func() {
		if err := exec.Command("sudo", "-n", "umount", dst).Run(); err != nil {
			t.Errorf("cleanup: umount %s: %v", dst, err)
		}
	}()

	srcStore := filepath.Join(src, "store")
	srcJS := filepath.Join(srcStore, "jetstream")
	dstStore := filepath.Join(dst, "store")
	if err := os.MkdirAll(srcJS, 0o700); err != nil {
		t.Fatal(err)
	}
	srcKey := srcJS + "\x00."
	resetRes := &storeReservation{
		done:          make(chan struct{}),
		info:          nil,
		tail:          ".",
		resetting:     true,
		identity:      identityKey{},
		root:          srcJS,
		storeDir:      srcStore,
		jetstreamPath: filepath.Join(tmp, "other-spelling", "jetstream"),
	}
	storeReserveMu.Lock()
	storeReservations[srcKey] = resetRes
	bumpReservationsRevLocked(srcKey)
	storeReserveMu.Unlock()
	releaseReset := func() {
		releaseReservation(srcKey, resetRes)
	}
	defer releaseReset()

	if err := os.RemoveAll(srcStore); err != nil {
		t.Fatal(err)
	}
	dstKey, dstInfo := storeReservationKey(dstStore)

	var recreated atomic.Bool
	origStat := sameAbsentResetStatFn
	sameAbsentResetStatFn = func(name string) (os.FileInfo, error) {
		info, err := origStat(name)
		if name == srcStore && errors.Is(err, os.ErrNotExist) && recreated.CompareAndSwap(false, true) {
			if merr := os.MkdirAll(srcJS, 0o700); merr != nil {
				return nil, merr
			}
		}
		return info, err
	}
	t.Cleanup(func() {
		sameAbsentResetStatFn = origStat
	})

	if _, rel, _, err := reserveStore(dstKey, dstInfo, 150*time.Millisecond, dstStore); !errors.Is(err, errStoreBusy) {
		if rel != nil {
			rel()
		}
		t.Fatalf("reserveStore on bind mount while resetting target recreated err = %v, want errStoreBusy", err)
	}
	if !recreated.Load() {
		t.Fatal("expected sameAbsentResetStatFn hook to recreate srcStore")
	}
	releaseReset()
	dstKeyAfter, dstInfoAfter := storeReservationKey(dstStore)
	_, rel, _, err := reserveStore(dstKeyAfter, dstInfoAfter, time.Second, dstStore)
	if err != nil {
		t.Fatalf("reserveStore on bind mount after reset release failed: %v", err)
	}
	defer rel()
}

// Regression (CodeRabbit 6526749260 Minor 5070999150): if a resetting
// owner replaces its jetstream directory after a live probe opens the
// first identity handle (returning same=false while both paths exist),
// resetRev invalidates the stale probe in both admission and
// publication so the competing start waits or returns errStoreBusy and
// never steals publication from the resetting owner.
func TestResettingLiveProbeRevalidatesResetRevision(t *testing.T) {
	// Not parallel: swaps process-wide identityLookupProbe and
	// sameReservationTargetFn hooks and mutates reservation maps.
	setup := func(t *testing.T) (tmp, realStore, realJS, realKey, aliasStore string, resetRes *storeReservation, releaseReset func()) {
		t.Helper()
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatalf("EvalSymlinks: %v", err)
		}
		realStore = filepath.Join(tmp, "real-store")
		realJS = filepath.Join(realStore, "jetstream")
		aliasStore = filepath.Join(tmp, "alias-store")
		aliasJS := filepath.Join(aliasStore, "jetstream")
		if err := os.MkdirAll(realJS, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(aliasStore, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realJS, aliasJS); err != nil {
			if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
				t.Skipf("symlink creation requires privilege on Windows: %v", err)
			}
			t.Fatal(err)
		}
		realKey = realJS + "\x00."
		resetRes = &storeReservation{
			done:          make(chan struct{}),
			info:          nil,
			tail:          ".",
			resetting:     true,
			resetRev:      1,
			identity:      identityKey{},
			root:          realJS,
			storeDir:      realStore,
			jetstreamPath: filepath.Join(tmp, "mount-spelling", "jetstream"),
		}
		storeReserveMu.Lock()
		storeReservations[realKey] = resetRes
		bumpReservationsRevLocked(realKey)
		storeReserveMu.Unlock()
		releaseReset = func() {
			releaseReservation(realKey, resetRes)
		}
		t.Cleanup(releaseReset)
		return tmp, realStore, realJS, realKey, aliasStore, resetRes, releaseReset
	}

	t.Run("Admission", func(t *testing.T) {
		tmp, _, realJS, realKey, aliasStore, resetRes, releaseReset := setup(t)
		aliasKey, aliasInfo := storeReservationKey(aliasStore)

		var replaced atomic.Bool
		var replaceErr atomic.Value
		origProbe := identityLookupProbe
		identityLookupProbe = func(path string) {
			if path == realJS && replaced.CompareAndSwap(false, true) {
				if err := os.Rename(realJS, filepath.Join(tmp, "retired-js")); err != nil {
					replaceErr.Store(err)
					return
				}
				bumpResetRev(realKey, resetRes)
				if err := os.MkdirAll(realJS, 0o700); err != nil {
					replaceErr.Store(err)
					return
				}
				bumpResetRev(realKey, resetRes)
			}
		}
		t.Cleanup(func() {
			identityLookupProbe = origProbe
		})

		if _, rel, _, err := reserveStore(aliasKey, aliasInfo, 200*time.Millisecond, aliasStore); !errors.Is(err, errStoreBusy) {
			if rel != nil {
				rel()
			}
			t.Fatalf("reserveStore across mid-probe replacement err = %v, want errStoreBusy", err)
		}
		if err := replaceErr.Load(); err != nil {
			t.Fatalf("mid-probe replacement failed: %v", err)
		}
		if !replaced.Load() {
			t.Fatal("expected identityLookupProbe to replace realJS")
		}

		releaseReset()
		aliasKeyAfter, aliasInfoAfter := storeReservationKey(aliasStore)
		_, rel, _, err := reserveStore(aliasKeyAfter, aliasInfoAfter, time.Second, aliasStore)
		if err != nil {
			t.Fatalf("reserveStore after reset release failed: %v", err)
		}
		defer rel()
	})

	t.Run("Publication", func(t *testing.T) {
		tmp, realStore, realJS, realKey, aliasStore, resetRes, releaseReset := setup(t)

		var probeCalls atomic.Int64
		var replaced atomic.Bool
		var replaceErr atomic.Value
		origProbe := identityLookupProbe
		origResetFn := sameReservationTargetFn
		identityLookupProbe = func(path string) {
			if path == realJS && replaced.CompareAndSwap(false, true) {
				if err := os.Rename(realJS, filepath.Join(tmp, "retired-js")); err != nil {
					replaceErr.Store(err)
					return
				}
				bumpResetRev(realKey, resetRes)
				if err := os.MkdirAll(realJS, 0o700); err != nil {
					replaceErr.Store(err)
					return
				}
				bumpResetRev(realKey, resetRes)
			}
		}
		sameReservationTargetFn = func(candidate *storeReservation, storeDir, callLogicalJS string) (bool, error) {
			if candidate.storeDir == realStore && storeDir == aliasStore {
				// Calls 1–3: reserveStore, beginPublicationWatch,
				// publicationSnapshotValidWithDeadline. Simulate the
				// competing start reaching publication commit-prep.
				// Call 4: Start publication resetCandidates scan,
				// where identityLookupProbe replaces realJS mid-probe.
				// Call 5+: retry triggered by resetRev mismatch.
				if probeCalls.Add(1) <= 3 {
					return false, nil
				}
			}
			return sameReservationTargetE(candidate, storeDir, callLogicalJS)
		}
		t.Cleanup(func() {
			identityLookupProbe = origProbe
			sameReservationTargetFn = origResetFn
		})

		srv, serr := Start(Config{
			StoreDir:     aliasStore,
			ReadyTimeout: 400 * time.Millisecond,
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if srv != nil {
			_ = srv.Close()
		}
		if !errors.Is(serr, errStoreBusy) {
			t.Fatalf("competing Start across mid-probe replacement err = %v, want errStoreBusy", serr)
		}
		if err := replaceErr.Load(); err != nil {
			t.Fatalf("mid-probe replacement failed: %v", err)
		}
		if !replaced.Load() {
			t.Fatal("expected identityLookupProbe to replace realJS")
		}
		if got := probeCalls.Load(); got < 5 {
			t.Fatalf("expected publication retry after resetRev change (probeCalls=%d, want >= 5)", got)
		}
		storeReserveMu.Lock()
		ownerIntact := storeReservations[realKey] == resetRes
		storeReserveMu.Unlock()
		if !ownerIntact {
			t.Fatal("resetting owner reservation was displaced during publication")
		}

		releaseReset()
		ownerSrv, oerr := Start(Config{
			StoreDir:     realStore,
			ReadyTimeout: 2 * time.Second,
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if oerr != nil {
			t.Fatalf("resetting owner Start after release failed: %v", oerr)
		}
		_ = ownerSrv.Close()
	})
}

// Regression (CodeRabbit 6526749260 Minor 5070999150, opt-in Linux bind
// mount): if a resetting owner replaces a bind-mounted store directory
// after the first identity handle opens, resetRev invalidates the
// stale negative comparison so the competing start stays busy until
// release.
func TestResettingBindMountLiveProbeRevalidatesResetRevision(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("bind mount fixture is linux-only")
	}
	if os.Getenv("RITASTAR_NATS_MOUNT_TEST") == "" {
		t.Skip("bind mount test requires RITASTAR_NATS_MOUNT_TEST opt-in (uses sudo mount --bind)")
	}
	tmp := t.TempDir()
	src := filepath.Join(tmp, "src")
	dst := filepath.Join(tmp, "dst")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	if mountErr := exec.Command("sudo", "-n", "mount", "--bind", src, dst).Run(); mountErr != nil {
		t.Skipf("bind mount unavailable: %v", mountErr)
	}
	defer func() {
		if err := exec.Command("sudo", "-n", "umount", dst).Run(); err != nil {
			t.Errorf("cleanup: umount %s: %v", dst, err)
		}
	}()

	srcStore := filepath.Join(src, "store")
	srcJS := filepath.Join(srcStore, "jetstream")
	dstStore := filepath.Join(dst, "store")
	if err := os.MkdirAll(srcJS, 0o700); err != nil {
		t.Fatal(err)
	}
	srcKey := srcJS + "\x00."
	resetRes := &storeReservation{
		done:          make(chan struct{}),
		info:          nil,
		tail:          ".",
		resetting:     true,
		resetRev:      1,
		identity:      identityKey{},
		root:          srcJS,
		storeDir:      srcStore,
		jetstreamPath: filepath.Join(tmp, "other-spelling", "jetstream"),
	}
	storeReserveMu.Lock()
	storeReservations[srcKey] = resetRes
	bumpReservationsRevLocked(srcKey)
	storeReserveMu.Unlock()
	releaseReset := func() {
		releaseReservation(srcKey, resetRes)
	}
	defer releaseReset()

	dstKey, dstInfo := storeReservationKey(dstStore)
	var replaced atomic.Bool
	var replaceErr atomic.Value
	origProbe := identityLookupProbe
	identityLookupProbe = func(path string) {
		if path == srcStore && replaced.CompareAndSwap(false, true) {
			if err := os.Rename(srcStore, filepath.Join(tmp, "retired-store")); err != nil {
				replaceErr.Store(err)
				return
			}
			bumpResetRev(srcKey, resetRes)
			if err := os.MkdirAll(srcJS, 0o700); err != nil {
				replaceErr.Store(err)
				return
			}
			bumpResetRev(srcKey, resetRes)
		}
	}
	t.Cleanup(func() {
		identityLookupProbe = origProbe
	})

	if _, rel, _, err := reserveStore(dstKey, dstInfo, 200*time.Millisecond, dstStore); !errors.Is(err, errStoreBusy) {
		if rel != nil {
			rel()
		}
		t.Fatalf("reserveStore on bind mount across mid-probe replacement err = %v, want errStoreBusy", err)
	}
	if err := replaceErr.Load(); err != nil {
		t.Fatalf("mid-probe replacement failed: %v", err)
	}
	if !replaced.Load() {
		t.Fatal("expected identityLookupProbe to replace srcStore")
	}

	releaseReset()
	dstKeyAfter, dstInfoAfter := storeReservationKey(dstStore)
	_, rel, _, err := reserveStore(dstKeyAfter, dstInfoAfter, time.Second, dstStore)
	if err != nil {
		t.Fatalf("reserveStore on bind mount after reset release failed: %v", err)
	}
	defer rel()
}

// Regression (CodeRabbit 6532178308 Major 5075333531): reserveStore's
// fresh-root identity lookup must run inside the bounded probe pool
// under its admission deadline. A stalled handle open/stat must fail
// closed (busy) promptly instead of blocking admission past the
// deadline, and must not fall through to the synchronous plain-stat
// fallback. Zero-timeout callers keep one immediate attempt.
func TestReserveStoreBoundedFreshRootStallFailsClosed(t *testing.T) {
	// Not parallel: swaps process-wide statDirForIdentityFn hook.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	origStat := statDirForIdentityFn
	unblock := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(unblock) }) }
	entered := make(chan struct{}, 1)
	var wg sync.WaitGroup
	var mu sync.Mutex
	closed := false
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p != storeJS {
			return statDirForIdentityGated(p)
		}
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
		<-unblock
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
	_, _, _, err := reserveStore(key, info, 80*time.Millisecond, store)
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore stalled err = %v, want errStoreBusy", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("reserveStore stalled took %v, want < 1s (bounded)", elapsed)
	}
	select {
	case <-entered:
	default:
		t.Fatal("stalled fresh-root leader never entered the identity stat hook")
	}
	// Zero-timeout callers keep one immediate first attempt: with the
	// stall released the same call admits promptly.
	release()
	wg.Wait()
	mu.Lock()
	closed = true
	mu.Unlock()
	_, releaseStore, _, err := reserveStore(key, info, 0, store)
	if err != nil {
		t.Fatalf("reserveStore zero-timeout err = %v, want nil (immediate first attempt)", err)
	}
	releaseStore()
}

// Regression (CodeRabbit 6533145481 Major 5076106092): reserveStore's
// fresh-root stat must not coalesce onto a same-path leader that
// started before the caller's captured alias-mutation state. A leader
// paused across a concurrent replacement would otherwise hand back
// the retired identity while every counter check still passes (no
// counter advances after the capture), admitting a second reservation
// over the replacement store. The scoped key must force a fresh stat
// inside the caller's window; same-scope callers still coalesce.
func TestReserveStoreFreshRootStatScopedToCapture(t *testing.T) {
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
	key, info := storeReservationKey(store)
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
			// Only the stale leader stalls; later executions run the
			// real stat so the scoped caller observes the replacement.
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
	// Stale leader: an unscoped stat of the jetstream path that starts
	// (and pauses) before the reserveStore caller captures its state.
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
	// reserveStore's fresh-root stat targets the reservation root,
	// which for this key is the jetstream path itself.
	root, _, _ := strings.Cut(key, "\x00")
	if root != storeJS {
		t.Fatalf("reservation root = %q, want %q", root, storeJS)
	}
	resDone := make(chan error, 1)
	go func() {
		_, release, _, rerr := reserveStore(key, info, 5*time.Second, store)
		if release != nil {
			release()
		}
		resDone <- rerr
	}()
	// The scoped fresh-root stat must start its own execution while
	// the stale leader is still paused.
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("scoped fresh-root stat joined the stale leader instead of starting fresh")
	}
	releaseStat()
	select {
	case rerr := <-resDone:
		if rerr != nil {
			t.Fatalf("reserveStore err = %v, want nil", rerr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never returned")
	}
	select {
	case lerr := <-leaderDone:
		if lerr != nil {
			t.Fatalf("stale leader err = %v, want nil", lerr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stale leader never returned")
	}
	if got := calls.Load(); got < 2 {
		t.Fatalf("identity stat executions = %d, want >= 2 (scoped stat must not join the stale leader)", got)
	}
}

// Regression (CodeRabbit 6533145481 Major 5076106100): the logical
// JetStream path resolution inside reserveStore must run inside the
// bounded probe pool under the admission deadline. A stalled walk
// must fail closed (busy) promptly instead of blocking admission
// past the deadline, and must release the admission hold taken for
// the snapshot.
func TestReserveStoreBoundedLogicalPathStallFailsClosed(t *testing.T) {
	// Not parallel: swaps process-wide logicalJetstreamPathFn seam.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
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
	_, _, _, err := reserveStore(key, info, 120*time.Millisecond, store)
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore stalled logical path err = %v, want errStoreBusy", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("reserveStore stalled logical path took %v, want bounded (< 2s)", elapsed)
	}
	select {
	case <-entered:
	default:
		t.Fatal("stalled logical-path leader never entered the resolver hook")
	}
	// No admission hold may leak on this path: after the stalled
	// leader drains, a successful admission + release leaves no hold.
	releaseResolve()
	wg.Wait()
	mu.Lock()
	closed = true
	mu.Unlock()
	_, releaseStore, _, err := reserveStore(key, info, 2*time.Second, store)
	if err != nil {
		t.Fatalf("reserveStore after drain err = %v, want nil", err)
	}
	releaseStore()
	wantTarget := logicalJetstreamPath(store)
	storeReserveMu.Lock()
	holds := storeAliasMutationAdmissionHolds[wantTarget]
	storeReserveMu.Unlock()
	if holds != 0 {
		t.Fatalf("admission holds for %q = %d, want 0 (no leaked hold)", wantTarget, holds)
	}
}

// Regression (CodeRabbit 6533145481 Minor 5076106116): the
// probe-budget early return in reserveStore must release the
// admission hold taken for the snapshot. The leaked hold permanently
// retained the target's scoped revision entry and blocked its
// retirement even after later admissions completed.
func TestReserveStoreReleasesAdmissionHoldOnProbeBudgetError(t *testing.T) {
	// Not parallel: swaps process-wide statDirForIdentityFn hook.
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	origStat := statDirForIdentityFn
	unblock := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(unblock) }) }
	entered := make(chan struct{}, 1)
	var wg sync.WaitGroup
	var mu sync.Mutex
	closed := false
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p != storeJS {
			return statDirForIdentityGated(p)
		}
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
		<-unblock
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
	_, _, _, err := reserveStore(key, info, 80*time.Millisecond, store)
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore stalled err = %v, want errStoreBusy", err)
	}
	select {
	case <-entered:
	default:
		t.Fatal("stalled fresh-root leader never entered the identity stat hook")
	}
	// Drain the stalled leader, then run a successful admission and
	// release it: no admission hold may remain for the target.
	release()
	wg.Wait()
	mu.Lock()
	closed = true
	mu.Unlock()
	_, releaseStore, _, err := reserveStore(key, info, 2*time.Second, store)
	if err != nil {
		t.Fatalf("reserveStore after drain err = %v, want nil", err)
	}
	releaseStore()
	wantTarget := logicalJetstreamPath(store)
	storeReserveMu.Lock()
	holds := storeAliasMutationAdmissionHolds[wantTarget]
	_, revPresent := storeAliasMutationRevByTarget[wantTarget]
	storeReserveMu.Unlock()
	if holds != 0 {
		t.Fatalf("admission holds for %q = %d, want 0 (hold leaked on probe-budget return)", wantTarget, holds)
	}
	if revPresent {
		t.Fatalf("scoped revision for %q still present, want retired after last hold released", wantTarget)
	}
}

// Regression (CodeRabbit 6534150863 Major 5076934531): reserveStore
// fresh-root stat coalescing must be scoped by a unique admission
// window, not by globalRev alone. globalRev does not advance on
// external directory replacement, so a caller capturing an unchanged
// counter could join a stat leader started before the replacement and
// consume the retired identity. The scoped caller must start its own
// execution and observe the replacement.
func TestReserveStoreFreshRootStatWindowTokenAfterExternalReplacement(t *testing.T) {
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	root, _, _ := strings.Cut(key, "\x00")
	if root != storeJS {
		t.Fatalf("reservation root = %q, want %q", root, storeJS)
	}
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
	if err := os.RemoveAll(storeJS); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		resDone := make(chan error, 1)
		go func() {
			_, release, _, rerr := reserveStore(key, info, 5*time.Second, store)
			if release != nil {
				release()
			}
			resDone <- rerr
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("admission %d joined the stale leader instead of starting fresh", i)
		}
		select {
		case rerr := <-resDone:
			if rerr != nil {
				t.Fatalf("reserveStore %d err = %v, want nil", i, rerr)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("reserveStore %d never returned", i)
		}
	}
	releaseStat()
	select {
	case lerr := <-leaderDone:
		if lerr != nil {
			t.Fatalf("stale leader err = %v, want nil", lerr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stale leader never returned")
	}
	if got := calls.Load(); got < 3 {
		t.Fatalf("identity stat executions = %d, want >= 3 (leader + one fresh stat per admission window)", got)
	}
}

// Regression (CodeRabbit 6534150863 Major 5076934546): when the
// handle-derived fresh-root lookup fails unexpectedly and the root is
// a regular file, reserveStore must fail closed (busy) and release
// the admission hold instead of promoting the lazy os.Stat result
// into freshRoot.
func TestReserveStoreNonDirectoryRootFailsClosed(t *testing.T) {
	tmp := t.TempDir()
	store := filepath.Join(tmp, "store")
	storeJS := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(storeJS, 0o700); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	root, _, _ := strings.Cut(key, "\x00")
	if root != storeJS {
		t.Fatalf("reservation root = %q, want %q", root, storeJS)
	}
	if err := os.RemoveAll(storeJS); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storeJS, []byte("not a dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	origStat := statDirForIdentityFn
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p == storeJS {
			return nil, fmt.Errorf("simulated unexpected lookup failure: %w", os.ErrPermission)
		}
		return statDirForIdentityGated(p)
	}
	t.Cleanup(func() { statDirForIdentityFn = origStat })
	_, _, _, err := reserveStore(key, info, 2*time.Second, store)
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore non-directory root err = %v, want errStoreBusy", err)
	}
	wantTarget := logicalJetstreamPath(store)
	storeReserveMu.Lock()
	holds := storeAliasMutationAdmissionHolds[wantTarget]
	storeReserveMu.Unlock()
	if holds != 0 {
		t.Fatalf("admission holds for %q = %d, want 0 (hold leaked on fail-closed return)", wantTarget, holds)
	}
}

// Regression (CodeRabbit 6536826968 Major 5079133741): the caller's
// pre-lock identity J can be retired by an external replacement
// inside the fresh-root stat window while the replacement K is
// reserved under an alias key. K is positively distinct from J, so
// the initial scan skips it and — before the fix — no live probe
// ran and the grant succeeded over the live owner of K. The fresh
// stat (K) disagrees with the pre-lock identity (J), so the
// candidate must be admitted to the live probe and fail busy.
func TestReserveStoreProbesSameTailDistinctAfterExternalReplacement(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and seams.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	jsDir := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	key, infoJ := storeReservationKey(store)
	if infoJ == nil {
		t.Skip("platform did not return handle-derived FileInfo")
	}
	// Owner of the replacement K under an alias (wrapper) key. The
	// wrapper's jetstream child will symlink to the replacement, so
	// the live probe must match on the jetstream target.
	wrapper := filepath.Join(tmp, "wrapper")
	if err := os.MkdirAll(wrapper, 0o755); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	resume := make(chan struct{})
	var enterOnce sync.Once
	var probeMu sync.Mutex
	probeDone := false
	origStatProbe := storeReserveStatProbe
	storeReserveStatProbe = func() {
		probeMu.Lock()
		if probeDone {
			probeMu.Unlock()
			return
		}
		probeDone = true
		probeMu.Unlock()
		enterOnce.Do(func() { close(entered) })
		<-resume
	}
	type reserveOutcome struct {
		release func()
		key     string
		err     error
	}
	outcome := make(chan reserveOutcome, 1)
	var outcomeDrained atomic.Bool
	var resumeOnce sync.Once
	resumeFn := func() { resumeOnce.Do(func() { close(resume) }) }
	t.Cleanup(func() {
		// Unblock and join the paused admission before restoring
		// the seam (CodeRabbit 6541344989 Minor): probeDone is
		// already true once the hook pauses, so the old guard left
		// resume never closed and the goroutine blocked holding its
		// admission hold/capture (e.g. a Windows symlink skip).
		resumeFn()
		if !outcomeDrained.Load() {
			select {
			case drained := <-outcome:
				if drained.release != nil {
					drained.release()
				}
			case <-time.After(2 * time.Second):
			}
		}
		storeReserveStatProbe = origStatProbe
	})
	go func() {
		_, rel, _, rerr := reserveStore(key, infoJ, 300*time.Millisecond, store)
		outcome <- reserveOutcome{release: rel, err: rerr}
		close(outcome)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never reached the post-stat seam")
	}
	// External replacement J -> K inside the window; retain retired
	// J so its inode cannot be reused for K.
	retired := filepath.Join(tmp, "retired-store")
	if err := os.Rename(store, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(jsDir, filepath.Join(wrapper, "jetstream")); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Skipf("symlink unavailable: %v", err)
	}
	wrapperKey, wrapperInfo := storeReservationKey(wrapper)
	_, releaseW, _, err := reserveStore(wrapperKey, wrapperInfo, time.Second, wrapper)
	if err != nil {
		t.Fatalf("reserve wrapper owner of K: %v", err)
	}
	defer releaseW()
	resumeFn()
	select {
	case out := <-outcome:
		outcomeDrained.Store(true)
		if out.release != nil {
			out.release()
		}
		if !errors.Is(out.err, errStoreBusy) {
			t.Fatalf("reserveStore over externally replaced store err = %v, want errStoreBusy", out.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reserveStore never returned")
	}
	// Once the wrapper owner releases, the replacement admits.
	releaseW()
	_, infoK := storeReservationKey(store)
	resK, releaseK, _, err := reserveStore(key, infoK, time.Second, store)
	if err != nil {
		t.Fatalf("reserveStore after wrapper release: %v", err)
	}
	defer releaseK()
	if resK == nil {
		t.Fatal("reserveStore after wrapper release returned nil reservation")
	}
}

// Regression (CodeRabbit 6544026695 Major 5085135339): clearResetIdentity
// must record the directory ClearData removes (storeDir itself), not its
// JetStream child. A nested reset whose storeDir is another publisher's
// JetStream directory (W/jetstream) removes W/jetstream and publishes
// W/jetstream/jetstream; recording the child as removedTarget let the
// independence proof pass against W/jetstream. The captured removal
// target must equal the logical storeDir, and the proof against the
// removed publisher directory must fail closed.
func TestClearResetIdentityRecordsRemovedStoreDirNotJetStreamChild(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe seams.
	tmp := t.TempDir()
	w := filepath.Join(tmp, "W")
	aJS := filepath.Join(w, "jetstream")
	if err := os.MkdirAll(aJS, 0o755); err != nil {
		t.Fatal(err)
	}
	// B is nested on A's JetStream directory: B's storeDir is aJS, so
	// ClearData RemoveAll(aJS) removes A's directory and B publishes
	// aJS/jetstream beneath the recreation.
	bStore := aJS
	bJS := filepath.Join(bStore, "jetstream")
	kB, infoB := storeReservationKey(bStore)
	rB, releaseB, _, err := reserveStore(kB, infoB, time.Second, bStore)
	if err != nil {
		t.Fatalf("nested reserve: %v", err)
	}
	defer releaseB()
	storeReserveMu.Lock()
	if existing := storeReservations[kB]; existing == rB {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	if err := clearResetIdentity(kB, rB); err != nil {
		t.Fatalf("clearResetIdentity: %v", err)
	}
	storeReserveMu.Lock()
	capturedRemoved := ""
	capturedJS := ""
	if existing := storeReservations[kB]; existing == rB {
		capturedRemoved = existing.resetRemovedStorePath
		capturedJS = existing.jetstreamPath
	}
	storeReserveMu.Unlock()
	if capturedRemoved != aJS {
		t.Fatalf("resetRemovedStorePath = %q, want removed storeDir %q (jetstreamPath=%q)", capturedRemoved, aJS, capturedJS)
	}
	if capturedJS != bJS {
		t.Fatalf("jetstreamPath = %q, want %q", capturedJS, bJS)
	}
	// Simulate the removal/recreation and require the recorded bump to
	// fail the independence proof against the removed publisher dir.
	if err := os.RemoveAll(aJS); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(bJS, 0o755); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	bump := []aliasMutationLogEntry{{target: bJS, removedTarget: capturedRemoved}}
	if publicationAliasTargetsProvenUnrelated(bump, aJS, deadline) {
		t.Fatal("nested storeDir removal proven unrelated to the removed publisher directory")
	}
	// Control: a genuinely unrelated publisher still proves unrelated.
	otherJS := filepath.Join(tmp, "other", "jetstream")
	if err := os.MkdirAll(otherJS, 0o755); err != nil {
		t.Fatal(err)
	}
	if !publicationAliasTargetsProvenUnrelated(bump, otherJS, deadline) {
		t.Fatal("nested removal not proven unrelated to a genuinely unrelated directory")
	}
}

func TestClearResetIdentityRemovedPathSkipsFinalSymlink(t *testing.T) {
	// Not parallel: mutates process-wide reservation maps and probe seams.
	// Cubic 6544114232: logicalStorePath follows a final symlink on
	// storeDir, but os.RemoveAll(storeDir) unlinks the symlink itself
	// and leaves its target untouched. The recorded removal target
	// must name the link entry (intermediates resolved), so a valid
	// reset through a final symlink is not falsely rejected when a
	// publisher owns the symlink target.
	tmp := t.TempDir()
	// Publisher target directory W with a JetStream child; W itself
	// stands in for a publisher directory a proof compares against.
	w := filepath.Join(tmp, "W")
	if err := os.MkdirAll(filepath.Join(w, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	// B's storeDir is a final-component symlink L -> W.
	link := filepath.Join(tmp, "L")
	if err := os.Symlink(w, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	bJS := filepath.Join(link, "jetstream")
	kB, infoB := storeReservationKey(link)
	rB, releaseB, _, err := reserveStore(kB, infoB, time.Second, link)
	if err != nil {
		t.Fatalf("reserve via final symlink: %v", err)
	}
	defer releaseB()
	storeReserveMu.Lock()
	if existing := storeReservations[kB]; existing == rB {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	if err := clearResetIdentity(kB, rB); err != nil {
		t.Fatalf("clearResetIdentity: %v", err)
	}
	storeReserveMu.Lock()
	capturedRemoved := ""
	if existing := storeReservations[kB]; existing == rB {
		capturedRemoved = existing.resetRemovedStorePath
	}
	storeReserveMu.Unlock()
	if capturedRemoved != link {
		t.Fatalf("resetRemovedStorePath = %q, want unlinked entry %q (followed target %q)", capturedRemoved, link, w)
	}
	// RemoveAll unlinks only the symlink; W and its child survive.
	if err := os.RemoveAll(link); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(link); !os.IsNotExist(err) {
		t.Fatalf("RemoveAll(final symlink) should unlink the link, lstat err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(w, "jetstream")); err != nil {
		t.Fatalf("symlink target must survive RemoveAll(final symlink): %v", err)
	}
	// Recreation at the link path creates a real directory.
	if err := os.MkdirAll(bJS, 0o755); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	bump := []aliasMutationLogEntry{{target: bJS, removedTarget: capturedRemoved}}
	// The untouched target owner still proves unrelated (the reset
	// removed only the link), against both W and its JetStream child.
	if !publicationAliasTargetsProvenUnrelated(bump, w, deadline) {
		t.Fatal("final-symlink reset falsely rejected against untouched target W")
	}
	if !publicationAliasTargetsProvenUnrelated(bump, filepath.Join(w, "jetstream"), deadline) {
		t.Fatal("final-symlink reset falsely rejected against untouched W/jetstream")
	}
	// Control: recording the followed target W would falsely reject
	// against a publisher at W (removedTarget == publishJS).
	buggy := []aliasMutationLogEntry{{target: bJS, removedTarget: w}}
	if publicationAliasTargetsProvenUnrelated(buggy, w, deadline) {
		t.Fatal("control: followed removedTarget == publishJS should fail the proof")
	}
}

type clearResetStaleLeaderSpec struct {
	seamPtr       *func(string) string
	probeKind     string
	stalePath     func(oldDir string) string
	runLeader     func(storeDir string, deadline time.Time) error
	reserveBefore bool
}

func runClearResetIdentityStaleLeaderTest(t *testing.T, spec clearResetStaleLeaderSpec) {
	t.Helper()
	tmp := t.TempDir()
	oldDir := filepath.Join(tmp, "old")
	nowDir := filepath.Join(tmp, "now")
	if err := os.MkdirAll(oldDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(nowDir, 0o755); err != nil {
		t.Fatal(err)
	}
	linkParent := filepath.Join(tmp, "link")
	if err := os.Symlink(oldDir, linkParent); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	storeDir := filepath.Join(linkParent, "slot")

	var (
		releaseB func()
		kB       string
		rB       *storeReservation
	)
	reserve := func() {
		var infoB os.FileInfo
		var err error
		kB, infoB = storeReservationKey(storeDir)
		rB, releaseB, _, err = reserveStore(kB, infoB, time.Second, storeDir)
		if err != nil {
			t.Fatalf("reserve storeDir: %v", err)
		}
		storeReserveMu.Lock()
		if existing := storeReservations[kB]; existing == rB {
			existing.resetting = true
		}
		storeReserveMu.Unlock()
	}
	if spec.reserveBefore {
		// Reserve storeDir before hooking the seam so reserveStore's
		// own unscoped logicalJetstreamPathBounded lookup does not join
		// the stalled leader below.
		reserve()
	}

	origFn := *spec.seamPtr
	entered := make(chan struct{})
	releaseLeader := make(chan struct{})
	var releaseOnce sync.Once
	unblockLeader := func() {
		releaseOnce.Do(func() { close(releaseLeader) })
	}
	var leaderStarted, leaderDrained, leaderEntered, captureStarted, captureDrained atomic.Bool
	leaderProbeDone := make(chan struct{})
	var leaderCall atomic.Pointer[identityProbeCall]
	leaderDone := make(chan error, 1)
	captureDone := make(chan error, 1)
	var calls atomic.Int64
	*spec.seamPtr = func(dir string) string {
		if calls.Add(1) == 1 {
			defer close(leaderProbeDone)
			leaderEntered.Store(true)
			leaderKey := identityProbeKey(spec.probeKind, storeDir, "")
			identityProbeInflightMu.Lock()
			leaderCall.Store(identityProbeInflight[leaderKey])
			identityProbeInflightMu.Unlock()
			close(entered)
			// Leader captured the pre-retarget resolution, then stalls.
			stale := spec.stalePath(oldDir)
			<-releaseLeader
			return stale
		}
		return origFn(dir)
	}
	t.Cleanup(func() {
		// Unblock and fully join the stalled leader probe (including
		// semaphore and inflight-map teardown via c.done) and any
		// in-flight capture before restoring the seam and releasing
		// the reservation (Cubic 6545065815 P2, 6555010063 P3).
		unblockLeader()
		if leaderStarted.Load() && !leaderDrained.Load() {
			<-leaderDone
		}
		if leaderEntered.Load() {
			<-leaderProbeDone
		}
		if c := leaderCall.Load(); c != nil {
			<-c.done
		}
		if captureStarted.Load() && !captureDrained.Load() {
			<-captureDone
		}
		*spec.seamPtr = origFn
		if releaseB != nil {
			releaseB()
		}
	})

	leaderStarted.Store(true)
	go func() {
		leaderDone <- spec.runLeader(storeDir, time.Now().Add(150*time.Millisecond))
	}()
	<-entered
	lerr := <-leaderDone
	leaderDrained.Store(true)
	if lerr == nil {
		t.Fatal("leader capture should have timed out")
	}

	if err := os.Remove(linkParent); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(nowDir, linkParent); err != nil {
		t.Fatal(err)
	}
	wantRemoved := filepath.Join(nowDir, "slot")
	wantJS := filepath.Join(nowDir, "slot", "jetstream")

	if !spec.reserveBefore {
		reserve()
	}
	captureStarted.Store(true)
	go func() { captureDone <- clearResetIdentity(kB, rB) }()
	select {
	case cerr := <-captureDone:
		captureDrained.Store(true)
		if cerr != nil {
			t.Fatalf("clearResetIdentity: %v", cerr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scoped capture joined the stale leader instead of resolving freshly")
	}
	storeReserveMu.Lock()
	var capturedRemoved, capturedJS string
	if existing := storeReservations[kB]; existing == rB {
		capturedRemoved = existing.resetRemovedStorePath
		capturedJS = existing.jetstreamPath
	}
	storeReserveMu.Unlock()
	if capturedJS != wantJS || capturedRemoved != wantRemoved {
		t.Fatalf("captured (jetstreamPath=%q, resetRemovedStorePath=%q), want (%q, %q)", capturedJS, capturedRemoved, wantJS, wantRemoved)
	}
}

func TestClearResetIdentityScopedCaptureSkipsStaleLeader(t *testing.T) {
	// Not parallel: swaps the logicalStorePathFn seam.
	// CodeRabbit 6544968234 Minor 5085896564: a timed-out removal-target
	// resolver can stay in flight after its caller fails closed. If an
	// intermediate parent symlink then retargets, the next
	// clearResetIdentity must not join that stale leader through the
	// path-only probe key and record the previous removal path; each
	// capture carries a fresh scope.
	runClearResetIdentityStaleLeaderTest(t, clearResetStaleLeaderSpec{
		seamPtr:   &logicalStorePathFn,
		probeKind: "logicalstore",
		stalePath: func(oldDir string) string { return filepath.Join(oldDir, "slot") },
		runLeader: func(storeDir string, deadline time.Time) error {
			_, err := logicalStorePathBounded(storeDir, deadline)
			return err
		},
	})
}

// Regression (Cubic 6545065815 P2): clearResetIdentity must also
// capture jetstreamPath with a fresh probe scope alongside
// removedStorePath, so a timed-out unscoped logicalJetstreamPathBounded
// leader still in flight before an intermediate symlink retarget cannot
// pair a stale jetstreamPath with a fresh resetRemovedStorePath.
func TestClearResetIdentityScopedJetstreamCaptureSkipsStaleLeader(t *testing.T) {
	// Not parallel: swaps the logicalJetstreamPathFn seam.
	runClearResetIdentityStaleLeaderTest(t, clearResetStaleLeaderSpec{
		seamPtr:   &logicalJetstreamPathFn,
		probeKind: "logicaljs",
		stalePath: func(oldDir string) string { return filepath.Join(oldDir, "slot", "jetstream") },
		runLeader: func(storeDir string, deadline time.Time) error {
			_, err := logicalJetstreamPathBounded(storeDir, deadline)
			return err
		},
		reserveBefore: true,
	})
}

// Regression (Cubic 6537013491 P1): a failed reserveStore re-stat just
// before locking must fail closed (busy) instead of falling through
// with the stale freshRoot identity, which could admit over a live
// replacement directory created inside the failure window.
func TestReserveStoreReStatFailureFailsClosed(t *testing.T) {
	// Not parallel: swaps process-wide stat hook.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	store := filepath.Join(tmp, "store")
	jsDir := filepath.Join(store, "jetstream")
	if err := os.MkdirAll(jsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	key, info := storeReservationKey(store)
	root, _, _ := strings.Cut(key, "\x00")
	origStat := statDirForIdentityFn
	var rootCalls atomic.Int64
	statDirForIdentityFn = func(p string) (os.FileInfo, error) {
		if p == root && rootCalls.Add(1) == 2 {
			return nil, errIdentityProbeBusy
		}
		return statDirForIdentityGated(p)
	}
	t.Cleanup(func() { statDirForIdentityFn = origStat })
	res, release, _, err := reserveStore(key, info, time.Second, store)
	if release != nil {
		release()
	}
	if !errors.Is(err, errStoreBusy) {
		t.Fatalf("reserveStore with failed re-stat err = %v (res=%v), want errStoreBusy", err, res != nil)
	}
	if got := rootCalls.Load(); got < 2 {
		t.Fatalf("root stat calls = %d, want at least 2 (fresh stat + re-stat)", got)
	}
}

func TestCommitReservationReleaseRecordsRemovedStorePath(t *testing.T) {
	// Not parallel: reads storeAliasMutationLog without a retention hold.
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	parentJS := filepath.Join(tmp, "parent", "jetstream")
	nestedJS := filepath.Join(parentJS, "jetstream")
	if err := os.MkdirAll(nestedJS, 0o755); err != nil {
		t.Fatal(err)
	}
	nestedKey := nestedJS + "\x00."
	storeReserveMu.Lock()
	res := &storeReservation{
		done:                  make(chan struct{}),
		gen:                   nextReservationGenLocked(),
		tail:                  ".",
		resetting:             true,
		wasReset:              true,
		root:                  nestedJS,
		storeDir:              parentJS,
		jetstreamPath:         nestedJS,
		resetRemovedStorePath: parentJS,
	}
	storeReservations[nestedKey] = res
	capture := captureAliasMutationLocked(parentJS)
	// Release without publishing (simulating a failed nested reset after RemoveAll).
	commitReservationReleaseLocked(nestedKey, nil, false)
	tail, tailOK := publicationAliasMutationLogTailLocked(capture)
	storeReserveMu.Unlock()

	if !tailOK || len(tail) != 1 || tail[0].target != nestedJS || tail[0].removedTarget != parentJS {
		t.Fatalf("release alias-mutation tail = (ok=%t, %+v), want [{target:%q removedTarget:%q}]", tailOK, tail, nestedJS, parentJS)
	}
	if ok, _ := publicationGlobalRevProvenUnrelated(capture, parentJS, time.Now().Add(2*time.Second)); ok {
		t.Fatal("failed nested reset release omitted resetRemovedStorePath and let parent publisher keep stale snapshot")
	}
}
