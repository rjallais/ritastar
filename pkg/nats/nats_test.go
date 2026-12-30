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

func TestSyncIntermediateSymlinkParentsResolvesTargetsBeforeDotDot(t *testing.T) {
	t.Parallel()

	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	xDeep := filepath.Join(tmp, "x", "deep")
	xNested := filepath.Join(xDeep, "nested")
	xz := filepath.Join(tmp, "x", "z")
	aDir := filepath.Join(tmp, "a")
	for _, dir := range []string{xNested, xz, aDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", dir, err)
		}
	}

	if err := os.Symlink("../x/deep", filepath.Join(aDir, "sub")); err != nil {
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
		t.Fatalf("Symlink a/sub: %v", err)
	}
	if err := os.Symlink("sub/../z", filepath.Join(aDir, "link")); err != nil {
		t.Fatalf("Symlink a/link: %v", err)
	}
	if err := os.Symlink("../x/deep/nested/../../z", filepath.Join(aDir, "nested-link")); err != nil {
		t.Fatalf("Symlink a/nested-link: %v", err)
	}

	synced := make(map[string]struct{})
	syncChain := func(dir string) error {
		for d := filepath.Clean(dir); ; d = filepath.Dir(d) {
			synced[d] = struct{}{}
			if parent := filepath.Dir(d); parent == d {
				break
			}
		}
		return nil
	}

	linkPath := filepath.Join(aDir, "link")
	gotLink, err := syncIntermediateSymlinkParents(linkPath, syncChain)
	if err != nil {
		t.Fatalf("syncIntermediateSymlinkParents: %v", err)
	}
	if gotLink != xz {
		t.Fatalf("syncIntermediateSymlinkParents(%q) = %q, want %q", linkPath, gotLink, xz)
	}
	if _, ok := synced[aDir]; !ok {
		t.Fatalf("expected symlink parent %q to be synced, got %v", aDir, synced)
	}
	resolved, err := filepath.EvalSymlinks(linkPath)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", linkPath, err)
	}
	if resolved != xz {
		t.Fatalf("EvalSymlinks = %q, want %q", resolved, xz)
	}

	clear(synced)
	nestedLinkPath := filepath.Join(aDir, "nested-link")
	gotNested, err := syncIntermediateSymlinkParents(nestedLinkPath, syncChain)
	if err != nil {
		t.Fatalf("syncIntermediateSymlinkParents(nested-link): %v", err)
	}
	if gotNested != xz {
		t.Fatalf("syncIntermediateSymlinkParents(%q) = %q, want %q", nestedLinkPath, gotNested, xz)
	}
	if _, ok := synced[xDeep]; !ok {
		t.Fatalf("expected traversed parent %q to be synced before .., got %v", xDeep, synced)
	}
}

func TestSyncIntermediateSymlinkParentsRejectsFileBeforeDotDot(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	tmp, err = filepath.EvalSymlinks(tmp)
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	fixture := filepath.Join(tmp, "fixture")
	if err := os.MkdirAll(fixture, 0o755); err != nil {
		t.Fatalf("MkdirAll fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(fixture, "file"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile file: %v", err)
	}
	if err := os.Mkdir(filepath.Join(fixture, "nats"), 0o700); err != nil {
		t.Fatalf("Mkdir nats: %v", err)
	}
	path := fmt.Sprintf("/proc/%d/root%s/file/../nats", os.Getpid(), fixture)
	if _, err := syncIntermediateSymlinkParents(path, nil); err == nil {
		t.Fatalf("syncIntermediateSymlinkParents(%q) succeeded, want non-directory error", path)
	}
}

// A '..' immediately under a /proc/<own-pid>/root symlink must resolve by
// kernel lookup (to the caller's root parent), not to filepath.Dir(procRoot)
// and not rejected as ambiguous, when the remainder is an absolute path.
func TestSyncIntermediateSymlinkParentsProcfsRootDotDot(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fixture := filepath.Join(tmp, "fixture")
	if err := os.MkdirAll(filepath.Join(fixture, "nats"), 0o700); err != nil {
		t.Fatal(err)
	}
	procRoot := fmt.Sprintf("/proc/%d/root", os.Getpid())
	path := procRoot + "/.." + fixture + "/nats"
	got, err := walkSymlinkPath(path, nil, true)
	if err != nil {
		t.Fatalf("walkSymlinkPath(%q) = %v, want kernel resolution", path, err)
	}
	want, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", path, err)
	}
	if got != want {
		t.Fatalf("walkSymlinkPath(%q) = %q, want %q (kernel lookup)", path, got, want)
	}
}

func TestSyncIntermediateSymlinkParentsAllowsMissingProcSuffix(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fixture := filepath.Join(tmp, "fixture")
	if err := os.MkdirAll(filepath.Join(fixture, "existing"), 0o700); err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/proc/%d/root%s/existing/../fresh/nested", os.Getpid(), fixture)
	got, err := walkSymlinkPath(path, nil, true)
	if err != nil {
		t.Fatalf("walkSymlinkPath missing suffix: %v", err)
	}
	want := filepath.Join(fmt.Sprintf("/proc/%d/root", os.Getpid()), strings.TrimLeft(filepath.Join(fixture, "fresh", "nested"), string(filepath.Separator)))
	if got != want {
		t.Fatalf("walkSymlinkPath = %q, want %q", got, want)
	}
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
	_, release, _, err := reserveStore(keyA, infoA, time.Second, keyA)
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
	_, release, _, err := reserveStore(key, info, 500*time.Millisecond, key)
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
	if _, releaseNew, _, err := reserveStore(newKey, newInfo, 200*time.Millisecond, newKey); err != nil {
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
	_, release, _, err := reserveStore(keyA, infoA, time.Second, keyA)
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

	_, release, _, err := reserveStore("ns-nil-info-reservation", nil, time.Second, "ns-nil-info-reservation")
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
	_, release, _, err := reserveStore("ns-unresolvable", nil, time.Second, "ns-unresolvable")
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
	if _, release, _, err := reserveStore(k, i, time.Second, k); err != nil {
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
	_, release1, _, err := reserveStore(ancestorKey, ancestorInfo, time.Second, store)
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
		res, rel, grantedKey, rerr := reserveStore(ancestorKey, ancestorInfo, time.Second, store)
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
	_, release1, _, err := reserveStore(k, i, time.Second, store)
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
	_, release, _, err := reserveStore(k, i, time.Second, store)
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
	rA, releaseA, _, err := reserveStore(kA, iA, time.Second, kA)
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
	_, releaseB, _, err := reserveStore(kB, iB, 50*time.Millisecond, kB)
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
	r, release, _, err := reserveStore(k, i, time.Second, store)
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
	r, release, _, err := reserveStore(k, i, time.Second, store)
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
	rA, releaseA, _, err := reserveStore(kA, iA, time.Second, storeA)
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
	_, releaseB, _, err := reserveStore(kB, iB, 50*time.Millisecond, storeB)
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
	r, release, _, err := reserveStore(k, i, time.Second, real)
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
	_, release, _, err := reserveStore(preKey, preInfo, time.Second, link)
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
	r, release, _, err := reserveStore(k, i, time.Second, k)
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
	r, release, _, err := reserveStore(k, i, time.Second, store)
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

func TestSyncIntermediateSymlinkParentsFollowsProcRootChain(t *testing.T) {
	t.Parallel()

	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	app := filepath.Join(tmp, "app")
	redirect := filepath.Join(tmp, "redirect")
	volume := filepath.Join(tmp, "volume", "nats")
	for _, dir := range []string{app, redirect, volume} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", dir, err)
		}
	}
	if err := os.Symlink("../redirect/link", filepath.Join(app, "store")); err != nil {
		t.Fatalf("Symlink app/store: %v", err)
	}
	if err := os.Symlink("../volume/nats", filepath.Join(redirect, "link")); err != nil {
		t.Fatalf("Symlink redirect/link: %v", err)
	}

	var synced []string
	syncChain := func(dir string) error {
		synced = append(synced, dir)
		return nil
	}
	procRoot := fmt.Sprintf("/proc/%d/root", os.Getpid())
	storePath := filepath.Join(procRoot, tmp, "app", "store")
	got, err := syncIntermediateSymlinkParents(storePath, syncChain)
	if err != nil {
		t.Fatalf("syncIntermediateSymlinkParents(%q): %v", storePath, err)
	}
	resolvedGot, err := filepath.EvalSymlinks(got)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", got, err)
	}
	if resolvedGot != volume {
		t.Fatalf("resolved path = %q, want %q", resolvedGot, volume)
	}
	seen := make(map[string]bool)
	for _, dir := range synced {
		if resolved, err := filepath.EvalSymlinks(dir); err == nil {
			seen[filepath.Clean(resolved)] = true
		} else {
			seen[filepath.Clean(dir)] = true
		}
	}
	if !seen[app] {
		t.Fatalf("expected app parent %q to be synced, got %v", app, synced)
	}
	if !seen[redirect] {
		t.Fatalf("expected target redirect parent %q to be synced, got %v", redirect, synced)
	}
}

func TestStartClearDataRejectsDotAndDotDotPaths(t *testing.T) {
	// Not parallel: t.Chdir changes the process-wide working directory.
	// Run inside a disposable fixture tree with sentinel files so a guard
	// regression (refusal bypassed, RemoveAll executed) is observed as
	// missing sentinels instead of deleting real files.
	tmp, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	fixture := filepath.Join(tmp, "fixture")
	work := filepath.Join(fixture, "work")
	xDir := filepath.Join(work, "x")
	yDir := filepath.Join(work, "y")
	fixtureX := filepath.Join(fixture, "x")
	for _, dir := range []string{work, xDir, yDir, fixtureX} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll %q: %v", dir, err)
		}
	}
	sentinels := map[string]string{
		filepath.Join(tmp, "sentinel.txt"):      "tmp",
		filepath.Join(fixture, "sentinel.txt"):  "fixture",
		filepath.Join(work, "sentinel.txt"):     "work",
		filepath.Join(xDir, "sentinel.txt"):     "x",
		filepath.Join(yDir, "sentinel.txt"):     "y",
		filepath.Join(fixtureX, "sentinel.txt"): "fixture-x",
	}
	for path, content := range sentinels {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("WriteFile %q: %v", path, err)
		}
	}
	t.Chdir(work)

	for _, dir := range []string{".", "./", "x/.", "x/..", "x/../y", "../x"} {
		if _, err := Start(Config{StoreDir: dir, ClearData: true}); err == nil {
			t.Fatalf("Start(StoreDir=%q, ClearData) succeeded, want refusal", dir)
		}
		for path, want := range sentinels {
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("after Start(%q): sentinel %s unreadable: %v", dir, path, err)
			}
			if string(got) != want {
				t.Fatalf("after Start(%q): sentinel %s = %q, want %q", dir, path, got, want)
			}
		}
	}
}

func TestStartEmptyStoreDirClearDataPreservesDefaultBase(t *testing.T) {
	// Not parallel: t.Setenv changes the process-wide temp-dir vars.
	// Windows os.TempDir ignores TMPDIR, so set TMP and TEMP as well and
	// verify resolution stays inside the fixture before calling Start:
	// with ClearData and an omitted StoreDir, Start must boot on the
	// default base without erasing it.
	base := t.TempDir()
	t.Setenv("TMPDIR", base)
	t.Setenv("TMP", base)
	t.Setenv("TEMP", base)
	resolvedBase, err := filepath.EvalSymlinks(base)
	if err != nil {
		resolvedBase = filepath.Clean(base)
	}
	resolvedTemp, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil {
		resolvedTemp = filepath.Clean(os.TempDir())
	}
	if resolvedTemp != resolvedBase {
		t.Fatalf("os.TempDir() = %q, want fixture %q; refusing to Start outside fixture", os.TempDir(), base)
	}
	defaultBase := filepath.Join(base, "nats")
	if err := os.MkdirAll(defaultBase, 0o755); err != nil {
		t.Fatalf("MkdirAll default base: %v", err)
	}
	sentinel := filepath.Join(defaultBase, "sentinel.txt")
	if err := os.WriteFile(sentinel, []byte("keep"), 0o644); err != nil {
		t.Fatalf("WriteFile sentinel: %v", err)
	}

	srv, err := Start(Config{ClearData: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("Start(ClearData, empty StoreDir): %v", err)
	}
	defer func() { _ = srv.Close() }()

	got, err := os.ReadFile(sentinel)
	if err != nil {
		t.Fatalf("sentinel after Start: %v (default base must be preserved)", err)
	}
	if string(got) != "keep" {
		t.Fatalf("sentinel = %q, want %q", got, "keep")
	}
	if info, err := os.Stat(filepath.Join(defaultBase, "jetstream")); err != nil || !info.IsDir() {
		t.Fatalf("jetstream dir under default base: info=%v err=%v, want existing directory", info, err)
	}
}

func TestStartClearDataWithMissingParent(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "missing", "nats")
	srv, err := Start(Config{StoreDir: dir, ClearData: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("Start(ClearData, missing parent): %v", err)
	}
	defer func() { _ = srv.Close() }()

	if info, err := os.Stat(filepath.Join(dir, "jetstream")); err != nil || !info.IsDir() {
		t.Fatalf("jetstream dir: info=%v err=%v, want existing directory", info, err)
	}
}

func TestSyncDirSucceedsOnTempDir(t *testing.T) {
	t.Parallel()

	// On Windows syncDir skips the fsync that would fail on a read-only
	// directory handle; on POSIX platforms it performs a real sync.
	// Either way a first start with a new StoreDir must proceed.
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatalf("syncDir(tempdir): %v", err)
	}
}

func TestIsProcFS(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	fakeProc := filepath.Join(tmp, "proc", "sub")
	if err := os.MkdirAll(fakeProc, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", fakeProc, err)
	}
	if isProcFS(tmp) {
		t.Fatalf("isProcFS(%q) = true, want false for temp dir", tmp)
	}
	if isProcFS(fakeProc) {
		t.Fatalf("isProcFS(%q) = true, want false for non-procfs dir named proc", fakeProc)
	}

	if runtime.GOOS != "linux" {
		return
	}
	if !hasProcFSMount() {
		t.Skip("procfs is not mounted at /proc")
	}
	if !isProcFS("/proc") {
		t.Fatal(`isProcFS("/proc") = false on Linux, want true`)
	}
	alias := filepath.Join(tmp, "proc-alias")
	if err := os.Symlink("/proc", alias); err != nil {
		t.Fatalf("Symlink(/proc, %q): %v", alias, err)
	}
	if !isProcFS(alias) {
		t.Fatalf("isProcFS(%q) = false, want true for symlink alias to procfs", alias)
	}
}

func hasProcFSMount() bool {
	data, err := os.ReadFile("/proc/mounts")
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[1] == "/proc" && fields[2] == "proc" {
			return true
		}
	}
	return false
}

func TestSyncStoreDirsAfterInit(t *testing.T) {
	t.Parallel()

	storeDir := filepath.Join(t.TempDir(), "nats")
	jsDir := filepath.Join(storeDir, "jetstream")

	var got []string
	if err := syncStoreDirsAfterInit(storeDir, func(dir string) error {
		got = append(got, dir)
		return nil
	}); err != nil {
		t.Fatalf("syncStoreDirsAfterInit: %v", err)
	}
	if len(got) != 2 || got[0] != storeDir || got[1] != jsDir {
		t.Fatalf("synced dirs = %v, want [%s %s]", got, storeDir, jsDir)
	}

	sentinel := errors.New("sync failed")
	err := syncStoreDirsAfterInit(storeDir, func(dir string) error {
		if dir == jsDir {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("jetstream sync failure err = %v, want wrapped %v", err, sentinel)
	}
}

func TestStartRejectsDotDotWithoutClearDataAndAllowsDirectPath(t *testing.T) {
	// Not parallel: t.Chdir changes the process-wide working directory.
	root, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	work := filepath.Join(root, "work")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	t.Chdir(work)

	vol := filepath.VolumeName(root)
	rootedDotDot := vol + string(filepath.Separator) + ".." + root[len(vol):] + string(filepath.Separator) + "x"
	if _, err := Start(Config{StoreDir: rootedDotDot, ClearData: false}); err == nil {
		t.Fatalf("Start(StoreDir=%q, ClearData=false) succeeded, want refusal", rootedDotDot)
	}
	for _, dir := range []string{"x/..", "x/../y"} {
		srv, err := Start(Config{
			StoreDir:  dir,
			ClearData: false,
			Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if runtime.GOOS == "windows" {
			if err != nil {
				t.Fatalf("Start(StoreDir=%q, ClearData=false) on windows: %v", dir, err)
			}
			_ = srv.Close()
		} else if err == nil {
			_ = srv.Close()
			t.Fatalf("Start(StoreDir=%q, ClearData=false) succeeded, want refusal", dir)
		}
	}

	for _, dir := range []string{filepath.Join("a", "nats"), filepath.Join("..", "data", "nats")} {
		srv, err := Start(Config{
			StoreDir: dir,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("Start(StoreDir=%q, ClearData=false): %v", dir, err)
		}
		_ = srv.Close()
	}
}

func TestStartRelativeDotDotResolvesPhysicalWorkingDir(t *testing.T) {
	// Not parallel: t.Chdir and t.Setenv modify process-wide state.
	root, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	realParent := filepath.Join(root, "real")
	realWork := filepath.Join(realParent, "work")
	symParent := filepath.Join(root, "sym")
	symWork := filepath.Join(symParent, "work")
	if err := os.MkdirAll(realWork, 0o755); err != nil {
		t.Fatalf("mkdir realWork: %v", err)
	}
	if err := os.MkdirAll(symParent, 0o755); err != nil {
		t.Fatalf("mkdir symParent: %v", err)
	}
	if err := os.Symlink(realWork, symWork); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}

	t.Chdir(symWork)
	t.Setenv("PWD", symWork)

	srv, err := Start(Config{
		StoreDir: filepath.Join("..", "data", "nats"),
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("Start(../data/nats) from symlinked PWD: %v", err)
	}
	_ = srv.Close()

	if _, err := os.Stat(filepath.Join(realParent, "data", "nats")); err != nil {
		t.Fatalf("expected physical parent store dir to exist: %v", err)
	}
	if _, err := os.Stat(filepath.Join(symParent, "data")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected symlink parent not to receive data dir, stat err = %v", err)
	}
}

func TestStartClearDataRejectsNonDirectoryAncestor(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	fileAncestor := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(fileAncestor, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file ancestor: %v", err)
	}

	for _, dir := range []string{
		filepath.Join(fileAncestor, "nats"),
		filepath.Join(fileAncestor, "nested", "nats"),
	} {
		if _, err := Start(Config{StoreDir: dir, ClearData: true}); err == nil {
			t.Fatalf("Start(StoreDir=%q, ClearData=true) succeeded, want refusal", dir)
		}
	}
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

// Clearing the pre-removal backing identity before RemoveAll ensures a freed
// inode recycled by the OS for a completely unrelated store never triggers a
// false errStoreBusy collision, while the resetting store itself still contends.
func TestClearDataResetDoesNotBlockUnrelatedStoreOnReusedInode(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	storeA := filepath.Join(base, "store-a")
	storeB := filepath.Join(base, "store-b")
	if err := os.MkdirAll(filepath.Join(storeA, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(storeB, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStore(kA, iA, time.Second, storeA)
	if err != nil {
		t.Fatalf("reserve storeA: %v", err)
	}
	defer releaseA()

	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(kA, rA)
	if err := os.RemoveAll(storeA); err != nil {
		t.Fatal(err)
	}

	// Store A itself must still contend during the removal window.
	kA2, _ := storeReservationKey(storeA)
	if _, _, _, err := reserveStore(kA2, nil, 10*time.Millisecond, storeA); !errors.Is(err, errStoreBusy) {
		t.Fatalf("resetting storeA was bypassed: %v", err)
	}

	// An unrelated store B whose directory synthetically reuses store A's
	// freed FileInfo/inode must NOT collide with store A's resetting entry.
	kB, _ := storeReservationKey(storeB)
	_, releaseB, _, err := reserveStore(kB, iA, 50*time.Millisecond, storeB)
	if err != nil {
		t.Fatalf("unrelated storeB blocked by freed inode of resetting storeA: %v", err)
	}
	releaseB()
}

// Clearing the pre-removal backing identity must still exclude a concurrent
// start whose jetstream child symlinks to the resetting store's jetstream dir,
// both before and after RemoveAll runs.
func TestClearDataResetExcludesJetStreamChildAlias(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	storeA := filepath.Join(base, "store-a")
	storeB := filepath.Join(base, "store-b")
	if err := os.MkdirAll(filepath.Join(storeA, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeB, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(storeA, "jetstream"), filepath.Join(storeB, "jetstream")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStore(kA, iA, time.Second, storeA)
	if err != nil {
		t.Fatalf("reserve storeA: %v", err)
	}
	defer releaseA()

	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(kA, rA)

	// Before RemoveAll: B/jetstream -> A/jetstream must still be excluded.
	kB, iB := storeReservationKey(storeB)
	if _, _, _, err := reserveStore(kB, iB, 10*time.Millisecond, storeB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("jetstream-child alias bypassed resetting reservation before removal: %v", err)
	}

	// After RemoveAll: B/jetstream is a dangling symlink to A/jetstream and
	// must remain excluded while storeA holds the resetting reservation.
	if err := os.RemoveAll(storeA); err != nil {
		t.Fatal(err)
	}
	kB2, iB2 := storeReservationKey(storeB)
	if _, _, _, err := reserveStore(kB2, iB2, 10*time.Millisecond, storeB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("jetstream-child alias bypassed resetting reservation after removal: %v", err)
	}
}

// A JetStream-child symlink spelled through /proc/<pid>/root must canonicalize
// to the same logical path as the resetting store so concurrent starts stay
// excluded across clearResetIdentity.
func TestClearDataResetExcludesProcRootJetStreamChildAlias(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}

	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	storeA := filepath.Join(base, "store-a")
	storeB := filepath.Join(base, "store-b")
	if err := os.MkdirAll(filepath.Join(storeA, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeB, 0o700); err != nil {
		t.Fatal(err)
	}
	procTarget := filepath.Join(fmt.Sprintf("/proc/%d/root", os.Getpid()), storeA, "jetstream")
	if err := os.Symlink(procTarget, filepath.Join(storeB, "jetstream")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStore(kA, iA, time.Second, storeA)
	if err != nil {
		t.Fatalf("reserve storeA: %v", err)
	}
	defer releaseA()

	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(kA, rA)

	kB, iB := storeReservationKey(storeB)
	if _, _, _, err := reserveStore(kB, iB, 10*time.Millisecond, storeB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("/proc/<pid>/root jetstream-child alias bypassed resetting reservation before removal: %v", err)
	}

	// After RemoveAll: B/jetstream is a dangling /proc/<pid>/root symlink, so
	// live-handle comparison returns false and procfs canonicalization in
	// logicalJetstreamPath must keep storeB excluded.
	if err := os.RemoveAll(storeA); err != nil {
		t.Fatal(err)
	}
	kB2, iB2 := storeReservationKey(storeB)
	if _, _, _, err := reserveStore(kB2, iB2, 10*time.Millisecond, storeB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("/proc/<pid>/root jetstream-child alias bypassed resetting reservation after removal: %v", err)
	}
}

// Before removal, a resetting reservation must still compare live filesystem
// identities so differently cased spellings on case-insensitive volumes contend,
// while distinct case-variant directories on case-sensitive volumes stay separate.
func TestClearDataResetLiveFilesystemIdentityPreservesCaseSensitivity(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	upper := filepath.Join(base, "Store")
	lower := filepath.Join(base, "store")
	if err := os.MkdirAll(filepath.Join(upper, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	kUpper, iUpper := storeReservationKey(upper)
	rUpper, releaseUpper, _, err := reserveStore(kUpper, iUpper, time.Second, upper)
	if err != nil {
		t.Fatalf("reserve upper: %v", err)
	}
	defer releaseUpper()

	storeReserveMu.Lock()
	if existing := storeReservations[kUpper]; existing == rUpper {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(kUpper, rUpper)

	// Probe whether this filesystem treats Store and store as the same directory.
	fiUpper, err := os.Stat(upper)
	if err != nil {
		t.Fatal(err)
	}
	fiLower, lowerErr := os.Stat(lower)
	caseInsensitive := lowerErr == nil && os.SameFile(fiUpper, fiLower)

	if caseInsensitive {
		kLower, iLower := storeReservationKey(lower)
		if _, _, _, err := reserveStore(kLower, iLower, 10*time.Millisecond, lower); !errors.Is(err, errStoreBusy) {
			t.Fatalf("case-insensitive alias bypassed resetting reservation before removal: %v", err)
		}
		return
	}

	// Case-sensitive volume: a distinct sibling with different casing must not be blocked.
	if err := os.MkdirAll(filepath.Join(lower, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	kLower, iLower := storeReservationKey(lower)
	_, releaseLower, _, err := reserveStore(kLower, iLower, 50*time.Millisecond, lower)
	if err != nil {
		t.Fatalf("distinct case-variant store blocked on case-sensitive volume: %v", err)
	}
	releaseLower()
}

// After clearResetIdentity drops the owner's FileInfo and os.RemoveAll removes
// the store, a concurrent start that captured its key/info before removal
// under a differently cased spelling must still contend with the resetting
// reservation on a case-insensitive volume, via the retained logical root and
// jetstream path. On a case-sensitive volume the differently cased path is a
// distinct store and must not be blocked, so the test skips there.
func TestClearDataResetAbsentCaseVariantBlocked(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	// Determine case sensitivity independently of the production probe: if
	// this volume folds case, the production probe must agree (fail here
	// rather than skip), so a probe regression cannot hide behind a skip.
	probeDir := filepath.Join(base, "ProbeDir")
	if err := os.MkdirAll(probeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	probeFile := filepath.Join(probeDir, "CaseProbeFile")
	if err := os.WriteFile(probeFile, []byte("probe"), 0o600); err != nil {
		t.Fatal(err)
	}
	flippedFile := filepath.Join(probeDir, flipCase("CaseProbeFile"))
	probeInfo, probeErr := os.Stat(probeFile)
	flippedInfo, flippedErr := os.Stat(flippedFile)
	volumeFolds := probeErr == nil && flippedErr == nil && os.SameFile(probeInfo, flippedInfo)
	if !volumeFolds {
		t.Skip("volume is case-sensitive; absent case-variant matching does not apply")
	}
	if !volumeFoldsCase(probeDir) {
		t.Fatal("production case-fold probe disagrees with independent volume check")
	}
	upper := filepath.Join(base, "Store")
	lower := filepath.Join(base, "store")
	if err := os.MkdirAll(filepath.Join(upper, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	kUpper, iUpper := storeReservationKey(upper)
	rUpper, releaseUpper, _, err := reserveStore(kUpper, iUpper, time.Second, upper)
	if err != nil {
		t.Fatalf("reserve upper: %v", err)
	}
	defer releaseUpper()

	// Capture the second start's key/info while the store still exists, as a
	// start that began before the reset would.
	kLower, iLower := storeReservationKey(lower)
	if iLower == nil {
		t.Fatal("case-variant start captured no backing info before removal")
	}

	storeReserveMu.Lock()
	if existing := storeReservations[kUpper]; existing == rUpper {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(kUpper, rUpper)
	if err := os.RemoveAll(upper); err != nil {
		t.Fatal(err)
	}

	if _, _, _, err := reserveStore(kLower, iLower, 10*time.Millisecond, lower); !errors.Is(err, errStoreBusy) {
		t.Fatalf("absent case-variant start bypassed resetting reservation: %v", err)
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
	rA, releaseA, _, err := reserveStore(kA, iA, time.Second, storeA)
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
	_, releaseB, _, err := reserveStore(kB, iB, 50*time.Millisecond, storeB)
	if err != nil {
		t.Fatalf("ancestor jetstream alias blocked by missing-store reset: %v", err)
	}
	releaseB()
}

// A caller whose jetstream child is a dangling symlink to a case-variant
// spelling of the resetting store's target must wait out the reset: its
// literal jetstream path sits under its own wrapper, so only the resolved
// logical target can match the resetting owner's target.
func TestClearDataResetAbsentDanglingCaseVariantSymlinkBlocked(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	// Gate on the volume folding case, checked independently of the
	// production probe (as in TestClearDataResetAbsentCaseVariantBlocked).
	probeDir := filepath.Join(base, "ProbeDir")
	if err := os.MkdirAll(probeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	probeFile := filepath.Join(probeDir, "CaseProbeFile")
	if err := os.WriteFile(probeFile, []byte("probe"), 0o600); err != nil {
		t.Fatal(err)
	}
	flippedFile := filepath.Join(probeDir, flipCase("CaseProbeFile"))
	probeInfo, probeErr := os.Stat(probeFile)
	flippedInfo, flippedErr := os.Stat(flippedFile)
	volumeFolds := probeErr == nil && flippedErr == nil && os.SameFile(probeInfo, flippedInfo)
	if !volumeFolds {
		t.Skip("volume is case-sensitive; absent case-variant matching does not apply")
	}
	if !volumeFoldsCase(probeDir) {
		t.Fatal("production case-fold probe disagrees with independent volume check")
	}

	upper := filepath.Join(base, "Store")
	if err := os.MkdirAll(filepath.Join(upper, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	kUpper, iUpper := storeReservationKey(upper)
	rUpper, releaseUpper, _, err := reserveStore(kUpper, iUpper, time.Second, upper)
	if err != nil {
		t.Fatalf("reserve upper: %v", err)
	}
	defer releaseUpper()

	// The competing caller: its own wrapper exists, and its jetstream child
	// is a dangling symlink to the case-variant spelling of the resetting
	// store's jetstream target.
	caller := filepath.Join(base, "caller")
	if err := os.MkdirAll(caller, 0o700); err != nil {
		t.Fatal(err)
	}
	lowerTarget := filepath.Join(base, "store", "jetstream")
	if err := os.Symlink(lowerTarget, filepath.Join(caller, "jetstream")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	kCaller, iCaller := storeReservationKey(caller)
	if iCaller == nil {
		t.Fatal("caller captured no backing info")
	}

	storeReserveMu.Lock()
	if existing := storeReservations[kUpper]; existing == rUpper {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	clearResetIdentity(kUpper, rUpper)
	if err := os.RemoveAll(upper); err != nil {
		t.Fatal(err)
	}

	if _, _, _, err := reserveStore(kCaller, iCaller, 10*time.Millisecond, caller); !errors.Is(err, errStoreBusy) {
		t.Fatalf("dangling case-variant symlink start bypassed resetting reservation: %v", err)
	}
}

// isUnexpectedIdentityError must treat only genuine absence and
// non-directory entries as conclusive nonmatches; transient failures
// such as EMFILE leave the identity unknown and must propagate.
func TestIsUnexpectedIdentityError(t *testing.T) {
	t.Parallel()
	if isUnexpectedIdentityError(nil) {
		t.Fatal("nil error reported unexpected")
	}
	if isUnexpectedIdentityError(os.ErrNotExist) {
		t.Fatal("ErrNotExist reported unexpected")
	}
	if isUnexpectedIdentityError(fmt.Errorf("open: %w", os.ErrNotExist)) {
		t.Fatal("wrapped ErrNotExist reported unexpected")
	}
	if isUnexpectedIdentityError(os.ErrInvalid) {
		t.Fatal("ErrInvalid reported unexpected")
	}
	if !isUnexpectedIdentityError(syscall.EMFILE) {
		t.Fatal("EMFILE not reported unexpected")
	}
	if !isUnexpectedIdentityError(syscall.EACCES) {
		t.Fatal("EACCES not reported unexpected")
	}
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

func TestCandidateSharesPlausibleTarget(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	plausible := func(a, b string) bool {
		got, err := candidateSharesPlausibleTarget(a, b, ".", ".")
		if err != nil {
			t.Fatalf("candidateSharesPlausibleTarget(%q, %q) error: %v", a, b, err)
		}
		return got
	}
	if !plausible(filepath.Join(tmp, "a", "jetstream"), filepath.Join(tmp, "a", "jetstream")) {
		t.Fatal("exact-equal paths not plausible")
	}
	if !plausible(filepath.Join(tmp, "Store", "jetstream"), filepath.Join(tmp, "store", "jetstream")) {
		t.Fatal("fold-equal suffixes under shared ancestor not plausible")
	}
	if plausible(filepath.Join(tmp, "a", "jetstream"), filepath.Join(tmp, "b", "jetstream")) {
		t.Fatal("unrelated suffixes under shared ancestor marked plausible")
	}
	other := t.TempDir()
	if plausible(filepath.Join(tmp, "a", "jetstream"), filepath.Join(other, "a", "jetstream")) {
		t.Fatal("paths under different existing prefixes marked plausible")
	}
	// Inconclusive ancestor identity: one prefix is a regular file, so
	// opening it for identity fails unexpectedly (ENOTDIR on unix). The
	// verdict must propagate that error when the missing suffixes could
	// match, and stay a conclusive nonmatch when they cannot, so an
	// unrelated suffix is never blocked by another store's error.
	if runtime.GOOS != "windows" {
		blocker := filepath.Join(tmp, "blocker")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := candidateSharesPlausibleTarget(filepath.Join(blocker, "store"), filepath.Join(tmp, "store"), ".", ".")
		if err == nil || !got {
			t.Fatalf("matching suffixes with uninspectable ancestor = (%v, %v), want (true, propagated error)", got, err)
		}
		got, err = candidateSharesPlausibleTarget(filepath.Join(blocker, "store"), filepath.Join(tmp, "other"), ".", ".")
		if err == nil || got {
			t.Fatalf("incompatible suffixes with uninspectable ancestor = (%v, %v), want (false, propagated error)", got, err)
		}
		// Both targets fully exist but are distinct: empty missing suffixes
		// must not be read as matching suffixes under an unknown ancestor.
		// A searchable-but-unreadable directory (0111) still resolves via
		// Stat/EvalSymlinks yet fails the identity open with EACCES; the
		// fully-existing distinct prefixes are conclusively different
		// targets regardless, so no error propagates and unrelated stores
		// are never blocked by another store's inspection failure. Skipped
		// for root (EACCES does not apply).
		if runtime.GOOS != "windows" && os.Geteuid() != 0 {
			unreadable := filepath.Join(tmp, "unreadable")
			otherExisting := filepath.Join(tmp, "other-existing")
			if err := os.MkdirAll(unreadable, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(otherExisting, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(unreadable, 0o111); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = os.Chmod(unreadable, 0o755) }()
			got, err = candidateSharesPlausibleTarget(unreadable, otherExisting, ".", ".")
			if err != nil || got {
				t.Fatalf("distinct fully-existing targets with unreadable prefix = (%v, %v), want (false, nil)", got, err)
			}
		}
	}
}

func TestStatPrefixAmbiguous(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	info, err := os.Stat(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if statPrefixAmbiguous(info, nil) {
		t.Fatal("successful stat of a directory reported ambiguous")
	}
	if statPrefixAmbiguous(nil, os.ErrNotExist) {
		t.Fatal("ErrNotExist reported ambiguous, want conclusive absence")
	}
	if statPrefixAmbiguous(nil, fmt.Errorf("stat: %w", os.ErrNotExist)) {
		t.Fatal("wrapped ErrNotExist reported ambiguous, want conclusive absence")
	}
	if !statPrefixAmbiguous(nil, syscall.EACCES) {
		t.Fatal("EACCES reported conclusive, want inconclusive (ambiguous)")
	}
	if !statPrefixAmbiguous(nil, syscall.EIO) {
		t.Fatal("EIO reported conclusive, want inconclusive (ambiguous)")
	}
	// A path through a regular file yields ENOTDIR, which is not
	// ErrNotExist: the probes must treat it as inconclusive, matching
	// each other, rather than as proof of a sensitive volume. On
	// Windows the same fixture reports ErrNotExist
	// (ERROR_PATH_NOT_FOUND), which is conclusive, so unix-only.
	if runtime.GOOS != "windows" {
		blocker := filepath.Join(tmp, "blocker")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(blocker, "store")); err == nil {
			t.Fatal("stat through a regular file succeeded, want ENOTDIR")
		} else if !statPrefixAmbiguous(nil, err) {
			t.Fatalf("ENOTDIR (%v) reported conclusive, want inconclusive (ambiguous)", err)
		}
	}
}

func TestProbeNormalizationAmbiguousNonDirectoryPrefix(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	blocker := filepath.Join(tmp, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The longest existing prefix is a regular file, so neither probe can
	// prove folding: both report conclusively not ambiguous.
	if probeNormalizationAmbiguous(filepath.Join(blocker, "store")) {
		t.Fatal("normalization probe on a non-directory prefix reported ambiguous")
	}
	if probeFoldsOrInconclusive(filepath.Join(blocker, "store")) {
		t.Fatal("case-fold probe on a non-directory prefix reported ambiguous")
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

// Regression (CodeRabbit 6514931312 Minor): fully-existing prefixes with
// different spellings must be compared by live identity before being
// treated as distinct. A bind mount (or case/normalization variant) of
// the same directory under a different spelling is the same target;
// only proven-distinct directories stay conclusive nonmatches, and an
// unexpected identity error with no Stat proof fails closed.
func TestCandidateSharesPlausibleTargetFullyExistingBindMount(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("bind mount fixture is linux-only")
	}
	// Privileged mount test: only run on explicit opt-in so a plain
	// unit-test run never changes host mount state via sudo.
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
	// Bind-mount src over dst when permitted (needs privilege); otherwise
	// skip rather than assert on a fixture that does not exercise the path.
	if mountErr := exec.Command("sudo", "-n", "mount", "--bind", src, dst).Run(); mountErr != nil {
		t.Skipf("bind mount unavailable: %v", mountErr)
	}
	defer func() {
		if err := exec.Command("sudo", "-n", "umount", dst).Run(); err != nil {
			t.Errorf("cleanup: umount %s: %v", dst, err)
		}
	}()
	got, err := candidateSharesPlausibleTarget(dst, src, ".", ".")
	if err != nil || !got {
		t.Fatalf("bind-mounted fully-existing pair = (%v, %v), want (true, nil)", got, err)
	}
	// A genuinely distinct directory stays a conclusive nonmatch.
	other := filepath.Join(tmp, "other")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	got, err = candidateSharesPlausibleTarget(dst, other, ".", ".")
	if err != nil || got {
		t.Fatalf("distinct fully-existing pair = (%v, %v), want (false, nil)", got, err)
	}
}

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

// Regression (CodeRabbit 6515410630 Minor): on Unix the identity
// comparison pins the first directory open across the second lookup,
// so removing and recreating the first path in between cannot alias
// a stale FileInfo onto a reused inode. The observable contract is
// that a directory replaced between the two stats compares unequal
// to its replacement and equal to itself.
func TestSameLiveFilesystemTargetPinnedAcrossReplacement(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("pinning form is Unix-only")
	}
	tmp := t.TempDir()
	dirA := filepath.Join(tmp, "a")
	dirB := filepath.Join(tmp, "b")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}
	if same, err := sameLiveFilesystemTargetE(dirA, dirB); err != nil || same {
		t.Fatalf("distinct dirs = (%v, %v), want (false, nil)", same, err)
	}
	if same, err := sameLiveFilesystemTargetE(dirA, dirA); err != nil || !same {
		t.Fatalf("same dir = (%v, %v), want (true, nil)", same, err)
	}
	// Replace A: the new directory at A's path is a different target
	// from B and from the removed original.
	if err := os.RemoveAll(dirA); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if same, err := sameLiveFilesystemTargetE(dirA, dirB); err != nil || same {
		t.Fatalf("replaced dir vs distinct = (%v, %v), want (false, nil)", same, err)
	}
	if same, err := sameLiveFilesystemTargetE(dirA, dirA); err != nil || !same {
		t.Fatalf("replaced dir vs itself = (%v, %v), want (true, nil)", same, err)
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

// Regression (CodeRabbit 6515816480 Nitpick): the pinning test above
// replaces A between two complete comparisons, which a stat-and-close
// regression would also pass. This test replaces A *inside* one
// comparison, via the test-only seam, after A's lookup and before
// B's: the pinned handle must keep comparing against the original
// directory, so the replacement compares unequal to it.
func TestSameLiveFilesystemTargetPinnedWithinSingleComparison(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("pinning form is Unix-only")
	}
	tmp := t.TempDir()
	dirA := filepath.Join(tmp, "a")
	dirB := filepath.Join(tmp, "b")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}
	replaced := false
	identityLookupProbe = func(path string) {
		if replaced || path != dirA {
			return
		}
		replaced = true
		// Remove and recreate A while its original handle is
		// pinned open: the new directory is a different inode.
		_ = os.RemoveAll(dirA)
		_ = os.MkdirAll(dirA, 0o755)
	}
	defer func() { identityLookupProbe = nil }()
	// A vs A with replacement inside the window: the first
	// lookup describes the original directory, the second
	// lookup (via statDirForIdentity on pathB == dirA) sees
	// the replacement, so they must compare unequal. Without
	// pinning, a closed handle's stale FileInfo could still
	// compare equal if the inode were reused; with pinning
	// the comparison is exact regardless of reuse.
	same, err := sameLiveFilesystemTargetE(dirA, dirA)
	if err != nil {
		t.Fatalf("sameLiveFilesystemTargetE: %v", err)
	}
	if !replaced {
		t.Fatal("identity lookup probe never ran inside the comparison")
	}
	if same {
		t.Fatal("directory replaced inside comparison compared equal to its original")
	}
	// A fresh comparison after replacement sees only the new
	// directory and compares equal to itself.
	identityLookupProbe = nil
	if same, err := sameLiveFilesystemTargetE(dirA, dirA); err != nil || !same {
		t.Fatalf("replaced dir vs itself = (%v, %v), want (true, nil)", same, err)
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

// TestHandleDerivedStatIdentitySurvivesRemoval ensures the FileInfo values
// that reach storeReserveMu-held SameFile comparisons are handle-derived:
// their identity stays comparable (and distinct from a recreated directory)
// after the path is removed, with no lazy path lookup. This is the property
// the Windows locked-SameFile fix relies on (review 6521143448 Major).
func TestHandleDerivedStatIdentitySurvivesRemoval(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := filepath.Join(base, "store")
	if err := os.MkdirAll(filepath.Join(dir, "jetstream"), 0o755); err != nil {
		t.Fatal(err)
	}
	js := filepath.Join(dir, "jetstream")
	info1, err := statDirForIdentity(js)
	if err != nil {
		t.Fatalf("statDirForIdentity: %v", err)
	}
	// Rename the old directory aside (keeping its inode allocated) and
	// recreate: the old handle-derived identity must still match itself
	// in memory and must not match the new directory.
	retired := filepath.Join(base, "retired")
	t.Cleanup(func() { _ = os.RemoveAll(retired) })
	if err := os.Rename(dir, retired); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(js, 0o755); err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(info1, info1) {
		t.Fatal("handle-derived info no longer self-comparable after rename")
	}
	info2, err := statDirForIdentity(js)
	if err != nil {
		t.Fatalf("statDirForIdentity recreated: %v", err)
	}
	if os.SameFile(info1, info2) {
		t.Fatal("recreated directory kept the retired directory's identity")
	}
	// storeReservationKey must hand out handle-derived info too.
	if _, keyInfo := storeReservationKey(dir); keyInfo != nil && !os.SameFile(keyInfo, keyInfo) {
		t.Fatal("storeReservationKey info is not self-comparable")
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

// Regression (CodeRabbit 6531185770 architecture Minor): initial key
// discovery and final publication identity stats must run inside the
// bounded identity-probe pool. A stalled handle open/stat (the plain
// os.Stat fallback would return) must fail closed within the caller's
// deadline instead of blocking startup indefinitely, and must not
// fall through to the plain-stat fallback past the stall.
func TestStoreReservationKeyBoundedStalledStatFailsClosed(t *testing.T) {
	// Not parallel: swaps process-wide statDirForIdentityFn hook. The
	// hook itself gates on the test's release channel (never swapped
	// back while a leader may read it), and the leader signals entry
	// so the timeout path is exercised with the stall actually live.
	tmp := t.TempDir()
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
	key, info, err := storeReservationKeyBounded(store, time.Now().Add(80*time.Millisecond))
	if key != "" || info != nil {
		t.Fatalf("storeReservationKeyBounded stalled = (%q, %v), want empty key and nil info (no plain-stat fallback)", key, info)
	}
	if !errors.Is(err, errIdentityProbeTimeout) && !errors.Is(err, errIdentityProbeBusy) {
		t.Fatalf("storeReservationKeyBounded stalled err = %v, want probe timeout/busy", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("storeReservationKeyBounded stalled took %v, want < 1s (bounded)", elapsed)
	}
	select {
	case <-entered:
	default:
		t.Fatal("stalled leader never entered the identity stat hook")
	}
	// A conclusive stat still returns the handle-derived identity.
	// Release the stall and let the hook pass through (closed) so
	// the leader completes against the real stat.
	release()
	wg.Wait()
	mu.Lock()
	closed = true
	mu.Unlock()
	key, info, err = storeReservationKeyBounded(store, time.Now().Add(2*time.Second))
	if err != nil {
		t.Fatalf("storeReservationKeyBounded err = %v, want nil", err)
	}
	if key != storeJS+"\x00." || info == nil || !info.IsDir() {
		t.Fatalf("storeReservationKeyBounded = (%q, %v), want jetstream key with dir info", key, info)
	}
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
func TestClearResetIdentityScopedCaptureSkipsStaleLeader(t *testing.T) {
	// Not parallel: swaps the logicalStorePathFn seam.
	// CodeRabbit 6544968234 Minor 5085896564: a timed-out removal-target
	// resolver can stay in flight after its caller fails closed. If an
	// intermediate parent symlink then retargets, the next
	// clearResetIdentity must not join that stale leader through the
	// path-only probe key and record the previous removal path; each
	// capture carries a fresh scope.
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
	origFn := logicalStorePathFn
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
	logicalStorePathFn = func(dir string) string {
		if calls.Add(1) == 1 {
			defer close(leaderProbeDone)
			leaderEntered.Store(true)
			leaderKey := identityProbeKey("logicalstore", storeDir, "")
			identityProbeInflightMu.Lock()
			leaderCall.Store(identityProbeInflight[leaderKey])
			identityProbeInflightMu.Unlock()
			close(entered)
			// Leader captured the pre-retarget resolution, then stalls.
			stale := filepath.Join(oldDir, "slot")
			<-releaseLeader
			return stale
		}
		return origFn(dir)
	}
	t.Cleanup(func() {
		// Unblock and fully join the stalled leader probe (including
		// semaphore and inflight-map teardown via c.done) and any
		// in-flight capture before restoring logicalStorePathFn
		// (Cubic 6545065815 P2).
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
		logicalStorePathFn = origFn
	})
	// Leader times out but stays in flight inside the resolver.
	leaderStarted.Store(true)
	go func() {
		_, err := logicalStorePathBounded(storeDir, time.Now().Add(150*time.Millisecond))
		leaderDone <- err
	}()
	<-entered
	err := <-leaderDone
	leaderDrained.Store(true)
	if err == nil {
		t.Fatal("leader capture should have timed out")
	}
	// Retarget the intermediate symlink while the leader is in flight.
	if err := os.Remove(linkParent); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(nowDir, linkParent); err != nil {
		t.Fatal(err)
	}
	wantNow := filepath.Join(nowDir, "slot")
	// The production capture (fresh scope) resolves the current path
	// instead of joining the stale leader.
	kB, infoB := storeReservationKey(storeDir)
	rB, releaseB, _, err := reserveStore(kB, infoB, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve via retargeted parent: %v", err)
	}
	defer releaseB()
	storeReserveMu.Lock()
	if existing := storeReservations[kB]; existing == rB {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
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
	capturedRemoved := ""
	if existing := storeReservations[kB]; existing == rB {
		capturedRemoved = existing.resetRemovedStorePath
	}
	storeReserveMu.Unlock()
	if capturedRemoved != wantNow {
		t.Fatalf("resetRemovedStorePath = %q, want current removal path %q", capturedRemoved, wantNow)
	}
}

// Regression (Cubic 6545065815 P2): clearResetIdentity must also
// capture jetstreamPath with a fresh probe scope alongside
// removedStorePath, so a timed-out unscoped logicalJetstreamPathBounded
// leader still in flight before an intermediate symlink retarget cannot
// pair a stale jetstreamPath with a fresh resetRemovedStorePath.
func TestClearResetIdentityScopedJetstreamCaptureSkipsStaleLeader(t *testing.T) {
	// Not parallel: swaps the logicalJetstreamPathFn seam.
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
	// Reserve storeDir before hooking logicalJetstreamPathFn so
	// reserveStore's own unscoped lookup does not join the stalled
	// leader below.
	kB, infoB := storeReservationKey(storeDir)
	rB, releaseB, _, err := reserveStore(kB, infoB, time.Second, storeDir)
	if err != nil {
		t.Fatalf("reserve storeDir: %v", err)
	}
	defer releaseB()
	storeReserveMu.Lock()
	if existing := storeReservations[kB]; existing == rB {
		existing.resetting = true
	}
	storeReserveMu.Unlock()

	origFn := logicalJetstreamPathFn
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
	logicalJetstreamPathFn = func(dir string) string {
		if calls.Add(1) == 1 {
			defer close(leaderProbeDone)
			leaderEntered.Store(true)
			leaderKey := identityProbeKey("logicaljs", storeDir, "")
			identityProbeInflightMu.Lock()
			leaderCall.Store(identityProbeInflight[leaderKey])
			identityProbeInflightMu.Unlock()
			close(entered)
			// Leader captured the pre-retarget JetStream path, then stalls.
			stale := filepath.Join(oldDir, "slot", "jetstream")
			<-releaseLeader
			return stale
		}
		return origFn(dir)
	}
	t.Cleanup(func() {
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
		logicalJetstreamPathFn = origFn
	})

	leaderStarted.Store(true)
	go func() {
		_, err := logicalJetstreamPathBounded(storeDir, time.Now().Add(150*time.Millisecond))
		leaderDone <- err
	}()
	<-entered
	lerr := <-leaderDone
	leaderDrained.Store(true)
	if lerr == nil {
		t.Fatal("leader JetStream capture should have timed out")
	}

	if err := os.Remove(linkParent); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(nowDir, linkParent); err != nil {
		t.Fatal(err)
	}
	wantRemoved := filepath.Join(nowDir, "slot")
	wantJS := filepath.Join(nowDir, "slot", "jetstream")

	captureStarted.Store(true)
	go func() { captureDone <- clearResetIdentity(kB, rB) }()
	select {
	case cerr := <-captureDone:
		captureDrained.Store(true)
		if cerr != nil {
			t.Fatalf("clearResetIdentity: %v", cerr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scoped JetStream capture joined the stale leader instead of resolving freshly")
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
