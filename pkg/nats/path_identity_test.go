package nats

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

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
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, storeA)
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
	_, releaseB, _, err := reserveStoreUnblocked(t, kB, iA, storeB)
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
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, storeA)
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
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, storeA)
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
	rUpper, releaseUpper, _, err := reserveStoreUnblocked(t, kUpper, iUpper, upper)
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
	_, releaseLower, _, err := reserveStoreUnblocked(t, kLower, iLower, lower)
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
	rUpper, releaseUpper, _, err := reserveStoreUnblocked(t, kUpper, iUpper, upper)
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
	rUpper, releaseUpper, _, err := reserveStoreUnblocked(t, kUpper, iUpper, upper)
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

func TestLiveAliasPathsAndSplitExistingPrefix(t *testing.T) {
	t.Parallel()

	if filepath.Separator == '/' {
		gotStore, gotJS := liveAliasPaths("/ritastar-missing-root-xyz/store")
		if strings.HasPrefix(gotStore, "//") || strings.HasPrefix(gotJS, "//") {
			t.Fatalf("liveAliasPaths returned unclean double-slash paths: store=%q js=%q", gotStore, gotJS)
		}
		if gotStore != "/ritastar-missing-root-xyz/store" || gotJS != "/ritastar-missing-root-xyz/store/jetstream" {
			t.Fatalf("liveAliasPaths = (%q, %q), want clean single-slash paths", gotStore, gotJS)
		}
	}

	if sameStoreDir("ritastar-rel-a/nats", "ritastar-rel-b/nats") {
		t.Fatal("sameStoreDir treated distinct relative paths ritastar-rel-a/nats and ritastar-rel-b/nats as equal")
	}
	if !sameStoreDir("ritastar-rel-a/nats", "ritastar-rel-a/nats") {
		t.Fatal("sameStoreDir treated identical relative paths as distinct")
	}
	if abs, err := filepath.Abs("ritastar-rel-a/nats"); err == nil {
		if !sameStoreDir("ritastar-rel-a/nats", abs) {
			t.Fatalf("sameStoreDir(%q, %q) = false, want true", "ritastar-rel-a/nats", abs)
		}
	}
}
