package nats

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

// plainStatDirBounded reports whether path is a directory via a
// plain os.Stat executed inside the bounded identity-probe pool
// under deadline (review 6540105231 Minor 5081936935). The fallback
// plain stats that follow an unexpected handle-derived failure
// (EMFILE/EACCES) previously ran synchronously with no deadline, so
// a stall there was not bounded by the caller's ReadyTimeout. A
// probe timeout/budget exhaustion returns that error so callers
// fail closed (busy) instead of reaching a plain stat past the
// stall. Only the IsDir verdict crosses the probe boundary: the
// plain FileInfo never escapes to callers, so no lazy Windows
// os.Stat result can reach a locked comparison or a reservation
// info field. Per-path accounting uses path alone; the probe key
// carries a distinct "plainstat" kind so it cannot coalesce with
// the handle-derived "stat" probe for the same path.
func plainStatDirBounded(path string, deadline time.Time) (bool, error) {
	_, res, err := runBoundedIdentityProbeResult(identityProbeKey("plainstat", path, ""), dedupeProbePaths([]string{path}), deadline, func() (identityProbeResult, error) {
		info, serr := os.Stat(path)
		if serr != nil {
			return identityProbeResult{}, serr
		}
		return identityProbeResult{info: info}, nil
	})
	if err != nil {
		return false, err
	}
	if res.info == nil {
		return false, nil
	}
	return res.info.IsDir(), nil
}

// storeReservationKeyBounded is storeReservationKey with every
// identity open/stat executed inside the bounded identity-probe pool
// (see statDirForIdentityBounded) under deadline. A probe timeout or
// budget exhaustion returns that error with an empty key: the caller
// fails closed (busy) instead of waiting unbounded on a stalled
// handle operation or reaching the plain-stat fallback past the
// stall. Conclusive filesystem outcomes keep storeReservationKey's
// exact semantics, including the nil-info plain-stat fallback for
// non-probe-budget failures.
func storeReservationKeyBounded(storeDir string, deadline time.Time) (string, os.FileInfo, error) {
	clean := filepath.Clean(storeDir)
	// Handle-derived stats only (see statDirForIdentity): the returned
	// FileInfo may later be compared under storeReserveMu, where a lazy
	// Windows os.Stat result would trigger filesystem I/O. When the
	// handle stat fails but os.Stat still proves a directory, keep the
	// same key with nil info (the existing unresolvable-identity
	// fallback) instead of returning a lazy FileInfo.
	if info, err := statDirForIdentityBounded(filepath.Join(clean, "jetstream"), deadline); err == nil && info.IsDir() {
		return filepath.Join(clean, "jetstream") + "\x00.", info, nil
	} else if err != nil && isIdentityProbeBudgetErr(err) {
		return "", nil, err
	} else if err == nil || !errors.Is(err, os.ErrNotExist) {
		if plain, perr := plainStatDirBounded(filepath.Join(clean, "jetstream"), deadline); perr == nil && plain {
			return filepath.Join(clean, "jetstream") + "\x00.", nil, nil
		} else if isIdentityProbeBudgetErr(perr) {
			return "", nil, perr
		}
	}
	for dir := clean; ; dir = filepath.Dir(dir) {
		if info, err := statDirForIdentityBounded(dir, deadline); err == nil && info.IsDir() {
			child, relErr := filepath.Rel(dir, clean)
			if relErr != nil {
				return clean, nil, nil
			}
			return filepath.Clean(dir) + "\x00" + child, info, nil
		} else if err != nil && isIdentityProbeBudgetErr(err) {
			return "", nil, err
		} else if err == nil || !errors.Is(err, os.ErrNotExist) {
			if plain, perr := plainStatDirBounded(dir, deadline); perr == nil && plain {
				child, relErr := filepath.Rel(dir, clean)
				if relErr != nil {
					return clean, nil, nil
				}
				return filepath.Clean(dir) + "\x00" + child, nil, nil
			} else if isIdentityProbeBudgetErr(perr) {
				return "", nil, perr
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return clean, nil, nil
		}
	}
}

// storeReservationKey derives the reservation key for storeDir.
// Callers with a startup deadline use storeReservationKeyBounded so
// a stalled identity open/stat fails closed within that deadline;
// this wrapper (no deadline context) bounds each stat by
// identityProbeTimeout and, on a probe-budget failure, completes
// the lookup synchronously with the pre-bounded semantics instead
// of returning a key a caller could misread as confirmed.
func storeReservationKey(storeDir string) (string, os.FileInfo) {
	clean := filepath.Clean(storeDir)
	key, info, err := storeReservationKeyBounded(storeDir, time.Now().Add(identityProbeTimeout))
	if err == nil {
		return key, info
	}
	if info, serr := statDirForIdentityFn(filepath.Join(clean, "jetstream")); serr == nil && info.IsDir() {
		return filepath.Join(clean, "jetstream") + "\x00.", info
	} else if serr == nil || !errors.Is(serr, os.ErrNotExist) {
		if plain, perr := os.Stat(filepath.Join(clean, "jetstream")); perr == nil && plain.IsDir() {
			return filepath.Join(clean, "jetstream") + "\x00.", nil
		}
	}
	for dir := clean; ; dir = filepath.Dir(dir) {
		if info, serr := statDirForIdentityFn(dir); serr == nil && info.IsDir() {
			child, relErr := filepath.Rel(dir, clean)
			if relErr != nil {
				return clean, nil
			}
			return filepath.Clean(dir) + "\x00" + child, info
		} else if serr == nil || !errors.Is(serr, os.ErrNotExist) {
			if plain, perr := os.Stat(dir); perr == nil && plain.IsDir() {
				child, relErr := filepath.Rel(dir, clean)
				if relErr != nil {
					return clean, nil
				}
				return filepath.Clean(dir) + "\x00" + child, nil
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return clean, nil
		}
	}
}

// splitExistingPrefix resolves the longest existing ancestor of path and
// returns it together with the still-missing components appended to it.
// When the path itself exists, the missing suffix is empty and the prefix is
// the resolved path.
func splitExistingPrefix(path string) (prefix, missing string) {
	vol := filepath.VolumeName(path)
	clean := filepath.Clean(path)
	rest := clean[len(vol):]
	isRooted := len(rest) > 0 && isPathSeparator(rune(rest[0]))
	if !isRooted {
		// Resolve relative (or volume-relative) paths before slicing
		// components; otherwise parts[1:i] drops component 0 and can
		// collapse distinct stores onto "/<rest>".
		abs, err := filepath.Abs(clean)
		if err != nil {
			return path, ""
		}
		vol = filepath.VolumeName(abs)
		clean = abs
		rest = clean[len(vol):]
	}
	parts := strings.Split(rest, string(filepath.Separator))
	if len(parts) == 0 {
		return path, ""
	}
	// Walk from the full path down to the root, resolving the first existing
	// ancestor.
	for i := len(parts); i > 0; i-- {
		candidate := vol + string(filepath.Separator) + filepath.Join(parts[1:i]...)
		if i == 1 {
			candidate = vol + string(filepath.Separator)
		}
		if resolved, err := filepath.EvalSymlinks(candidate); err == nil {
			tail := parts[i:]
			if len(tail) == 0 {
				return resolved, ""
			}
			return resolved, string(filepath.Separator) + filepath.Join(tail...)
		}
	}
	return path, ""
}

// liveAliasPaths resolves storeDir and its JetStream child through the
// same existing-prefix symlink walk sameStoreDir uses, so an external
// symlink retarget between admission iterations is visible in the
// result even though every stored reservation field stays equal.
// Must not run with storeReserveMu held: the walk performs filesystem
// lookups that can stall.
// liveAliasPathsFn is the test seam for liveAliasPaths, mirroring
// sameLiveFilesystemTargetFn/sameReservationTargetFn: production code
// calls the variable so tests can count or stall resolutions, and the
// bounded wrappers look it up before spawning the probe goroutine.
var liveAliasPathsFn = liveAliasPaths

func liveAliasPaths(storeDir string) (resolvedStoreDir, resolvedJSPath string) {
	if storeDir == "" {
		return "", ""
	}
	prefix, missing := splitExistingPrefix(storeDir)
	resolvedStoreDir = filepath.Clean(prefix + missing)
	jsPrefix, jsMissing := splitExistingPrefix(filepath.Join(resolvedStoreDir, "jetstream"))
	resolvedJSPath = filepath.Clean(jsPrefix + jsMissing)
	return resolvedStoreDir, resolvedJSPath
}

// sameStoreDir reports whether a resetting reservation for storedDir covers
// the logical store the caller is about to initialize (storeDir). It matches
// only on exact directory equality or on the documented removal key
// representation: the reservation still keys the existing "<store>/jetstream"
// while the caller requests the missing "<store>", i.e. the stored directory
// is the caller's directory joined with a known single missing component
// ("jetstream"). It never matches on a shared ancestor alone, so an unrelated
// sibling (same parent) is not blocked.
// sameBackingIdentity reports whether two FileInfo values identify the same
// backing directory for the same key tail. When the tails differ the paths
// cannot be the same store representation (a missing store resolves to a
// shared parent with a different child), so the identity match is rejected
// to avoid blocking an unrelated sibling that happens to share the parent.
func tailsMatch(a, b string) bool {
	if a == b {
		return true
	}
	// On platforms that default to case-insensitive filesystems (Windows,
	// macOS), serialize concurrent missing-store setups whose names differ
	// only by case until the directory is created and identity can be
	// compared directly. Keep exact matching on case-sensitive systems so
	// Store and store remain distinct stores.
	if a != "." && b != "." && (runtime.GOOS == "windows" || runtime.GOOS == "darwin") {
		return strings.EqualFold(a, b)
	}
	return false
}

func sameBackingIdentity(a, b os.FileInfo, tailA, tailB string) bool {
	if a == nil || b == nil {
		return false
	}
	if !tailsMatch(tailA, tailB) {
		return false
	}
	return os.SameFile(a, b)
}

func sameStoreDir(storedDir, storeDir string) bool {
	if storedDir == "" || storeDir == "" {
		return false
	}
	// Resolve symlinks so an alias path and its target match even though
	// the paths differ.
	resolvedStored, err := filepath.EvalSymlinks(storedDir)
	if err != nil {
		resolvedStored = storedDir
	}
	resolved, err := filepath.EvalSymlinks(storeDir)
	if err != nil {
		resolved = storeDir
	}
	if resolvedStored == resolved {
		return true
	}
	// Resolve the longest existing prefix of each path so an alias chain
	// pointing at a missing store still compares correctly (EvalSymlinks
	// fails on the missing suffix, leaving both unresolved and unequal).
	prefixStored, missingStored := splitExistingPrefix(storedDir)
	prefix, missing := splitExistingPrefix(storeDir)
	if prefixStored == prefix && missingStored == missing {
		return true
	}
	// Removal representation: reservation holds "<store>/jetstream", caller
	// requests "<store>" which no longer exists.
	if filepath.Base(resolvedStored) == "jetstream" && filepath.Dir(resolvedStored) == resolved {
		return true
	}
	return false
}

// currentReservationKey re-derives the reservation key and backing info for
// storeDir from the live filesystem so a wait that coincided with the
// directory being created observes the new representation rather than a
// stale ancestor key.
// logicalStorePath resolves the logical backing path of storeDir
// itself, following any symlink on storeDir (including dangling
// symlinks or a missing suffix during ClearData removal). It is the
// storeDir analogue of logicalJetstreamPath: walkSymlinkPath on the
// cleaned absolute store path rather than its jetstream child.
// Non-absolute synthetic keys return "".
func logicalStorePath(storeDir string) string {
	if storeDir == "" {
		return ""
	}
	path, _, _ := strings.Cut(storeDir, "\x00")
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return ""
	}
	if resolved, err := walkSymlinkPath(clean, nil, true); err == nil && resolved != "" {
		canonical, missing := splitExistingPrefix(resolved)
		return filepath.Clean(canonical + missing)
	}
	prefix, missing := splitExistingPrefix(clean)
	return filepath.Clean(prefix + missing)
}

// logicalRemovedStorePath resolves the path entry ClearData's
// os.RemoveAll(storeDir) actually removes: intermediate components
// of storeDir are followed, but a symlink in the final component
// is not, because RemoveAll unlinks a final symlink itself rather
// than its target (Cubic 6544114232). Recording the followed target
// would falsely reject valid nested resets whose publisher owns
// that target. A missing final component resolves like
// logicalStorePath (parent resolved, base appended). Non-absolute
// synthetic keys return "".
func logicalRemovedStorePath(storeDir string) string {
	if storeDir == "" {
		return ""
	}
	path, _, _ := strings.Cut(storeDir, "\x00")
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return ""
	}
	parent := filepath.Dir(clean)
	if parent == clean {
		return clean
	}
	resolvedParent := logicalStorePath(parent)
	if resolvedParent == "" {
		return ""
	}
	return filepath.Join(resolvedParent, filepath.Base(clean))
}

// logicalJetstreamPath resolves the logical backing path of "<storeDir>/jetstream",
// following any symlink on storeDir or its jetstream child (including dangling
// symlinks or missing suffixes during ClearData removal). Non-absolute synthetic
// keys return "".
func logicalJetstreamPath(storeDir string) string {
	if storeDir == "" {
		return ""
	}
	path, _, hadSep := strings.Cut(storeDir, "\x00")
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return ""
	}
	jsPath := clean
	if !hadSep || filepath.Base(clean) != "jetstream" {
		jsPath = filepath.Join(clean, "jetstream")
	}
	if resolved, err := walkSymlinkPath(jsPath, nil, true); err == nil && resolved != "" {
		canonical, missing := splitExistingPrefix(resolved)
		return filepath.Clean(canonical + missing)
	}
	prefix, missing := splitExistingPrefix(jsPath)
	return filepath.Clean(prefix + missing)
}

func cleanStorePath(storeDir string) (string, bool) {
	if storeDir == "" {
		return "", false
	}
	path, _, hadSep := strings.Cut(storeDir, "\x00")
	return filepath.Clean(path), hadSep
}

func storeJetstreamPath(storeDir string) string {
	clean, hadSep := cleanStorePath(storeDir)
	if clean == "" {
		return ""
	}
	if hadSep && filepath.Base(clean) == "jetstream" {
		return clean
	}
	return filepath.Join(clean, "jetstream")
}

// sameLiveFilesystemTarget compares two paths by their current filesystem
// identity (os.SameFile) only while both currently exist on disk. This matches
// bind mounts and differently cased spellings on case-insensitive volumes
// without retaining a retired inode after removal or merging distinct paths on
// case-sensitive volumes.
// isUnexpectedIdentityError reports whether err from opening or statting a
// path for identity comparison describes anything other than a path that is
// simply absent or not a directory. Absence and non-directory entries are
// conclusive nonmatches: the target does not currently name a live store
// directory. Every other failure (EMFILE, EACCES, EIO, ...) leaves the
// target's identity unknown rather than different, so callers must not
// treat it as proof that two stores differ.
func isUnexpectedIdentityError(err error) bool {
	if err == nil {
		return false
	}
	return !errors.Is(err, os.ErrNotExist) && !errors.Is(err, os.ErrInvalid)
}

// sameLiveFilesystemTargetE is sameLiveFilesystemTarget plus an error
// return: an unexpected open or stat failure is propagated so a resetting
// reservation fails closed (busy) instead of admitting a competing start
// whose target could not actually be compared. Genuine absence still
// reports (false, nil).
func sameLiveFilesystemTargetStatusE(pathA, pathB string) (same bool, bothExisted bool, err error) {
	if pathA == "" || pathB == "" {
		return false, false, nil
	}
	// On Windows, stat and close each handle in turn instead of
	// holding both open: a delete-shared handle held across the
	// second lookup keeps the first directory delete-pending, so a
	// concurrent ClearData reset can remove it but then fail to
	// recreate the store at the same path until this comparison
	// returns. The FileInfo values remain comparable after Close,
	// so releasing handle A before opening B loses no identity
	// information there. On Unix, hold A's descriptor open across
	// B's lookup instead: if A is removed and its inode reused by
	// an unrelated directory in the window, a closed handle's
	// stale FileInfo would compare equal to the reused inode and
	// falsely report the same target. An open descriptor keeps
	// the unlinked inode allocated, so the comparison stays exact.
	// The pinning form is selected at build time by
	// pinIdentityHandleAcrossLookup (see the identity_*.go files).
	// The non-pinning (Windows) form uses gated lookups so a reset
	// holding the identity-handle gate exclusively never races a new
	// handle on the directory it is removing and recreating; a gated
	// lookup that times out surfaces errIdentityProbeBusy, which
	// callers treat as an inconclusive (fail-closed) comparison.
	if pinIdentityHandleAcrossLookup {
		fA, errA := openDirForIdentity(pathA)
		if identityLookupProbe != nil {
			identityLookupProbe(pathA)
		}
		if errA != nil {
			if isUnexpectedIdentityError(errA) {
				return false, false, errA
			}
			return false, false, nil
		}
		fiA, errA := fA.Stat()
		if errA != nil {
			_ = fA.Close()
			if isUnexpectedIdentityError(errA) {
				return false, false, errA
			}
			return false, false, nil
		}
		fiB, errB := statDirForIdentity(pathB)
		_ = fA.Close()
		if errB != nil {
			if isUnexpectedIdentityError(errB) {
				return false, false, errB
			}
			return false, false, nil
		}
		if !fiA.IsDir() || !fiB.IsDir() {
			return false, false, nil
		}
		return os.SameFile(fiA, fiB), true, nil
	}
	fiA, errA := statDirForIdentityGated(pathA)
	if identityLookupProbe != nil {
		identityLookupProbe(pathA)
	}
	if errA != nil {
		if isUnexpectedIdentityError(errA) {
			return false, false, errA
		}
		return false, false, nil
	}
	if !fiA.IsDir() {
		return false, false, nil
	}
	fiB, errB := statDirForIdentityGated(pathB)
	if errB != nil {
		if isUnexpectedIdentityError(errB) {
			return false, false, errB
		}
		return false, false, nil
	}
	if !fiB.IsDir() {
		return false, false, nil
	}
	return os.SameFile(fiA, fiB), true, nil
}

func sameLiveFilesystemTargetE(pathA, pathB string) (bool, error) {
	same, _, err := sameLiveFilesystemTargetStatusE(pathA, pathB)
	return same, err
}

func sameLiveFilesystemTarget(pathA, pathB string) bool {
	same, _ := sameLiveFilesystemTargetE(pathA, pathB)
	return same
}

// tailOfStoreDir returns the reservation-key tail storeDir would carry:
// "." when its JetStream child currently exists as a directory, otherwise
// the missing child name under the nearest existing ancestor (mirroring
// storeReservationKey's tail without the key itself).
func tailOfStoreDir(storeDir string) string {
	clean, _ := cleanStorePath(storeDir)
	if clean == "" {
		return "."
	}
	if info, err := os.Stat(filepath.Join(clean, "jetstream")); err == nil && info.IsDir() {
		return "."
	}
	for dir := clean; ; dir = filepath.Dir(dir) {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			child, relErr := filepath.Rel(dir, clean)
			if relErr != nil {
				return "."
			}
			return filepath.Clean(child)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "."
		}
	}
}

// candidateSharesPlausibleTarget reports whether two paths could denote
// the same store target, for gating fail-closed identity errors: exact
// equality always qualifies; otherwise the paths must share the same
// existing ancestor identity with fold- or normalization-equal missing
// suffixes. Paths with different existing prefixes, or unrelated
// suffixes under a shared ancestor, never qualify, so an unrelated
// store is not blocked by another store's inspection error.
//
// When the ancestor identities cannot be compared (an unexpected
// identity error) the result is inconclusive: the error is returned
// together with a plausible verdict computed from the suffixes alone,
// so callers fail closed only when the missing suffixes could match
// under the fold/normalization rules. A conclusively different
// ancestor, or incompatible suffixes, stays a conclusive nonmatch
// with no error, so an unrelated suffix is never blocked.
func candidateSharesPlausibleTarget(pathA, pathB, tailA, tailB string) (bool, error) {
	if pathA == "" || pathB == "" {
		return false, nil
	}
	if pathA == pathB {
		return true, nil
	}
	prefixA, missingA := splitExistingPrefix(pathA)
	prefixB, missingB := splitExistingPrefix(pathB)
	// Both targets fully exist: their existing prefixes are the whole
	// paths, but distinct spellings can still name the same directory
	// (bind mounts, case or normalization variants). Compare live
	// identity before treating different spellings as proof of
	// distinct targets. When the identity inspection itself fails
	// unexpectedly, only a FileInfo already captured from Stat (which
	// succeeds where the identity open fails, e.g. EACCES on a
	// searchable-but-unreadable directory) can still prove the pair
	// distinct; otherwise the comparison is inconclusive and the
	// error propagates so callers fail closed instead of admitting a
	// competing reservation.
	if missingA == "" && missingB == "" && prefixA != prefixB {
		same, identityErr := sameExistingPrefixIdentityE(prefixA, prefixB)
		if identityErr == nil {
			return same, nil
		}
		if infoA, statErrA := os.Stat(prefixA); statErrA == nil && infoA.IsDir() {
			if infoB, statErrB := os.Stat(prefixB); statErrB == nil && infoB.IsDir() && !os.SameFile(infoA, infoB) {
				return false, nil
			}
		}
		return true, identityErr
	}
	suffixesMatch := strings.EqualFold(missingA, missingB)
	if !suffixesMatch {
		nA := norm.NFC.String(missingA)
		nB := norm.NFC.String(missingB)
		suffixesMatch = nA == nB || strings.EqualFold(nA, nB)
	}
	if prefixA != prefixB {
		same, err := sameExistingPrefixIdentityE(prefixA, prefixB)
		if err != nil {
			// Ancestor identity unknown: plausible only when the
			// suffixes could still match; propagate so callers
			// fail closed instead of treating this as a proof
			// that the stores differ.
			return suffixesMatch, err
		}
		if !same {
			return false, nil
		}
	}
	// Equal tails alone do not make differently named targets under a
	// shared ancestor the same store (two sibling stores both carry
	// tail "."); only fold- or normalization-equal suffixes qualify.
	return suffixesMatch, nil
}

// shouldFailClosedForIdentityError reports whether an identity error for
// a pair should fail closed. Only a plausible pair fails closed: an
// inconclusive ancestor identity (perr != nil) already makes the pair
// plausible exactly when its suffixes could match (see
// candidateSharesPlausibleTarget), so an unrelated suffix stays a
// conclusive nonmatch and is never blocked by another store's error.
func shouldFailClosedForIdentityError(plausible bool, perr error) bool {
	return plausible
}

// sameReservationTarget reports whether candidate covers the same store as
// storeDir. For resetting reservations (whose stored FileInfo/inode was cleared
// before removal), it checks live filesystem identity while the directory still
// exists (catching bind mounts and case-insensitive spellings without matching
// recycled inodes after unlink) before falling back to logical path matching.
// When both paths are absent, it falls back to a probe-gated case-folded
// logical comparison (see sameAbsentResetTarget).
func sameReservationTarget(candidate *storeReservation, storeDir string) bool {
	same, _ := sameReservationTargetE(candidate, storeDir, "")
	return same
}

// sameReservationTargetE is sameReservationTarget plus an error return.
// While a candidate is resetting, an unexpected identity-inspection error
// (see isUnexpectedIdentityError) means the candidate may cover the
// caller's store but could not be proven different, so the error is
// propagated and callers fail closed with errStoreBusy rather than
// granting an overlapping reservation. Non-resetting candidates never
// inspect live identity here, so they never produce this error.
// callLogicalJS, when non-empty, is the caller's pre-resolved logical
// JetStream path (see logicalJetstreamPath), supplied by callers that
// resolved it before taking storeReserveMu so the resolution's symlink
// walk does not run under the process-wide mutex; an empty value resolves
// it here as before.
// sameLiveStoreTargetBounded compares two store directories by live
// filesystem identity inside the bounded probe runner. It is used for
// settled candidates whose stored identity could not be compared in
// memory: string-based alias checks (sameStoreDir, jetstreamPath
// equality) cannot distinguish a recreated directory at the same path
// from the retired one, so admission must decide by live identity.
// An inconclusive comparison (unexpected error or timeout) is
// returned as an error so the caller fails closed (busy).
func sameLiveStoreTargetBounded(candidateStoreDir, storeDir string, deadline time.Time) (bool, error) {
	fn := sameLiveFilesystemTargetFn
	key := identityProbeKey("livestore", candidateStoreDir, storeDir)
	// Pass only the two filesystem paths: the key-derived fallback
	// would charge the "livestore" kind component to every
	// comparison, so four stalled comparisons on distinct paths
	// would exhaust the shared entry and refuse a fifth healthy
	// pair despite free global slots (see identityProbePaths).
	paths := dedupeProbePaths([]string{candidateStoreDir, storeDir})
	return runBoundedIdentityProbePaths(key, paths, deadline, func() (bool, error) {
		return fn(candidateStoreDir, storeDir)
	})
}

func sameResettingLiveTargetE(candidate *storeReservation, storeDir string) (same, storeBothExisted, jsBothExisted bool, err error) {
	candStore, _ := cleanStorePath(candidate.storeDir)
	callStore, _ := cleanStorePath(storeDir)
	if same, both, err := sameLiveFilesystemTargetStatusE(candStore, callStore); err != nil {
		if plausible, perr := candidateSharesPlausibleTarget(candStore, callStore, candidate.tail, tailOfStoreDir(storeDir)); shouldFailClosedForIdentityError(plausible, perr) {
			return false, false, false, err
		}
	} else {
		storeBothExisted = both
		if same {
			return true, true, false, nil
		}
	}
	primaryCandJS := storeJetstreamPath(candidate.storeDir)
	callJS := storeJetstreamPath(storeDir)
	var seen [3]string
	nSeen := 0
	for _, candJS := range [3]string{primaryCandJS, candidate.jetstreamPath, resetTargetPath(candidate)} {
		if candJS == "" {
			continue
		}
		dup := false
		for i := range nSeen {
			if seen[i] == candJS {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		seen[nSeen] = candJS
		nSeen++
		if same, both, err := sameLiveFilesystemTargetStatusE(candJS, callJS); err != nil {
			// Fail closed only when the pair could plausibly
			// denote the same store: exact equality, a shared
			// existing ancestor with fold- or
			// normalization-equal suffixes, or an equal-tail
			// pair already proven to share an ancestor. An
			// unrelated store whose paths share neither must
			// not fail to start because another store's
			// inspection errored.
			if plausible, perr := candidateSharesPlausibleTarget(candJS, callJS, candidate.tail, tailOfStoreDir(storeDir)); shouldFailClosedForIdentityError(plausible, perr) {
				return false, storeBothExisted, jsBothExisted, err
			}
		} else {
			if candJS == primaryCandJS {
				jsBothExisted = both
			}
			if same {
				return true, storeBothExisted, jsBothExisted, nil
			}
		}
	}
	return false, storeBothExisted, jsBothExisted, nil
}

func sameReservationTargetE(candidate *storeReservation, storeDir string, callLogicalJS string) (bool, error) {
	if candidate.resetting {
		same, storeBothExisted, jsBothExisted, err := sameResettingLiveTargetE(candidate, storeDir)
		if err != nil || same {
			return same, err
		}
		same, needLiveRecheck, err := sameAbsentResetTargetWithRecheckE(candidate, storeDir, callLogicalJS, storeBothExisted, jsBothExisted)
		if err != nil || same {
			return same, err
		}
		// Re-run the live identity check only when the absent-target
		// check observed recreation (or newly live endpoints) across
		// the mixed-time stats or during parentFoldsCaseE, so
		// unrelated resetting candidates do not pay double live-stat
		// overhead on every admission iteration.
		if needLiveRecheck {
			same, _, _, err = sameResettingLiveTargetE(candidate, storeDir)
			if err != nil || same {
				return same, err
			}
		}
	}
	if sameStoreDir(candidate.storeDir, storeDir) {
		return true, nil
	}
	if (candidate.resetting || candidate.tail != ".") && candidate.jetstreamPath != "" {
		target := callLogicalJS
		if target == "" {
			target = logicalJetstreamPath(storeDir)
		}
		if target != "" && target == candidate.jetstreamPath {
			return true, nil
		}
	}
	return false, nil
}

// resetTargetPath returns the directory candidate's reservation key actually
// identifies: the root itself when the tail is ".", otherwise the root joined
// with its tail. Comparing the bare root of a missing-store reservation (e.g.
// root=/data/p, tail=a for a missing /data/p/a) against a caller whose
// jetstream resolves to that ancestor (/data/p) would falsely block an
// unrelated store, so the tail must be reconstructed before comparison.
func resetTargetPath(candidate *storeReservation) string {
	if candidate.tail == "" || candidate.tail == "." {
		return candidate.root
	}
	return filepath.Join(candidate.root, candidate.tail)
}

// sameAbsentResetTarget reports whether a resetting candidate and the caller
// denote the same store while both paths are absent, on a volume that folds
// case. clearResetIdentity drops the owner's FileInfo before removal, so a
// concurrent start that captured its key/info before the removal (using a
// differently cased spelling of the same store) can no longer match by inode
// or by live filesystem identity. The owner's logical root and jetstream path
// remain as match inputs, but they are compared case-insensitively only after
// parentFoldsCase probes the parent volume, so distinct case-variant stores
// on case-sensitive volumes stay separate. Wrapper stores and JetStream
// targets are guarded independently: a caller whose wrapper exists but whose
// JetStream-child symlink target was removed still matches on the absent
// resolved targets. When the case probe is inconclusive (cannot create its
// probe file) for a resetting candidate, the match fails closed (busy) so a
// competing start cannot write during the reset window; non-resetting
// candidates keep the exact-match-only behavior.
func sameAbsentResetTarget(candidate *storeReservation, storeDir string) bool {
	same, _ := sameAbsentResetTargetE(candidate, storeDir, "")
	return same
}

// sameAbsentResetTargetE is sameAbsentResetTarget plus an error return and
// an optional pre-resolved caller logical JetStream path (see
// sameReservationTargetE). The only errors propagated are unexpected
// identity-inspection failures from the shared-prefix comparison while the
// candidate is resetting; genuine absence stays a conclusive nonmatch.
func sameAbsentResetTargetE(candidate *storeReservation, storeDir string, callLogicalJS string) (bool, error) {
	same, _, err := sameAbsentResetTargetWithRecheckE(candidate, storeDir, callLogicalJS, false, false)
	return same, err
}

func sameAbsentResetTargetWithRecheckE(candidate *storeReservation, storeDir string, callLogicalJS string, storeBothExisted, jsBothExisted bool) (same bool, needLiveRecheck bool, err error) {
	candStore, _ := cleanStorePath(candidate.storeDir)
	callStore, _ := cleanStorePath(storeDir)
	if candStore == "" || callStore == "" {
		return false, false, nil
	}
	candJS := storeJetstreamPath(candidate.storeDir)
	callJS := storeJetstreamPath(storeDir)
	if candJS == "" || callJS == "" {
		return false, false, nil
	}
	statFn := sameAbsentResetStatFn
	_, candStoreErr := statFn(candStore)
	_, callStoreErr := statFn(callStore)
	if candStoreErr == nil && errors.Is(callStoreErr, os.ErrNotExist) {
		_, candStoreErr = statFn(candStore)
	} else if errors.Is(candStoreErr, os.ErrNotExist) && callStoreErr == nil {
		if _, err2 := statFn(candStore); err2 == nil {
			candStoreErr = nil
			needLiveRecheck = true
		}
	}
	_, candJSErr := statFn(candJS)
	_, callJSErr := statFn(callJS)
	if candJSErr == nil && errors.Is(callJSErr, os.ErrNotExist) {
		_, candJSErr = statFn(candJS)
	} else if errors.Is(candJSErr, os.ErrNotExist) && callJSErr == nil {
		if _, err2 := statFn(candJS); err2 == nil {
			candJSErr = nil
			needLiveRecheck = true
		}
	}
	if (!storeBothExisted && candStoreErr == nil && callStoreErr == nil) || (!jsBothExisted && candJSErr == nil && callJSErr == nil) {
		needLiveRecheck = true
	}
	// Only a genuine non-existence result counts as absence. Permission or
	// I/O errors on a live store must not be misread as a removed target
	// (the same rule probeCaseFolding documents): they can only make the
	// absent-target shortcut below decline, leaving the exact and live
	// identity matches to decide.
	wrappersAbsent := errors.Is(candStoreErr, os.ErrNotExist) && errors.Is(callStoreErr, os.ErrNotExist)
	targetsAbsent := errors.Is(candJSErr, os.ErrNotExist) && errors.Is(callJSErr, os.ErrNotExist)
	if !wrappersAbsent && !targetsAbsent {
		return false, needLiveRecheck, nil
	}
	// The caller captured the same logical store before removal when its
	// jetstream path or its reservation root folds onto the owner's. The
	// owner's root folds onto the caller's jetstream path only when the
	// owner's tail identifies the root itself; otherwise the reconstructed
	// target must be used (see resetTargetPath).
	// The caller's resolved JetStream target must be compared too: a
	// caller whose jetstream child is a dangling symlink to a case-variant
	// spelling of the resetting target has a literal callJS under its own
	// wrapper, so parentFoldsCase on the literal pairs (whose existing
	// prefixes differ) and the exact-string check both miss it, admitting
	// the start to fail later at MkdirAll with EEXIST instead of waiting
	// out the reset with errStoreBusy.
	if callLogicalJS == "" {
		callLogicalJS = logicalJetstreamPath(storeDir)
	}
	pairs := [][2]string{
		{candJS, callJS},
		{candidate.jetstreamPath, callJS},
		{resetTargetPath(candidate), callJS},
		{candidate.jetstreamPath, callLogicalJS},
		{resetTargetPath(candidate), callLogicalJS},
	}
	if wrappersAbsent {
		pairs = append(pairs, [2]string{candStore, callStore}, [2]string{resetTargetPath(candidate), callStore})
	}
	for _, pair := range pairs {
		if pair[0] == "" || pair[1] == "" {
			continue
		}
		if folds, err := parentFoldsCaseE(pair[0], pair[1]); err != nil {
			if candidate.resetting {
				if plausible, perr := candidateSharesPlausibleTarget(pair[0], pair[1], candidate.tail, tailOfStoreDir(storeDir)); shouldFailClosedForIdentityError(plausible, perr) {
					return false, false, err
				}
			}
		} else if folds {
			return true, false, nil
		}
	}
	// Fail closed for a resetting owner when the probe could not decide:
	// a fold-equal or normalization-equivalent pair whose volume probe
	// folds or is inconclusive must wait for the reset rather than be
	// admitted to write during recreation. The pair must also share the
	// same existing ancestor identity, so distinct case-variant siblings
	// on a case-sensitive volume are not blocked by a probe in one of them.
	if candidate.resetting && targetsAbsent {
		for _, pair := range pairs {
			if pair[0] == "" || pair[1] == "" || pair[0] == pair[1] {
				continue
			}
			prefixA, missingA, missingB, same, err := sameSplitExistingPrefixE(pair[0], pair[1])
			if err != nil {
				if plausible, perr := candidateSharesPlausibleTarget(pair[0], pair[1], candidate.tail, tailOfStoreDir(storeDir)); shouldFailClosedForIdentityError(plausible, perr) {
					return false, false, err
				}
				continue
			}
			if !same {
				continue
			}
			if probeSpellingAmbiguous(prefixA+missingA, prefixA+missingB) {
				return true, false, nil
			}
		}
	}
	if wrappersAbsent {
		if _, err2 := statFn(candStore); err2 == nil {
			needLiveRecheck = true
		}
	}
	if !needLiveRecheck && targetsAbsent {
		if _, err2 := statFn(candJS); err2 == nil {
			needLiveRecheck = true
		}
	}
	return false, needLiveRecheck, nil
}

// sameExistingPrefixIdentity reports whether two resolved existing prefixes
// denote the same directory, by live filesystem identity. Equal strings
// short-circuit; differently spelled prefixes (case or normalization
// variants, or symlink targets already resolved by splitExistingPrefix)
// match only when they currently open as the same directory.
func sameExistingPrefixIdentityE(prefixA, prefixB string) (bool, error) {
	if prefixA == prefixB {
		return true, nil
	}
	if prefixA == "" || prefixB == "" {
		return false, nil
	}
	return sameLiveFilesystemTargetE(prefixA, prefixB)
}

func sameExistingPrefixIdentity(prefixA, prefixB string) bool {
	same, _ := sameExistingPrefixIdentityE(prefixA, prefixB)
	return same
}

// parentFoldsCase reports whether paths a and b denote the same absent
// target. It first requires both paths' longest existing prefixes to
// identify the same directory, so a probe inside one ancestor never merges
// distinct siblings (e.g. DATA vs data on a case-sensitive volume, even if
// names inside DATA fold case). Under a shared ancestor, exact-equal
// missing suffixes match directly; suffixes differing only by case match
// only when a live probe proves the volume folds case (see
// volumeFoldsCase), and suffixes differing only by Unicode normalization
// (possibly also by case) match only when a live probe proves the volume
// treats normalization variants as one name (see volumeNormalizes).
// Case-sensitive volumes therefore keep distinct case-variant stores
// separate.
func parentFoldsCase(a, b string) bool {
	folds, _ := parentFoldsCaseE(a, b)
	return folds
}

// sameSplitExistingPrefixE splits paths a and b into their longest
// existing prefixes and missing suffixes and checks whether the
// existing prefixes denote the same live directory. If the first
// check reports distinct prefixes with no error, it re-splits both
// paths once and re-checks when either prefix changed (closing the
// window where a concurrent MkdirAll advances one path's prefix past
// the other's while the child remains absent).
func sameSplitExistingPrefixE(a, b string) (prefixA, missingA, missingB string, same bool, err error) {
	prefixA, missingA = splitExistingPrefix(a)
	prefixB, missingB := splitExistingPrefix(b)
	same, err = sameExistingPrefixIdentityE(prefixA, prefixB)
	if same || err != nil {
		return prefixA, missingA, missingB, same, err
	}
	nextPrefixA, nextMissingA := splitExistingPrefix(a)
	nextPrefixB, nextMissingB := splitExistingPrefix(b)
	if nextPrefixA == prefixA && nextPrefixB == prefixB {
		return prefixA, missingA, missingB, false, nil
	}
	prefixA, missingA = nextPrefixA, nextMissingA
	prefixB, missingB = nextPrefixB, nextMissingB
	same, err = sameExistingPrefixIdentityE(prefixA, prefixB)
	return prefixA, missingA, missingB, same, err
}

// parentFoldsCaseE is parentFoldsCase plus an error return for unexpected
// identity-inspection failures while comparing the existing prefixes.
func parentFoldsCaseE(a, b string) (bool, error) {
	if a == b {
		return true, nil
	}
	prefixA, missingA, missingB, same, err := sameSplitExistingPrefixE(a, b)
	if err != nil {
		return false, err
	}
	if !same {
		return false, nil
	}
	if missingA == missingB {
		return true, nil
	}
	info, err := os.Stat(prefixA)
	if err != nil {
		if isUnexpectedIdentityError(err) {
			return false, err
		}
		return false, nil
	}
	if !info.IsDir() {
		return false, nil
	}
	if strings.EqualFold(missingA, missingB) {
		return volumeFoldsCase(prefixA), nil
	}
	nA := norm.NFC.String(missingA)
	nB := norm.NFC.String(missingB)
	if nA == nB {
		return volumeNormalizes(prefixA), nil
	}
	if strings.EqualFold(nA, nB) {
		return volumeFoldsCase(prefixA) && volumeNormalizes(prefixA), nil
	}
	return false, nil
}

// statPrefixAmbiguous classifies an os.Stat(prefix) outcome for the
// volume probes: a non-NotExist error is inconclusive (ambiguous), while
// a NotExist error is conclusive (not ambiguous). Callers invoke it only
// when the stat failed or the prefix is not a directory, so a nil error
// (a non-directory prefix) is conclusive. An unexpected stat failure
// cannot prove the volume sensitive either way, so resetting candidates
// fail closed on it; genuine absence of the ancestor positively proves
// nothing folds or normalizes here.
func statPrefixAmbiguous(info os.FileInfo, err error) bool {
	return err != nil && !errors.Is(err, os.ErrNotExist)
}

// probeFoldsOrInconclusive reports whether the case-fold probe for path's
// longest existing ancestor either proves folding or cannot decide (its
// probe file cannot be created, e.g. a read-only ancestor), as opposed to
// positively proving a case-sensitive volume. sameAbsentResetTarget fails
// closed on either outcome for resetting candidates, using one decision
// per pair: a conclusive folding result from a fallback probe counts just
// like an inconclusive one, so a transient first-probe failure that clears
// within the same call sequence cannot admit a competing start.
func probeFoldsOrInconclusive(path string) bool {
	prefix, _ := splitExistingPrefix(path)
	info, err := os.Stat(prefix)
	if err != nil || !info.IsDir() {
		return statPrefixAmbiguous(info, err)
	}
	folds, inconclusive := probeCaseFolding(prefix)
	return folds || inconclusive
}

// probeSpellingAmbiguous reports whether the volume probes for a pair of
// differently spelled paths cannot rule out that the spellings denote the
// same absent target: fold-equal pairs use the case probe (folds or
// inconclusive), normalization-equal pairs use the normalization probe
// (normalizes or inconclusive), and pairs differing by both require both
// probes to fold or be inconclusive. Callers must already have verified
// that both paths share the same existing ancestor identity.
func probeSpellingAmbiguous(a, b string) bool {
	if strings.EqualFold(a, b) {
		return probeFoldsOrInconclusive(a)
	}
	nA := norm.NFC.String(a)
	nB := norm.NFC.String(b)
	if nA == nB {
		return probeNormalizationAmbiguous(a)
	}
	if strings.EqualFold(nA, nB) {
		return probeFoldsOrInconclusive(a) && probeNormalizationAmbiguous(a)
	}
	return false
}

// volumeFoldsCase probes whether the volume containing dir treats names
// case-insensitively by creating a uniquely named probe file inside dir and
// stating it under a case-flipped spelling. Only a collision-free probe name
// is conclusive: an existing alias (symlink/hardlink) must never count as
// proof of folding, because on a case-sensitive volume DATA -> data would
// otherwise falsely merge distinct Store/store stores. The probe file is
// removed immediately; if it cannot be created or cleaned up, or its flipped
// spelling resolves to a different file, the volume is treated as
// case-sensitive (false), so distinct stores are never merged on an
// inconclusive probe.
func volumeFoldsCase(dir string) bool {
	folds, _ := probeCaseFolding(dir)
	return folds
}

// volumeNormalizes probes whether the volume containing dir treats Unicode
// normalization variants (composed vs decomposed spellings) as one name, by
// creating a uniquely named probe file inside dir under a composed spelling
// and stating it under the decomposed spelling. Only SameFile evidence for
// the fresh file counts, so volumes that keep the variants distinct are
// treated as normalization-sensitive.
func volumeNormalizes(dir string) bool {
	normalizes, _ := probeNormalization(dir)
	return normalizes
}

// probeNormalizationAmbiguous reports whether the normalization probe for
// path's longest existing ancestor either proves normalization folding or
// cannot decide, as opposed to positively proving a normalization-sensitive
// volume.
func probeNormalizationAmbiguous(path string) bool {
	prefix, _ := splitExistingPrefix(path)
	info, err := os.Stat(prefix)
	if err != nil || !info.IsDir() {
		return statPrefixAmbiguous(info, err)
	}
	normalizes, inconclusive := probeNormalization(prefix)
	return normalizes || inconclusive
}

// probeNormalization creates a uniquely named probe file in dir under a
// composed spelling, stats it under the decomposed spelling, and removes
// it. It returns (normalizes, inconclusive): normalizes is true only on
// SameFile evidence for the fresh file; inconclusive is true when
// creation/stat/close failed, or the decomposed stat failed for a reason
// other than non-existence, before any comparison could decide. Cleanup
// failures are logged so a leftover probe file is visible.
func probeNormalization(dir string) (bool, bool) {
	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	composed := "RitaNormProbe\u00e9" + suffix
	decomposed := "RitaNormProbe" + "e\u0301" + suffix
	probePath := filepath.Join(dir, composed)
	f, err := os.OpenFile(probePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return false, true
	}
	probeInfo, statErr := f.Stat()
	closeErr := f.Close()
	if statErr != nil || closeErr != nil {
		if removeErr := os.Remove(probePath); removeErr != nil {
			slog.Warn("remove NATS normalization probe file", slog.String("path", probePath), slog.Any("error", removeErr))
		}
		return false, true
	}
	defer func() {
		if removeErr := os.Remove(probePath); removeErr != nil {
			slog.Warn("remove NATS normalization probe file", slog.String("path", probePath), slog.Any("error", removeErr))
		}
	}()
	variantInfo, err := os.Stat(filepath.Join(dir, decomposed))
	if err != nil {
		return false, !errors.Is(err, os.ErrNotExist)
	}
	return os.SameFile(probeInfo, variantInfo), false
}

// probeCaseFolding creates a uniquely named probe file in dir, stats it
// under a case-flipped spelling, and removes it. It returns (folds,
// inconclusive): folds is true only on SameFile evidence for the fresh
// file; inconclusive is true when creation/stat/close failed, or the
// flipped-name stat failed for a reason other than non-existence, before
// any comparison could decide. Only os.ErrNotExist from the flipped stat
// proves the flipped spelling is absent (a case-sensitive result);
// permission or I/O errors must not be classified as a negative result.
// Cleanup failures are logged so a leftover probe file is visible.
func probeCaseFolding(dir string) (bool, bool) {
	probeName := "RitaCaseProbe" + strconv.FormatInt(time.Now().UnixNano(), 10)
	probePath := filepath.Join(dir, probeName)
	f, err := os.OpenFile(probePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return false, true
	}
	probeInfo, statErr := f.Stat()
	closeErr := f.Close()
	if statErr != nil || closeErr != nil {
		if removeErr := os.Remove(probePath); removeErr != nil {
			slog.Warn("remove NATS case probe file", slog.String("path", probePath), slog.Any("error", removeErr))
		}
		return false, true
	}
	defer func() {
		if removeErr := os.Remove(probePath); removeErr != nil {
			slog.Warn("remove NATS case probe file", slog.String("path", probePath), slog.Any("error", removeErr))
		}
	}()
	flippedPath := filepath.Join(dir, flipCase(probeName))
	variantInfo, err := os.Stat(flippedPath)
	if err != nil {
		return false, !errors.Is(err, os.ErrNotExist)
	}
	return os.SameFile(probeInfo, variantInfo), false
}

// flipCase swaps the case of every cased rune in s.
func flipCase(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsUpper(r) {
			return unicode.ToLower(r)
		}
		return unicode.ToUpper(r)
	}, s)
}
