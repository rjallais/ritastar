package nats

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errStoreBusy            = errors.New("NATS store is busy")
	errIdentityProbeTimeout = errors.New("filesystem identity probe timed out")
	// errIdentityProbeBusy distinguishes probe-budget exhaustion (all
	// shared probe slots held by stalled filesystem calls) from
	// reservation contention (errStoreBusy): the store may be free while
	// probe capacity is not.
	errIdentityProbeBusy = errors.New("filesystem identity probe budget exhausted")

	// identityProbeTimeout bounds cross-store filesystem identity probes
	// when a caller has no explicit deadline (e.g. reservation cleanup)
	// and caps per-probe waits within longer startup budgets.
	identityProbeTimeout = 2 * time.Second
	// identityProbeSem caps concurrent bounded identity probe goroutines
	// so a permanently stalled mount cannot leak goroutines unboundedly.
	identityProbeSem = make(chan struct{}, 16)
	// identityProbeInflight coalesces concurrent probes of the same
	// target: one goroutine runs fn while other callers await its result
	// (each bounded by its own deadline), so repeated attempts against
	// the same stalled path cannot consume all identityProbeSem slots.
	identityProbeInflightMu sync.Mutex
	identityProbeInflight   = map[string]*identityProbeCall{}
	// identityProbePathInflight counts outstanding leader probes
	// involving each path. A stalled path may participate in many
	// distinct pair probes; bounding per-path participation keeps one
	// stalled path from consuming every global semaphore slot through
	// distinct partners. Followers coalesced on an existing call do
	// not start a new probe and do not count.
	identityProbePathInflight = map[string]int{}
	// identityProbeMaxPerPath caps outstanding leader probes involving
	// any single path. Additional distinct probes touching a path at
	// the cap wait for capacity within their deadline and fail with
	// errIdentityProbeBusy only if capacity remains full when the
	// deadline expires.
	identityProbeMaxPerPath = 4
	// identityProbePathFreed is closed and replaced under
	// identityProbeInflightMu whenever any leader probe drops its
	// per-path holds, waking callers waiting for per-path capacity
	// within their deadline.
	identityProbePathFreed = make(chan struct{})

	// Test seams for deterministic fault/stall injection. Always point to
	// the real implementations in production.
	sameLiveFilesystemTargetFn       = sameLiveFilesystemTargetE
	sameLiveFilesystemTargetStatusFn = sameLiveFilesystemTargetStatusE
	sameReservationTargetFn          = sameReservationTargetE
	statDirForIdentityFn             = statDirForIdentityGated
	logicalJetstreamPathFn           = logicalJetstreamPath
	logicalStorePathFn               = logicalRemovedStorePath
	sameAbsentResetStatFn            = os.Stat
)

// probeDeadlineFor returns the deadline bounding one identity probe phase:
// never past deadline (when non-zero and sooner) and never more than
// identityProbeTimeout from now.
func probeDeadlineFor(deadline time.Time) time.Time {
	bound := time.Now().Add(identityProbeTimeout)
	if !deadline.IsZero() && deadline.Before(bound) {
		return deadline
	}
	return bound
}

type identityProbeResult struct {
	same bool
	err  error
	// info carries the handle-derived FileInfo captured by a bounded
	// single-path identity stat (see statDirForIdentityBounded); nil for
	// every other probe kind.
	info os.FileInfo
	// liveStoreDir/liveJSPath carry the live alias resolutions a
	// reserveStore candidate probe captured before its comparison ran
	// (see liveAliasPathsBounded); empty for every other probe kind.
	liveStoreDir string
	liveJSPath   string
	// bothExisted carries the both-directories-existed result of a
	// sameLiveFilesystemTargetStatusFn comparison; a plain different
	// verdict without it proves nothing (see
	// wasResetCandidatesProvenUnrelated).
	bothExisted bool
}

// identityProbeCall is one in-flight probe shared by every caller that
// needs the same target comparison. The leader runs fn (holding one
// identityProbeSem slot); followers await done with their own deadlines
// and never consume a slot, so retries against a stalled path coalesce
// onto the existing call instead of exhausting the shared budget.
type identityProbeCall struct {
	done     chan struct{}
	res      identityProbeResult
	paths    []string
	pathHeld bool
}

// identityProbeKey identifies a probe target for single-flight
// coalescing. Pairs are order-normalized for the live-target comparison
// (sameLiveFilesystemTargetE is symmetric) but not for reservation
// targets, whose candidate/call roles are not interchangeable.
func identityProbeKey(kind, a, b string) string {
	if kind == "live" && b < a {
		a, b = b, a
	}
	return kind + "\x00" + a + "\x00" + b
}

// identityProbePaths extracts the distinct non-empty path components a
// probe key involves, for per-path bounding. Keys are kind+NUL+a+NUL+b
// (a/b themselves may contain NUL-joined fields for reservation-target
// probes); splitting on NUL and de-duplicating keeps bounding
// conservative: every component counts as a touched path, so a stalled
// component cannot hide inside a composite key. Callers that know
// the actual filesystem paths pass them via
// runBoundedIdentityProbePaths so metadata fields (reservation tail,
// reset flag) in a composite key do not consume per-path budget; this
// key-derived fallback serves callers that only have a key.
func identityProbePaths(key string) []string {
	parts := strings.Split(key, "\x00")
	seen := make(map[string]struct{}, len(parts))
	var paths []string
	for _, part := range parts {
		if part == "" || part == "live" || part == "livestore" || part == "target" || part == "target-live" {
			continue
		}
		if _, dup := seen[part]; dup {
			continue
		}
		seen[part] = struct{}{}
		paths = append(paths, part)
	}
	return paths
}

// dedupeProbePaths returns the distinct non-empty values in paths,
// preserving order. It prepares explicit per-path accounting inputs:
// only actual filesystem paths are passed, so metadata such as a
// reservation tail (".") or reset flag ("true"/"false") never consumes
// per-path probe budget.
func dedupeProbePaths(paths []string) []string {
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, path := range paths {
		if path == "" {
			continue
		}
		if _, dup := seen[path]; dup {
			continue
		}
		seen[path] = struct{}{}
		out = append(out, path)
	}
	return out
}

// tryAcquireIdentityProbePathsLocked records one leader probe for each
// path in paths if none is at identityProbeMaxPerPath. Callers must
// hold identityProbeInflightMu. On refusal nothing is recorded.
func tryAcquireIdentityProbePathsLocked(paths []string) bool {
	for _, path := range paths {
		if identityProbePathInflight[path] >= identityProbeMaxPerPath {
			return false
		}
	}
	for _, path := range paths {
		identityProbePathInflight[path]++
	}
	return true
}

// releaseIdentityProbePathsLocked drops the per-path holds of a leader
// call. Callers must hold identityProbeInflightMu.
func releaseIdentityProbePathsLocked(call *identityProbeCall) {
	if call == nil || !call.pathHeld {
		return
	}
	call.pathHeld = false
	for _, path := range call.paths {
		if n := identityProbePathInflight[path] - 1; n > 0 {
			identityProbePathInflight[path] = n
		} else {
			delete(identityProbePathInflight, path)
		}
	}
	if len(call.paths) > 0 {
		close(identityProbePathFreed)
		identityProbePathFreed = make(chan struct{})
	}
}

// runBoundedIdentityProbe executes fn in a goroutine bounded by deadline
// and identityProbeSem, coalescing concurrent calls for the same key
// onto one in-flight execution. If a new call cannot acquire a slot
// before deadline it returns (false, errIdentityProbeBusy) so callers
// can distinguish probe-budget exhaustion from reservation contention;
// if the shared call does not return before deadline it returns
// (false, errIdentityProbeTimeout). Either way callers fail closed
// without waiting indefinitely on a stalled mount, and the goroutine
// keeps its slot until fn returns so outstanding filesystem calls stay
// bounded by the semaphore.
func runBoundedIdentityProbe(key string, deadline time.Time, fn func() (bool, error)) (bool, error) {
	return runBoundedIdentityProbePaths(key, nil, deadline, fn)
}

// runBoundedIdentityProbePaths is runBoundedIdentityProbe with explicit
// per-path accounting paths. When paths is nil the accounting paths are
// derived from key (see identityProbePaths); otherwise exactly the
// given paths are bounded, so metadata fields embedded in a composite
// coalescing key do not consume per-path budget. The key still governs
// single-flight coalescing.
func runBoundedIdentityProbePaths(key string, paths []string, deadline time.Time, fn func() (bool, error)) (bool, error) {
	same, _, err := runBoundedIdentityProbeResult(key, paths, deadline, func() (identityProbeResult, error) {
		same, err := fn()
		return identityProbeResult{same: same}, err
	})
	return same, err
}

// runBoundedIdentityProbeResult is runBoundedIdentityProbePaths for
// probes whose caller also needs auxiliary values captured inside the
// bounded execution (the live alias resolutions recorded before a
// reserveStore candidate comparison). The full identityProbeResult
// rides the shared call, so coalesced followers observe the leader's
// capture; on timeout or budget exhaustion the returned result is zero
// with err set, so callers fail closed instead of treating a missing
// capture as a confirmed result.
func runBoundedIdentityProbeResult(key string, paths []string, deadline time.Time, fn func() (identityProbeResult, error)) (bool, identityProbeResult, error) {
	wait := time.Until(deadline)
	if wait <= 0 {
		return false, identityProbeResult{}, errIdentityProbeTimeout
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	// Join an in-flight probe of the same target if one exists, or wait
	// within deadline for per-path capacity without spawning extra
	// probe goroutines.
	var call *identityProbeCall
	for {
		identityProbeInflightMu.Lock()
		if existing, ok := identityProbeInflight[key]; ok {
			identityProbeInflightMu.Unlock()
			if identityProbeJoinHook != nil {
				identityProbeJoinHook()
			}
			select {
			case <-existing.done:
				return existing.res.same, existing.res, existing.res.err
			case <-timer.C:
				return false, identityProbeResult{}, errIdentityProbeTimeout
			}
		}
		probePaths := paths
		if probePaths == nil {
			probePaths = identityProbePaths(key)
		}
		if tryAcquireIdentityProbePathsLocked(probePaths) {
			call = &identityProbeCall{done: make(chan struct{}), paths: probePaths, pathHeld: true}
			identityProbeInflight[key] = call
			identityProbeInflightMu.Unlock()
			break
		}
		waitCh := identityProbePathFreed
		identityProbeInflightMu.Unlock()
		select {
		case <-waitCh:
		case <-timer.C:
			return false, identityProbeResult{}, errIdentityProbeBusy
		}
	}

	select {
	case identityProbeSem <- struct{}{}:
	case <-timer.C:
		identityProbeInflightMu.Lock()
		if identityProbeInflight[key] == call {
			delete(identityProbeInflight, key)
		}
		releaseIdentityProbePathsLocked(call)
		identityProbeInflightMu.Unlock()
		// Publish the error before closing done: followers coalesced on
		// this call observe call.res, and the zero result would read as
		// a confirmed nonmatch that authorizes reservation admission.
		call.res = identityProbeResult{err: errIdentityProbeBusy}
		close(call.done)
		return false, identityProbeResult{}, errIdentityProbeBusy
	}
	go func() {
		defer func() {
			<-identityProbeSem
			identityProbeInflightMu.Lock()
			if identityProbeInflight[key] == call {
				delete(identityProbeInflight, key)
			}
			releaseIdentityProbePathsLocked(call)
			identityProbeInflightMu.Unlock()
			close(call.done)
		}()
		res, err := fn()
		res.err = err
		call.res = res
	}()
	select {
	case <-call.done:
		return call.res.same, call.res, call.res.err
	case <-timer.C:
		return false, identityProbeResult{}, errIdentityProbeTimeout
	}
}

// sameLiveAliasBounded runs a live filesystem identity comparison bounded
// by deadline. Hook lookup happens before spawning the goroutine so tests
// that swap sameLiveFilesystemTargetFn stay race-free after cleanup.
// Unexpected errors fail closed only for plausible target pairs; timeouts
// always return errIdentityProbeTimeout without touching the stalled path.
func sameLiveAliasBounded(pathA, pathB, tailA, tailB string, deadline time.Time) (bool, error) {
	fn := sameLiveFilesystemTargetFn
	return runBoundedIdentityProbe(identityProbeKey("live", pathA, pathB), deadline, func() (bool, error) {
		liveSame, liveErr := fn(pathA, pathB)
		if liveErr != nil {
			if plausible, _ := candidateSharesPlausibleTarget(pathA, pathB, tailA, tailB); plausible {
				return false, liveErr
			}
			return false, nil
		}
		return liveSame, nil
	})
}

// sameReservationTargetBounded runs sameReservationTargetFn bounded by
// deadline. Hook lookup happens before spawning the goroutine. The
// single-flight key captures every candidate/call field the comparison
// reads so coalesced callers only share a probe whose inputs match.
func sameReservationTargetBounded(candidate *storeReservation, storeDir, callLogicalJS string, deadline time.Time) (bool, error) {
	fn := sameReservationTargetFn
	key := identityProbeKey("target",
		strings.Join([]string{candidate.tail, candidate.root, candidate.storeDir, candidate.jetstreamPath, storeDir, callLogicalJS, strconv.FormatUint(candidate.resetRev, 10), strconv.FormatUint(candidate.gen, 10)}, "\x00"),
		strconv.FormatBool(candidate.resetting))
	// Bound only the actual filesystem paths this comparison touches.
	// The tail and reset flag stay in the coalescing key above but must
	// not consume per-path budget: four outstanding comparisons would
	// otherwise exhaust the shared "."/"true"/"false" entries and fail
	// a fifth with errIdentityProbeBusy despite distinct paths.
	paths := dedupeProbePaths([]string{
		candidate.root,
		candidate.storeDir,
		candidate.jetstreamPath,
		storeDir,
		callLogicalJS,
		storeJetstreamPath(candidate.storeDir),
		storeJetstreamPath(storeDir),
		resetTargetPath(candidate),
	})
	return runBoundedIdentityProbePaths(key, paths, deadline, func() (bool, error) {
		return fn(candidate, storeDir, callLogicalJS)
	})
}

// sameReservationTargetBoundedLive is sameReservationTargetBounded with
// the candidate's live alias resolutions captured inside the same
// bounded execution, immediately before the comparison runs. The
// returned resolutions therefore share the probe's deadline and
// coalescing: a stalled EvalSymlinks walk times out (or exhausts the
// probe budget) instead of blocking the caller past its deadline, and
// followers coalesced onto the leader's call observe the leader's
// capture. On error the resolutions are empty and the caller must fail
// closed rather than cache a negative result.
func sameReservationTargetBoundedLive(candidate *storeReservation, storeDir, callLogicalJS string, deadline time.Time) (bool, string, string, error) {
	fn := sameReservationTargetFn
	// Only this variant captures live paths, so it cannot share the
	// single-flight result of a non-Live target probe.
	// candidate.gen separates reservations: a successor with equal
	// stored fields/resetRev must never join a released owner's
	// in-flight live probe and reuse its live alias capture (the
	// non-live variant already keys on gen).
	key := identityProbeKey("target-live",
		strings.Join([]string{candidate.tail, candidate.root, candidate.storeDir, candidate.jetstreamPath, storeDir, callLogicalJS, strconv.FormatUint(candidate.resetRev, 10), strconv.FormatUint(candidate.gen, 10)}, "\x00"),
		strconv.FormatBool(candidate.resetting))
	paths := dedupeProbePaths([]string{
		candidate.root,
		candidate.storeDir,
		candidate.jetstreamPath,
		storeDir,
		callLogicalJS,
		storeJetstreamPath(candidate.storeDir),
		storeJetstreamPath(storeDir),
		resetTargetPath(candidate),
	})
	same, res, err := runBoundedIdentityProbeResult(key, paths, deadline, func() (identityProbeResult, error) {
		liveStoreDir, liveJSPath := liveAliasPathsFn(candidate.storeDir)
		same, ferr := fn(candidate, storeDir, callLogicalJS)
		return identityProbeResult{same: same, liveStoreDir: liveStoreDir, liveJSPath: liveJSPath}, ferr
	})
	if err != nil {
		return false, "", "", err
	}
	return same, res.liveStoreDir, res.liveJSPath, nil
}

// liveAliasPathsSeq issues a unique freshness token per
// live-alias capture so a caller can never join a leader that began
// before its capture window opened (review 6540105231 Minor
// 5081936931): coalescing by storeDir alone could hand a caller a
// pre-retarget resolution captured before an external symlink
// retarget, and reserveStore's probedTargets revalidation would
// then wrongly retain a cached negative. Guarded by storeReserveMu
// via liveAliasPathsScopeLocked; per-path accounting is unchanged
// because the token rides outside the accounted paths.
var liveAliasPathsSeq uint64

// liveAliasPathsScopeLocked returns the coalescing scope for one
// live-alias capture. Callers must hold storeReserveMu.
func liveAliasPathsScopeLocked() string {
	liveAliasPathsSeq++
	return "livepaths-" + strconv.FormatUint(liveAliasPathsSeq, 10)
}

// liveAliasPathsBounded resolves storeDir's live alias paths inside a
// deadline-bounded, coalesced probe execution, so a stalled symlink
// walk cannot wait past deadline. A timeout or probe-budget exhaustion
// returns errIdentityProbeTimeout/errIdentityProbeBusy with empty
// resolutions; callers fail closed (busy) on either.
func liveAliasPathsBounded(storeDir string, deadline time.Time) (string, string, error) {
	return liveAliasPathsBoundedScoped(storeDir, deadline, "")
}

// liveAliasPathsBoundedScoped is liveAliasPathsBounded with an extra
// coalescing scope: the probe key includes scope, so a caller whose
// freshness window began after an older same-path leader started
// cannot join that leader and consume resolutions captured before
// its window opened. An empty scope preserves the historical
// path-only coalescing. Per-path probe accounting is unchanged:
// scope rides outside the accounted paths.
func liveAliasPathsBoundedScoped(storeDir string, deadline time.Time, scope string) (string, string, error) {
	if storeDir == "" {
		return "", "", nil
	}
	_, res, err := runBoundedIdentityProbeResult(identityProbeKey("livepaths", storeDir, scope), dedupeProbePaths([]string{storeDir, filepath.Join(storeDir, "jetstream")}), deadline, func() (identityProbeResult, error) {
		liveStoreDir, liveJSPath := liveAliasPathsFn(storeDir)
		return identityProbeResult{liveStoreDir: liveStoreDir, liveJSPath: liveJSPath}, nil
	})
	if err != nil {
		return "", "", err
	}
	return res.liveStoreDir, res.liveJSPath, nil
}

// identityLookupProbe, when non-nil, runs inside
// sameLiveFilesystemTargetE on Unix after the first directory lookup
// and before the second. Test-only seam: it lets a test replace the
// first path inside the window the pinned handle must survive, which
// no between-calls replacement can reach. Always nil in production.
var identityLookupProbe func(path string)

// identityProbeJoinHook, when non-nil, runs inside
// runBoundedIdentityProbe at the exact point a caller joins an
// existing in-flight probe call as a follower. Test-only seam: it
// lets a test prove the follower actually coalesced onto the
// leader's call instead of inferring the join from timing. Always
// nil in production.
var identityProbeJoinHook func()

// statDirForIdentity opens path for identity, stats the opened handle,
// and closes it before returning, so no delete-shared handle is
// retained across a second lookup (see sameLiveFilesystemTargetE).
//
// The returned FileInfo is always handle-derived: on Windows its
// volume/file index are populated from the handle and its lazy path is
// empty, so a later os.SameFile comparison is a pure in-memory check
// that cannot trigger the unbounded, share-mode-0 CreateFile retry
// os.Stat results may need. Every FileInfo that can later reach a
// storeReserveMu-held SameFile comparison (reservation info, watcher
// info, publication snapshots) must come from here or
// statDirForIdentityGated, never from os.Stat directly.
func statDirForIdentity(path string) (os.FileInfo, error) {
	return statDirForIdentityMode(path, false)
}

// statDirForIdentityGated is statDirForIdentity for the live-target
// comparison path, whose handles participate in the Windows
// identity-handle gate (see identityHandleGate): while a reset holds
// the gate exclusively, gated identity lookups wait instead of opening
// a handle that could keep the removed directory delete-pending.
// Lookups that cannot proceed return errIdentityProbeBusy.
func statDirForIdentityGated(path string) (os.FileInfo, error) {
	return statDirForIdentityMode(path, true)
}

// statDirForIdentityBounded runs one handle-derived identity stat
// (statDirForIdentityFn, looked up per call so test swaps stay
// race-free) inside the bounded, coalesced identity-probe pool. The
// caller gets its deadline back: a stalled open/stat on a hung mount
// returns errIdentityProbeTimeout (or errIdentityProbeBusy when the
// probe budget is exhausted) instead of blocking the caller
// indefinitely, and the plain-stat fallback in callers is never
// reached past a stall. The leader goroutine keeps its pool slot
// until the underlying stat returns, so outstanding filesystem calls
// stay bounded by identityProbeSem. Coalesced followers observe the
// leader's FileInfo. On any error the returned FileInfo is nil.
func statDirForIdentityBounded(path string, deadline time.Time) (os.FileInfo, error) {
	return statDirForIdentityBoundedScoped(path, deadline, "")
}

// statDirForIdentityBoundedScoped is statDirForIdentityBounded with an
// extra coalescing scope: the probe key includes scope, so a caller
// whose freshness window (captured alias-mutation state) began after
// an older same-path leader started cannot join that leader and
// consume an identity captured before its window opened. An empty
// scope preserves the historical path-only coalescing. Per-path probe
// accounting is unchanged: scope rides outside the accounted paths.
func statDirForIdentityBoundedScoped(path string, deadline time.Time, scope string) (os.FileInfo, error) {
	statFn := statDirForIdentityFn
	_, res, err := runBoundedIdentityProbeResult(identityProbeKey("stat", path, scope), dedupeProbePaths([]string{path}), deadline, func() (identityProbeResult, error) {
		info, serr := statFn(path)
		if serr != nil {
			return identityProbeResult{}, serr
		}
		return identityProbeResult{info: info}, nil
	})
	if err != nil {
		return nil, err
	}
	return res.info, nil
}

// admissionStatScope renders a captured alias-mutation state as the
// coalescing scope for reserveStore fresh-root stat. The scope is the
// unique admission-window token issued at capture: globalRev alone is
// insufficient because it does not advance when an external process
// recreates the directory, so two windows capturing the same counter
// value could otherwise join a leader started before an external
// replacement (review 6534150863 Major 5076934531). The token makes
// every window scope distinct, so a window can never join a leader
// started before its capture. Per-path probe accounting is unchanged:
// the scope rides outside the accounted paths.
func admissionStatScope(capture aliasMutationCapture) string {
	return "admission-" + strconv.FormatUint(capture.admissionWindow, 10)
}

// publicationStatSeq issues a unique token per publication stat
// window so each attempt's child stat starts its own execution
// instead of joining a same-path leader that began before the
// attempt's watch window (review 6536826968 Minor 5079133752).
// Guarded by storeReserveMu via publicationStatScopeLocked.
var publicationStatSeq uint64

// publicationStatScopeLocked returns the coalescing scope for one
// publication child-stat window. Callers must hold storeReserveMu.
func publicationStatScopeLocked() string {
	publicationStatSeq++
	return "publication-" + strconv.FormatUint(publicationStatSeq, 10)
}

// logicalJetstreamPathBounded resolves logicalJetstreamPathFn inside
// the bounded identity-probe pool under deadline, mirroring
// liveAliasPathsBounded. A stalled symlink walk under storeDir fails
// with errIdentityProbeTimeout/errIdentityProbeBusy instead of
// blocking the caller past its deadline; callers fail closed (busy)
// on either. The resolved path rides the shared probe result, so
// coalesced followers observe the leader's resolution. A caller whose
// freshness window opened after an older same-path leader started
// must use logicalJetstreamPathBoundedScoped instead: coalescing by
// storeDir alone could hand it a resolution captured before an
// external retarget, pairing a stale logical path with a fresh stat
// (review 6540701191 Major 5082441742). The scope token rides outside
// the accounted paths, so per-path budget is unchanged; concurrent
// callers that may share a freshness window still coalesce on the
// same token.
var logicalJSPathSeq atomic.Uint64

// logicalJetstreamPathScope issues a unique coalescing scope for one
// logical-path revalidation window. It is atomic because several
// windows open outside storeReserveMu; the token only needs to be
// distinct per window, never ordered against the mutex.
func logicalJetstreamPathScope() string {
	return "logicaljs-" + strconv.FormatUint(logicalJSPathSeq.Add(1), 10)
}

func logicalJetstreamPathBounded(storeDir string, deadline time.Time) (string, error) {
	return logicalJetstreamPathBoundedScoped(storeDir, deadline, "")
}

// logicalJetstreamPathBoundedScoped is logicalJetstreamPathBounded
// with an extra coalescing scope: the probe key includes scope, so a
// caller whose freshness window began after an older same-path leader
// started cannot join that leader and consume a resolution captured
// before its window opened. An empty scope preserves the historical
// path-only coalescing.
func logicalJetstreamPathBoundedScoped(storeDir string, deadline time.Time, scope string) (string, error) {
	resolveFn := logicalJetstreamPathFn
	_, res, err := runBoundedIdentityProbeResult(identityProbeKey("logicaljs", storeDir, scope), dedupeProbePaths([]string{storeDir, filepath.Join(storeDir, "jetstream")}), deadline, func() (identityProbeResult, error) {
		return identityProbeResult{liveJSPath: resolveFn(storeDir)}, nil
	})
	if err != nil {
		return "", err
	}
	return res.liveJSPath, nil
}

// logicalStorePathBounded resolves logicalStorePathFn (the
// no-final-follow removal-target resolver) inside the bounded
// identity-probe pool under deadline (see
// logicalJetstreamPathBounded): clearResetIdentity must capture the
// removal target without an unbounded symlink walk stranding the
// reset. A timeout or budget exhaustion returns that error so the
// caller fails closed instead of recording no removal target. A
// timed-out leader can stay in flight past its caller, so a later
// capture that coalesced by storeDir alone could join it and record
// a removal target resolved before an intermediate symlink retarget
// (CodeRabbit 6544968234 Minor 5085896564): clearResetIdentity
// therefore uses the scoped variant with a fresh scope per capture.
func logicalStorePathBounded(storeDir string, deadline time.Time) (string, error) {
	return logicalStorePathBoundedScoped(storeDir, deadline, "")
}

// logicalRemovedStorePathSeq issues unique coalescing scopes for
// reset-removal captures. It is atomic because captures run outside
// storeReserveMu; the token only needs to be distinct per capture.
var logicalRemovedStorePathSeq atomic.Uint64

func logicalRemovedStorePathScope() string {
	return "logicalremoved-" + strconv.FormatUint(logicalRemovedStorePathSeq.Add(1), 10)
}

// logicalStorePathBoundedScoped is logicalStorePathBounded with an
// extra coalescing scope: the probe key includes scope, so a capture
// cannot join an older same-path leader that began before its reset
// and consume a resolution from before an intermediate retarget. An
// empty scope preserves the historical path-only coalescing. The
// scope rides outside the accounted paths, so per-path budget is
// unchanged.
func logicalStorePathBoundedScoped(storeDir string, deadline time.Time, scope string) (string, error) {
	resolveFn := logicalStorePathFn
	_, res, err := runBoundedIdentityProbeResult(identityProbeKey("logicalstore", storeDir, scope), dedupeProbePaths([]string{storeDir}), deadline, func() (identityProbeResult, error) {
		return identityProbeResult{liveStoreDir: resolveFn(storeDir)}, nil
	})
	if err != nil {
		return "", err
	}
	return res.liveStoreDir, nil
}

// isIdentityProbeBudgetErr reports whether err is a bounded-probe
// budget failure (timeout or exhausted pool) rather than a conclusive
// filesystem outcome. Such failures prove nothing about the target:
// callers must fail closed instead of falling back to a plain stat
// (which would stall on the same path) or treating the target as
// absent/different.
func isIdentityProbeBudgetErr(err error) bool {
	return errors.Is(err, errIdentityProbeTimeout) || errors.Is(err, errIdentityProbeBusy)
}

func statDirForIdentityMode(path string, gated bool) (os.FileInfo, error) {
	if gated {
		release, ok := identityHandleGateEnterFor(path)
		if !ok {
			return nil, errIdentityProbeBusy
		}
		defer release()
	}
	f, err := openDirForIdentity(path)
	if err != nil {
		return nil, err
	}
	info, statErr := f.Stat()
	_ = f.Close()
	if statErr != nil {
		return nil, statErr
	}
	return info, nil
}

// identityHandleGate serializes Windows identity directory handles
// against a ClearData reset's remove-and-recreate window. A
// delete-shared handle keeps a removed directory delete-pending until
// it closes, so a new identity lookup starting mid-reset could keep
// the path unrecreatable past the bounded MkdirAll retries. Identity
// lookups therefore take a shared (reader) lease scoped to the
// directory they open, and the reset path takes an exclusive
// (writer) lease for its store directory across RemoveAll+MkdirAll:
// the writer waits for in-flight readers on that directory (or a
// descendant) to close their handles and blocks new readers on it
// until recreation finishes. Readers on unrelated directories
// neither block nor are blocked by the writer, so one store's reset
// never depends on another store's stalled lookup. Off Windows the
// gate is a no-op (Unix has no delete-pending semantics). Lease
// acquisition never blocks past identityProbeTimeout; the reset
// fails closed (busy) instead of removing the store while identity
// handles remain in flight on its directory.
type identityHandleGateT struct {
	mu sync.Mutex
	// readers counts in-flight shared leases per cleaned directory
	// path. Writer waits test directional containment against this
	// map (same directory or descendant), so ancestor-only readers
	// never block a child reset.
	readers map[string]int
	// globalReaders counts in-flight process-wide shared leases
	// acquired through identityHandleGateEnter.
	globalReaders int
	// writers is the set of cleaned store directories whose reset
	// holds the exclusive lease. Resets on disjoint stores hold
	// leases concurrently: only overlapping writers contend, and
	// readers contend only when inside a writer's directory subtree
	// (review 6523227813 architecture Minor, review 6526214930
	// Minor 5070568004).
	writers map[string]struct{}
	// globalWriters counts in-flight process-wide exclusive leases
	// acquired through identityHandleGateAcquireExclusive.
	globalWriters int
	// changed is closed and replaced on every gate state change, so
	// waiters can sleep on it without a missed wakeup.
	changed chan struct{}
}

func newIdentityHandleGate() *identityHandleGateT {
	return &identityHandleGateT{
		readers: map[string]int{},
		writers: map[string]struct{}{},
		changed: make(chan struct{}),
	}
}

var identityHandleGate = newIdentityHandleGate()

// identityGatePath normalizes a directory path for gate scoping.
// Gate paths are only ever compared with gate paths, so lexical
// cleaning (no symlink resolution, which would itself need I/O)
// is sufficient: a reader on a bind-mount spelling of the reset
// directory does not overlap lexically and is covered by the
// reset's bounded recreation retries instead.
func identityGatePath(path string) string {
	return filepath.Clean(path)
}

// identityGatePathWithin reports whether cleaned gate path child is
// equal to or a descendant of cleaned gate path dir.
func identityGatePathWithin(dir, child string) bool {
	if dir == child {
		return true
	}
	rel, err := filepath.Rel(dir, child)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// identityGatePathsOverlap reports whether cleaned gate paths a and
// b are equal or one is an ancestor of the other.
func identityGatePathsOverlap(a, b string) bool {
	return identityGatePathWithin(a, b) || identityGatePathWithin(b, a)
}

// hasBlockingReaderForWriterLocked reports whether any in-flight
// reader lease blocks an exclusive writer for target: process-wide
// readers, or readers scoped to target or a descendant of target.
// Ancestor-only readers do not pin target and do not block it.
// Callers must hold g.mu.
func (g *identityHandleGateT) hasBlockingReaderForWriterLocked(target string) bool {
	if g.globalReaders > 0 {
		return true
	}
	for path, n := range g.readers {
		if n > 0 && identityGatePathWithin(target, path) {
			return true
		}
	}
	return false
}

// hasBlockingWriterForReaderLocked reports whether any in-flight
// writer lease blocks a reader for readerPath: process-wide writers,
// or writers scoped to readerPath or an ancestor of readerPath.
// Child writers do not block an ancestor-only reader.
// Callers must hold g.mu.
func (g *identityHandleGateT) hasBlockingWriterForReaderLocked(readerPath string) bool {
	if g.globalWriters > 0 {
		return true
	}
	for path := range g.writers {
		if identityGatePathWithin(path, readerPath) {
			return true
		}
	}
	return false
}

// hasOverlappingWriterLocked reports whether any in-flight writer
// lease overlaps target (symmetric writer-to-writer conflict, plus
// process-wide writers). Callers must hold g.mu.
func (g *identityHandleGateT) hasOverlappingWriterLocked(target string) bool {
	if g.globalWriters > 0 {
		return true
	}
	for path := range g.writers {
		if identityGatePathsOverlap(path, target) {
			return true
		}
	}
	return false
}

// hasAnyReaderLocked reports whether any reader lease (path-scoped
// or process-wide) is currently held. Callers must hold g.mu.
func (g *identityHandleGateT) hasAnyReaderLocked() bool {
	if g.globalReaders > 0 {
		return true
	}
	for _, n := range g.readers {
		if n > 0 {
			return true
		}
	}
	return false
}

// hasAnyWriterLocked reports whether any writer lease (path-scoped
// or process-wide) is currently held. Callers must hold g.mu.
func (g *identityHandleGateT) hasAnyWriterLocked() bool {
	return g.globalWriters > 0 || len(g.writers) > 0
}

// broadcastLocked wakes every gate waiter. Callers must hold g.mu.
func (g *identityHandleGateT) broadcastLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *identityHandleGateT) enterFor(path string, timeout time.Duration) (func(), bool) {
	clean := identityGatePath(path)
	deadline := time.Now().Add(timeout)
	g.mu.Lock()
	for g.hasBlockingWriterForReaderLocked(clean) {
		wait := time.Until(deadline)
		if wait <= 0 {
			g.mu.Unlock()
			return nil, false
		}
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
			return nil, false
		}
		g.mu.Lock()
	}
	if g.readers == nil {
		g.readers = map[string]int{}
	}
	g.readers[clean]++
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.readers[clean]--
			if g.readers[clean] <= 0 {
				delete(g.readers, clean)
			}
			g.broadcastLocked()
			g.mu.Unlock()
		})
	}, true
}

func (g *identityHandleGateT) enterGlobal(timeout time.Duration) (func(), bool) {
	deadline := time.Now().Add(timeout)
	g.mu.Lock()
	for g.hasAnyWriterLocked() {
		wait := time.Until(deadline)
		if wait <= 0 {
			g.mu.Unlock()
			return nil, false
		}
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
			return nil, false
		}
		g.mu.Lock()
	}
	g.globalReaders++
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.globalReaders--
			g.broadcastLocked()
			g.mu.Unlock()
		})
	}, true
}

func (g *identityHandleGateT) acquireExclusiveFor(storeDir string, timeout time.Duration) (func(), bool) {
	clean := identityGatePath(storeDir)
	deadline := time.Now().Add(timeout)
	g.mu.Lock()
	if g.writers == nil {
		g.writers = map[string]struct{}{}
	}
	for g.hasOverlappingWriterLocked(clean) || g.hasBlockingReaderForWriterLocked(clean) {
		wait := time.Until(deadline)
		if wait <= 0 {
			g.mu.Unlock()
			return nil, false
		}
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
			return nil, false
		}
		g.mu.Lock()
	}
	g.writers[clean] = struct{}{}
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			delete(g.writers, clean)
			g.broadcastLocked()
			g.mu.Unlock()
		})
	}, true
}

func (g *identityHandleGateT) acquireExclusiveGlobal(timeout time.Duration) (func(), bool) {
	deadline := time.Now().Add(timeout)
	g.mu.Lock()
	for g.hasAnyWriterLocked() || g.hasAnyReaderLocked() {
		wait := time.Until(deadline)
		if wait <= 0 {
			g.mu.Unlock()
			return nil, false
		}
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
			return nil, false
		}
		g.mu.Lock()
	}
	g.globalWriters++
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.globalWriters--
			g.broadcastLocked()
			g.mu.Unlock()
		})
	}, true
}

// identityHandleGateEnterFor takes a shared lease for path unless a
// reset holds the gate exclusively for path, an ancestor of path, or
// process-wide. It returns ok=false when a blocking reset is in
// flight and the bounded wait expires.
func identityHandleGateEnterFor(path string) (func(), bool) {
	if runtime.GOOS != "windows" {
		return func() {}, true
	}
	return identityHandleGate.enterFor(path, identityProbeTimeout)
}

// identityHandleGateEnter takes a process-wide shared lease. It is
// retained for callers without a single directory path; it conflicts
// with every path-scoped or process-wide exclusive reset lease.
func identityHandleGateEnter() (func(), bool) {
	if runtime.GOOS != "windows" {
		return func() {}, true
	}
	return identityHandleGate.enterGlobal(identityProbeTimeout)
}

// identityHandleGateAcquireExclusiveFor waits until no identity
// handles are in flight on storeDir (or a descendant, or
// process-wide) and blocks new readers on storeDir (or a descendant)
// until the returned release runs. Ancestor-only readers and readers
// on unrelated directories do not delay it. Writer-to-writer overlap
// remains symmetric. It returns ok=false when blocking leases do not
// drain within timeout.
func identityHandleGateAcquireExclusiveFor(storeDir string, timeout time.Duration) (func(), bool) {
	if runtime.GOOS != "windows" {
		return func() {}, true
	}
	return identityHandleGate.acquireExclusiveFor(storeDir, timeout)
}

// identityHandleGateAcquireExclusive waits for all identity
// handles process-wide and blocks new readers and writers until
// released. It is retained for tests and callers without a store
// directory; production resets use
// identityHandleGateAcquireExclusiveFor.
func identityHandleGateAcquireExclusive(timeout time.Duration) (func(), bool) {
	if runtime.GOOS != "windows" {
		return func() {}, true
	}
	return identityHandleGate.acquireExclusiveGlobal(timeout)
}
