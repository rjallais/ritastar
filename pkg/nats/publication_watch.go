package nats

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// watchPublicationRevLocked registers an in-flight publication snapshot
// for key and returns its current revision. Callers must hold
// storeReserveMu; pair with unwatchPublicationRevLocked.
func watchPublicationRevLocked(key string) uint64 {
	if storePublicationWatchers == nil {
		storePublicationWatchers = map[string]int{}
	}
	storePublicationWatchers[key]++
	return reservationsRevForKey(key)
}

// reservationSnapshot is a copy of the reservation fields the
// publication alias comparison reads, taken under storeReserveMu so
// the comparison itself (which probes the filesystem) can run
// outside the mutex.
type reservationSnapshot struct {
	res           *storeReservation
	gen           uint64
	key           string
	tail          string
	resetting     bool
	resetRev      uint64
	wasReset      bool
	hasInfo       bool
	info          os.FileInfo
	identity      identityKey
	root          string
	storeDir      string
	jetstreamPath string
}

// publicationSeenState records one non-resetting candidate's comparable
// state as seen during publication snapshot validation, so the commit
// lock can tell whether the candidate changed (started and completed a
// reset, publishing a new identity) between validation and commit. The
// revision checks cannot see that change when the candidate's key was
// never watched and its target differs from the publisher's, and the
// identity loop compares the publisher's fresh stat against the
// candidate's replacement identity, so without this record a candidate
// that was merely present at validation would let a stale snapshot
// publish over its replacement. Info is retained for the SameFile check
// in publicationSeenStateMatches; every other field compares directly.
type publicationSeenState struct {
	key           string
	tail          string
	resetting     bool
	wasReset      bool
	identity      identityKey
	root          string
	storeDir      string
	jetstreamPath string
	hasInfo       bool
	info          os.FileInfo
}

// publicationSeenStateMatches reports whether candidate, still stored
// under candKey, matches the state recorded for it during publication
// snapshot validation. Callers must hold storeReserveMu.
func publicationSeenStateMatches(seen publicationSeenState, candKey string, candidate *storeReservation) bool {
	if candidate == nil {
		return false
	}
	if seen.key != candKey || seen.tail != candidate.tail || seen.resetting != candidate.resetting ||
		seen.wasReset != candidate.wasReset || seen.identity != candidate.identity ||
		seen.root != candidate.root || seen.storeDir != candidate.storeDir ||
		seen.jetstreamPath != candidate.jetstreamPath || seen.hasInfo != (candidate.info != nil) {
		return false
	}
	if seen.info != nil && candidate.info != nil && !os.SameFile(seen.info, candidate.info) {
		return false
	}
	return true
}

// snapshotPublicationCandidateLocked captures candidate's comparable
// state under candKey for revalidation after an unlocked probe.
// Callers must hold storeReserveMu.
func snapshotPublicationCandidateLocked(candKey string, candidate *storeReservation) reservationSnapshot {
	return reservationSnapshot{
		res:           candidate,
		gen:           candidate.gen,
		key:           candKey,
		tail:          candidate.tail,
		resetting:     candidate.resetting,
		resetRev:      candidate.resetRev,
		wasReset:      candidate.wasReset,
		hasInfo:       candidate.info != nil,
		info:          candidate.info,
		identity:      candidate.identity,
		root:          candidate.root,
		storeDir:      candidate.storeDir,
		jetstreamPath: candidate.jetstreamPath,
	}
}

// publicationCandidateSnapshotMatches reports whether candidate, still
// stored under snap.key, still matches the snapshot taken under the
// lock. The FileInfo comparison is safe under the lock because every
// production info is handle-derived (see statDirForIdentity).
// Callers must hold storeReserveMu.
func publicationCandidateSnapshotMatches(snap reservationSnapshot, candidate *storeReservation) bool {
	if candidate == nil || snap.res != candidate {
		return false
	}
	if snap.gen != candidate.gen || snap.tail != candidate.tail || snap.resetting != candidate.resetting ||
		snap.resetRev != candidate.resetRev ||
		snap.wasReset != candidate.wasReset || snap.identity != candidate.identity ||
		snap.root != candidate.root || snap.storeDir != candidate.storeDir ||
		snap.jetstreamPath != candidate.jetstreamPath || snap.hasInfo != (candidate.info != nil) {
		return false
	}
	if snap.info != nil && candidate.info != nil && !os.SameFile(snap.info, candidate.info) {
		return false
	}
	return true
}

// wasResetCandidatesProvenUnrelated reports whether every candidate in
// snaps denotes a different store than publishJS. snaps must be
// snapshots of wasReset candidates whose recorded state changed or was
// absent at the publication commit; an empty snaps list is vacuously
// unrelated. A candidate is proven unrelated only when (a) alias
// resolution does not classify it as denoting publishJS, AND (b) a
// bounded live identity comparison between the candidate's logical
// JetStream path and publishJS succeeds and reports different
// directories, with both paths currently existing as directories.
// Requirement (b) is stricter than alias resolution alone: resolution
// treats some live-probe errors as conclusive nonmatches for
// implausible pairs, which is the right admission posture but not a
// proof of independence. Any match, missing target, error, or timeout
// fails closed (false). Different path strings or differing cached
// identities alone never establish independence.
// Must not be called with storeReserveMu held.
func wasResetCandidatesProvenUnrelated(snaps []reservationSnapshot, publishKey, publishTail, storeDir, publishJS string, publishInfo os.FileInfo, deadline time.Time) bool {
	if len(snaps) == 0 {
		return true
	}
	keys, err := resolvePublicationAliasKeys(snaps, publishKey, publishTail, storeDir, publishJS, publishInfo, deadline)
	if err != nil {
		return false
	}
	aliased := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		aliased[key] = struct{}{}
	}
	probeDeadline := probeDeadlineFor(deadline)
	for _, snap := range snaps {
		if _, ok := aliased[snap.key]; ok {
			return false
		}
		if snap.jetstreamPath == "" || publishJS == "" || snap.jetstreamPath == publishJS {
			return false
		}
		if !tailsMatch(snap.tail, publishTail) {
			// Different key tails denote different store
			// representations (a missing store resolves to a shared
			// parent with a different child), so the candidate cannot
			// be this store; alias resolution already agreed by not
			// classifying it. No live comparison is meaningful.
			continue
		}
		fn := sameLiveFilesystemTargetStatusFn
		// Unique scope per independence proof (CodeRabbit 6542176080 Minor
		// 5083631730): the freshness window opens at this proof, so it must
		// never join a still-running leader started earlier and consume
		// its pre-change verdict. The token rides in the coalescing key
		// only; explicit paths keep per-path budgets unchanged.
		key := identityProbeKey("publication-unrelated", snap.jetstreamPath+"\x00"+logicalJetstreamPathScope(), publishJS)
		paths := dedupeProbePaths([]string{snap.jetstreamPath, publishJS})
		same, perr := runBoundedIdentityProbePaths(key, paths, probeDeadline, func() (bool, error) {
			// Both targets must currently exist as directories: a
			// missing or inaccessible path proves nothing. The
			// preliminary stats alone cannot establish that: a
			// target can disappear between them and the
			// comparison, where the status variant reports
			// bothExisted=false instead of a plain (false, nil)
			// "different" that would be misread as proof of
			// independence. Require bothExisted from the
			// comparison itself (review 6536003015 Minor
			// 5078450339).
			for _, path := range paths {
				info, statErr := statDirForIdentityGated(path)
				if statErr != nil {
					return false, statErr
				}
				if !info.IsDir() {
					return false, os.ErrInvalid
				}
			}
			cmpSame, bothExisted, cmpErr := fn(snap.jetstreamPath, publishJS)
			if cmpErr != nil {
				return false, cmpErr
			}
			if !bothExisted {
				return false, os.ErrNotExist
			}
			return cmpSame, nil
		})
		if perr != nil || same {
			return false
		}
	}
	return true
}

// resettingCandidatesProvenUnrelated reports whether every changed
// resetting candidate in changed (snapshots whose resetRev advanced,
// or which completed their reset, since the publication snapshot)
// denotes a different store than publishJS. Candidates that may alias
// the publisher's target — the publish key itself, or a candidate
// whose recorded JetStream path equals publishJS — keep resetRev
// validation and are never proven unrelated here; the caller retries
// (or fails busy) over them. Every other candidate is re-proved
// outside storeReserveMu with the same bounded alias resolution and
// live-identity comparison as wasResetCandidatesProvenUnrelated, so
// unrelated reset churn cannot exhaust the publisher's retries while
// a possible alias still fails closed. Must not be called with
// storeReserveMu held.
func resettingCandidatesProvenUnrelated(changed []reservationSnapshot, publishKey, publishTail, storeDir, publishJS string, publishInfo os.FileInfo, deadline time.Time) bool {
	if len(changed) == 0 {
		return true
	}
	proof := make([]reservationSnapshot, 0, len(changed))
	for _, snap := range changed {
		if snap.key == publishKey {
			return false
		}
		if publishJS != "" && snap.jetstreamPath == publishJS {
			return false
		}
		// The proof reads only key/tail/paths/identity; resetting
		// candidates carry wasReset in production, and the proof's
		// contract is stated for wasReset snapshots.
		snap.wasReset = true
		proof = append(proof, snap)
	}
	return wasResetCandidatesProvenUnrelated(proof, publishKey, publishTail, storeDir, publishJS, publishInfo, deadline)
}

// currentChangedResettingSnapshotsLocked returns CURRENT snapshots of
// the resetting candidates in candidates whose resetRev advanced (or
// whose reset completed) since the publication snapshot. Each returned
// snapshot is captured from the live reservation under the mutex, so
// the unrelatedness proof and its subsequent revalidation compare the
// same state: proving distinct targets for a stale snapshot while
// revalidating against the changed candidate would always fail and
// exhaust the publisher retries on unrelated churn (review 6534150863
// Minor 5076934500). Callers must hold storeReserveMu.
func currentChangedResettingSnapshotsLocked(candidates []reservationSnapshot) []reservationSnapshot {
	var changed []reservationSnapshot
	for _, snap := range candidates {
		if !snap.resetting || snap.res == nil {
			continue
		}
		for key, existing := range storeReservations {
			if existing == snap.res {
				if !existing.resetting || existing.resetRev != snap.resetRev {
					changed = append(changed, snapshotPublicationCandidateLocked(key, existing))
				}
				break
			}
		}
	}
	return changed
}

// sameStoredTargetProbeState reports whether two probe states agree on
// every stored field. The live-resolution fields are excluded: they are
// captured outside storeReserveMu just before a negative probe runs and
// revalidated by the pre-lock sweep in reserveStore, so the under-lock
// cache comparison must not require them.
func sameStoredTargetProbeState(a, b targetProbeState) bool {
	return a.tail == b.tail && a.resetting == b.resetting && a.resetRev == b.resetRev && a.gen == b.gen &&
		a.root == b.root &&
		a.storeDir == b.storeDir && a.jetstreamPath == b.jetstreamPath &&
		a.hasInfo == b.hasInfo && a.callLogicalJS == b.callLogicalJS
}

// targetProbeState captures the inputs to a resetting/tail-mismatch target
// comparison so probes run outside storeReserveMu can be revalidated in
// memory when the lock is reacquired.
type targetProbeState struct {
	tail          string
	resetting     bool
	resetRev      uint64
	gen           uint64
	root          string
	storeDir      string
	jetstreamPath string
	hasInfo       bool
	callLogicalJS string
	// Live resolutions of storeDir captured just before a negative probe
	// ran (see liveAliasPaths): an external symlink retarget changes them
	// without changing any stored field above, so a cached negative result
	// is reused only while they still match.
	liveStoreDir string
	liveJSPath   string
}

// snapshotAliasCandidatesLocked copies the comparison fields of every
// stored reservation. Callers must hold storeReserveMu.
func snapshotAliasCandidatesLocked() []reservationSnapshot {
	candidates := make([]reservationSnapshot, 0, len(storeReservations))
	for key, candidate := range storeReservations {
		if candidate == nil {
			continue
		}
		candidates = append(candidates, reservationSnapshot{
			res:           candidate,
			gen:           candidate.gen,
			key:           key,
			tail:          candidate.tail,
			resetting:     candidate.resetting,
			resetRev:      candidate.resetRev,
			wasReset:      candidate.wasReset,
			hasInfo:       candidate.info != nil,
			info:          candidate.info,
			identity:      candidate.identity,
			root:          candidate.root,
			storeDir:      candidate.storeDir,
			jetstreamPath: candidate.jetstreamPath,
		})
	}
	return candidates
}

// resolvePublicationAliasKeys returns the exact reservation-map keys
// in candidates that denote publishJS's logical JetStream target. It
// always includes publishKey. A second key qualifies only when its
// reservation proves it denotes the same target:
//
//   - a resetting reservation for which sameReservationTargetE
//     reports the same store, or
//   - any reservation whose stored logical JetStream path is
//     non-empty and equal to the publisher's logical JetStream
//     path, or whose tail matches and whose stored path denotes
//     the same live directory (bind-mount spelling).
//
// For initialized non-resetting candidates (tail "." with cached
// FileInfo), identity is compared against publishInfo (or a lazy stat of
// our own publishJS) before falling back to a bounded cross-store live
// probe, so unrelated healthy stores avoid cross-store I/O entirely.
// Unexpected identity errors (including deadline expiration) fail
// closed: the error is returned so the caller treats the target as busy
// instead of snapshotting against an alias set that may be incomplete.
// Must not run with storeReserveMu held.
func resolvePublicationAliasKeys(candidates []reservationSnapshot, publishKey, publishTail, storeDir, publishJS string, publishInfo os.FileInfo, deadline time.Time) ([]string, error) {
	probeDeadline := probeDeadlineFor(deadline)
	keys := []string{publishKey}
	seen := map[string]struct{}{publishKey: {}}
	for _, candidate := range candidates {
		if _, dup := seen[candidate.key]; dup {
			continue
		}
		same := publishJS != "" && candidate.jetstreamPath != "" && candidate.jetstreamPath == publishJS
		if !same && candidate.resetting {
			targetSame, targetErr := sameReservationTargetBounded(&storeReservation{
				tail:          candidate.tail,
				resetting:     candidate.resetting,
				resetRev:      candidate.resetRev,
				gen:           candidate.gen,
				root:          candidate.root,
				storeDir:      candidate.storeDir,
				jetstreamPath: candidate.jetstreamPath,
			}, storeDir, publishJS, probeDeadline)
			if targetErr != nil {
				return nil, targetErr
			}
			same = targetSame
		} else if !same && publishJS != "" && candidate.jetstreamPath != "" && tailsMatch(candidate.tail, publishTail) {
			if candidate.tail == "." && publishTail == "." && candidate.info != nil {
				// publishInfo and candidate.info are handle-derived
				// (see statDirForIdentity), so this SameFile check is
				// in-memory on every platform. The scalar identity
				// check covers Unix without touching FileInfo at all.
				if publishInfo != nil {
					if (candidate.identity != (identityKey{}) && identityOf(publishInfo) == candidate.identity) || os.SameFile(publishInfo, candidate.info) {
						same = true
					}
					// Distinct handle-derived identities are conclusive
					// in memory: the candidate denotes a different live
					// directory, so no cross-store probe is needed. This
					// keeps unrelated healthy stores probe-free (the
					// regression covered by
					// TestPublicationAliasResolutionSkipsCrossStoreProbeWhenCachedIdentityDiffers).
					// publishInfo may be stale relative to the live path,
					// so only trust distinctness when both sides carry a
					// comparable identity: a nonzero scalar identity on
					// Unix, or handle-derived FileInfo on every platform
					// (SameFile false above already compared both).
					// Fall through to the bounded live probe only when
					// publishInfo is nil.
					if !same {
						continue
					}
				} else {
					// No in-memory proof: compare live identity inside
					// the bounded probe (which stats handle-derived)
					// instead of an unbounded direct stat plus a lazy
					// SameFile against the candidate's cached info.
					// A candidate whose cached identity is unknown and
					// whose live path is missing fails closed through
					// the probe error path in sameLiveAliasBounded.
					liveSame, liveErr := sameLiveAliasBounded(candidate.jetstreamPath, publishJS, candidate.tail, publishTail, probeDeadline)
					if liveErr != nil {
						return nil, liveErr
					}
					same = liveSame
				}
			} else {
				// A non-resetting alias that finished its reset (or
				// carries a missing-store tail) may denote the same
				// directory through a bind-mount spelling whose string
				// differs from publishJS. Compare live identity bounded
				// by probeDeadline so a stalled mount fails closed promptly.
				liveSame, liveErr := sameLiveAliasBounded(candidate.jetstreamPath, publishJS, candidate.tail, publishTail, probeDeadline)
				if liveErr != nil {
					return nil, liveErr
				}
				same = liveSame
			}
		}
		if same {
			seen[candidate.key] = struct{}{}
			keys = append(keys, candidate.key)
		}
	}
	return keys, nil
}

// publicationAliasKeys returns the exact reservation-map keys that
// currently denote publishJS's logical JetStream target (see
// resolvePublicationAliasKeys), snapshotting the reservation map
// under storeReserveMu and resolving outside it so filesystem probes
// never run under the process-wide mutex.
func publicationAliasKeys(publishKey, storeDir, publishJS string) ([]string, error) {
	_, publishTail, _ := strings.Cut(publishKey, "\x00")
	storeReserveMu.Lock()
	candidates := snapshotAliasCandidatesLocked()
	storeReserveMu.Unlock()
	return resolvePublicationAliasKeys(candidates, publishKey, publishTail, storeDir, publishJS, nil, time.Now().Add(identityProbeTimeout))
}

// beginPublicationWatch registers publication watches for a snapshot
// of storeDir's JetStream child and returns the watched alias keys
// with their captured revisions/epochs plus the child stat taken
// inside the watch window. The publish key is pre-watched before the
// stat and alias resolution so a same-target release during the
// window advances its epoch (and a same-key change bumps its
// revision); if either moved, the window is restarted with a fresh
// stat instead of registering watches over a snapshot that may
// already be stale. Alias resolution probes the filesystem outside
// storeReserveMu within deadline. On error no watches remain registered;
// on success the caller owns the watches and must end them with
// unwatchPublicationAliasesLocked(aliasKeys).
func beginPublicationWatch(publishKey, storeDir string, deadline time.Time) (aliasKeys []string, publishJS string, revs, epochs map[string]uint64, aliasCapture aliasMutationCapture, freshInfo os.FileInfo, freshErr error, err error) {
	_, publishTail, _ := strings.Cut(publishKey, "\x00")
	publishJS, err = logicalJetstreamPathBoundedScoped(storeDir, deadline, logicalJetstreamPathScope())
	if err != nil {
		return nil, "", nil, nil, aliasMutationCapture{}, nil, nil, errStoreBusy
	}
	storeReserveMu.Lock()
	preAliasCapture := capturePreWatchAliasMutationLocked(publishJS)
	preRevs, preEpochs := watchPublicationPreWatchLocked(publishKey, publishJS, preAliasCapture)
	statScope := publicationStatScopeLocked()
	storeReserveMu.Unlock()
	// Handle-derived (see statDirForIdentity): watchInfo is retained in
	// storePublicationWatcherInfo and compared under storeReserveMu,
	// where a lazy Windows os.Stat result would do filesystem I/O.
	freshInfo, freshErr = statDirForIdentityBoundedScoped(filepath.Join(storeDir, "jetstream"), deadline, statScope)
	watchInfo := os.FileInfo(nil)
	if freshErr == nil && freshInfo != nil && freshInfo.IsDir() {
		watchInfo = freshInfo
	}
	for attempt := 0; attempt < 4; attempt++ {
		if !time.Now().Before(deadline) {
			storeReserveMu.Lock()
			unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
			storeReserveMu.Unlock()
			return nil, publishJS, nil, nil, aliasMutationCapture{}, freshInfo, freshErr, errStoreBusy
		}
		storeReserveMu.Lock()
		candidates := snapshotAliasCandidatesLocked()
		storeReserveMu.Unlock()
		resolved, resolveErr := resolvePublicationAliasKeys(candidates, publishKey, publishTail, storeDir, publishJS, watchInfo, deadline)
		if resolveErr != nil {
			storeReserveMu.Lock()
			unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
			storeReserveMu.Unlock()
			return nil, publishJS, nil, nil, aliasMutationCapture{}, freshInfo, freshErr, resolveErr
		}
		storeReserveMu.Lock()
		stable := storePublicationEpochs[publishKey] == preEpochs[publishKey] && reservationsRevForKey(publishKey) == preRevs[publishKey] && aliasMutationUnchangedLocked(preAliasCapture, publishJS)
		var changedResetting []reservationSnapshot
		if stable {
			changedResetting = currentChangedResettingSnapshotsLocked(candidates)
		}
		if stable && len(changedResetting) == 0 {
			revs, epochs = watchPublicationAliasesWithInfoLocked(resolved, publishJS, watchInfo)
			// End the pre-watch: the full registration above now
			// holds the publish key (watcher count drops back to
			// the registered set only).
			unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
			recordPublicationAliasRevLocked(resolved, preAliasCapture)
			storeReserveMu.Unlock()
			return resolved, publishJS, revs, epochs, preAliasCapture, freshInfo, freshErr, nil
		}
		storeReserveMu.Unlock()
		if stable && len(changedResetting) > 0 && resettingCandidatesProvenUnrelated(changedResetting, publishKey, publishTail, storeDir, publishJS, watchInfo, deadline) {
			// The changed resetting candidates are proven to denote
			// different stores, so their reset churn must not exhaust
			// this publisher's retries. Revalidate under the lock that
			// the publish key and alias capture are unchanged and no
			// new changed resetting candidate appeared during the
			// proof. A proven candidate whose resetRev merely advanced
			// during the proof still denotes the different store the
			// proof established (resettingCandidatesProvenUnrelated
			// rejects the publish key and any candidate recorded
			// against publishJS outright, and its live comparison
			// ran against the candidate's logical path), so it is
			// accepted against its current snapshot; requiring the
			// exact proof snapshot would let continuous unrelated
			// resets exhaust all four attempts. Any other field
			// change (paths, tail, identity, key, or reset
			// completion) still fails closed to the restart below.
			storeReserveMu.Lock()
			revalidated := storePublicationEpochs[publishKey] == preEpochs[publishKey] && reservationsRevForKey(publishKey) == preRevs[publishKey] && aliasMutationUnchangedLocked(preAliasCapture, publishJS)
			if revalidated {
				provenRevs := make(map[*storeReservation]uint64, len(changedResetting))
				for _, snap := range changedResetting {
					provenRevs[snap.res] = snap.resetRev
				}
				nowChanged := currentChangedResettingSnapshotsLocked(candidates)
				nowByRes := make(map[*storeReservation]reservationSnapshot, len(nowChanged))
				for _, snap := range nowChanged {
					nowByRes[snap.res] = snap
				}
				for _, snap := range changedResetting {
					current, ok := nowByRes[snap.res]
					if !ok {
						// The candidate left the changed set: it
						// released, or reset back to the snapshot
						// revision. The exact-match check below
						// decides; a released candidate no longer
						// reserves any store and is tolerated there.
						continue
					}
					// Accept a rev-only advance of a proven
					// candidate: its proof snapshot with the live
					// revision restored must match the live
					// reservation on every other field, and the
					// reservation key must be unchanged. Building
					// the comparison from the current snapshot
					// instead would compare the live reservation
					// against itself and miss a candidate that
					// moved keys (or changed paths) during the
					// proof; the key check rejects it instead of
					// silently skipping it in the check below.
					advanced := snap
					advanced.resetRev = current.resetRev
					if current.key != snap.key || !publicationCandidateSnapshotMatches(advanced, current.res) {
						revalidated = false
						break
					}
					provenRevs[snap.res] = current.resetRev
				}
				if revalidated {
					for _, snap := range nowChanged {
						if _, ok := provenRevs[snap.res]; !ok {
							revalidated = false
							break
						}
					}
				}
			}
			if revalidated {
				for _, snap := range changedResetting {
					current, ok := storeReservations[snap.key]
					if !ok {
						continue
					}
					// Compare against the proof snapshot, or
					// against its rev-advanced current form for
					// a candidate accepted above.
					if publicationCandidateSnapshotMatches(snap, current) {
						continue
					}
					advanced := snap
					advanced.resetRev = current.resetRev
					if !publicationCandidateSnapshotMatches(advanced, current) {
						revalidated = false
						break
					}
				}
			}
			if revalidated {
				revs, epochs = watchPublicationAliasesWithInfoLocked(resolved, publishJS, watchInfo)
				unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
				recordPublicationAliasRevLocked(resolved, preAliasCapture)
				storeReserveMu.Unlock()
				return resolved, publishJS, revs, epochs, preAliasCapture, freshInfo, freshErr, nil
			}
			storeReserveMu.Unlock()
		}
		if attempt == 3 {
			break
		}
		// Same-target churn during the window: restart it with a
		// fresh logical path, pre-watch, and child stat. The bounded
		// resolution runs before any lock is taken; on failure the
		// previous attempt pre-watch is still registered and must be
		// ended under the mutex before returning busy.
		currentJS, jsErr := logicalJetstreamPathBoundedScoped(storeDir, deadline, logicalJetstreamPathScope())
		if jsErr != nil {
			storeReserveMu.Lock()
			unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
			storeReserveMu.Unlock()
			return nil, publishJS, nil, nil, aliasMutationCapture{}, freshInfo, freshErr, errStoreBusy
		}
		publishJS = currentJS
		storeReserveMu.Lock()
		unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
		preAliasCapture = capturePreWatchAliasMutationLocked(publishJS)
		preRevs, preEpochs = watchPublicationPreWatchLocked(publishKey, publishJS, preAliasCapture)
		statScope = publicationStatScopeLocked()
		storeReserveMu.Unlock()
		freshInfo, freshErr = statDirForIdentityBoundedScoped(filepath.Join(storeDir, "jetstream"), deadline, statScope)
		watchInfo = nil
		if freshErr == nil && freshInfo != nil && freshInfo.IsDir() {
			watchInfo = freshInfo
		}
	}
	storeReserveMu.Lock()
	unwatchPublicationPreWatchLocked(publishKey, preAliasCapture)
	storeReserveMu.Unlock()
	return nil, publishJS, nil, nil, aliasMutationCapture{}, freshInfo, freshErr, errStoreBusy
}

// watchPublicationPreWatchLocked registers a temporary pre-watch before
// beginPublicationWatch stats storeDir/jetstream. Unlike a real watch
// with nil FileInfo, it records preWatchers separately so it forces
// live probes while active without permanently invalidating cached
// watcher identity once upgraded (or when another watcher exists).
func watchPublicationPreWatchLocked(key, publishJS string, preAliasCapture aliasMutationCapture) (map[string]uint64, map[string]uint64) {
	if storePublicationAliases == nil {
		storePublicationAliases = map[string]map[string]struct{}{}
	}
	if storePublicationAliasesJS == nil {
		storePublicationAliasesJS = map[string]map[string]int{}
	}
	if storePublicationEpochs == nil {
		storePublicationEpochs = map[string]uint64{}
	}
	if storePublicationWatcherInfo == nil {
		storePublicationWatcherInfo = map[string]*watchedInfoState{}
	}
	rev := watchPublicationRevLocked(key)
	set := storePublicationAliases[key]
	if set == nil {
		set = map[string]struct{}{}
		storePublicationAliases[key] = set
	}
	set[key] = struct{}{}
	recordWatchedTargetLocked(key, publishJS)
	epoch := storePublicationEpochs[key]
	st := storePublicationWatcherInfo[key]
	if st == nil {
		st = &watchedInfoState{}
		storePublicationWatcherInfo[key] = st
	}
	st.preWatchers++
	if preAliasCapture.admissionWindow != 0 {
		if storePreWatchAliasRev == nil {
			storePreWatchAliasRev = map[uint64]uint64{}
		}
		storePreWatchAliasRev[preAliasCapture.admissionWindow] = preAliasCapture.globalRev
	}
	return map[string]uint64{key: rev}, map[string]uint64{key: epoch}
}

func unwatchPublicationPreWatchLocked(key string, preAliasCapture aliasMutationCapture) {
	if st := storePublicationWatcherInfo[key]; st != nil && st.preWatchers > 0 {
		st.preWatchers--
	}
	if preAliasCapture.admissionWindow != 0 {
		delete(storePreWatchAliasRev, preAliasCapture.admissionWindow)
	}
	unwatchPublicationAliasesLocked([]string{key})
}

// watchPublicationAliasesLocked registers publication watches on
// every key in keys without a cached watcher FileInfo. Callers must
// hold storeReserveMu; pair with unwatchPublicationAliasesLocked.
func watchPublicationAliasesLocked(keys []string, publishJS string) (map[string]uint64, map[string]uint64) {
	return watchPublicationAliasesWithInfoLocked(keys, publishJS, nil)
}

// watchPublicationAliasesWithInfoLocked registers publication watches on
// every key in keys and returns the captured revisions and
// late-alias-release epochs, both keyed by reservation key. publishInfo,
// when non-nil and matching every concurrent watcher on a key, enables
// collectLateAliasReleaseLocked to rule out unrelated non-resetting
// initialized stores in memory without cross-store filesystem probes.
// Callers must hold storeReserveMu; pair with
// unwatchPublicationAliasesLocked.
func watchPublicationAliasesWithInfoLocked(keys []string, publishJS string, publishInfo os.FileInfo) (map[string]uint64, map[string]uint64) {
	revs := make(map[string]uint64, len(keys))
	epochs := make(map[string]uint64, len(keys))
	if storePublicationAliases == nil {
		storePublicationAliases = map[string]map[string]struct{}{}
	}
	if storePublicationAliasesJS == nil {
		storePublicationAliasesJS = map[string]map[string]int{}
	}
	if storePublicationEpochs == nil {
		storePublicationEpochs = map[string]uint64{}
	}
	if storePublicationWatcherInfo == nil {
		storePublicationWatcherInfo = map[string]*watchedInfoState{}
	}
	for _, key := range keys {
		prevWatchers := storePublicationWatchers[key]
		revs[key] = watchPublicationRevLocked(key)
		set := storePublicationAliases[key]
		if set == nil {
			set = map[string]struct{}{}
			storePublicationAliases[key] = set
		}
		for _, alias := range keys {
			set[alias] = struct{}{}
		}
		recordWatchedTargetLocked(key, publishJS)
		epochs[key] = storePublicationEpochs[key]
		st := storePublicationWatcherInfo[key]
		if st == nil {
			st = &watchedInfoState{}
			storePublicationWatcherInfo[key] = st
		}
		if prevWatchers == st.preWatchers {
			if publishInfo != nil {
				st.info = publishInfo
				st.valid = true
			} else {
				st.info = nil
				st.valid = false
			}
		} else if st.valid {
			if publishInfo == nil || !os.SameFile(st.info, publishInfo) {
				st.valid = false
			}
		}
	}
	return revs, epochs
}

// recordWatchedTargetLocked adds one watcher's logical JetStream
// target to the per-key target set (see
// storePublicationAliasesJS). Callers must hold storeReserveMu.
func recordWatchedTargetLocked(key, publishJS string) {
	if publishJS == "" {
		// A watcher with no logical path records no target: the
		// key's set stays absent/empty, which the late-alias
		// collector treats as unresolved for every release.
		return
	}
	if storePublicationAliasesJS == nil {
		storePublicationAliasesJS = map[string]map[string]int{}
	}
	targets := storePublicationAliasesJS[key]
	if targets == nil {
		targets = map[string]int{}
		storePublicationAliasesJS[key] = targets
	}
	targets[publishJS]++
}

// unrecordWatchedTargetsLocked drops every target recorded for key
// and returns them, for retirement checks at the last watcher.
// Callers must hold storeReserveMu.
func unrecordWatchedTargetsLocked(key string) []string {
	targets := storePublicationAliasesJS[key]
	out := make([]string, 0, len(targets))
	for target := range targets {
		out = append(out, target)
	}
	delete(storePublicationAliasesJS, key)
	return out
}

// unwatchPublicationAliasesLocked ends the watches registered by
// watchPublicationAliasesLocked. Callers must hold storeReserveMu.
func unwatchPublicationAliasesLocked(keys []string) {
	for _, key := range keys {
		unwatchPublicationRevLocked(key)
		if storePublicationWatchers[key] == 0 {
			// Retire the scoped alias-mutation revision for this key's
			// target when no watcher remains on the key, mirroring
			// per-key revision retirement: a later snapshot must not
			// read a stale target revision as its baseline after an
			// unwatched cycle. Only retire when no other watched key
			// records the same target.
			for _, target := range unrecordWatchedTargetsLocked(key) {
				// Retire the scoped revision when no watcher remains
				// on the target and no admission hold pins it (see
				// retireAliasMutationRevIfUnusedLocked). This key's
				// watcher count is already zero, so it does not block
				// its own retirement.
				retireAliasMutationRevIfUnusedLocked(target)
			}
			delete(storePublicationAliases, key)
			delete(storePublicationEpochs, key)
			delete(storePublicationWatcherInfo, key)
			delete(storePublicationAliasRev, key)
			pruneAliasMutationLogLocked()
		}
	}
}

// publicationRevisionsUnchangedLocked reports whether every watched
// alias revision still equals the revision captured when the
// snapshot began. Callers must hold storeReserveMu.
func publicationRevisionsUnchangedLocked(captured map[string]uint64) bool {
	for key, rev := range captured {
		if reservationsRevForKey(key) != rev {
			return false
		}
	}
	return true
}

// publicationEpochsUnchangedLocked reports whether every watched
// key's late-alias-release epoch still equals the epoch captured
// when the snapshot began. Callers must hold storeReserveMu.
func publicationEpochsUnchangedLocked(captured map[string]uint64) bool {
	for key, epoch := range captured {
		if storePublicationEpochs[key] != epoch {
			return false
		}
	}
	return true
}

// publicationAliasRevUnchangedLocked reports whether the alias-mutation
// state captured when a publication snapshot began is still current for
// target: neither the target-scoped revision nor the untied
// (conservative) counter advanced. A resetting late alias that releases
// without a same-target epoch match advances only the untied counter
// (see commitReservationReleaseLocked), while a tied release or
// publication advances only its own target's scoped revision, so
// unrelated stores no longer invalidate this snapshot. Snapshot
// validation and the commit re-check must read it alongside the per-key
// revisions/epochs. Callers must hold storeReserveMu.
func publicationAliasRevUnchangedLocked(captured aliasMutationCapture, target string) bool {
	return aliasMutationUnchangedLocked(captured, target)
}

// publicationGlobalRevAdvancedLocked reports whether the process-wide
// alias-mutation counter advanced since captured. Callers must hold
// storeReserveMu.
func publicationGlobalRevAdvancedLocked(captured aliasMutationCapture) bool {
	return storeAliasMutationRev != captured.globalRev
}

// publicationGlobalRevProvenThroughLocked reports whether the
// process-wide counter still equals provenGlobalRev, the revision a
// successful publicationGlobalRevProvenUnrelated proof covered.
// Callers must hold storeReserveMu and must already have rechecked
// the scoped counters: any bump after the proof — including one
// scoped to a different string naming the same live directory —
// advances the counter and fails closed here.
func publicationGlobalRevProvenThroughLocked(provenGlobalRev uint64) bool {
	return storeAliasMutationRev == provenGlobalRev
}

// publicationAliasMutationLogTailLocked returns the log entries bumped
// after captured.globalRev. A short log (pruned past the capture) is
// reported via ok=false so callers fail closed. Callers must hold
// storeReserveMu.
func publicationAliasMutationLogTailLocked(captured aliasMutationCapture) (tail []aliasMutationLogEntry, ok bool) {
	if storeAliasMutationRev == captured.globalRev {
		return nil, true
	}
	if captured.globalRev < storeAliasMutationLogBaseRev {
		return nil, false
	}
	advance := storeAliasMutationRev - captured.globalRev
	if advance > uint64(len(storeAliasMutationLog)) {
		return nil, false
	}
	return storeAliasMutationLog[len(storeAliasMutationLog)-int(advance):], true
}

// publicationGlobalRevProvenUnrelated reports whether every
// alias-mutation bump after captured.globalRev is proven unrelated to
// publishJS: the target-scoped and untied counters are unchanged, no
// untied bump occurred, and every distinct bumped target other than
// publishJS denotes a different live directory (both targets existed
// for the comparison) or no longer exists as a directory. Untied
// bumps, a bump scoped to publishJS itself, a pruned log tail, and any
// unresolved comparison fail closed (false). Filesystem probes run
// outside storeReserveMu; callers must not hold it.
func publicationGlobalRevProvenUnrelated(captured aliasMutationCapture, publishJS string, deadline time.Time) (bool, uint64) {
	storeReserveMu.Lock()
	if !publicationGlobalRevAdvancedLocked(captured) {
		provenRev := storeAliasMutationRev
		storeReserveMu.Unlock()
		return true, provenRev
	}
	if !publicationAliasRevUnchangedLocked(captured, publishJS) {
		storeReserveMu.Unlock()
		return false, 0
	}
	tail, ok := publicationAliasMutationLogTailLocked(captured)
	if !ok {
		storeReserveMu.Unlock()
		return false, 0
	}
	// Copy the tail before unlocking: pruning rewrites the shared
	// log's backing array in place, so reading the slice after
	// release could observe rewritten entries (or race compaction).
	tailCopy := append([]aliasMutationLogEntry(nil), tail...)
	provenRev := storeAliasMutationRev
	storeReserveMu.Unlock()
	if !publicationAliasTargetsProvenUnrelated(tailCopy, publishJS, deadline) {
		return false, 0
	}
	return true, provenRev
}

// publicationGlobalRevProvenUnrelatedSince reports whether every
// alias-mutation bump after provenGlobalRev (the revision an earlier
// proof already covered) is proven unrelated to publishJS, returning
// the newest proven revision. Bumps at or before provenGlobalRev were
// proven by the earlier proof and are not re-examined; the scoped and
// untied counters are still rechecked against the original capture.
// A pruned newer tail, an untied or publishJS-scoped newer bump, and
// any unresolved comparison fail closed. Filesystem probes run
// outside storeReserveMu; callers must not hold it.
func publicationGlobalRevProvenUnrelatedSince(captured aliasMutationCapture, provenGlobalRev uint64, publishJS string, deadline time.Time) (bool, uint64) {
	storeReserveMu.Lock()
	if !publicationAliasRevUnchangedLocked(captured, publishJS) {
		storeReserveMu.Unlock()
		return false, 0
	}
	if storeAliasMutationRev == provenGlobalRev {
		newRev := storeAliasMutationRev
		storeReserveMu.Unlock()
		return true, newRev
	}
	if provenGlobalRev < storeAliasMutationLogBaseRev || provenGlobalRev > storeAliasMutationRev {
		storeReserveMu.Unlock()
		return false, 0
	}
	advance := storeAliasMutationRev - provenGlobalRev
	if advance > uint64(len(storeAliasMutationLog)) {
		storeReserveMu.Unlock()
		return false, 0
	}
	// Copy the tail before unlocking: pruning rewrites the shared
	// log's backing array in place, so reading the slice after
	// release could observe rewritten entries (or race compaction).
	tailCopy := append([]aliasMutationLogEntry(nil), storeAliasMutationLog[len(storeAliasMutationLog)-int(advance):]...)
	newRev := storeAliasMutationRev
	storeReserveMu.Unlock()
	if !publicationAliasTargetsProvenUnrelated(tailCopy, publishJS, deadline) {
		return false, 0
	}
	return true, newRev
}

// pathContainsDir reports whether ancestor equals or contains path after
// cleaning, matching on path-segment boundaries so "/data" contains
// "/data/nested" but not "/data-other".
func pathContainsDir(ancestor, path string) bool {
	if ancestor == "" || path == "" {
		return false
	}
	anc := filepath.Clean(ancestor)
	p := filepath.Clean(path)
	if !filepath.IsAbs(anc) || !filepath.IsAbs(p) {
		return false
	}
	rel, err := filepath.Rel(anc, p)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// publicationAliasTargetsProvenUnrelated proves every distinct
// non-publishJS target in tail denotes a different live directory or
// a confirmed-absent one. Untied entries fail closed. Filesystem
// probes run outside storeReserveMu; callers must not hold it.
func publicationAliasTargetsProvenUnrelated(tail []aliasMutationLogEntry, publishJS string, deadline time.Time) bool {
	seen := map[string]struct{}{}
	removedTargets := map[string]struct{}{}
	var targets []string
	// appendTarget queues one bumped directory for the live
	// comparison below. A target string-equal to publishJS is
	// skipped only for the published child itself: the scoped
	// revision check has already failed closed for that bump
	// (publicationAliasRevUnchangedLocked), so it needs no live
	// proof. A removal target equal to or containing publishJS is
	// the opposite: the reset removed the publisher's own directory
	// (possibly via recursive os.RemoveAll of an ancestor), so
	// independence can never be proven for that entry and the caller
	// retries (or fails busy) instead of publishing a stale identity
	// over the recreation.
	appendTarget := func(target string) {
		if _, dup := seen[target]; dup {
			return
		}
		seen[target] = struct{}{}
		targets = append(targets, target)
	}
	for _, entry := range tail {
		if entry.target == "" {
			return false
		}
		if entry.removedTarget != "" && (entry.removedTarget == publishJS || pathContainsDir(entry.removedTarget, publishJS)) {
			return false
		}
		if entry.target != publishJS {
			appendTarget(entry.target)
		}
		if entry.removedTarget != "" {
			appendTarget(entry.removedTarget)
			removedTargets[entry.removedTarget] = struct{}{}
		}
	}
	probeDeadline := probeDeadlineFor(deadline)
	for _, target := range targets {
		// Unique scope per proof, shared between the live comparison
		// and its missing-target fallback stat so neither can join an
		// older unscoped leader and consume a pre-proof verdict
		// (CodeRabbit 6542176080 Minor 5083631730).
		proofScope := logicalJetstreamPathScope()
		_, isRemoved := removedTargets[target]
		_, res, err := runBoundedIdentityProbeResult(
			identityProbeKey("publication-globalrev", target+"\x00"+proofScope, publishJS),
			dedupeProbePaths([]string{target, publishJS}),
			probeDeadline,
			func() (identityProbeResult, error) {
				same, bothExisted, cmpErr := sameLiveFilesystemTargetStatusFn(target, publishJS)
				if cmpErr != nil {
					return identityProbeResult{}, cmpErr
				}
				if !same && isRemoved {
					// A real (non-symlink) directory alias (e.g. a bind mount)
					// removed via os.RemoveAll also removes descendants beneath
					// it. Final symlinks are excluded because RemoveAll unlinks
					// the link itself without descending into its target.
					linfo, lerr := os.Lstat(target)
					if lerr != nil && !errors.Is(lerr, os.ErrNotExist) {
						return identityProbeResult{}, lerr
					}
					if lerr == nil && linfo.IsDir() && linfo.Mode()&os.ModeSymlink == 0 {
						dir := filepath.Clean(publishJS)
						for {
							parent := filepath.Dir(dir)
							if parent == dir {
								break
							}
							dir = parent
							ancSame, _, ancErr := sameLiveFilesystemTargetStatusFn(target, dir)
							if ancErr != nil {
								return identityProbeResult{}, ancErr
							}
							if ancSame {
								same = true
								break
							}
						}
					}
				}
				return identityProbeResult{same: same, bothExisted: bothExisted}, nil
			})
		if err != nil || res.same {
			return false
		}
		if res.bothExisted {
			continue
		}
		// Different only because a target is missing or not a
		// directory. The bumped directory being confirmed absent
		// proves unrelatedness; the bumped directory still
		// existing beside a missing publishJS proves nothing and
		// fails closed. Every other outcome — a bounded-probe
		// budget failure, a permission error, or a non-directory
		// — also fails closed: only a confirmed os.ErrNotExist
		// from the bounded stat proves absence.
		info, serr := statDirForIdentityBoundedScoped(target, probeDeadline, proofScope)
		if serr != nil || info == nil || !info.IsDir() {
			if serr != nil && errors.Is(serr, os.ErrNotExist) {
				continue
			}
			return false
		}
		return false
	}
	return true
}

// publicationResettingRescanPassesLocked is the resetting-proof
// rescan gate for one candidate (extracted so its regression test
// exercises production code): a resetting candidate must still match
// its probed snapshot; a non-resetting wasReset candidate must match
// its seen state from snapshot validation (absence fails closed); a
// candidate probed resetting that left that state without either
// fails closed. Callers must hold storeReserveMu.
// publicationProvenSnapshotMatchesLocked reports whether candidate,
// still stored under candKey, matches a proven-unrelated snapshot
// snap, allowing a resetRev-only advance (review 6540105231 Minor
// 5081936940). The unrelatedness proof rejects the publish key and
// any candidate recorded against publishJS outright and compares
// live identity against the candidate's logical path, so a
// revision-only advance during the proof still denotes the
// different store the proof established; requiring the exact proof
// snapshot would let continuous unrelated reset churn exhaust the
// publication attempts. Every other field (gen, tail, resetting,
// wasReset, identity, root, storeDir, jetstreamPath, info, key)
// must still match exactly. A candidate that left the resetting
// state (reset completed) does not match here: snap.resetting is
// true while the live candidate is not, so it fails closed to a
// fresh snapshot. Callers must hold storeReserveMu.
func publicationProvenSnapshotMatchesLocked(snap reservationSnapshot, candKey string, candidate *storeReservation) bool {
	if publicationCandidateSnapshotMatches(snap, candidate) {
		return candKey == snap.key
	}
	if candidate == nil || snap.res != candidate || candKey != snap.key {
		return false
	}
	if !candidate.resetting || !snap.resetting {
		return false
	}
	advanced := snap
	advanced.resetRev = candidate.resetRev
	return publicationCandidateSnapshotMatches(advanced, candidate)
}

func publicationResettingRescanPassesLocked(candidate *storeReservation, candKey string, probedReset map[*storeReservation]targetProbeState, seenCandidates map[*storeReservation]publicationSeenState, publishJS string) bool {
	if candidate.resetting {
		curState := targetProbeState{
			tail:          candidate.tail,
			resetting:     true,
			resetRev:      candidate.resetRev,
			gen:           candidate.gen,
			root:          candidate.root,
			storeDir:      candidate.storeDir,
			jetstreamPath: candidate.jetstreamPath,
			hasInfo:       candidate.info != nil,
			callLogicalJS: publishJS,
		}
		prev, ok := probedReset[candidate]
		return ok && prev == curState
	}
	if candidate.wasReset {
		seenState, ok := seenCandidates[candidate]
		return ok && publicationSeenStateMatches(seenState, candKey, candidate)
	}
	_, wasProbed := probedReset[candidate]
	return !wasProbed
}

// publicationSnapshotValid reports whether the publication snapshot
// captured under aliasKeys/publishRevs may still be published. It is
// the per-key revision check plus a late-alias check: the captured
// alias set is re-derived against the current reservation map, and a
// key denoting the same logical target that was not watched when the
// snapshot began invalidates it. Without the re-derivation, a
// reservation created through an alias spelling after the watch was
// registered (and after its publication snapshot) would leave every
// captured revision unchanged, and the publisher would record a
// retired identity for a path that now names the replacement. An
// identity error from the re-derivation fails closed (invalid),
// matching the watch-registration path. The revision/epoch checks
// and the candidate snapshot run under storeReserveMu; the alias
// re-derivation's filesystem probes run outside it. A same-target
// change between the snapshot and the publication commit is caught
// by the commit's re-check of revisions/epochs under the mutex.
func publicationSnapshotValid(publishKey, storeDir, publishJS string, aliasKeys []string, publishRevs, publishEpochs map[string]uint64, publishAliasCapture aliasMutationCapture) bool {
	valid, _ := publicationSnapshotValidWithDeadline(publishKey, storeDir, publishJS, aliasKeys, publishRevs, publishEpochs, publishAliasCapture, nil, time.Now().Add(identityProbeTimeout))
	return valid
}

func publicationSnapshotValidWithDeadline(publishKey, storeDir, publishJS string, aliasKeys []string, publishRevs, publishEpochs map[string]uint64, publishAliasCapture aliasMutationCapture, publishInfo os.FileInfo, deadline time.Time) (bool, map[*storeReservation]publicationSeenState) {
	_, publishTail, _ := strings.Cut(publishKey, "\x00")
	storeReserveMu.Lock()
	if !publicationRevisionsUnchangedLocked(publishRevs) {
		storeReserveMu.Unlock()
		return false, nil
	}
	// A late alias that already released leaves no trace in either the
	// revision map (its key was never watched) or the current-alias
	// re-derivation (its reservation is gone). Its release advanced
	// the per-key epoch instead (see collectLateAliasReleaseLocked);
	// any change since the snapshot began invalidates it. The check
	// is scoped to the watched keys, so unrelated churn that advanced
	// no epoch for this store leaves the snapshot valid.
	if !publicationEpochsUnchangedLocked(publishEpochs) {
		storeReserveMu.Unlock()
		return false, nil
	}
	// A resetting late alias whose release matched no epoch (differently
	// spelled jetstreamPath, still resetting at release) advances only
	// the untied alias-mutation counter; any advance since the
	// snapshot began invalidates it, exactly as a matched epoch would.
	// Releases and publications tied to a different target advance
	// only that target's scoped revision; a process-wide advance from
	// those bumps is revalidated below by proving every bumped target
	// unrelated, so unrelated churn cannot exhaust the bounded retries
	// while an alias-spelling replacement still invalidates.
	if !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) {
		storeReserveMu.Unlock()
		return false, nil
	}
	globalAdvanced := publicationGlobalRevAdvancedLocked(publishAliasCapture)
	storeReserveMu.Unlock()
	provenGlobalRev := publishAliasCapture.globalRev
	if globalAdvanced {
		proven, rev := publicationGlobalRevProvenUnrelated(publishAliasCapture, publishJS, deadline)
		if !proven {
			return false, nil
		}
		provenGlobalRev = rev
	}
	storeReserveMu.Lock()
	candidates := snapshotAliasCandidatesLocked()
	storeReserveMu.Unlock()
	currentKeys, err := resolvePublicationAliasKeys(candidates, publishKey, publishTail, storeDir, publishJS, publishInfo, deadline)
	if err != nil {
		return false, nil
	}
	watched := make(map[string]struct{}, len(aliasKeys))
	for _, key := range aliasKeys {
		watched[key] = struct{}{}
	}
	for _, key := range currentKeys {
		if _, ok := watched[key]; !ok {
			return false, nil
		}
	}
	// Scoped membership check: a candidate inserted after the watch
	// began (generation newer than the capture) that denotes this
	// target invalidates the snapshot even when its key was never
	// watched. Unrelated insertions denote a different target and
	// are ignored, so their churn cannot exhaust the retries.
	sameTargetKeys := make(map[string]struct{}, len(currentKeys))
	for _, key := range currentKeys {
		sameTargetKeys[key] = struct{}{}
	}
	if !publicationMembershipUnchangedLocked(publishAliasCapture, candidates, sameTargetKeys) {
		return false, nil
	}
	storeReserveMu.Lock()
	if !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) || !publicationGlobalRevProvenThroughLocked(provenGlobalRev) {
		storeReserveMu.Unlock()
		return false, nil
	}
	// The alias probes above ran unlocked: a same-target reservation
	// inserted during them is absent from candidates, so neither the
	// watched-key check nor the membership check on the stale slice
	// can see it. Re-snapshot under this lock hold and re-derive:
	// any key denoting this target that was not watched, and any
	// post-capture insertion denoting this target, invalidates the
	// snapshot. The returned seen state is built from this fresh
	// snapshot so the commit lock never trusts pre-probe membership.
	preProbeCandidates := candidates
	candidates = snapshotAliasCandidatesLocked()
	for _, c := range candidates {
		if _, same := sameTargetKeys[c.key]; same && c.gen > publishAliasCapture.genSeq {
			storeReserveMu.Unlock()
			return false, nil
		}
	}
	// Refresh the same-target set from the fresh snapshot's stored
	// paths: an insertion whose stored JetStream path equals
	// publishJS denotes this target even if the pre-probe resolution
	// never saw it. Live re-derivation happens at the commit lock;
	// here the stored-path test covers the common alias spelling
	// without filesystem I/O under the mutex.
	for _, c := range candidates {
		if _, watchedKey := watched[c.key]; !watchedKey && publishJS != "" && c.jetstreamPath != "" && c.jetstreamPath == publishJS {
			storeReserveMu.Unlock()
			return false, nil
		}
	}
	changedResetting := currentChangedResettingSnapshotsLocked(preProbeCandidates)
	storeReserveMu.Unlock()
	if len(changedResetting) > 0 && !resettingCandidatesProvenUnrelated(changedResetting, publishKey, publishTail, storeDir, publishJS, publishInfo, deadline) {
		return false, nil
	}
	seen := make(map[*storeReservation]publicationSeenState, len(candidates))
	for _, c := range candidates {
		if !c.resetting && c.res != nil {
			seen[c.res] = publicationSeenState{
				key:           c.key,
				tail:          c.tail,
				resetting:     c.resetting,
				wasReset:      c.wasReset,
				identity:      c.identity,
				root:          c.root,
				storeDir:      c.storeDir,
				jetstreamPath: c.jetstreamPath,
				hasInfo:       c.hasInfo,
				info:          c.info,
			}
		}
	}
	return true, seen
}

// unwatchPublicationRevLocked ends a publication snapshot for key. When
// the last watcher finishes and no reservation remains under key, the
// deferred revision retirement runs now. Callers must hold
// storeReserveMu.
func unwatchPublicationRevLocked(key string) {
	if n := storePublicationWatchers[key] - 1; n > 0 {
		storePublicationWatchers[key] = n
		return
	}
	delete(storePublicationWatchers, key)
	if _, occupied := storeReservations[key]; !occupied {
		delete(storeReservationsRev, key)
	}
}
