package nats

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// storeReservations holds resolved store directories whose initializer or
// cleanup is still running. A later Start waits out its deadline or returns
// errStoreBusy instead of opening the same store concurrently.
var (
	storeReserveMu    sync.Mutex
	storeReservations = map[string]*storeReservation{}
	// storeReservationsRev tracks reservation-map mutations per
	// logical store target, bumped under
	// storeReserveMu. Publication snapshots the filesystem before
	// taking the mutex and re-checks only its own key's revision
	// under it, so a reset that completed (and published a new
	// identity) for the same store in between is detected instead
	// of publishing the stale snapshot over it, while inserts,
	// releases, and key moves on unrelated stores cannot invalidate
	// the snapshot. A publisher watches every reservation-map key
	// currently denoting its logical JetStream target, not just its
	// eventual publish key: two starts can reserve the same store
	// through aliases (a wrapper path and a procfs/bind-mount spelling
	// of its JetStream child) whose keys differ, and a publication by
	// either must invalidate the other's snapshot. Watching unrelated
	// keys would exhaust the bounded publication retries under churn,
	// and scoping by tail alone is not enough because every initialized
	// store carries tail ".", so distinct stores would still share one
	// revision.
	storeReservationsRev = map[string]uint64{}
	// storePublicationWatchers counts in-flight publication snapshots per
	// key. A publisher snapshots its publish key before resolving the
	// JetStream path, so it may watch a key it does not (yet) hold a
	// reservation under (wrapper-to-child move). Retirement of a key's
	// revision entry is deferred while any snapshot still watches the
	// key: deleting the entry would reset its revision to zero and let
	// a stale snapshot validate again after a full reserve/reset/release
	// cycle returned the revision to zero.
	storePublicationWatchers = map[string]int{}
	// storePublicationAliases records, for every watched publication
	// key, the exact reservation-map keys that denoted the publisher's
	// logical target when the snapshot began. Reservations are only
	// ever inserted or moved under keys derived from their own roots,
	// and a publisher re-derives its alias set on every retry, so a
	// replacement published under one of these keys invalidates the
	// snapshot through the ordinary per-key revision check.
	storePublicationAliases = map[string]map[string]struct{}{}
	// storePublicationEpochs records, per watched key, how many times a
	// same-target alias reservation has been released after the watch
	// began (see collectLateAliasReleaseLocked). A late alias is never in a
	// publisher's captured revision map, and once it releases it also
	// disappears from the current-alias re-derivation, so without this
	// counter both checks in publicationSnapshotValid would miss
	// it and validate a retired snapshot. The counter is bumped only
	// when the released reservation denoted the same logical target as
	// an in-flight watch (matched by stored jetstreamPath), so unrelated
	// reservation churn never invalidates an in-flight snapshot. Like
	// the revision entry it is retained while watchers remain on the
	// key and retired by the last watcher.
	storePublicationEpochs = map[string]uint64{}
	// storePublicationAliasesJS records, per watched key, the set of
	// logical JetStream paths publishers snapshotted for that key, so a
	// late-alias release can be matched to in-flight watches for the same
	// store without filesystem probes under the lock (see
	// collectLateAliasReleaseLocked). A key can carry several watchers
	// with different targets; every target stays recorded until its last
	// watcher on the key finishes, so retirement checks never drop a
	// still-watched target (see retireAliasMutationRevIfUnusedLocked).
	// Entries are removed with the alias set when the last watcher
	// finishes.
	storePublicationAliasesJS = map[string]map[string]int{}
	// storePublicationWatcherInfo records, per watched key, a common
	// FileInfo for all active watchers on that key when every watcher
	// supplied the same live directory identity. It lets
	// collectLateAliasReleaseLocked prove two non-resetting stores
	// distinct in memory without probing another store's filesystem.
	// Removed when the last watcher finishes.
	storePublicationWatcherInfo = map[string]*watchedInfoState{}
	// storeAliasMutationRev is a process-wide, never-retired counter
	// bumped under storeReserveMu whenever a reservation publication
	// changes the backing identity for a store (see
	// bumpAliasMutationRevLocked). reserveStore captures it before its
	// unlocked freshRoot stat and re-checks it under the mutex: a reset
	// published through another alias spelling (K2) leaves dir's own
	// revision (K1) untouched, so the per-key check alone would accept
	// the retired identity X from the stale stat. The counter is
	// global and monotonic (never deleted or reset), so no
	// delete/reinsert cycle can make a stale snapshot read as current;
	// unrelated-store publications may cause one extra retry, bounded
	// by the caller's deadline via the loop-top check.
	storeAliasMutationRev uint64
	// storeAliasMutationRevByTarget tracks alias-mutation revisions scoped
	// to a logical JetStream target (the resolved jetstreamPath string).
	// A publication or resetting release bumps only its own target's
	// entry, so unrelated stores publishing concurrently cannot exhaust
	// a publisher's retries. Entries are retained while any snapshot
	// watches a key whose recorded target matches or an admission hold
	// pins the target, and retired by the last watcher or hold (see
	// retireAliasMutationRevIfUnusedLocked), mirroring the per-key
	// revision retirement. Reserve-store admission captures the
	// entry for its logicalJS target: a reset published through another
	// spelling of the same store resolves to the same target string and
	// is caught, while an unrelated store's publication is not.
	storeAliasMutationRevByTarget = map[string]uint64{}
	// storeAliasMutationLog is the ordered, process-wide record of
	// alias-mutation bumps: one entry per
	// bumpAliasMutationRevForTargetLocked call, naming the bumped
	// target ("" for an untied bump). Publication snapshots
	// revalidate a globalRev advance by proving every entry after
	// their capture unrelated (see publicationGlobalRevProvenUnrelated),
	// instead of invalidating on any advance. Entries are pruned
	// once no in-flight capture can still observe them (see
	// pruneAliasMutationLogLocked).
	storeAliasMutationLog []aliasMutationLogEntry
	// storeAliasMutationLogBaseRev is the global revision the log's
	// first retained entry belongs to (the entry for revision
	// baseRev+1 sits at index 0); it advances with pruning so a
	// capture's tail is the entries after its globalRev, and a
	// capture older than the base fails closed.
	storeAliasMutationLogBaseRev uint64
	// storeAliasMutationAdmissionHolds counts in-flight reserveStore
	// admission snapshots per logical JetStream target. Admission
	// captures a target revision before its unlocked freshRoot stat
	// without registering a publication watcher, so the per-target
	// entry must not retire (see unwatchPublicationAliasesLocked)
	// while an admission snapshot still compares against it: deleting
	// the entry would reset the revision to zero and let a stale
	// snapshot read as current again. Each admission snapshot holds
	// its target for the duration of one stat window and releases the
	// hold when it revalidates under the mutex.
	storeAliasMutationAdmissionHolds = map[string]int{}
	// storeAliasMutationRevUntied counts resetting releases whose logical
	// target could not be tied to any watched key and could not be proven
	// unrelated either (differently spelled jetstreamPath while still
	// resetting, so no epoch match and no live probe; a watched key with
	// no recorded logical path; or a live probe that timed out or
	// errored). Those releases conservatively invalidate every in-flight
	// snapshot, exactly as the former process-wide counter did; releases
	// tied to a target (by string or proven live identity) and releases
	// whose completed probes prove every watched store differs advance
	// only the released store's scoped revision (plus epochs for matched
	// keys) and leave this counter untouched, so unrelated snapshots
	// survive them.
	storeAliasMutationRevUntied uint64
	// storeReservationGenSeq assigns per-reservation generations (see
	// storeReservation.gen). Guarded by storeReserveMu; monotonic and
	// never reset, so no two reservation objects share a generation.
	storeReservationGenSeq uint64
	// storeReservationMembershipRev is a process-wide, never-retired
	// counter bumped under storeReserveMu whenever a reservation is
	// inserted into storeReservations (ordinary admission or a displaced
	// re-key). Admission and publication snapshots capture it before
	// their final stat and revalidate it under the mutex: a replacement
	// reserved through another alias spelling during the stat-to-lock
	// window advances it even though the newcomer's key revision and
	// alias-mutation counters are untouched, so the stale snapshot
	// retries with a fresh identity instead of admitting or publishing
	// over the replacement's live owner. Like the alias-mutation
	// counter it is monotonic (no delete/reinsert cycle can alias a
	// stale capture), and unrelated insertions cost at most one retry
	// bounded by the caller's deadline/attempts.
	storeReservationMembershipRev uint64
	// storeDisplacedKeySeq assigns unique discriminators for displaced
	// reservation map keys when scalar identityKey is zero (Windows) or
	// collides. Guarded by storeReserveMu.
	storeDisplacedKeySeq uint64
	// storeReserveStatProbe, when non-nil, runs inside reserveStore
	// after the freshRoot stat and before the mutex is reacquired.
	// Test-only seam: it lets a test complete a concurrent reset inside
	// the exact window the revision revalidation must survive, which a
	// between-calls replacement cannot reach. Always nil in production.
	storeReserveStatProbe func()
)

// displacedReservationKeyLocked returns an unused map key derived from
// baseKey for storing a replacement reservation without overwriting a
// displaced live reservation occupying baseKey (including on Windows
// where scalar identityKey is zero). Callers must hold storeReserveMu.
func displacedReservationKeyLocked(baseKey string, id identityKey) string {
	if id != (identityKey{}) {
		candidate := fmt.Sprintf("%s\x00%d:%d", baseKey, id.dev, id.ino)
		if _, occupied := storeReservations[candidate]; !occupied {
			return candidate
		}
	}
	for {
		storeDisplacedKeySeq++
		candidate := fmt.Sprintf("%s\x00d%d", baseKey, storeDisplacedKeySeq)
		if _, occupied := storeReservations[candidate]; !occupied {
			return candidate
		}
	}
}

type watchedInfoState struct {
	info        os.FileInfo
	valid       bool
	preWatchers int
}

// bumpReservationsRevLocked records a reservation-map mutation for
// key (the full reservation key). Callers must hold storeReserveMu.
func bumpReservationsRevLocked(key string) {
	if storeReservationsRev == nil {
		storeReservationsRev = map[string]uint64{}
	}
	storeReservationsRev[key]++
}

// reservationsRevForKey returns the current revision for key. Callers
// must hold storeReserveMu.
func reservationsRevForKey(key string) uint64 {
	return storeReservationsRev[key]
}

// nextReservationGenLocked returns a fresh per-reservation generation.
// Callers must hold storeReserveMu.
func nextReservationGenLocked() uint64 {
	storeReservationGenSeq++
	return storeReservationGenSeq
}

// bumpReservationMembershipRevLocked records a reservation-map
// insertion. Callers must hold storeReserveMu.
func bumpReservationMembershipRevLocked() {
	storeReservationMembershipRev++
}

// bumpAliasMutationRevLocked records a backing-identity publication
// for any store. Callers must hold storeReserveMu. The target-scoped
// overload (bumpAliasMutationRevForTargetLocked) is preferred: the
// process-wide counter remains as a monotonic fallback signal for
// mutations that cannot be tied to a target, but scoped bumps let
// unrelated stores publish without invalidating each other's snapshots.
func bumpAliasMutationRevLocked() {
	storeAliasMutationRev++
}

// bumpAliasMutationRevForTargetLocked records a backing-identity
// publication for target (a logical JetStream path). It advances both
// the target-scoped revision and the process-wide counter, so
// conservative global checks still observe the mutation while scoped
// watchers only invalidate on their own target. An empty target falls
// back to the process-wide counter alone. Callers must hold
// storeReserveMu.
func bumpAliasMutationRevForTargetLocked(target string) {
	bumpAliasMutationRevForTargetWithRemovedLocked(target, "")
}

// bumpAliasMutationRevForTargetWithRemovedLocked is
// bumpAliasMutationRevForTargetLocked for a publication that
// completed a ClearData reset: removedTarget names the directory
// the reset removed (the publisher's pre-reset logical store path,
// i.e. the storeDir ClearData's RemoveAll deleted). It still advances the global counter exactly once, so
// proven-revision arithmetic over the log tail is unchanged; the
// removal target rides the same entry for the independence proof.
// Callers must hold storeReserveMu.
func bumpAliasMutationRevForTargetWithRemovedLocked(target, removedTarget string) {
	bumpAliasMutationRevLocked()
	storeAliasMutationLog = append(storeAliasMutationLog, aliasMutationLogEntry{target: target, removedTarget: removedTarget})
	if target == "" {
		storeAliasMutationRevUntied++
		return
	}
	if storeAliasMutationRevByTarget == nil {
		storeAliasMutationRevByTarget = map[string]uint64{}
	}
	storeAliasMutationRevByTarget[target]++
}

// aliasMutationLogEntry records one alias-mutation bump: the logical
// target it was scoped to ("" for an untied bump, which invalidates
// every snapshot conservatively).
//
// removedTarget, when set, names the directory the bump's reset
// removed before recreating it (the removed store's own logical
// storeDir path), distinct from target, the newly published
// JetStream child. A nested reset removes its parent directory
// (the publisher's JetStream directory itself) while publishing a
// different child beneath the recreation, so proving only the new
// child unrelated to a publisher's directory would miss that the
// publisher's directory was removed and recreated (CodeRabbit
// 6543157831 Major). Independence proofs must clear both targets.
type aliasMutationLogEntry struct {
	target        string
	removedTarget string
}

// aliasMutationRevForTargetLocked returns the current alias-mutation
// revision for target. Callers must hold storeReserveMu.
func aliasMutationRevForTargetLocked(target string) uint64 {
	if target == "" {
		return 0
	}
	return storeAliasMutationRevByTarget[target]
}

// aliasMutationCapture captures the scoped alias-mutation state a
// snapshot watches: the revision for its logical target plus the
// untied (conservative) counter. Admission snapshots additionally
// capture the process-wide monotonic counter (globalRev): a reset
// published through a filesystem alias (bind mount) whose logical
// path string differs from the admission target advances only that
// alias's target entry and the global counter, so the scoped entry
// alone cannot prove the snapshot still current. Callers must hold
// storeReserveMu.
type aliasMutationCapture struct {
	targetRev uint64
	untiedRev uint64
	globalRev uint64
	// membershipRev is the reservation-membership generation at
	// capture (see storeReservationMembershipRev), validated by
	// admission captures. genSeq is the per-reservation generation
	// sequence at capture; publication validation uses it to spot
	// candidates inserted after the watch began (gen > genSeq)
	// that denote the same target.
	membershipRev uint64
	genSeq        uint64
	// admissionWindow is the unique per-admission token issued by
	// captureAdmissionAliasMutationLocked; zero for publication-watch
	// captures, which never scope a coalesced stat.
	admissionWindow uint64
}

// releaseAdmissionCaptureLocked ends one admission capture's log
// retention hold. Callers must hold storeReserveMu.
func releaseAdmissionCaptureLocked(capture aliasMutationCapture) {
	if capture.admissionWindow != 0 {
		delete(storeAdmissionAliasCaptures, capture.admissionWindow)
	}
	pruneAliasMutationLogLocked()
}

// holdAliasMutationAdmissionLocked registers an admission hold on
// target so its scoped revision cannot retire while the holder's
// snapshot is in flight. Callers must hold storeReserveMu; pair with
// releaseAliasMutationAdmissionHoldLocked.
func holdAliasMutationAdmissionLocked(target string) {
	if target == "" {
		return
	}
	if storeAliasMutationAdmissionHolds == nil {
		storeAliasMutationAdmissionHolds = map[string]int{}
	}
	storeAliasMutationAdmissionHolds[target]++
}

// releaseAliasMutationAdmissionHoldLocked ends one admission hold on
// target. Callers must hold storeReserveMu.
func releaseAliasMutationAdmissionHoldLocked(target string) {
	pruneAliasMutationLogLocked()
	if target == "" {
		return
	}
	if storeAliasMutationAdmissionHolds[target] <= 1 {
		delete(storeAliasMutationAdmissionHolds, target)
	} else {
		storeAliasMutationAdmissionHolds[target]--
		return
	}
	// The last hold is gone: retire the scoped revision unless a
	// publication watcher still records this target (see
	// retireAliasMutationRevIfUnusedLocked).
	retireAliasMutationRevIfUnusedLocked(target)
}

// retireAliasMutationRevIfUnusedLocked deletes target's scoped
// alias-mutation revision entry when no publication watcher records
// that target and no admission hold pins it. Entries otherwise leak
// for store paths that are never reused: an admission hold can defer
// retirement past the last watcher's unwatch, and a resetting release
// can bump a target string no watcher records (its matched watcher
// used a different spelling). Callers must hold storeReserveMu.
func retireAliasMutationRevIfUnusedLocked(target string) {
	if target == "" || storeAliasMutationAdmissionHolds[target] > 0 {
		return
	}
	for otherKey, otherTargets := range storePublicationAliasesJS {
		if otherTargets[target] > 0 && storePublicationWatchers[otherKey] > 0 {
			return
		}
	}
	delete(storeAliasMutationRevByTarget, target)
}

// storePublicationAliasRev records, per watched key, the globalRev of
// the oldest in-flight publication capture on that key, so the
// alias-mutation log can be pruned safely (see pruneAliasMutationLogLocked).
// Guarded by storeReserveMu.
var storePublicationAliasRev = map[string]uint64{}

// storePreWatchAliasRev records the globalRev of each in-flight
// beginPublicationWatch pre-watch window, keyed by its capture token
// (see aliasMutationCapture.admissionWindow), so log pruning retains
// the entries the pre-watch capture may still need to prove unrelated
// before registration records storePublicationAliasRev.
// Guarded by storeReserveMu.
var storePreWatchAliasRev = map[uint64]uint64{}

// storeAdmissionAliasCaptures holds the in-flight reserveStore admission
// captures whose globalRev still bounds log retention, keyed by
// admissionWindow. Guarded by storeReserveMu.
var storeAdmissionAliasCaptures = map[uint64]aliasMutationCapture{}

// pruneAliasMutationLogLocked drops log entries no in-flight capture
// can still observe: entries at or before the oldest captured globalRev
// among live publication watches and admission holds. The global
// counter itself is never reset, so pruning only bounds memory.
// Callers must hold storeReserveMu.
func pruneAliasMutationLogLocked() {
	if len(storeAliasMutationLog) == 0 {
		return
	}
	oldest := storeAliasMutationRev
	for key := range storePublicationWatchers {
		if storePublicationWatchers[key] == 0 {
			continue
		}
		if rev, ok := storePublicationAliasRev[key]; ok && rev < oldest {
			oldest = rev
		}
	}
	for _, capture := range storeAdmissionAliasCaptures {
		if capture.globalRev < oldest {
			oldest = capture.globalRev
		}
	}
	for _, rev := range storePreWatchAliasRev {
		if rev < oldest {
			oldest = rev
		}
	}
	// Entries at or before oldest are unobservable: every live
	// capture sits at or after oldest, so its tail starts after
	// oldest. With no live captures oldest is the current global
	// revision and the whole log drops. The base revision advances
	// past the dropped entries so tail lookups stay exact.
	if oldest < storeAliasMutationLogBaseRev {
		oldest = storeAliasMutationLogBaseRev
	}
	drop := oldest - storeAliasMutationLogBaseRev
	if drop > uint64(len(storeAliasMutationLog)) {
		drop = uint64(len(storeAliasMutationLog))
	}
	if drop > 0 {
		storeAliasMutationLog = append(storeAliasMutationLog[:0], storeAliasMutationLog[drop:]...)
		storeAliasMutationLogBaseRev += drop
	}
}

// recordPublicationAliasRevLocked notes a publication capture's
// globalRev against every watched key so log pruning retains the
// entries the capture may still need to prove unrelated. Callers must
// hold storeReserveMu.
func recordPublicationAliasRevLocked(keys []string, captured aliasMutationCapture) {
	if storePublicationAliasRev == nil {
		storePublicationAliasRev = map[string]uint64{}
	}
	for _, key := range keys {
		if cur, ok := storePublicationAliasRev[key]; !ok || captured.globalRev < cur {
			storePublicationAliasRev[key] = captured.globalRev
		}
	}
}

// capturePreWatchAliasMutationLocked captures a beginPublicationWatch
// pre-watch window with a unique retention token (see
// storePreWatchAliasRev). Callers must hold storeReserveMu.
func capturePreWatchAliasMutationLocked(target string) aliasMutationCapture {
	capture := captureAliasMutationLocked(target)
	admissionWindowSeq++
	capture.admissionWindow = admissionWindowSeq
	return capture
}

func captureAliasMutationLocked(target string) aliasMutationCapture {
	return aliasMutationCapture{
		targetRev:     aliasMutationRevForTargetLocked(target),
		untiedRev:     storeAliasMutationRevUntied,
		globalRev:     storeAliasMutationRev,
		membershipRev: storeReservationMembershipRev,
		genSeq:        storeReservationGenSeq,
	}
}

// admissionWindowSeq issues a unique token per reserveStore admission
// window. The token is bumped under storeReserveMu at capture time and
// rides the fresh-root stat coalescing scope, so a stat leader started
// before the capture can never be joined: globalRev alone does not
// advance on external directory replacement, and equal counter values
// therefore cannot prove stat freshness (review 6534150863 Major
// 5076934531). Callers must hold storeReserveMu.
var admissionWindowSeq uint64

// captureAdmissionAliasMutationLocked captures the alias-mutation
// state for a reserveStore admission snapshot and holds target's
// scoped revision against retirement until the snapshot revalidates.
// Callers must hold storeReserveMu; pair with
// releaseAliasMutationAdmissionHoldLocked.
func captureAdmissionAliasMutationLocked(target string) aliasMutationCapture {
	holdAliasMutationAdmissionLocked(target)
	admissionWindowSeq++
	capture := captureAliasMutationLocked(target)
	capture.admissionWindow = admissionWindowSeq
	if storeAdmissionAliasCaptures == nil {
		storeAdmissionAliasCaptures = map[uint64]aliasMutationCapture{}
	}
	storeAdmissionAliasCaptures[capture.admissionWindow] = capture
	return capture
}

// aliasMutationUnchangedLocked reports whether neither the target's
// scoped revision nor the untied counter advanced since capture.
// Callers must hold storeReserveMu.
func aliasMutationUnchangedLocked(captured aliasMutationCapture, target string) bool {
	return aliasMutationRevForTargetLocked(target) == captured.targetRev && storeAliasMutationRevUntied == captured.untiedRev
}

// admissionAliasMutationUnchangedLocked reports whether the scoped,
// untied, and process-wide alias-mutation counters all still equal
// the admission snapshot: any publication or resetting release for
// any store — including one through a filesystem alias whose logical
// path string differs from this admission's target — invalidates the
// pre-stat capture and forces a fresh stat. The process-wide counter
// is monotonic and never retired, so no delete/reinsert cycle can
// make a stale snapshot read as current. Callers must hold
// storeReserveMu.
func admissionAliasMutationUnchangedLocked(captured aliasMutationCapture, target string) bool {
	return aliasMutationUnchangedLocked(captured, target) && storeAliasMutationRev == captured.globalRev && storeReservationMembershipRev == captured.membershipRev
}

// publicationMembershipUnchangedLocked reports whether no reservation
// inserted since the watch captured its generation sequence denotes
// this publication's target. A late alias insertion under a
// never-watched key is invisible to the revision/epoch checks, and
// its key only joins the re-derived alias set once the candidate
// snapshot resolves it; comparing generations against the captured
// sequence catches the insertion even when the candidate's stored
// identity still differs from the publisher's snapshot (the
// replacement was reserved after the snapshot stat). Unrelated
// insertions carry a newer generation too but denote a different
// target, so they leave the snapshot valid. Callers must hold
// storeReserveMu.
func publicationMembershipUnchangedLocked(captured aliasMutationCapture, candidates []reservationSnapshot, sameTarget map[string]struct{}) bool {
	for _, c := range candidates {
		if c.gen > captured.genSeq {
			if _, same := sameTarget[c.key]; same {
				return false
			}
		}
	}
	return true
}

// publicationMembershipStillCurrentLocked reports whether no
// reservation inserted since the capture denotes this publication's
// target, re-deriving candidates from the live reservation map.
// Validation probes candidates outside storeReserveMu, so a
// same-target insertion during those probes is invisible to the
// captured slice; the commit lock must re-snapshot and re-derive
// instead of trusting that slice. Insertions denoting a different
// target (gen newer than the capture but key absent from
// sameTarget) leave the snapshot valid. Callers must hold
// storeReserveMu.
func publicationMembershipStillCurrentLocked(captured aliasMutationCapture, sameTarget map[string]struct{}) bool {
	return publicationMembershipUnchangedLocked(captured, snapshotAliasCandidatesLocked(), sameTarget)
}

// deleteReservationsRevLocked retires key's revision entry. Callers must
// hold storeReserveMu. Retirement is deferred while publication
// snapshots still watch the key (see storePublicationWatchers): the
// entry is dropped when the last watcher finishes instead, so a
// captured revision can never read as zero again underneath a live
// snapshot. Callers invoke it when no reservation remains under the
// key; a key with no watchers retires at once.
func deleteReservationsRevLocked(key string) {
	if storePublicationWatchers[key] > 0 {
		return
	}
	delete(storeReservationsRev, key)
}

// releaseReservation releases res if it is still the reservation stored
// under key: it records the release in the revision/epoch state (see
// commitReservationReleaseLocked) and closes res.done. A late-alias
// release must invalidate publication snapshots watching a different
// key for the same logical store: a failed reset may have removed and
// recreated the store (partial progress) before its cleanup released
// the reservation, so the retired identity a snapshot captured no
// longer names the directory at the publisher's path. Matching a
// bind-mount alias release to in-flight watches needs live filesystem
// identity (see collectLateAliasReleaseLocked), and those probes must
// not run under storeReserveMu: a stalled lookup would block
// reservation acquisition and release for every store, including
// callers that cannot reach their timeout check until the mutex is
// free. The release therefore snapshots the comparison inputs under
// the mutex, probes outside it, then re-acquires the mutex and
// re-validates that res is still the stored entry before committing.
func releaseReservation(key string, res *storeReservation) {
	storeReserveMu.Lock()
	var direct []string
	var probes []lateAliasProbe
	var unresolved bool
	if res != nil && storeReservations[key] == res {
		direct, probes, unresolved = collectLateAliasReleaseLocked(key)
	}
	storeReserveMu.Unlock()
	var matched []string
	if len(probes) > 0 {
		matched = append(direct, evaluateLateAliasProbes(probes, time.Now().Add(identityProbeTimeout))...)
	} else {
		matched = direct
	}
	storeReserveMu.Lock()
	if res != nil && storeReservations[key] == res {
		commitReservationReleaseLocked(key, matched, unresolved)
	}
	if res != nil {
		res.closeOnce.Do(func() {
			close(res.done)
		})
	}
	storeReserveMu.Unlock()
}

// commitReservationReleaseLocked records the release of the reservation
// stored under key and deletes the map entry. Callers must hold
// storeReserveMu and must already have verified the map entry is the
// reservation being released. matched holds the watched keys whose
// in-flight snapshots this release invalidates as a late alias (see
// collectLateAliasReleaseLocked); each such key's epoch advances. The
// unresolved reports whether the release target could not be tied to
// a watcher and could not be proven unrelated either (see
// collectLateAliasReleaseLocked).
// key's own revision bumps first so watched snapshots on this key
// invalidate through the ordinary revision check, then the bumped
// value is retained while any snapshot still watches the key; the
// last watcher retires it in unwatchPublicationRevLocked.
// A release that ends a reset (resetting or wasReset) also advances
// the process-wide alias-mutation counter: a failed reset may have
// removed and recreated the store without ever publishing, so a
// reserveStore caller that statted the root through another alias
// key before the release holds a retired identity its own key's
// revision cannot see. The global counter is the only signal that
// rejects that stale stat; ordinary releases leave it untouched so
// unrelated churn does not force retries.
func commitReservationReleaseLocked(key string, matched []string, unresolved bool) {
	released := storeReservations[key]
	for _, watchedKey := range matched {
		if storePublicationWatchers[watchedKey] == 0 {
			continue
		}
		if storePublicationEpochs == nil {
			storePublicationEpochs = map[string]uint64{}
		}
		storePublicationEpochs[watchedKey]++
	}
	if released != nil && (released.resetting || released.wasReset) {
		// Scope the bump to the released reservation's logical target.
		// When any watched pair remains unresolved (no live probe could
		// run, or a watched key records no logical path), also advance
		// the untied counter so every snapshot conservatively
		// invalidates, independently of any direct matches: a match
		// for one watcher does not resolve a differently spelled
		// watcher whose publisher may still commit its pre-reset
		// identity after the resetting reservation disappears. When
		// nothing is unresolved — a watcher matched, or completed
		// probes prove every watched store differs — only the
		// released target's scoped revision advances (a matched
		// snapshot also sees its epoch), so unrelated snapshots are
		// not invalidated by this store's churn.
		target := released.jetstreamPath
		if unresolved {
			bumpAliasMutationRevForTargetLocked("")
		}
		bumpAliasMutationRevForTargetWithRemovedLocked(target, released.resetRemovedStorePath)
		if target != "" {
			// The bumped entry is needed only while a watcher
			// records this target or an admission hold pins it;
			// a proven-unrelated release (unresolved false) can
			// leave an entry no watcher
			// will ever retire, so drop it here when unused.
			retireAliasMutationRevIfUnusedLocked(target)
		}
	}
	bumpReservationsRevLocked(key)
	deleteReservationsRevLocked(key)
	delete(storeReservations, key)
}

// lateAliasProbe is one same-target comparison for a late-alias
// release, collected under storeReserveMu and evaluated outside it:
// releasedJS denotes the released reservation's stored logical
// JetStream path, jsPath the watched publisher's logical JetStream
// path, and the tails gate the live-identity comparison.
type lateAliasProbe struct {
	watchedKey   string
	jsPath       string
	releasedJS   string
	releasedTail string
	watchedTail  string
}

// collectLateAliasReleaseLocked snapshots the same-target matches for
// releasing the reservation stored under key. Callers must hold
// storeReserveMu and must already have verified the map entry is the
// reservation being released. A watched key matches directly when
// its recorded logical JetStream path equals the released
// reservation's stored path; a non-resetting released reservation
// whose reset already finished may instead denote the same directory
// through a bind-mount spelling, so those pairs are returned as
// probes for evaluateLateAliasProbes to compare by live filesystem
// identity outside the mutex. Membership of key in the shared
// storePublicationAliases union must not suppress a match: that set
// combines every snapshot's alias sets, so another snapshot watching
// key does not prove this snapshot captured key's revision. Watch
// registration records the publisher's logical JetStream path per
// watched key in storePublicationAliasesJS so the match stays scoped
// to the same store: unrelated releases match nothing.
// unresolved is true when some watched pair could neither match nor be
// proven unrelated: a still-resetting release whose target is spelled
// differently (no live probe may run while the directory is being
// removed), or a watcher that recorded no logical path. Probe pairs
// do not set it: a probe error matches fail-closed, so an empty match
// after probing proves every probed store differs.
func collectLateAliasReleaseLocked(key string) (direct []string, probes []lateAliasProbe, unresolved bool) {
	if len(storePublicationWatchers) == 0 {
		return nil, nil, false
	}
	released := storeReservations[key]
	if released == nil || released.jetstreamPath == "" {
		return nil, nil, false
	}
	// A watched key whose watchers recorded no logical path has no
	// entry in storePublicationAliasesJS at all (see
	// recordWatchedTargetLocked), so check watched keys directly
	// rather than only keys present in that map.
	for watchedKey := range storePublicationWatchers {
		if watchedKey == key || storePublicationWatchers[watchedKey] == 0 {
			continue
		}
		if len(storePublicationAliasesJS[watchedKey]) == 0 {
			// The watcher records no logical path, so this pair can
			// neither match nor be proven unrelated.
			unresolved = true
		}
	}
	for watchedKey, jsPaths := range storePublicationAliasesJS {
		if watchedKey == key {
			continue
		}
		if storePublicationWatchers[watchedKey] == 0 {
			continue
		}
		if len(jsPaths) == 0 {
			// The watcher records no logical path, so this pair can
			// neither match nor be proven unrelated.
			unresolved = true
			continue
		}
		if jsPaths[released.jetstreamPath] > 0 {
			direct = append(direct, watchedKey)
			continue
		}
		if released.resetting {
			// Still resetting: no live probe may run (the directory
			// is being removed), so a differently spelled pair
			// remains unresolved rather than proven unrelated.
			unresolved = true
			continue
		}
		_, rest, _ := strings.Cut(watchedKey, "\x00")
		watchedTail, _, _ := strings.Cut(rest, "\x00")
		if !tailsMatch(released.tail, watchedTail) {
			continue
		}
		if released.info != nil && !released.wasReset && released.tail == "." && watchedTail == "." {
			if wi := storePublicationWatcherInfo[watchedKey]; wi != nil && wi.preWatchers == 0 && wi.valid && wi.info != nil {
				if os.SameFile(released.info, wi.info) {
					direct = append(direct, watchedKey)
				}
				continue
			}
		}
		for jsPath := range jsPaths {
			probes = append(probes, lateAliasProbe{
				watchedKey:   watchedKey,
				jsPath:       jsPath,
				releasedJS:   released.jetstreamPath,
				releasedTail: released.tail,
				watchedTail:  watchedTail,
			})
		}
	}
	return direct, probes, unresolved
}

// evaluateLateAliasProbes compares each collected pair by live
// filesystem identity within deadline. It must not be called with
// storeReserveMu held. Any probe error (including timeout) fails closed
// toward invalidation so cleanup completes promptly without treating an
// unresolved comparison as proof that two stores differ.
func evaluateLateAliasProbes(probes []lateAliasProbe, deadline time.Time) []string {
	var matched []string
	for _, probe := range probes {
		liveSame, liveErr := sameLiveAliasBounded(probe.releasedJS, probe.jsPath, probe.releasedTail, probe.watchedTail, deadline)
		if liveErr != nil || liveSame {
			matched = append(matched, probe.watchedKey)
		}
	}
	return matched
}

// reserveWaitProbe holds per-key listeners invoked when a reserveStore
// caller commits to waiting on a busy reservation. Test-only
// instrumentation for deterministic wait-boundary synchronization.
var reserveWaitProbe struct {
	mu  sync.Mutex
	fns map[string]map[*reserveWaitListener]struct{}
}

type reserveWaitListener struct{ fn func() }

// reserveWaitNotify registers fn to run when a reserveStore caller commits
// to waiting under reservation key dir, and returns an unregister func.
func reserveWaitNotify(dir string, fn func()) func() {
	l := &reserveWaitListener{fn: fn}
	reserveWaitProbe.mu.Lock()
	defer reserveWaitProbe.mu.Unlock()
	if reserveWaitProbe.fns == nil {
		reserveWaitProbe.fns = map[string]map[*reserveWaitListener]struct{}{}
	}
	if reserveWaitProbe.fns[dir] == nil {
		reserveWaitProbe.fns[dir] = map[*reserveWaitListener]struct{}{}
	}
	reserveWaitProbe.fns[dir][l] = struct{}{}
	return func() {
		reserveWaitProbe.mu.Lock()
		defer reserveWaitProbe.mu.Unlock()
		if fns := reserveWaitProbe.fns[dir]; fns != nil {
			delete(fns, l)
			if len(fns) == 0 {
				delete(reserveWaitProbe.fns, dir)
			}
		}
	}
}

type storeReservation struct {
	done      chan struct{}
	closeOnce sync.Once
	// gen is a per-reservation generation assigned at creation under
	// storeReserveMu from a process-wide sequence. It distinguishes
	// two reservation objects whose stored fields and resetRev compare
	// equal (a released owner and a successor with the same key/target)
	// so their target probes never coalesce (see
	// sameReservationTargetBounded). Snapshot copies carry the owner's
	// gen so a probe built from a snapshot shares only with probes for
	// that same reservation object.
	gen  uint64
	info os.FileInfo
	tail string
	// identity is the backing identity (device+inode) the reservation was
	// acquired for. A recreated directory keeps the reservation's key but
	// gains a new identity, so a later start on the new inode is not
	// contending with the stale reservation on the old one.
	identity identityKey
	// resetting is true while the owner is replacing the directory (the
	// ClearData removal/recreation window). A concurrent start must wait
	// for the publish of the new identity rather than overwrite the
	// reservation mid-replacement.
	resetting bool
	// resetRev increments under storeReserveMu at each ClearData reset
	// phase transition so unlocked live probes that straddle removal or
	// recreation are invalidated and re-run against the new directory.
	resetRev uint64
	// wasReset records whether this reservation ever entered a ClearData
	// reset window. It remains true after resetting clears so release-time
	// fast paths never assume a pre-reset cached FileInfo still names the
	// same directory.
	wasReset bool
	// root is the directory prefix of the reservation key (before the
	// \x00 separator) used to identify the logical store so a resetting
	// reservation only contends with starts on that same store, even when
	// their keys use different child representations.
	root string
	// storeDir is the resolved store directory the reservation represents,
	// used to match a resetting owner when the key changes representation
	// during removal (the key root becomes an ancestor with the store as
	// its missing child).
	storeDir string
	// jetstreamPath is the resolved logical path of "<storeDir>/jetstream"
	// (following any JetStream-child symlink). Kept across clearResetIdentity
	// so a resetting store still excludes JetStream-child symlink aliases
	// without retaining the retired inode.
	jetstreamPath string
	// resetRemovedStorePath is the logical path of the directory entry
	// ClearData's os.RemoveAll(storeDir) actually unlinks, captured by
	// clearResetIdentity: storeDir with intermediate symlinks resolved
	// but a final-component symlink NOT followed (RemoveAll on a final
	// symlink unlinks the link itself and leaves its target untouched,
	// Cubic 6544114232). The publication bump records this (not
	// jetstreamPath, which names storeDir/jetstream) as removedTarget:
	// a nested reset whose storeDir is another publisher's JetStream
	// directory removes that directory, while its jetstreamPath names
	// the child beneath the recreation (CodeRabbit 6544026695 Major).
	resetRemovedStorePath string
}

// clearResetIdentity drops the pre-removal FileInfo and inode identity from a
// resetting reservation immediately before os.RemoveAll unlinks storeDir.
// Without clearing, the freed inode can be recycled by the OS for a completely
// unrelated store created concurrently, causing a false backing-identity
// collision in reserveStore or post-creation publication. Concurrent starts on
// the same store or its symlink aliases remain blocked via resetting +
// sameStoreDir.
func clearResetIdentity(key string, res *storeReservation) error {
	// Resolve the logical JetStream path before taking the process-wide
	// mutex: resolution performs filesystem operations (Lstat/Readlink/
	// EvalSymlinks) that can stall and would block unrelated reservations
	// whose deadline checks run only after acquiring storeReserveMu.
	// Callers pass a non-nil reservation and only the owning Start
	// goroutine writes its storeDir, so this unlocked read is safe here.
	var jsPath string
	var removedStorePath string
	if res != nil {
		var err error
		// Capture the JetStream logical path in a fresh probe scope alongside
		// removedStorePath so a timed-out unscoped leader cannot pair a stale
		// jetstreamPath with a fresh removal path after a symlink retarget
		// (Cubic 6545065815 P2).
		jsPath, err = logicalJetstreamPathBoundedScoped(res.storeDir, time.Now().Add(identityProbeTimeout), logicalJetstreamPathScope())
		if err != nil {
			return fmt.Errorf("resolve logical JetStream path before reset: %w", err)
		}
		if jsPath == "" {
			return fmt.Errorf("resolve logical JetStream path before reset: empty path for %q", res.storeDir)
		}
		// Capture the directory entry ClearData removes (storeDir
		// itself, final symlink unfollowed), not its JetStream child:
		// a nested reset removes a parent directory another publisher
		// owns as its JetStream dir (CodeRabbit 6544026695 Major;
		// Cubic 6544114232 for the final-symlink case).
		removedStorePath, err = logicalStorePathBoundedScoped(res.storeDir, time.Now().Add(identityProbeTimeout), logicalRemovedStorePathScope())
		if err != nil {
			return fmt.Errorf("resolve logical store path before reset: %w", err)
		}
		if removedStorePath == "" {
			return fmt.Errorf("resolve logical store path before reset: empty path for %q", res.storeDir)
		}
	}
	storeReserveMu.Lock()
	if existing, ok := storeReservations[key]; ok && existing == res && existing.resetting {
		existing.jetstreamPath = jsPath
		existing.resetRemovedStorePath = removedStorePath
		existing.resetRev++
		existing.wasReset = true
		existing.info = nil
		existing.identity = identityKey{}
	}
	storeReserveMu.Unlock()
	return nil
}

// refreshResolvedReservationIdentity updates the reservation when Start's
// resolved store spelling maps to the same key. Resolve the logical child
// outside storeReserveMu and keep the walk within this startup phase's
// deadline, so a stalled symlink lookup cannot strand the reservation.
func refreshResolvedReservationIdentity(key string, res *storeReservation, info os.FileInfo, resolvedDir string, deadline time.Time) error {
	resolvedJS, err := logicalJetstreamPathBounded(resolvedDir, probeDeadlineFor(deadline))
	if err != nil {
		return fmt.Errorf("resolve logical JetStream path for %q: %w", resolvedDir, err)
	}
	if resolvedJS == "" {
		return fmt.Errorf("resolve logical JetStream path for %q: empty path", resolvedDir)
	}
	storeReserveMu.Lock()
	if existing, ok := storeReservations[key]; ok && existing == res {
		existing.info = info
		existing.identity = identityOf(info)
		existing.storeDir = resolvedDir
		existing.jetstreamPath = resolvedJS
	}
	storeReserveMu.Unlock()
	return nil
}

// bumpResetRev advances a resetting reservation's resetRev under
// storeReserveMu after a ClearData filesystem phase transition so
// concurrent live identity probes invalidate any pre-transition result.
func bumpResetRev(key string, res *storeReservation) {
	if res == nil {
		return
	}
	storeReserveMu.Lock()
	if existing, ok := storeReservations[key]; ok && existing == res && existing.resetting {
		existing.resetRev++
	}
	storeReserveMu.Unlock()
}

// mkdirStoreDir creates storeDir with private permissions. After a
// ClearData reset on Windows, a concurrent identity comparison may still
// hold a delete-shared handle on the just-removed directory: the removed
// directory stays delete-pending until that handle closes, and creating a
// directory at the same path can fail in that window. The comparison
// releases its handles promptly (stat-and-close per path), but a
// comparison already in flight can still be inspecting its second path
// when removal completes, so the retry window must comfortably outlast
// one comparison's remaining work rather than assuming the handle is
// released immediately. Keeping FILE_SHARE_DELETE on the comparison
// handle is required so the reset's RemoveAll does not fail with a
// sharing violation. The retry applies only on the reset path, where a
// removal just happened; other startup MkdirAll failures surface at once.
func mkdirStoreDir(storeDir string, afterReset bool) error {
	err := os.MkdirAll(storeDir, 0o700)
	if err == nil || runtime.GOOS != "windows" || !afterReset {
		return err
	}
	for _, d := range []time.Duration{10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1200 * time.Millisecond, 1600 * time.Millisecond, 2000 * time.Millisecond} {
		time.Sleep(d)
		if err = os.MkdirAll(storeDir, 0o700); err == nil {
			return nil
		}
	}
	return err
}

func currentReservationKey(storeDir string) (string, os.FileInfo, error) {
	if storeDir == "" {
		return "", nil, nil
	}
	k, i := storeReservationKey(storeDir)
	return k, i, nil
}

// identityProbeablePaths reports whether both store directories are
// absolute paths, so a live filesystem comparison is meaningful.
// Synthetic reservation keys (relative, non-filesystem names used
// for identity-less reservations) keep the exact-key fallback
// instead of probing paths that cannot denote a store directory.
func identityProbeablePaths(a, b string) bool {
	return filepath.IsAbs(a) && filepath.IsAbs(b)
}

// identityPositivelyDistinct reports whether the caller's identity
// and the candidate's stored identity are both known and different,
// so an exact-key match denotes a recreated directory rather than
// the candidate's store. FileInfo comparison is handle-derived on
// both sides (see statDirForIdentity), hence in-memory.
func identityPositivelyDistinct(want identityKey, info os.FileInfo, candidate *storeReservation) bool {
	if candidate == nil {
		return false
	}
	if want != (identityKey{}) && candidate.identity != (identityKey{}) {
		return candidate.identity != want
	}
	if info != nil && candidate.info != nil {
		return !os.SameFile(info, candidate.info)
	}
	return false
}

// identitiesComparableInMemory reports whether the caller and candidate
// both carry comparable identities in memory (non-zero scalar keys on
// both sides, or handle-derived FileInfo values on both sides that
// os.SameFile compares without filesystem I/O, including on Windows
// where identityOf returns zero).
func identitiesComparableInMemory(want identityKey, info os.FileInfo, candidate *storeReservation) bool {
	if candidate == nil {
		return false
	}
	if want != (identityKey{}) && candidate.identity != (identityKey{}) {
		return true
	}
	return info != nil && candidate.info != nil
}

func reserveStore(dir string, info os.FileInfo, timeout time.Duration, storeDir string) (*storeReservation, func(), string, error) {
	// dir is the encoded reservation key; path is the filesystem directory
	// used to re-read the identity after waiting (the encoded key contains
	// separators/NUL and is not a valid filesystem path).
	path := dir
	if idx := strings.IndexByte(dir, '\x00'); idx >= 0 {
		path = dir[:idx]
	}
	deadline := time.Now().Add(timeout)
	waited := false
	probed := false
	retried := false
	type reserveProbeItem struct {
		res   *storeReservation
		state targetProbeState
	}
	probedTargets := map[*storeReservation]targetProbeState{}
	for {
		if (waited || probed || retried) && !time.Now().Before(deadline) {
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		// Resolve the logical JetStream path and stat root before taking
		// the process-wide reservation mutex so zero filesystem syscalls
		// execute while storeReserveMu is held. Capture the target-scoped
		// reservation revision for dir's key (and the alias-visible
		// mutation counter, which a reset published through another
		// spelling K2 advances without touching dir's revision) before
		// the stat: if a concurrent reset replaced the directory while
		// the stat ran (or before the mutex was acquired), freshRoot may
		// name a retired inode, so the stat is retried instead of
		// granting a reservation from the stale snapshot.
		// Revalidate cached negative probes against live symlink
		// resolutions before reusing them: an external retarget of a
		// candidate's storeDir between iterations changes what the
		// stored fields denote without changing any of them. Entries
		// whose live paths moved are dropped so the candidate is
		// probed again below; unchanged entries keep their negative
		// result without repeated filesystem probes. Candidates whose
		// reservations already released are discarded first, before any
		// filesystem walk, and each remaining walk runs inside a
		// deadline-bounded probe so a stalled lookup fails closed
		// (busy) instead of waiting past the admission deadline. The
		// walk runs outside storeReserveMu, before the lock is taken.
		if len(probedTargets) > 0 {
			storeReserveMu.Lock()
			for res := range probedTargets {
				live := false
				for _, existing := range storeReservations {
					if existing == res {
						live = true
						break
					}
				}
				if !live {
					delete(probedTargets, res)
				}
			}
			storeReserveMu.Unlock()
			if len(probedTargets) > 0 {
				revalDeadline := probeDeadlineFor(deadline)
				if !waited && !probed && !retried && !deadline.After(time.Now()) {
					revalDeadline = time.Now().Add(identityProbeTimeout)
				}
				for res, st := range probedTargets {
					// Freshness-scoped capture: never join a leader that
					// began before this window opened (review 6540105231
					// Minor 5081936931).
					storeReserveMu.Lock()
					revalScope := liveAliasPathsScopeLocked()
					storeReserveMu.Unlock()
					liveStoreDir, liveJSPath, lerr := liveAliasPathsBoundedScoped(st.storeDir, revalDeadline, revalScope)
					if lerr != nil {
						return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
					}
					if liveStoreDir != st.liveStoreDir || liveJSPath != st.liveJSPath {
						delete(probedTargets, res)
					}
				}
			}
		}
		root, tail, _ := strings.Cut(dir, "\x00")
		// The logical-path walk (Lstat/Readlink/EvalSymlinks) must not
		// wait past the admission deadline on a stalled mount: resolve
		// it inside the bounded probe pool, failing closed (busy) on a
		// probe timeout or budget exhaustion. The first-attempt
		// handling mirrors the fresh-root stat below: a zero-timeout
		// caller whose deadline already expired still gets one bounded
		// attempt instead of an instant timeout.
		logicalJSDeadline := deadline
		if !waited && !probed && !retried && !deadline.After(time.Now()) {
			logicalJSDeadline = time.Now().Add(identityProbeTimeout)
		}
		logicalJS, logicalJSErr := logicalJetstreamPathBounded(storeDir, logicalJSDeadline)
		if logicalJSErr != nil {
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		storeReserveMu.Lock()
		preStatRev := reservationsRevForKey(dir)
		preStatAliasCapture := captureAdmissionAliasMutationLocked(logicalJS)
		storeReserveMu.Unlock()
		freshRootDeadline := deadline
		if !waited && !probed && !retried && !deadline.After(time.Now()) {
			// Preserve the immediate first attempt for zero-timeout
			// callers: bound it by one probe timeout from now instead
			// of an already-expired admission deadline (mirrors the
			// candidate-probe first-attempt handling below).
			freshRootDeadline = time.Now().Add(identityProbeTimeout)
		}
		// Handle-derived (see statDirForIdentity): freshRoot is compared
		// against candidate infos under storeReserveMu below, and may
		// become the granted reservation's info, so it must never be a
		// lazy Windows os.Stat result. A non-directory root (the key's
		// existing ancestor can be a file only on a corrupt store path)
		// falls back to os.Stat's outcome so freshRootErr keeps its
		// previous meaning.
		// Scope the stat's coalescing by the captured alias-mutation
		// state: a same-path leader started before the capture may
		// return an identity from before a concurrent reset replaced
		// the directory, and the counter revalidation below cannot
		// detect that (no counter advances after the capture). The
		// scoped key forces a stat that starts inside this window.
		freshRoot, freshRootErr := statDirForIdentityBoundedScoped(root, freshRootDeadline, admissionStatScope(preStatAliasCapture))
		if isIdentityProbeBudgetErr(freshRootErr) {
			// The bounded lookup timed out or exhausted the probe
			// budget: fail closed (busy) without entering the
			// synchronous plain-stat fallback past the stall.
			storeReserveMu.Lock()
			releaseAliasMutationAdmissionHoldLocked(logicalJS)
			releaseAdmissionCaptureLocked(preStatAliasCapture)
			storeReserveMu.Unlock()
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		if freshRootErr != nil && !errors.Is(freshRootErr, os.ErrNotExist) {
			// Bounded plain-stat verdict (review 6540105231 Minor
			// 5081936935): only IsDir crosses the probe boundary; the
			// plain FileInfo is never promoted into freshRoot. A probe
			// budget error proves nothing about the root type, so it
			// falls through to the discard-info path below.
			if plainIsDir, perr := plainStatDirBounded(root, freshRootDeadline); perr == nil && !plainIsDir {
				// The reservation root is a regular file (corrupt or
				// replaced store path). Fail closed instead of
				// promoting the lazy os.Stat result into freshRoot:
				// on Windows os.SameFile would run filesystem I/O
				// under storeReserveMu, and the value could become
				// the reservation info (review 6534150863 Major
				// 5076934546). Release the admission hold first.
				storeReserveMu.Lock()
				releaseAliasMutationAdmissionHoldLocked(logicalJS)
				releaseAdmissionCaptureLocked(preStatAliasCapture)
				storeReserveMu.Unlock()
				return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
			} else {
				// Fresh handle-derived lookup failed unexpectedly (e.g.
				// EMFILE, EACCES, errIdentityProbeBusy): the previously
				// captured info may name a retired inode replaced before
				// this scan began, so discard it before the identity
				// scans below.
				info = nil
			}
		}
		if storeReserveStatProbe != nil {
			storeReserveStatProbe()
		}
		// Recompute the logical JetStream path after the stat: a child
		// symlink retarget between resolving logicalJS and capturing
		// the admission revision would be included in the capture (so
		// the revision check below passes) while the grant still stores
		// the old logicalJS, letting another start match the stale
		// string until publication refreshes it. Retry admission with
		// the fresh path instead, releasing the capture hold as on the
		// other retry paths. The recomputation runs outside
		// storeReserveMu, inside the bounded probe pool under the same
		// fresh-root deadline, so a stalled walk fails closed (busy)
		// instead of blocking past it; the admission hold is released
		// on that path too.
		// Fresh scope (review 6540701191 Major 5082441742): this
		// recheck's window opened at the fresh-root stat above, so it
		// must not join an older leader that captured the pre-stat
		// resolution and would mask a retarget inside the stat window.
		currentLogicalJS, currentLogicalJSErr := logicalJetstreamPathBoundedScoped(storeDir, freshRootDeadline, logicalJetstreamPathScope())
		if currentLogicalJSErr != nil {
			storeReserveMu.Lock()
			releaseAliasMutationAdmissionHoldLocked(logicalJS)
			releaseAdmissionCaptureLocked(preStatAliasCapture)
			storeReserveMu.Unlock()
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		if currentLogicalJS != logicalJS {
			storeReserveMu.Lock()
			releaseAliasMutationAdmissionHoldLocked(logicalJS)
			releaseAdmissionCaptureLocked(preStatAliasCapture)
			storeReserveMu.Unlock()
			retried = true
			continue
		}
		// Re-stat the root just before locking: an external replacement
		// inside the stat window (after freshRoot was captured, before
		// the mutex is taken) advances no reservation or alias counter,
		// so admissionStale below cannot see it, and freshRoot still
		// names the retired directory while the live path denotes the
		// replacement (review 6536826968 Major 5079133741). When the
		// re-stat disagrees with freshRoot the snapshot is stale:
		// retry admission with a fresh stat instead of granting over
		// the replacement's live owner. The retry is bounded by the
		// admission deadline like the other retry paths. A failed
		// re-stat (including a probe-budget error) proves nothing
		// either way, so admission fails closed (busy) instead of
		// granting on the unverified stale identity (review
		// 6537013491 P1): a directory replaced inside the failure
		// window would otherwise be admitted over its live owner.
		if freshRootErr == nil && freshRoot != nil {
			reStat, reStatErr := statDirForIdentityBoundedScoped(root, freshRootDeadline, admissionStatScope(preStatAliasCapture))
			if reStatErr != nil || reStat == nil {
				storeReserveMu.Lock()
				releaseAliasMutationAdmissionHoldLocked(logicalJS)
				releaseAdmissionCaptureLocked(preStatAliasCapture)
				storeReserveMu.Unlock()
				return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
			}
			if !os.SameFile(reStat, freshRoot) {
				storeReserveMu.Lock()
				releaseAliasMutationAdmissionHoldLocked(logicalJS)
				releaseAdmissionCaptureLocked(preStatAliasCapture)
				storeReserveMu.Unlock()
				retried = true
				continue
			}
		}
		storeReserveMu.Lock()
		admissionStale := reservationsRevForKey(dir) != preStatRev || !admissionAliasMutationUnchangedLocked(preStatAliasCapture, logicalJS)
		releaseAliasMutationAdmissionHoldLocked(logicalJS)
		releaseAdmissionCaptureLocked(preStatAliasCapture)
		if admissionStale {
			// The reservation state for this store changed across the
			// stat: freshRoot may be stale. Retry with a fresh stat
			// rather than admitting or waiting on the old identity.
			// Record the retry so the deadline is enforced from the
			// next iteration on: unrelated alias publications must not
			// restart admission past its budget forever, and a later
			// stable iteration must not grant after the deadline.
			// The initial attempt stays immediate so a zero timeout
			// still gets one try.
			retried = true
			storeReserveMu.Unlock()
			continue
		}
		if (waited || probed || retried) && !time.Now().Before(deadline) {
			storeReserveMu.Unlock()
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		want := identityKey{}
		if info != nil {
			want = identityOf(info)
		}
		current, busy := (*storeReservation)(nil), false
		// Backing-identity scan, restricted to the same key tail: an alias
		// to the same inode is busy, while a recreated directory (same key,
		// new inode) is not. Two unrelated stores sharing a tail (e.g. both
		// ".") must not cross-contaminate via SameFile, so the tail is part
		// of the identity match. When either side has no usable identity
		// (info nil or unresolvable platform), fall back to the exact key so
		// a live reservation cannot be bypassed by a failed Stat.
		// identityUnproven is per-candidate: only the specific
		// identity-less settled candidates that could not be compared
		// in memory are admitted to the live probe below. A scan-wide
		// flag would also probe positively-distinct settled owners
		// sharing the tail, letting their bounded probes consume an
		// unrelated caller's deadline.
		identityUnproven := map[*storeReservation]bool{}
		// distinctPreLock marks settled same-tail candidates skipped
		// solely because the caller's pre-lock identity (info/want,
		// captured before the fresh-root stat window) was positively
		// distinct from theirs. That distinctness proves nothing once
		// the directory was externally replaced inside the window:
		// freshRoot may name the replacement K while want still names
		// retired J, so K positively-distinct-from-J skips the scan
		// and the live probe, and the grant succeeds over the live
		// owner of K (review 6536826968 Major 5079133741). The
		// revalidation below admits such candidates to the live probe
		// whenever freshRoot disagrees with the pre-lock identity.
		// Candidates proven distinct from the fresh stat itself are
		// never marked, keeping the probe-free fast path.
		distinctPreLock := map[*storeReservation]bool{}
	scanInitial:
		for _, candidate := range storeReservations {
			if !tailsMatch(candidate.tail, tail) {
				continue
			}
			switch {
			case want != (identityKey{}) && candidate.identity == want:
				current, busy = candidate, true
				break scanInitial
			case info != nil && candidate.info != nil && os.SameFile(info, candidate.info):
				current, busy = candidate, true
				break scanInitial
			case candidate.root == root && !identityPositivelyDistinct(want, info, candidate):
				// Exact key without a positively different
				// identity: blocks. A recreated directory
				// (same key, new inode) is positively distinct
				// and falls through to admission below.
				current, busy = candidate, true
				break scanInitial
			case !identitiesComparableInMemory(want, info, candidate):
				// A settled same-tail owner whose identity cannot be
				// compared in memory (neither non-zero scalar keys nor
				// handle-derived FileInfo values on both sides) may
				// still denote this store through a differently
				// spelled path. Do not admit on spelling alone:
				// fall through to the live-target probe below,
				// which decides by filesystem identity and fails
				// closed (busy) when the comparison cannot run.
				// Synthetic (non-filesystem) keys keep the
				// exact-key fallback: no live comparison is
				// meaningful for them.
				if identityProbeablePaths(candidate.storeDir, storeDir) {
					identityUnproven[candidate] = true
				}
				continue
			case identityPositivelyDistinct(want, info, candidate) && identityProbeablePaths(candidate.storeDir, storeDir):
				// Positively distinct only from the pre-lock
				// identity: defer the decision to the live probe
				// if the fresh stat disagrees with that identity
				// (see distinctPreLock).
				distinctPreLock[candidate] = true
			}
		}
		if !busy {
			for _, candidate := range storeReservations {
				if candidate.resetting && sameBackingIdentity(info, candidate.info, tail, candidate.tail) {
					current, busy = candidate, true
					break
				}
			}
		}
		// Revalidate before admitting or waiting: the info captured before
		// the call (or before a wait) may be stale if the directory was
		// replaced (e.g. a completed reset published a new inode). Use the
		// fresh root stat taken before locking so no I/O runs under the lock.
		if freshRootErr == nil {
			staleMatch := busy && current != nil && !current.resetting && info != nil && !os.SameFile(freshRoot, info)
			if !busy || staleMatch {
				// Capture staleness against the pre-lock identity
				// before overwriting info with freshRoot below;
				// afterwards SameFile(freshRoot, info) is trivially
				// true and the promotion would never fire.
				preLockStale := info == nil || !os.SameFile(freshRoot, info)
				info = freshRoot
				want = identityOf(freshRoot)
				current, busy = (*storeReservation)(nil), false
				// Recompute identityUnproven from freshRoot: if info
				// was initially nil and freshRoot now provides a
				// handle-derived identity, positively distinct
				// candidates no longer need a live probe, while any
				// candidate still uncomparable is re-marked below.
				clear(identityUnproven)
				// Promote pre-lock-distinct candidates to the live
				// probe when the fresh stat disagrees with the
				// pre-lock identity it replaces: the directory
				// changed inside the stat window, so distinctness
				// from the retired identity proves nothing about
				// the replacement now at this path. When freshRoot
				// agrees with the pre-lock identity the fast path
				// stands and no probe runs.
				if preLockStale {
					for candidate := range distinctPreLock {
						identityUnproven[candidate] = true
					}
				}
				for _, candidate := range storeReservations {
					if !tailsMatch(candidate.tail, tail) {
						continue
					}
					if (want != (identityKey{}) && candidate.identity == want) || (candidate.info != nil && os.SameFile(freshRoot, candidate.info)) {
						current, busy = candidate, true
						break
					}
					if candidate.root == root && !identityPositivelyDistinct(want, freshRoot, candidate) {
						current, busy = candidate, true
						break
					}
					if !identitiesComparableInMemory(want, freshRoot, candidate) && identityProbeablePaths(candidate.storeDir, storeDir) {
						// Same-tail owner without comparable identity:
						// require the live-target probe below instead
						// of admitting on spelling alone.
						identityUnproven[candidate] = true
					}
				}
				if !busy {
					for _, candidate := range storeReservations {
						if candidate.resetting && sameBackingIdentity(freshRoot, candidate.info, tail, candidate.tail) {
							current, busy = candidate, true
							break
						}
					}
				}
			}
		}
		var toProbe []reserveProbeItem
		if !busy {
			// Resetting owner whose key representation changed during the
			// removal (or tail-mismatch candidate): snapshot candidates
			// under the lock and probe outside it so stalled filesystem
			// lookups never block other callers from reaching their
			// timeout checks or cleanup.
			for _, candidate := range storeReservations {
				if candidate == nil || (!candidate.resetting && candidate.tail == tail && !identityUnproven[candidate]) {
					continue
				}
				st := targetProbeState{
					tail:          candidate.tail,
					resetting:     candidate.resetting,
					resetRev:      candidate.resetRev,
					gen:           candidate.gen,
					root:          candidate.root,
					storeDir:      candidate.storeDir,
					jetstreamPath: candidate.jetstreamPath,
					hasInfo:       candidate.info != nil,
					callLogicalJS: logicalJS,
				}
				if prev, ok := probedTargets[candidate]; ok && sameStoredTargetProbeState(prev, st) {
					continue
				}
				toProbe = append(toProbe, reserveProbeItem{res: candidate, state: st})
			}
			if len(toProbe) == 0 {
				mapKey := dir
				if other, occupied := storeReservations[mapKey]; occupied && other != nil {
					if other.resetting || !identitiesComparableInMemory(want, info, other) || !identityPositivelyDistinct(want, info, other) {
						current, busy = other, true
					} else {
						// Keep the displaced live reservation indexed under its original
						// key so backup-path starts still discover it until its
						// owner releases it; store the replacement under a unique
						// displaced key.
						mapKey = displacedReservationKeyLocked(dir, want)
					}
				}
				if !busy {
					reservation := &storeReservation{done: make(chan struct{}), gen: nextReservationGenLocked(), info: info, tail: tail, identity: want, root: root, storeDir: storeDir, jetstreamPath: logicalJS}
					storeReservations[mapKey] = reservation
					bumpReservationsRevLocked(mapKey)
					bumpReservationMembershipRevLocked()
					storeReserveMu.Unlock()
					return reservation, func() {
						releaseReservation(mapKey, reservation)
					}, mapKey, nil
				}
			}
		}
		storeReserveMu.Unlock()
		if len(toProbe) > 0 {
			probeDeadline := probeDeadlineFor(deadline)
			if !waited && !probed && !deadline.After(time.Now()) {
				probeDeadline = time.Now().Add(identityProbeTimeout)
			}
			var matched *storeReservation
		probeLoop:
			for _, item := range toProbe {
				if !item.state.resetting && tailsMatch(item.state.tail, tail) {
					// Settled candidate admitted to the probe only
					// because its stored identity could not be
					// compared in memory. Compare the actual JetStream
					// targets (and reservation roots), never just the
					// wrapper directories: distinct wrappers can still
					// symlink their JetStream children to the same
					// store. Capture the candidate's live resolutions
					// before probing so a retarget during the probe
					// invalidates the cached negative result.
					liveStoreDir, liveJSPath, lerr := liveAliasPathsBounded(item.state.storeDir, probeDeadline)
					if lerr != nil {
						return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
					}
					item.state.liveStoreDir = liveStoreDir
					item.state.liveJSPath = liveJSPath
					type targetPathPair struct{ a, b string }
					var pairs []targetPathPair
					addPair := func(a, b string) {
						if a == "" || b == "" {
							return
						}
						for _, existing := range pairs {
							if (existing.a == a && existing.b == b) || (existing.a == b && existing.b == a) {
								return
							}
						}
						pairs = append(pairs, targetPathPair{a: a, b: b})
					}
					if tail == "." {
						candJS := storeJetstreamPath(item.state.storeDir)
						callJS := storeJetstreamPath(storeDir)
						addPair(candJS, callJS)
						if item.state.jetstreamPath != "" {
							addPair(item.state.jetstreamPath, callJS)
						}
						if logicalJS != "" {
							addPair(candJS, logicalJS)
							if item.state.jetstreamPath != "" {
								addPair(item.state.jetstreamPath, logicalJS)
							}
						}
					}
					addPair(item.state.root, root)
					for _, pair := range pairs {
						same, targetErr := sameLiveStoreTargetBounded(pair.a, pair.b, probeDeadline)
						if targetErr != nil {
							return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
						}
						if same {
							matched = item.res
							break probeLoop
						}
					}
					probedTargets[item.res] = item.state
					continue
				}
				// The candidate's live resolutions are captured inside
				// the same bounded execution as the comparison, so a
				// stalled walk shares the probe deadline instead of
				// waiting unbounded before it.
				same, liveStoreDir, liveJSPath, targetErr := sameReservationTargetBoundedLive(&storeReservation{
					tail:          item.state.tail,
					resetting:     item.state.resetting,
					resetRev:      item.state.resetRev,
					gen:           item.state.gen,
					root:          item.state.root,
					storeDir:      item.state.storeDir,
					jetstreamPath: item.state.jetstreamPath,
				}, storeDir, logicalJS, probeDeadline)
				if targetErr != nil {
					// Identity inspection failed (or timed out) for a
					// pair that could be the same store while it resets:
					// wait for the reset (busy) instead of surfacing the
					// probe error from Start.
					return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
				}
				item.state.liveStoreDir = liveStoreDir
				item.state.liveJSPath = liveJSPath
				if same {
					matched = item.res
					break
				}
				probedTargets[item.res] = item.state
			}
			probed = true
			if matched == nil {
				continue
			}
			// Re-verify the matched reservation is still live before
			// waiting on its done channel.
			stillLive := false
			storeReserveMu.Lock()
			for _, existing := range storeReservations {
				if existing == matched {
					stillLive = true
					break
				}
			}
			storeReserveMu.Unlock()
			if !stillLive {
				continue
			}
			current = matched
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		timer := time.NewTimer(wait)
		reserveWaitProbe.mu.Lock()
		listeners := make([]*reserveWaitListener, 0, len(reserveWaitProbe.fns[dir]))
		for l := range reserveWaitProbe.fns[dir] {
			listeners = append(listeners, l)
		}
		reserveWaitProbe.mu.Unlock()
		for _, l := range listeners {
			l.fn()
		}
		select {
		case <-current.done:
			// The previous owner released. Re-read the directory so the
			// identity we record reflects the inode actually in use now
			// rather than the one observed before waiting.
			waited = true
			clear(probedTargets)
			if !timer.Stop() {
				<-timer.C
			}
			// Recompute the full reservation key and backing info from the
			// current filesystem rather than refreshing only the old prefix:
			// the directory may have been created while we waited, which
			// changes the key (ancestor child -> new child) and its inode.
			if info != nil {
				// Handle-derived (see statDirForIdentity): this info is
				// compared under storeReserveMu on the next iteration.
				if fresh, err := statDirForIdentityBounded(path, probeDeadlineFor(deadline)); err == nil {
					info = fresh
				}
			}
			if freshKey, freshInfo, err := storeReservationKeyBounded(storeDir, probeDeadlineFor(deadline)); err == nil && freshKey != "" {
				dir = freshKey
				info = freshInfo
				root, tail, _ = strings.Cut(dir, "\x00")
				path = root
			}
		case <-timer.C:
			return nil, nil, "", fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
	}
}
