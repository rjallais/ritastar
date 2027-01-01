package nats

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// Config controls the embedded NATS JetStream server.
type Config struct {
	Host string
	Port int // Use -1 for an ephemeral free port.
	// StoreDir is the JetStream file-store directory. Every startup
	// requires read permission on its parent chain, including when the
	// store already exists, because startup opens the ancestors to sync
	// their directory entries for durability before accepting writes.
	StoreDir     string
	ClearData    bool
	ReadyTimeout time.Duration
	Logger       *slog.Logger
}

// EmbeddedServer manages an embedded NATS server with JetStream enabled.
type EmbeddedServer struct {
	server *server.Server
	conn   *nats.Conn
	logger *slog.Logger
}

// Start boots an embedded NATS JetStream server, connects a client, and returns both handles.
func Start(cfg Config) (*EmbeddedServer, error) {
	log := cmp.Or(cfg.Logger, slog.Default())
	host := cmp.Or(cfg.Host, "127.0.0.1")
	port := cfg.Port
	if port == 0 {
		port = server.RANDOM_PORT
	}
	timeout := cmp.Or(cfg.ReadyTimeout, 10*time.Second)
	// startDeadline bounds the synchronous identity lookups in Start
	// (initial key discovery and final publication) so a stalled
	// handle open/stat fails closed within the caller's startup
	// budget instead of blocking indefinitely (review 6531185770).
	startDeadline := time.Now().Add(timeout)
	// freshDeadline starts a new startup budget at each phase boundary:
	// slow-but-successful directory preparation (creation and durability
	// syncs) must not consume the budget for the post-setup identity
	// lookups that follow it, or a lone caller could fail closed even
	// though the final lookup would return immediately. Each phase
	// still bounds its own synchronous lookups by ReadyTimeout.
	freshDeadline := func() time.Time { return time.Now().Add(timeout) }

	var reservation *storeReservation
	var reservationKey string
	var releaseStore func()
	released := false
	var release func()
	storeDir := ""
	rawStoreDir := cfg.StoreDir
	explicitStoreDir := rawStoreDir != ""
	if !explicitStoreDir {
		// Resolve the empty value to NATS' existing default base
		// (TMPDIR/nats, jetstream child below it) so the same synced
		// setup runs before the listener opens, preserving the default
		// location across restarts. Resolution alone never authorizes
		// deletion: ClearData removal below applies only to an
		// explicitly supplied StoreDir.
		rawStoreDir = filepath.Join(os.TempDir(), "nats")
	}
	if rawStoreDir != "" {
		volume := filepath.VolumeName(rawStoreDir)
		rest := rawStoreDir[len(volume):]
		parts := strings.FieldsFunc(rest, isPathSeparator)
		isRooted := filepath.IsAbs(rawStoreDir) || (len(rest) > 0 && isPathSeparator(rune(rest[0])))
		resetting := cfg.ClearData && explicitStoreDir
		sawNamed := false
		ambiguousDotDot := false
		for _, part := range parts {
			if part == ".." {
				if resetting || (isRooted && !sawNamed) {
					return nil, fmt.Errorf("resolve NATS store dir %q: refusing ambiguous '..' path", rawStoreDir)
				}
				if sawNamed {
					ambiguousDotDot = true
				}
				continue
			}
			if part != "." {
				sawNamed = true
			}
		}
		if ambiguousDotDot && filepath.Separator == '\\' {
			// On Windows, Win32 collapses ".." lexically before following
			// symlinks; preserve that behavior for direct callers.
			rawStoreDir = filepath.Clean(rawStoreDir)
			volume = filepath.VolumeName(rawStoreDir)
			rest = rawStoreDir[len(volume):]
			parts = strings.FieldsFunc(rest, isPathSeparator)
			isRooted = filepath.IsAbs(rawStoreDir) || (len(rest) > 0 && isPathSeparator(rune(rest[0])))
			ambiguousDotDot = false
		}
		var traversedParents []string
		if ambiguousDotDot {
			walkTarget := rawStoreDir
			if !isRooted && volume == "" {
				wd, err := os.Getwd()
				if err != nil {
					return nil, fmt.Errorf("resolve NATS store dir %q: %w", rawStoreDir, err)
				}
				physWD, err := filepath.EvalSymlinks(wd)
				if err != nil {
					return nil, fmt.Errorf("resolve NATS store dir %q: %w", rawStoreDir, err)
				}
				// Preserve raw ".." components so walkSymlinkPath follows each
				// symlink before applying parent traversal.
				walkTarget = physWD + string(filepath.Separator) + rawStoreDir
			}
			recordParent := func(dir string) error {
				traversedParents = append(traversedParents, filepath.Clean(dir))
				return nil
			}
			resolved, err := walkSymlinkPath(walkTarget, recordParent, true)
			if err != nil {
				return nil, fmt.Errorf("resolve NATS store dir %q: refusing ambiguous '..' path: %w", rawStoreDir, err)
			}
			rawStoreDir = resolved
			volume = filepath.VolumeName(rawStoreDir)
			rest = rawStoreDir[len(volume):]
			parts = strings.FieldsFunc(rest, isPathSeparator)
			isRooted = filepath.IsAbs(rawStoreDir) || (len(rest) > 0 && isPathSeparator(rune(rest[0])))
		}
		if resetting {
			if volume != "" && len(parts) == 0 {
				return nil, fmt.Errorf("clear NATS store dir %q: refusing volume-only reset target", rawStoreDir)
			}
			if len(parts) > 0 && parts[len(parts)-1] == "." {
				return nil, fmt.Errorf("clear NATS store dir %q: refusing to remove dot-directory target", rawStoreDir)
			}
		}
		// Resolve to an absolute path first so ClearData, the ancestor walk,
		// and the server all operate on the exact same directory even if
		// StoreDir contains leading ".." or the process later changes cwd.
		// Resolve the physical working directory for relative paths so a
		// symlinked PWD cannot shift ".." away from the OS parent.
		var absStoreDir string
		if !isRooted && volume == "" {
			wd, err := os.Getwd()
			if err != nil {
				return nil, fmt.Errorf("resolve NATS store dir %q: %w", rawStoreDir, err)
			}
			physWD, err := filepath.EvalSymlinks(wd)
			if err != nil {
				return nil, fmt.Errorf("resolve NATS store dir %q: %w", rawStoreDir, err)
			}
			absStoreDir = filepath.Clean(filepath.Join(physWD, rawStoreDir))
		} else {
			var err error
			absStoreDir, err = filepath.Abs(filepath.Clean(rawStoreDir))
			if err != nil {
				return nil, fmt.Errorf("resolve NATS store dir %q: %w", rawStoreDir, err)
			}
		}
		storeDir = absStoreDir
		var reservationInfo os.FileInfo
		var keyErr error
		reservationKey, reservationInfo, keyErr = storeReservationKeyBounded(storeDir, startDeadline)
		if keyErr != nil {
			return nil, fmt.Errorf("%w: %w: %s", errStoreBusy, keyErr, storeDir)
		}
		var err error
		acquiredKey := reservationKey
		reservation, releaseStore, acquiredKey, err = reserveStore(reservationKey, reservationInfo, timeout, storeDir)
		if err != nil {
			return nil, err
		}
		// Use the key the reservation was actually stored under (the key can
		// be recomputed during a wait when the directory appears) so reset
		// marking and cleanup target the acquired reservation.
		reservationKey = acquiredKey
		release = func() {
			if !released {
				released = true
				releaseStore()
			}
		}
		defer release()
		synced := make(map[string]struct{})
		syncChain := func(dir string) error {
			for d := filepath.Clean(dir); ; d = filepath.Dir(d) {
				if isProcFS(d) {
					if parent := filepath.Dir(d); parent == d {
						break
					}
					continue
				}
				if _, ok := synced[d]; !ok {
					if err := syncDir(d); err != nil {
						return err
					}
					synced[d] = struct{}{}
				}
				if parent := filepath.Dir(d); parent == d {
					break
				}
			}
			return nil
		}
		// Released after the reset recreation below; nil when no reset ran.
		var gateRelease func()
		if cfg.ClearData && explicitStoreDir {
			if filepath.Dir(storeDir) == storeDir {
				return nil, fmt.Errorf("clear NATS store dir %q: refusing to remove filesystem root", rawStoreDir)
			}
			// Mark the reservation resetting for the duration of the
			// removal/recreation window so a concurrent start waits for the
			// new identity to be published instead of overwriting the
			// reservation mid-replacement.
			storeReserveMu.Lock()
			if existing, ok := storeReservations[reservationKey]; ok && existing == reservation {
				existing.resetting = true
				existing.resetRev++
				existing.wasReset = true
			}
			storeReserveMu.Unlock()
			// Verify the sync prerequisites on the existing ancestor
			// chain before removal: discovering a permission failure
			// after deleting the store would lose history that no
			// permission fix can restore. Walk symlink parents and the
			// resolved chain too, so a search-only directory anywhere
			// startup would need to sync is caught before removal;
			// missing intermediates are created by MkdirAll below and
			// synced then.
			existing := filepath.Dir(storeDir)
			for {
				info, err := os.Stat(existing)
				if err == nil {
					if !info.IsDir() {
						return nil, fmt.Errorf("clear NATS store dir %q: ancestor %q is not a directory", rawStoreDir, existing)
					}
					break
				}
				if !errors.Is(err, os.ErrNotExist) {
					return nil, fmt.Errorf("clear NATS store dir %q: %w", rawStoreDir, err)
				}
				up := filepath.Dir(existing)
				if up == existing {
					break
				}
				existing = up
			}
			if err := syncChain(existing); err != nil {
				return nil, err
			}
			resolvedExisting, err := syncIntermediateSymlinkParents(existing, syncChain)
			if err != nil {
				return nil, err
			}
			if err := syncChain(resolvedExisting); err != nil {
				return nil, err
			}
			// Windows: take the identity-handle gate exclusively before
			// removal so no live identity comparison can open a new
			// delete-shared handle on the directory being removed (or
			// its replacement) while RemoveAll+MkdirAll run. In-flight
			// readers drain first; if they do not drain within the
			// bounded wait the reset fails closed (busy) with the old
			// store untouched. Off Windows this is a no-op. The gate is
			// held across both calls below and released right after
			// recreation; mkdirStoreDir keeps its bounded retries as a
			// backstop for non-identity handles.
			var gateOK bool
			gateRelease, gateOK = identityHandleGateAcquireExclusiveFor(storeDir, identityProbeTimeout)
			if !gateOK {
				return nil, fmt.Errorf("%w: %s", errStoreBusy, storeDir)
			}
			// Released explicitly after recreation below (and on the
			// RemoveAll error path) so identity probes resume as soon
			// as the replacement directory exists.
			defer gateRelease()
			if err := clearResetIdentity(reservationKey, reservation); err != nil {
				return nil, fmt.Errorf("%w: %w: %s", errStoreBusy, err, storeDir)
			}
			if err := os.RemoveAll(storeDir); err != nil {
				return nil, fmt.Errorf("clear NATS store dir %q: %w", storeDir, err)
			}
			// Advance resetRev strictly before mkdirStoreDir so any
			// live probe that opened pre-removal inode 1 and stats
			// post-recreation inode 2 is guaranteed to observe the
			// revision change.
			bumpResetRev(reservationKey, reservation)
		}
		// Match the provider's private directory permissions (0700)
		// instead of choosing more permissive modes for directories
		// the provider would otherwise create privately.
		if err := mkdirStoreDir(storeDir, cfg.ClearData && explicitStoreDir); err != nil {
			return nil, fmt.Errorf("create NATS store dir %q: %w", rawStoreDir, err)
		}
		if cfg.ClearData && explicitStoreDir {
			bumpResetRev(reservationKey, reservation)
		}
		if gateRelease != nil {
			gateRelease()
			gateRelease = nil
		}
		// Invalidate entries cached during preflight before RemoveAll+MkdirAll
		// so the post-creation syncChain walks resync every modified ancestor
		// (including existing parents above newly created intermediates and
		// resolved symlink targets).
		clear(synced)
		// Sync storeDir and every ancestor on each startup (not only
		// newly created components, so a failed first attempt that left
		// the directory in place is retried here instead of silently
		// accepting unsynced writes next time): each directory entry in
		// the chain is then durable before the server accepts writes.
		// NATS syncs parents only for directories it creates itself, and
		// the MkdirAll above pre-creates this chain. Without the syncs a
		// power loss could lose part or all of the store directory
		// (acknowledged events included) while the SQLite projection
		// survives.
		if err := syncChain(storeDir); err != nil {
			return nil, err
		}
		// Walk symlinks hop-by-hop so intermediate symlink parent directories
		// (e.g. a/link1 -> ../mid/link2 -> ../real) are also synced, and use
		// the walker's physical path (preserving the link's volume on Windows
		// for volume-less rooted targets).
		resolvedDir, err := syncIntermediateSymlinkParents(storeDir, syncChain)
		if err != nil {
			return nil, err
		}
		if err := syncChain(resolvedDir); err != nil {
			return nil, err
		}
		for _, p := range traversedParents {
			if err := syncChain(p); err != nil {
				return nil, err
			}
		}
		// Resolve the store path before creating the JetStream child so the
		// child and its syncs follow the resolved target (not the configured
		// symlink): a deployment may swap the symlink after the earlier
		// resolution, and NATS is later given resolvedDir, so preparing the
		// child under the unresolved path would leave it un-synced for the
		// store NATS actually uses.
		jetstreamDir := filepath.Join(resolvedDir, "jetstream")
		if err := os.MkdirAll(jetstreamDir, 0o700); err != nil {
			return nil, fmt.Errorf("create jetstream store dir %q: %w", jetstreamDir, err)
		}
		if cfg.ClearData && explicitStoreDir {
			bumpResetRev(reservationKey, reservation)
		}
		if err := syncDir(resolvedDir); err != nil {
			return nil, err
		}
		// If the jetstream child is (or contains) a symlink, sync the
		// resolved ancestor chain too: the entry that must be durable
		// may live in the redirect target's parent, not in storeDir.
		resolvedJetstreamDir, err := syncIntermediateSymlinkParents(jetstreamDir, syncChain)
		if err != nil {
			return nil, err
		}
		if err := syncChain(resolvedJetstreamDir); err != nil {
			return nil, err
		}
		// Pass the verified resolved path (whose ancestor chain passed
		// durability checks) to both NATS server instances instead of
		// reopening the configured alias.
		// The reservation was acquired on the configured storeDir before
		// resolution; if resolving swapped the symlink, NATS will open
		// resolvedDir, so re-acquire the reservation for the resolved target
		// and release the original, keeping one reservation for the store the
		// server actually opens. Re-reserving waits out any concurrent owner
		// instead of opening under a stale reservation.
		if resolvedDir != storeDir {
			// Handle-derived (see statDirForIdentity): this info is
			// assigned to the reservation under storeReserveMu below.
			info, statErr := statDirForIdentityBounded(filepath.Join(resolvedDir, "jetstream"), freshDeadline())
			if statErr != nil {
				return nil, fmt.Errorf("%w: %w: %s", errStoreBusy, statErr, resolvedDir)
			}
			newKey, newInfo, keyErr2 := storeReservationKeyBounded(resolvedDir, freshDeadline())
			if keyErr2 != nil {
				return nil, fmt.Errorf("%w: %w: %s", errStoreBusy, keyErr2, resolvedDir)
			}
			if newKey != reservationKey {
				if releaseStore != nil {
					releaseStore()
				}
				if reservation2, release2, grantedKey, rerr := reserveStore(newKey, newInfo, timeout, resolvedDir); rerr != nil {
					return nil, rerr
				} else {
					reservation, releaseStore, reservationKey = reservation2, release2, grantedKey
				}
				// Re-run durability sync checks with a fresh cache under
				// the resolved reservation in case a concurrent reset
				// recreated directories while we waited to transfer.
				clear(synced)
				if err := syncChain(resolvedDir); err != nil {
					return nil, err
				}
				jetstreamDir := filepath.Join(resolvedDir, "jetstream")
				if err := os.MkdirAll(jetstreamDir, 0o700); err != nil {
					return nil, fmt.Errorf("create jetstream store dir %q: %w", jetstreamDir, err)
				}
				if cfg.ClearData && explicitStoreDir {
					bumpResetRev(reservationKey, reservation)
				}
				if err := syncDir(resolvedDir); err != nil {
					return nil, err
				}
				resolvedJetstreamDir, err := syncIntermediateSymlinkParents(jetstreamDir, syncChain)
				if err != nil {
					return nil, err
				}
				if err := syncChain(resolvedJetstreamDir); err != nil {
					return nil, err
				}
			} else {
				// Same key but the symlink target changed: refresh the
				// backing identity to the resolved inode. The logical path
				// walk is bounded and must succeed before the reservation is
				// refreshed.
				if err := refreshResolvedReservationIdentity(reservationKey, reservation, info, resolvedDir, freshDeadline()); err != nil {
					return nil, fmt.Errorf("%w: %w: %s", errStoreBusy, err, resolvedDir)
				}
			}
		}
		storeDir = resolvedDir
		// After ensuring storeDir and its jetstream child exist, publish the
		// current reservation key and backing identity atomically under the
		// reservation mutex (and clear resetting on an explicit reset). On a
		// normal first start where jetstream did not yet exist, the earlier
		// reservation held an ancestor or storeDir key; refreshing it ensures
		// a concurrent retry (including after timeout while init/shutdown is
		// still running) contends with this owner instead of bypassing it.
		if reservation != nil {
			newKey, newInfo, keyErr := storeReservationKeyBounded(storeDir, freshDeadline())
			if keyErr != nil {
				return nil, fmt.Errorf("%w: %w: %s", errStoreBusy, keyErr, storeDir)
			}
			if newInfo == nil {
				return nil, fmt.Errorf("%w: %s", errStoreBusy, newKey)
			}
			{
				// Resolve the logical JetStream path and re-stat the
				// JetStream child before taking the mutex: both walk the
				// filesystem, and holding the process-wide mutex across
				// them would stall unrelated starts and reservation
				// cleanup behind this store's I/O on the ordinary
				// uncontended startup path. Only the map and reservation
				// fields are mutated under the lock below.
				_, publishTail, _ := strings.Cut(newKey, "\x00")
				publishKey := newKey
				// Bound the logical path walk: a stalled symlink walk
				// must fail busy by the publication deadline instead
				// of blocking Start past it (review 6534150863 Major
				// 5076934511). No pre-watch exists yet at this site.
				pubDeadline0 := freshDeadline()
				publishJS, jsErr0 := logicalJetstreamPathBounded(storeDir, pubDeadline0)
				if jsErr0 != nil {
					return nil, fmt.Errorf("%w: %s", errStoreBusy, newKey)
				}
				// Register publication watches BEFORE snapshotting the
				// JetStream child: a concurrent replacement that publishes
				// between the stat and the watch would otherwise have its
				// revision captured as the snapshot baseline while the
				// snapshot still describes the old directory, letting this
				// start pass the conflict check against the replacement's
				// reservation and open the same store twice. Watching
				// first means any intervening publication bumps the
				// revision past the captured baseline and forces a retry
				// with a fresh snapshot (or busy on exhaustion). The
				// watch set includes every reservation-map key that
				// currently denotes this logical target (see
				// publicationAliasKeys): a replacement may be
				// reserved and published through an alias spelling
				// (wrapper vs procfs child, bind mount, case variant)
				// under a different key, and only that key's revision
				// changes when it publishes.
				pubDeadline := freshDeadline()
				aliasKeys, publishJS, publishRevs, publishEpochs, publishAliasCapture, freshJSInfo, freshJSErr, aliasErr := beginPublicationWatch(publishKey, storeDir, pubDeadline)
				if aliasErr != nil {
					return nil, fmt.Errorf("%w: %s", errStoreBusy, newKey)
				}
				var moveErr error
				watchActive := true
				defer func() {
					if watchActive {
						storeReserveMu.Lock()
						unwatchPublicationAliasesLocked(aliasKeys)
						storeReserveMu.Unlock()
					}
				}()
				// provenGlobalRev is the global revision the last successful
				// unrelated-bump proof covered for the current watch.
				// reregisterWatch resets it to each new capture's revision: a
				// stale proven revision whose log tail pruning already dropped
				// would fail every incremental proof and trap this commit path
				// in retries (Cubic 6538330503 P1).
				var provenGlobalRev uint64
				reregisterWatch := func() bool {
					storeReserveMu.Lock()
					unwatchPublicationAliasesLocked(aliasKeys)
					storeReserveMu.Unlock()
					watchActive = false
					var rerr error
					aliasKeys, publishJS, publishRevs, publishEpochs, publishAliasCapture, freshJSInfo, freshJSErr, rerr = beginPublicationWatch(publishKey, storeDir, pubDeadline)
					if rerr != nil {
						moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
						return false
					}
					watchActive = true
					provenGlobalRev = publishAliasCapture.globalRev
					return true
				}
				// Re-resolve and re-stat until the watched alias
				// revision is stable across the snapshot window: a
				// concurrent reset that publishes a new identity for
				// the same store in between must not be overwritten
				// by this stale snapshot. Resetting-target probes and
				// the final JetStream stat run outside storeReserveMu;
				// the commit lock re-verifies revisions, epochs,
				// candidate states, and backing identities purely in
				// memory. Bounded retries keep a pathological same-
				// store pin from spinning forever; on exhaustion
				// publication fails busy.
				type resetCandidateItem struct {
					res   *storeReservation
					state targetProbeState
				}
			attemptLoop:
				for attempt := 0; attempt < 4; attempt++ {
					// The revision check alone cannot see a reservation
					// created through an alias spelling after the watch
					// was registered: its key was never watched, so its
					// publication leaves every captured revision
					// unchanged. publicationSnapshotValidWithDeadline
					// re-derives the alias set (probing outside the
					// mutex) and treats a late alias key as invalidating
					// the snapshot.
					valid, seenCandidates := publicationSnapshotValidWithDeadline(publishKey, storeDir, publishJS, aliasKeys, publishRevs, publishEpochs, publishAliasCapture, freshJSInfo, pubDeadline)
					if !valid {
						if attempt == 3 {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if !reregisterWatch() {
							break
						}
						continue
					}
					// Snapshot resetting candidates under the lock and
					// evaluate sameReservationTargetBounded outside it
					// so a stalled resetting store never holds
					// storeReserveMu.
					var resetCandidates []resetCandidateItem
					storeReserveMu.Lock()
					for _, candidate := range storeReservations {
						if candidate == reservation || candidate == nil || !candidate.resetting {
							continue
						}
						resetCandidates = append(resetCandidates, resetCandidateItem{
							res: candidate,
							state: targetProbeState{
								tail:          candidate.tail,
								resetting:     true,
								resetRev:      candidate.resetRev,
								gen:           candidate.gen,
								root:          candidate.root,
								storeDir:      candidate.storeDir,
								jetstreamPath: candidate.jetstreamPath,
								hasInfo:       candidate.info != nil,
								callLogicalJS: publishJS,
							},
						})
					}
					storeReserveMu.Unlock()
					probedReset := make(map[*storeReservation]targetProbeState, len(resetCandidates))
					resetProbeDeadline := probeDeadlineFor(pubDeadline)
					for _, rc := range resetCandidates {
						same, targetErr := sameReservationTargetBounded(&storeReservation{
							tail:          rc.state.tail,
							resetting:     true,
							resetRev:      rc.state.resetRev,
							gen:           rc.state.gen,
							root:          rc.state.root,
							storeDir:      rc.state.storeDir,
							jetstreamPath: rc.state.jetstreamPath,
						}, storeDir, publishJS, resetProbeDeadline)
						if targetErr != nil || same {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						probedReset[rc.res] = rc.state
					}
					if moveErr != nil {
						break
					}
					// Refresh our own JetStream snapshot outside the
					// mutex before committing. Re-resolve the logical JetStream path
					// after the stat: an external retarget of storeDir or its
					// jetstream symlink between watch registration and this stat does
					// not bump any reservation revision, so without this check the
					// commit below could pair the old publishJS with the new target's
					// identity. A changed path restarts the snapshot window with a
					// fresh watch (filesystem resolution stays outside
					// storeReserveMu, as here).
					// Handle-derived (see statDirForIdentity): newInfo is
					// compared under storeReserveMu in the commit scan
					// and stored on the reservation, so it must never be
					// a lazy Windows os.Stat result.
					storeReserveMu.Lock()
					pubStatScope := publicationStatScopeLocked()
					storeReserveMu.Unlock()
					freshJSInfo, freshJSErr = statDirForIdentityBoundedScoped(filepath.Join(storeDir, "jetstream"), pubDeadline, pubStatScope)
					if freshJSErr == nil {
						// Fresh-scope recheck (review 6540701191 Major
						// 5082441742): this window opened at the stat
						// above, so the recheck must not join a
						// same-path leader that captured publishJS
						// before an external retarget; joining one
						// would pair the old publishJS with the fresh
						// stat's new identity below.
						currentJS, currentJSErr := logicalJetstreamPathBoundedScoped(storeDir, pubDeadline, logicalJetstreamPathScope())
						if currentJSErr != nil {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if currentJS != publishJS {
							if attempt == 3 {
								moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
								break
							}
							if !reregisterWatch() {
								break
							}
							continue
						}
					}
					if freshJSErr != nil {
						moveErr = fmt.Errorf("stat jetstream store dir %q: %w", filepath.Join(storeDir, "jetstream"), freshJSErr)
						break
					}
					newInfo = freshJSInfo
					newID := identityOf(newInfo)
					watchedSet := make(map[string]struct{}, len(aliasKeys))
					for _, ak := range aliasKeys {
						watchedSet[ak] = struct{}{}
					}
					needsRetry := false
					// changedWasReset collects wasReset candidates whose
					// recorded state changed (or was absent) since snapshot
					// validation. Their completed reset may be unrelated
					// churn; before retrying over them, the commit proves
					// below (outside the lock, then revalidated under it)
					// that none denotes this store.
					var changedWasReset []reservationSnapshot
					// changedResettingCommit collects resetting candidates whose
					// state changed (or was absent) since their negative probe.
					// Before retrying over them, the commit proves independence
					// outside the lock and revalidates under it, so unrelated
					// resetRev churn in the commit window cannot exhaust the
					// four attempts (review 6534150863 Minor 5076934556).
					var changedResettingCommit []reservationSnapshot
					// A process-wide alias-mutation advance since the
					// snapshot (unrelated publications included) must
					// not invalidate it when every bumped target is
					// proven unrelated; prove that outside the lock,
					// then re-check the scoped counters under it.
					provenUnrelated, provenRev := publicationGlobalRevProvenUnrelated(publishAliasCapture, publishJS, probeDeadlineFor(pubDeadline))
					provenGlobalRev = provenRev
					if !provenUnrelated {
						if attempt == 3 {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if !reregisterWatch() {
							break
						}
						continue
					}
					// Re-check the captured revisions/epochs atomically
					// with the publication below: a same-target release
					// or publication between validation and this lock
					// hold must retry with a fresh snapshot instead of
					// publishing the stale one. A global advance after
					// the proof above (including one scoped to a
					// different string naming this live directory) is
					// proven incrementally outside the lock and only
					// then accepted under it, so unrelated bumps do
					// not retry solely for advancing the counter.
					for {
						storeReserveMu.Lock()
						if !publicationRevisionsUnchangedLocked(publishRevs) || !publicationEpochsUnchangedLocked(publishEpochs) || !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) {
							storeReserveMu.Unlock()
							if attempt == 3 {
								moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
								break
							}
							if !reregisterWatch() {
								break
							}
							continue attemptLoop
						}
						if publicationGlobalRevProvenThroughLocked(provenGlobalRev) {
							break
						}
						storeReserveMu.Unlock()
						provenNewer, newerRev := publicationGlobalRevProvenUnrelatedSince(publishAliasCapture, provenGlobalRev, publishJS, probeDeadlineFor(pubDeadline))
						if !provenNewer {
							if attempt == 3 {
								moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
								break
							}
							if !reregisterWatch() {
								break
							}
							continue attemptLoop
						}
						provenGlobalRev = newerRev
					}
					if moveErr != nil {
						break
					}
					if !publicationRevisionsUnchangedLocked(publishRevs) || !publicationEpochsUnchangedLocked(publishEpochs) || !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) || !publicationGlobalRevProvenThroughLocked(provenGlobalRev) {
						storeReserveMu.Unlock()
						if attempt == 3 {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if !reregisterWatch() {
							break
						}
						continue
					}
					// Membership revalidation under the commit lock:
					// a same-target reservation inserted after the
					// watch began (gen newer than the capture) whose
					// stored JetStream path denotes publishJS, or
					// whose key was never watched while its stored
					// identity matches the fresh stat, invalidates
					// this snapshot. The scan below handles
					// resetting/wasReset candidates via their probe
					// proofs; this check covers settled insertions
					// that arrived during the unlocked validation
					// probes and are absent from seenCandidates.
					// Unrelated insertions (different stored path and
					// different identity) leave the snapshot valid.
					// A post-capture same-tail insertion with no
					// comparable cached identity cannot be proven
					// unrelated in memory (Cubic review 6540013761
					// P1): retry conservatively with a fresh watch,
					// whose validation probes it live, rather than
					// publishing over a possible alias. Unrelated
					// stores carry comparable identities (handle-
					// derived info on both sides) and stay valid.
					for candKey, candidate := range storeReservations {
						if candidate == nil || candidate == reservation {
							continue
						}
						if candidate.gen <= publishAliasCapture.genSeq {
							continue
						}
						if candidate.resetting {
							continue
						}
						if publishJS != "" && candidate.jetstreamPath != "" && candidate.jetstreamPath == publishJS {
							if _, watched := watchedSet[candKey]; !watched {
								needsRetry = true
								break
							}
						}
						if tailsMatch(candidate.tail, publishTail) {
							if _, watched := watchedSet[candKey]; !watched {
								if (newID != (identityKey{}) && candidate.identity == newID) || (candidate.info != nil && newInfo != nil && os.SameFile(newInfo, candidate.info)) {
									needsRetry = true
									break
								}
								if !identitiesComparableInMemory(newID, newInfo, candidate) {
									needsRetry = true
									break
								}
							}
						}
					}
					if needsRetry {
						storeReserveMu.Unlock()
						if attempt == 3 {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if !reregisterWatch() {
							break
						}
						continue
					}
					existing, stillOurs := storeReservations[reservationKey]
					if !stillOurs || existing != reservation {
						// Our reservation was displaced while snapshotting
						// (a replacement start published under a distinct
						// identity-qualified key). The snapshot cannot be
						// trusted: retry with a fresh one so the conflict
						// scan below runs against the replacement, or fail
						// busy on exhaustion instead of publishing over it.
						storeReserveMu.Unlock()
						if attempt == 3 {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if !reregisterWatch() {
							break
						}
						continue
					}
					for candKey, candidate := range storeReservations {
						if candidate == existing || candidate == nil {
							continue
						}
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
							if prev, ok := probedReset[candidate]; !ok || prev != curState {
								changedResettingCommit = append(changedResettingCommit, snapshotPublicationCandidateLocked(candKey, candidate))
								continue
							}
						} else if candidate.wasReset {
							seenState, ok := seenCandidates[candidate]
							if !ok || !publicationSeenStateMatches(seenState, candKey, candidate) {
								changedWasReset = append(changedWasReset, snapshotPublicationCandidateLocked(candKey, candidate))
								continue
							}
						} else if _, wasProbedReset := probedReset[candidate]; wasProbedReset {
							needsRetry = true
							break
						}
						if candidate.jetstreamPath != "" && candidate.jetstreamPath == publishJS {
							if _, watched := watchedSet[candKey]; !watched {
								needsRetry = true
								break
							}
						}
						if !tailsMatch(candidate.tail, publishTail) {
							continue
						}
						if (newID != (identityKey{}) && candidate.identity == newID) || (candidate.info != nil && os.SameFile(newInfo, candidate.info)) {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
					}
					if needsRetry {
						storeReserveMu.Unlock()
						if attempt == 3 {
							moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							break
						}
						if !reregisterWatch() {
							break
						}
						continue
					}
					var newlyResettingAfterProof []reservationSnapshot
					if moveErr == nil && len(changedResettingCommit) > 0 {
						// A resetting candidate changed state (resetRev advanced
						// or a field moved) after its negative probe. Prove its
						// independence outside the lock with the bounded target
						// comparison plus alias resolution, then revalidate
						// under the lock that every snapshotted candidate is
						// unchanged and no new resetting doubt appeared; any
						// doubt retries with a fresh snapshot. Candidates that
						// may alias the publish target keep failing closed
						// through resettingCandidatesProvenUnrelated.
						storeReserveMu.Unlock()
						resetProven := resettingCandidatesProvenUnrelated(changedResettingCommit, publishKey, publishTail, storeDir, publishJS, newInfo, probeDeadlineFor(pubDeadline))
						var resetProvenGlobalRev uint64
						if resetProven {
							proven, rev := publicationGlobalRevProvenUnrelated(publishAliasCapture, publishJS, probeDeadlineFor(pubDeadline))
							if !proven {
								resetProven = false
							} else {
								resetProvenGlobalRev = rev
							}
						}
						if resetProven {
							// The snapshot proof reads stored fields; also require
							// a live negative target comparison against the
							// current candidate state, mirroring the pre-commit
							// resetting probes.
							for _, snap := range changedResettingCommit {
								same, targetErr := sameReservationTargetBounded(&storeReservation{
									tail:          snap.tail,
									resetting:     snap.resetting,
									resetRev:      snap.resetRev,
									gen:           snap.gen,
									root:          snap.root,
									storeDir:      snap.storeDir,
									jetstreamPath: snap.jetstreamPath,
								}, storeDir, publishJS, probeDeadlineFor(pubDeadline))
								if targetErr != nil || same {
									resetProven = false
									break
								}
							}
						}
						if resetProven {
							// Advance the proven revision incrementally until the
							// commit-lock recheck passes. Track lock ownership
							// exactly: each iteration leaves the lock held (success)
							// or released (failure), so validation below re-locks only
							// when released and never double-locks. A rejected
							// incremental proof routes through the bounded retry
							// instead of exiting the attempt loop with moveErr nil.
							lockHeld := false
							for {
								storeReserveMu.Lock()
								if publicationGlobalRevProvenThroughLocked(resetProvenGlobalRev) {
									lockHeld = true
									break
								}
								storeReserveMu.Unlock()
								provenNewer, newerRev := publicationGlobalRevProvenUnrelatedSince(publishAliasCapture, resetProvenGlobalRev, publishJS, probeDeadlineFor(pubDeadline))
								if !provenNewer {
									resetProven = false
									break
								}
								resetProvenGlobalRev = newerRev
							}
							if !resetProven {
								if attempt == 3 {
									moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
									break
								}
								if !reregisterWatch() {
									break
								}
								continue attemptLoop
							}
							if !lockHeld {
								storeReserveMu.Lock()
							}
						} else {
							storeReserveMu.Lock()
						}
						if !publicationRevisionsUnchangedLocked(publishRevs) || !publicationEpochsUnchangedLocked(publishEpochs) || !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) || (resetProven && !publicationGlobalRevProvenThroughLocked(resetProvenGlobalRev)) {
							resetProven = false
						}
						if current, stillOurs := storeReservations[reservationKey]; !stillOurs || current != existing {
							resetProven = false
						}
						if resetProven {
							for _, snap := range changedResettingCommit {
								current, ok := storeReservations[snap.key]
								// Rev-only acceptance (review 6540105231 Minor
								// 5081936940): a proven candidate whose resetRev
								// advanced during the unlocked proof still denotes
								// the different store the proof established; every
								// other field must still match exactly.
								if !ok || !publicationProvenSnapshotMatchesLocked(snap, snap.key, current) {
									resetProven = false
									break
								}
							}
						}
						if resetProven {
							// Repeat the resetting/late-alias/identity checks
							// after the unlocked proof, exempting only the
							// proven candidates (revalidated unchanged above).
							for candKey, candidate := range storeReservations {
								if candidate == existing || candidate == nil {
									continue
								}
								provenSnap := false
								for _, snap := range changedResettingCommit {
									if snap.res == candidate && snap.key == candKey {
										provenSnap = true
										break
									}
								}
								if candidate.resetting {
									// Proven snapshots are exempt;
									// every other candidate must pass
									// the production rescan gate: a
									// candidate that finished its reset
									// during the proof must match the
									// seen state recorded at validation,
									// exactly as the wasReset rescan
									// below does (review 6536826968
									// Minor 5079133756).
									if provenSnap {
										continue
									}
									if !publicationResettingRescanPassesLocked(candidate, candKey, probedReset, seenCandidates, publishJS) {
										// Newly-resetting or changed candidate not in
										// the proven set: collect it for the bounded
										// re-prove below instead of failing the
										// attempt (review 6540105231 Minor
										// 5081936940). It is NOT skipped past the
										// checks that follow: the candidate still
										// runs the late-alias and identity checks
										// here, and the re-prove must establish
										// independence before publication proceeds
										// (review 6540701191 Major 5082441748).
										newlyResettingAfterProof = append(newlyResettingAfterProof, snapshotPublicationCandidateLocked(candKey, candidate))
									}
								} else if !publicationResettingRescanPassesLocked(candidate, candKey, probedReset, seenCandidates, publishJS) {
									resetProven = false
									break
								}
								if candidate.jetstreamPath != "" && candidate.jetstreamPath == publishJS {
									if _, watched := watchedSet[candKey]; !watched {
										resetProven = false
										break
									}
								}
								if !tailsMatch(candidate.tail, publishTail) {
									continue
								}
								if (newID != (identityKey{}) && candidate.identity == newID) || (candidate.info != nil && os.SameFile(newInfo, candidate.info)) {
									if !provenSnap {
										resetProven = false
										break
									}
								}
							}
						}
						if !resetProven {
							storeReserveMu.Unlock()
							if attempt == 3 {
								moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
								break
							}
							if !reregisterWatch() {
								break
							}
							continue
						}
						if len(newlyResettingAfterProof) > 0 {
							// Bounded re-prove for candidates collected by the
							// post-proof rescan above (review 6540701191 Major
							// 5082441748): they entered (or changed) resetting
							// after the first proof, so none of them may publish
							// over this store until proven unrelated. Prove them
							// outside the lock, then revalidate under it that
							// each is unchanged (rev-only advances accepted via
							// publicationProvenSnapshotMatchesLocked), that the
							// original proven set still matches, and that no
							// further resetting doubt appeared. Any doubt retries
							// with a fresh snapshot (busy on exhaustion). A
							// candidate proven unrelated here keeps its
							// progress: the proven set is carried into the
							// fallthrough below, so unrelated reset churn in
							// the establishment window does not exhaust the attempts.
							storeReserveMu.Unlock()
							newlyProven := resettingCandidatesProvenUnrelated(newlyResettingAfterProof, publishKey, publishTail, storeDir, publishJS, newInfo, probeDeadlineFor(pubDeadline))
							if newlyProven {
								for _, snap := range newlyResettingAfterProof {
									same, targetErr := sameReservationTargetBounded(&storeReservation{
										tail:          snap.tail,
										resetting:     snap.resetting,
										resetRev:      snap.resetRev,
										gen:           snap.gen,
										root:          snap.root,
										storeDir:      snap.storeDir,
										jetstreamPath: snap.jetstreamPath,
									}, storeDir, publishJS, probeDeadlineFor(pubDeadline))
									if targetErr != nil || same {
										newlyProven = false
										break
									}
								}
							}
							if !newlyProven {
								if attempt == 3 {
									moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
									break
								}
								if !reregisterWatch() {
									break
								}
								continue attemptLoop
							}
							storeReserveMu.Lock()
							if !publicationRevisionsUnchangedLocked(publishRevs) || !publicationEpochsUnchangedLocked(publishEpochs) || !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) || !publicationGlobalRevProvenThroughLocked(resetProvenGlobalRev) {
								newlyProven = false
							}
							if current, stillOurs := storeReservations[reservationKey]; !stillOurs || current != existing {
								newlyProven = false
							}
							if newlyProven {
								for _, snap := range newlyResettingAfterProof {
									current, ok := storeReservations[snap.key]
									if !ok || !publicationProvenSnapshotMatchesLocked(snap, snap.key, current) {
										newlyProven = false
										break
									}
								}
							}
							if newlyProven {
								for _, snap := range changedResettingCommit {
									current, ok := storeReservations[snap.key]
									if !ok || !publicationProvenSnapshotMatchesLocked(snap, snap.key, current) {
										newlyProven = false
										break
									}
								}
							}
							if newlyProven {
								// Repeat the complete candidate conflict scan after
								// the re-proof (Cubic 6540781101 P1): a settled alias
								// reservation admitted during the unlocked proof does
								// not enter changedWasReset (that set is collected
								// before this branch) and is not resetting, so a
								// resetting-only rescan would let this publisher commit
								// over the same store. Exempt only candidates proven
								// unrelated here or in the first proof (revalidated
								// unchanged above); every other candidate must pass
								// the late-alias and backing-identity checks exactly
								// as in the first pass, plus the resetting/wasReset
								// rescan gate. Any doubt retries with a fresh snapshot.
								for candKey, candidate := range storeReservations {
									if candidate == existing || candidate == nil {
										continue
									}
									provenSnap := false
									for _, snap := range changedResettingCommit {
										if snap.res == candidate && snap.key == candKey && publicationProvenSnapshotMatchesLocked(snap, candKey, candidate) {
											provenSnap = true
											break
										}
									}
									if !provenSnap {
										for _, snap := range newlyResettingAfterProof {
											if snap.res == candidate && snap.key == candKey && publicationProvenSnapshotMatchesLocked(snap, candKey, candidate) {
												provenSnap = true
												break
											}
										}
									}
									if provenSnap {
										continue
									}
									if !publicationResettingRescanPassesLocked(candidate, candKey, probedReset, seenCandidates, publishJS) {
										newlyProven = false
										break
									}
									if candidate.jetstreamPath != "" && candidate.jetstreamPath == publishJS {
										if _, watched := watchedSet[candKey]; !watched {
											newlyProven = false
											break
										}
									}
									if !tailsMatch(candidate.tail, publishTail) {
										continue
									}
									if (newID != (identityKey{}) && candidate.identity == newID) || (candidate.info != nil && os.SameFile(newInfo, candidate.info)) {
										newlyProven = false
										break
									}
								}
							}
							if !newlyProven {
								storeReserveMu.Unlock()
								if attempt == 3 {
									moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
									break
								}
								if !reregisterWatch() {
									break
								}
								continue attemptLoop
							}
							// Carry the proven candidates into the proven set so
							// the wasReset proof below exempts exactly the
							// candidates established independent here.
							changedResettingCommit = append(changedResettingCommit, newlyResettingAfterProof...)
						}
						// Proven independent and unchanged: fall through with
						// the lock still held. The wasReset proof below (when
						// needed) re-checks the resetting candidates it sees.
					}
					if moveErr == nil && len(changedWasReset) > 0 {
						// A wasReset candidate changed state (or was
						// absent) since validation. Its completed reset
						// may be unrelated churn on another store, which
						// must not exhaust this publisher's retries, but
						// it may also denote this store through an alias
						// spelling. Prove unrelatedness outside the lock
						// with the same alias resolution the watch uses,
						// then revalidate under the lock that every
						// snapshotted candidate is unchanged and no new
						// wasReset candidate appeared; any doubt retries
						// with a fresh snapshot (or fails busy).
						storeReserveMu.Unlock()
						proven := wasResetCandidatesProvenUnrelated(changedWasReset, publishKey, publishTail, storeDir, publishJS, newInfo, probeDeadlineFor(pubDeadline))
						if proven {
							ok, rev := publicationGlobalRevProvenUnrelated(publishAliasCapture, publishJS, probeDeadlineFor(pubDeadline))
							if !ok {
								proven = false
							} else {
								provenGlobalRev = rev
							}
						}
						if proven {
							// As in the resetting branch above: track lock ownership
							// so success reaches validation with exactly one lock
							// hold, and a rejected incremental proof routes through
							// the bounded retry instead of exiting with moveErr nil.
							lockHeld := false
							for {
								storeReserveMu.Lock()
								if publicationGlobalRevProvenThroughLocked(provenGlobalRev) {
									lockHeld = true
									break
								}
								storeReserveMu.Unlock()
								provenNewer, newerRev := publicationGlobalRevProvenUnrelatedSince(publishAliasCapture, provenGlobalRev, publishJS, probeDeadlineFor(pubDeadline))
								if !provenNewer {
									proven = false
									break
								}
								provenGlobalRev = newerRev
							}
							if !proven {
								if attempt == 3 {
									moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
									break
								}
								if !reregisterWatch() {
									break
								}
								continue attemptLoop
							}
							if !lockHeld {
								storeReserveMu.Lock()
							}
						} else {
							storeReserveMu.Lock()
						}
						if !publicationRevisionsUnchangedLocked(publishRevs) || !publicationEpochsUnchangedLocked(publishEpochs) || !publicationAliasRevUnchangedLocked(publishAliasCapture, publishJS) || (proven && !publicationGlobalRevProvenThroughLocked(provenGlobalRev)) {
							proven = false
						}
						if current, stillOurs := storeReservations[reservationKey]; !stillOurs || current != existing {
							proven = false
						}
						if proven {
							for _, snap := range changedWasReset {
								current, ok := storeReservations[snap.key]
								if !ok || !publicationCandidateSnapshotMatches(snap, current) {
									proven = false
									break
								}
							}
						}
						if proven {
							// Repeat the complete conflict check after the
							// unlocked proof (review 6522499400 Major
							// 5067356919): the first pass ran before the
							// unlock, so a reservation admitted during the
							// proof window is invisible to it. Candidates
							// snapshotted for the proof are exempt from the
							// wasReset seen-state check (they were proven
							// unrelated and revalidated unchanged above);
							// every other candidate must still pass the
							// resetting, late-alias, and backing-identity
							// checks exactly as in the first pass. Any doubt
							// forces a fresh snapshot instead of publishing
							// over it.
							for candKey, candidate := range storeReservations {
								if candidate == existing || candidate == nil {
									continue
								}
								snapshotted := false
								for _, snap := range changedWasReset {
									if snap.res == candidate && snap.key == candKey {
										snapshotted = true
										break
									}
								}
								if candidate.resetting {
									if snapshotted {
										proven = false
										break
									}
									// A resetting candidate proven independent in
									// the commit-window proof above is exempt here
									// only while its proof snapshot still matches
									// the live candidate: the wasReset proof in
									// this block unlocked, so re-check the
									// snapshot instead of trusting the earlier
									// exemption blindly.
									provenResetting := false
									for _, rsnap := range changedResettingCommit {
										// Rev-only acceptance applies here too: a
										// proven candidate whose resetRev advanced
										// during either unlocked proof still denotes
										// the different store the proof established.
										if rsnap.res == candidate && rsnap.key == candKey && publicationProvenSnapshotMatchesLocked(rsnap, candKey, candidate) {
											provenResetting = true
											break
										}
									}
									if provenResetting {
										continue
									}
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
									if prev, ok := probedReset[candidate]; !ok || prev != curState {
										proven = false
										break
									}
								} else if candidate.wasReset {
									if !snapshotted {
										seenState, ok := seenCandidates[candidate]
										if !ok || !publicationSeenStateMatches(seenState, candKey, candidate) {
											proven = false
											break
										}
									}
								} else if _, wasProbedReset := probedReset[candidate]; wasProbedReset {
									proven = false
									break
								}
								if candidate.jetstreamPath != "" && candidate.jetstreamPath == publishJS {
									if _, watched := watchedSet[candKey]; !watched {
										proven = false
										break
									}
								}
								if !tailsMatch(candidate.tail, publishTail) {
									continue
								}
								if (newID != (identityKey{}) && candidate.identity == newID) || (candidate.info != nil && os.SameFile(newInfo, candidate.info)) {
									proven = false
									break
								}
							}
						}
						if !proven {
							storeReserveMu.Unlock()
							if attempt == 3 {
								moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
								break
							}
							if !reregisterWatch() {
								break
							}
							continue
						}
						// Proven unrelated and unchanged: fall through to
						// the publish below with the lock still held. The
						// complete conflict check was repeated above
						// after the unlocked proof; candidates proven
						// unrelated cannot match newInfo (alias resolution
						// compares live identity for same-tail candidates),
						// and every other candidate passed the repeated
						// resetting, late-alias, and backing-identity
						// checks under this lock hold.
					}
					if moveErr == nil && newKey != reservationKey {
						targetKey := newKey
						if other, occupied := storeReservations[targetKey]; occupied && other != existing {
							if other.resetting || !identitiesComparableInMemory(newID, newInfo, other) || !identityPositivelyDistinct(newID, newInfo, other) {
								moveErr = fmt.Errorf("%w: %s", errStoreBusy, newKey)
							} else {
								// Keep the displaced live reservation discoverable
								// under its original key by storing this reservation
								// under a unique displaced key.
								targetKey = displacedReservationKeyLocked(newKey, newID)
							}
						}
						if moveErr == nil {
							sourceKey := reservationKey
							delete(storeReservations, reservationKey)
							reservationKey = targetKey
							storeReservations[reservationKey] = existing
							if sourceKey != publishKey {
								bumpReservationsRevLocked(sourceKey)
								deleteReservationsRevLocked(sourceKey)
							}
							bumpReservationsRevLocked(publishKey)
							// A moved-key publication that completed a ClearData
							// reset removed the publisher's pre-reset directory:
							// record it alongside the new child so a nested
							// publisher whose directory was the removal target
							// cannot prove this bump unrelated from the child
							// alone (CodeRabbit 6543157831 Major).
							removedTarget := ""
							if cfg.ClearData && explicitStoreDir && (existing.resetting || existing.wasReset) {
								removedTarget = existing.resetRemovedStorePath
								if removedTarget == "" {
									removedTarget = existing.jetstreamPath
								}
							}
							bumpAliasMutationRevForTargetWithRemovedLocked(publishJS, removedTarget)
							bumpReservationMembershipRevLocked()
							existing.root, existing.tail, _ = strings.Cut(newKey, "\x00")
							movedKey := reservationKey
							prevRelease := releaseStore
							releaseStore = func() {
								releaseReservation(movedKey, existing)
								if prevRelease != nil {
									prevRelease()
								}
							}
						}
					}
					if moveErr == nil {
						// A same-key publication can still change the backing
						// identity or complete a reset (newKey == reservationKey):
						// bump this key's revision so a concurrent publisher that
						// snapshotted the old identity retries instead of
						// publishing its stale snapshot over the refresh.
						identityChanged := newID != existing.identity || (existing.info == nil) != (newInfo == nil) || (existing.info != nil && newInfo != nil && !os.SameFile(newInfo, existing.info))
						if identityChanged || (cfg.ClearData && explicitStoreDir && existing.resetting) {
							bumpReservationsRevLocked(publishKey)
							// Record the removal target when this publication
							// completes a ClearData reset (see the moved-key
							// bump above): a nested reset removes its parent
							// directory while publishing a different child, so
							// the child alone cannot prove independence to a
							// publisher of the removed directory.
							removedTarget := ""
							if cfg.ClearData && explicitStoreDir && (existing.resetting || existing.wasReset) {
								removedTarget = existing.resetRemovedStorePath
								if removedTarget == "" {
									removedTarget = existing.jetstreamPath
								}
							}
							bumpAliasMutationRevForTargetWithRemovedLocked(publishJS, removedTarget)
						}
						existing.info = newInfo
						existing.identity = newID
						existing.storeDir = storeDir
						existing.jetstreamPath = publishJS
						if cfg.ClearData && explicitStoreDir {
							existing.resetting = false
						}
					}
					storeReserveMu.Unlock()
					break
				}
				if moveErr != nil {
					return nil, moveErr
				}
			}
		}
	}

	// SyncAlways makes every JetStream write fsync before it is visible as
	// stored. That matches the SQLite store's synchronous=FULL projection
	// commits: without it a power loss could keep the projected item and
	// checkpoint while losing the underlying event record, and a later
	// replay would silently drop the item. The cost is one fsync per
	// published event, acceptable for this single-node embedded store.
	if storeDir != "" {
		// Skip the temporary init server when the jetstream directory is
		// readable and nonempty so the serving server does not perform a
		// second recovery of an existing store. Any directory read error
		// keeps the listener-free init path enabled.
		skipInitServer := false
		if entries, err := os.ReadDir(filepath.Join(storeDir, "jetstream")); err == nil && len(entries) > 0 {
			skipInitServer = true
		}
		if !skipInitServer {
			// Run JetStream initialization/migration with DontListen=true so
			// storeDir and storeDir/jetstream entries can be synced before
			// any TCP client can connect and publish to the migrated account.
			initOpts := &server.Options{
				ServerName: "ritastar",
				DontListen: true,
				JetStream:  true,
				StoreDir:   storeDir,
				SyncAlways: true,
				NoLog:      true,
				NoSigs:     true,
			}
			initNS, err := server.NewServer(initOpts)
			if err != nil {
				return nil, fmt.Errorf("create embedded NATS init server: %w", err)
			}
			deadline := time.Now().Add(timeout)
			startDone := make(chan struct{})
			go func() {
				defer close(startDone)
				initNS.Start()
			}()
			timer := time.NewTimer(timeout)
			ready := false
			timedOut := false
			select {
			case <-startDone:
				if !timer.Stop() {
					<-timer.C
				}
				if rem := time.Until(deadline); rem > 0 {
					ready = initNS.ReadyForConnections(rem)
				}
				if !ready && time.Until(deadline) <= 0 {
					timedOut = true
				}
			case <-timer.C:
				timedOut = true
			}
			if timedOut {
				// Startup may be blocked in synchronous filesystem I/O.
				// Join Start before Shutdown so JetStream state created
				// after the timeout is still cleaned up, and keep the
				// store reserved until that cleanup finishes.
				released = true // transfer reservation ownership to cleanup
				release := releaseStore
				go func() {
					<-startDone
					initNS.Shutdown()
					initNS.WaitForShutdown()
					if release != nil {
						release()
					}
				}()
				return nil, fmt.Errorf("embedded NATS init server did not become ready within %s", timeout)
			}
			shutdownDone := make(chan struct{})
			go func() {
				defer close(shutdownDone)
				initNS.Shutdown()
				initNS.WaitForShutdown()
			}()
			shutdownTimedOut := false
			if rem := time.Until(deadline); rem > 0 {
				shutdownTimer := time.NewTimer(rem)
				select {
				case <-shutdownDone:
					if !shutdownTimer.Stop() {
						<-shutdownTimer.C
					}
				case <-shutdownTimer.C:
					shutdownTimedOut = true
				}
			} else {
				shutdownTimedOut = true
			}
			if shutdownTimedOut {
				released = true // transfer reservation ownership to cleanup
				release := releaseStore
				go func() {
					<-shutdownDone
					if release != nil {
						release()
					}
				}()
				return nil, fmt.Errorf("embedded NATS init server did not become ready within %s", timeout)
			}
			if !ready {
				return nil, fmt.Errorf("embedded NATS init server did not become ready within %s", timeout)
			}
			if err := syncStoreDirsAfterInit(storeDir, syncDir); err != nil {
				return nil, err
			}
		}
	}

	opts := &server.Options{
		ServerName: "ritastar",
		Host:       host,
		Port:       port,
		JetStream:  true,
		StoreDir:   storeDir,
		SyncAlways: true,
		NoLog:      true,
		NoSigs:     true,
	}

	ns, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("create embedded NATS server: %w", err)
	}
	ns.Start()

	if !ns.ReadyForConnections(timeout) {
		ns.Shutdown()
		return nil, fmt.Errorf("embedded NATS server did not become ready within %s", timeout)
	}

	nc, err := nats.Connect(ns.ClientURL(),
		nats.Name("ritastar-app"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100*time.Millisecond),
	)
	if err != nil {
		ns.Shutdown()
		return nil, fmt.Errorf("connect to embedded NATS %s: %w", ns.ClientURL(), err)
	}

	log.Info("embedded NATS JetStream ready",
		slog.String("url", ns.ClientURL()),
		slog.String("store_dir", storeDir),
	)

	return &EmbeddedServer{
		server: ns,
		conn:   nc,
		logger: log,
	}, nil
}

// Conn returns the active *nats.Conn connected to the embedded server.
func (s *EmbeddedServer) Conn() *nats.Conn {
	return s.conn
}

// ClientURL returns the embedded NATS server client URL (useful for `nats` CLI inspection).
func (s *EmbeddedServer) ClientURL() string {
	if s == nil || s.server == nil {
		return ""
	}
	return s.server.ClientURL()
}

// Ready verifies that the embedded NATS server is running and the app client is connected.
func (s *EmbeddedServer) Ready() error {
	if s == nil || s.server == nil || !s.server.Running() {
		return errors.New("embedded NATS server is not running")
	}
	if s.conn == nil || !s.conn.IsConnected() {
		return errors.New("NATS client is not connected")
	}
	return nil
}

// Close drains the NATS client connection and shuts down the embedded server.
func (s *EmbeddedServer) Close() error {
	var errs []error
	if s.conn != nil && !s.conn.IsClosed() {
		closed := make(chan struct{})
		prev := s.conn.ClosedHandler()
		s.conn.SetClosedHandler(func(nc *nats.Conn) {
			close(closed)
			if prev != nil {
				prev(nc)
			}
		})
		if err := s.conn.Drain(); err != nil && !errors.Is(err, nats.ErrConnectionClosed) {
			errs = append(errs, fmt.Errorf("drain NATS connection: %w", err))
			s.conn.Close()
		} else if !s.conn.IsClosed() {
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				errs = append(errs, errors.New("drain NATS connection: timed out"))
				s.conn.Close()
			}
		}
	}
	if s.server != nil && s.server.Running() {
		s.server.Shutdown()
		s.server.WaitForShutdown()
	}
	return errors.Join(errs...)
}
