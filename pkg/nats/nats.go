package nats

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"golang.org/x/text/unicode/norm"
)

// isPathSeparator reports whether r separates path components on this OS.
// Windows accepts both '/' and '\'. Other systems accept only '/', so
// POSIX names containing '\' are unchanged.
func isPathSeparator(r rune) bool {
	return r == '/' || r == rune(filepath.Separator)
}

// syncDir fsyncs one directory so its entries are durable.
func syncDir(path string) error {
	if runtime.GOOS == "windows" {
		// Syncing a read-only directory handle fails on Windows, which
		// would abort a first start with a new StoreDir before the
		// listener opens. Skip the parent sync there (file-level
		// SyncAlways still applies); POSIX platforms keep the sync and
		// its error return.
		return nil
	}
	dir, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open dir %q for sync (parent must be readable for directory-entry sync): %w", path, err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync dir %q: %w", path, err)
	}
	return nil
}

func syncStoreDirsAfterInit(storeDir string, syncFn func(string) error) error {
	if err := syncFn(storeDir); err != nil {
		return fmt.Errorf("sync store dir after NATS initialization: %w", err)
	}
	if err := syncFn(filepath.Join(storeDir, "jetstream")); err != nil {
		return fmt.Errorf("sync jetstream dir after NATS initialization: %w", err)
	}
	return nil
}

// syncIntermediateSymlinkParents resolves path component by component and syncs
// the parent directory chain of every symlink traversed (including chained
// symlinks like a/link1 -> ../mid/link2 -> ../real). Target components are
// processed in order so each symlink is followed before applying any
// subsequent "..".
func syncIntermediateSymlinkParents(path string, syncChain func(string) error) (string, error) {
	return walkSymlinkPath(path, syncChain, false)
}

func isASCIIAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isProcPIDDir(dir string) (string, bool) {
	if !isASCIIAllDigits(filepath.Base(dir)) || !isProcFS(dir) {
		return "", false
	}
	parent := filepath.Dir(dir)
	if parent == dir || !isProcFS(parent) {
		return "", false
	}
	if grand := filepath.Dir(parent); grand == parent || !isProcFS(grand) {
		return parent, true
	}
	if filepath.Base(parent) == "task" {
		pidDir := filepath.Dir(parent)
		if isASCIIAllDigits(filepath.Base(pidDir)) {
			procMount := filepath.Dir(pidDir)
			if procMount != pidDir && isProcFS(procMount) {
				if above := filepath.Dir(procMount); above == procMount || !isProcFS(above) {
					return procMount, true
				}
			}
		}
	}
	return "", false
}

func procMagicCwdOrFD(dir, part string) (string, bool) {
	if part == "cwd" {
		return isProcPIDDir(dir)
	}
	if isASCIIAllDigits(part) && filepath.Base(dir) == "fd" && isProcFS(dir) {
		return isProcPIDDir(filepath.Dir(dir))
	}
	return "", false
}

func containsDotDotSegment(p string) bool {
	for _, seg := range strings.FieldsFunc(p, isPathSeparator) {
		if seg == ".." {
			return true
		}
	}
	return false
}

func walkProcMagicDir(
	path, magicLink, procMount string,
	parts []string,
	syncChain func(string) error,
	allowMissingSuffix bool,
	linksFollowed *int,
	maxSymlinks int,
) (nextPrefix string, remaining []string, done bool, err error) {
	*linksFollowed++
	if *linksFollowed > maxSymlinks {
		return "", nil, false, fmt.Errorf("resolve nats store dir %q: too many symbolic links", path)
	}
	fiLink, err := os.Stat(magicLink)
	if err != nil {
		return "", nil, false, fmt.Errorf("stat nats store path %q: %w", magicLink, err)
	}
	if !fiLink.IsDir() {
		if len(parts) > 0 {
			return "", nil, false, fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, magicLink)
		}
		if target, rlErr := os.Readlink(magicLink); rlErr == nil && filepath.IsAbs(target) {
			if fiTarget, tErr := os.Stat(target); tErr == nil && os.SameFile(fiLink, fiTarget) {
				tRest := strings.TrimLeftFunc(target, isPathSeparator)
				return string(filepath.Separator), strings.FieldsFunc(tRest, isPathSeparator), false, nil
			}
		}
		return magicLink, nil, true, nil
	}
	if target, rlErr := os.Readlink(magicLink); rlErr == nil && filepath.IsAbs(target) {
		if fiTarget, tErr := os.Stat(target); tErr == nil && fiTarget.IsDir() && os.SameFile(fiLink, fiTarget) {
			tRest := strings.TrimLeftFunc(target, isPathSeparator)
			tParts := strings.FieldsFunc(tRest, isPathSeparator)
			return string(filepath.Separator), append(tParts, parts...), false, nil
		}
	}

	cur := magicLink
	for len(parts) > 0 {
		rem := parts[0]
		parts = parts[1:]
		if rem == "" || rem == "." {
			continue
		}
		if rem == ".." {
			// Keep raw ".." so the kernel walks the unlinked directory's parent.
			nextCur := cur + string(filepath.Separator) + ".."
			fiNext, serr := os.Stat(nextCur)
			if serr != nil {
				return "", nil, false, fmt.Errorf("resolve nats store dir %q: stat %q: %w", path, nextCur, serr)
			}
			if !fiNext.IsDir() {
				return "", nil, false, fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, nextCur)
			}
			if livePath, escaped := resolveProcfsLiveDir(nextCur, procMount); escaped {
				if syncChain != nil {
					if err := syncChain(livePath); err != nil {
						return "", nil, false, err
					}
				}
				return livePath, parts, false, nil
			}
			cur = nextCur
			continue
		}

		nextCur := cur + string(filepath.Separator) + rem
		fiRem, lerr := os.Lstat(nextCur)
		if lerr != nil {
			if allowMissingSuffix && errors.Is(lerr, os.ErrNotExist) {
				out := nextCur
				for _, suffix := range parts {
					if suffix == "" || suffix == "." {
						continue
					}
					if suffix == ".." {
						return "", nil, false, fmt.Errorf("resolve nats store dir %q: refusing '..' past missing component", path)
					}
					out += string(filepath.Separator) + suffix
				}
				return out, nil, true, nil
			}
			return "", nil, false, fmt.Errorf("lstat nats store path %q: %w", nextCur, lerr)
		}
		if fiRem.Mode()&os.ModeSymlink != 0 {
			if syncChain != nil && !containsDotDotSegment(cur) {
				if err := syncChain(cur); err != nil {
					return "", nil, false, err
				}
			}
			*linksFollowed++
			if *linksFollowed > maxSymlinks {
				return "", nil, false, fmt.Errorf("resolve nats store dir %q: too many symbolic links", path)
			}
			target, err := os.Readlink(nextCur)
			if err != nil {
				return "", nil, false, fmt.Errorf("readlink nats store path %q: %w", nextCur, err)
			}
			tVol := filepath.VolumeName(target)
			tRest := target[len(tVol):]
			if filepath.IsAbs(target) || (len(tRest) > 0 && isPathSeparator(rune(tRest[0]))) {
				tRest = strings.TrimLeftFunc(tRest, isPathSeparator)
				return string(filepath.Separator), append(strings.FieldsFunc(tRest, isPathSeparator), parts...), false, nil
			}
			parts = append(strings.FieldsFunc(tRest, isPathSeparator), parts...)
			continue
		}
		if len(parts) > 0 && !fiRem.IsDir() {
			return "", nil, false, fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, nextCur)
		}
		if fiRem.IsDir() {
			if livePath, escaped := resolveProcfsLiveDir(nextCur, procMount); escaped {
				return livePath, parts, false, nil
			}
		}
		cur = nextCur
	}
	return cur, nil, true, nil
}

func walkSymlinkPath(path string, syncChain func(string) error, allowMissingSuffix bool) (string, error) {
	const maxSymlinks = 255
	vol := filepath.VolumeName(path)
	rest := path[len(vol):]
	var prefix string
	if len(rest) > 0 && isPathSeparator(rune(rest[0])) {
		prefix = vol + string(filepath.Separator)
		rest = strings.TrimLeftFunc(rest, isPathSeparator)
	} else {
		prefix = vol
	}
	if rest == "" {
		return prefix, nil
	}

	parts := strings.FieldsFunc(rest, isPathSeparator)
	linksFollowed := 0

	for len(parts) > 0 {
		part := parts[0]
		parts = parts[1:]
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			if prefix == "" || prefix == "." || filepath.Base(prefix) == ".." {
				prefix = filepath.Join(prefix, "..")
			} else {
				// Sync the parent containing the component we are backing out
				// of: the configured symlink path still depends on that entry
				// existing even though it is outside the final ancestor chain.
				parent := filepath.Dir(prefix)
				if syncChain != nil {
					if err := syncChain(parent); err != nil {
						return "", err
					}
				}
				prefix = parent
			}
			continue
		}

		next := filepath.Join(prefix, part)
		fi, err := os.Lstat(next)
		if err != nil {
			if allowMissingSuffix && errors.Is(err, os.ErrNotExist) {
				prefix = next
				for _, rem := range parts {
					if rem == "" || rem == "." {
						continue
					}
					if rem == ".." {
						return "", fmt.Errorf("resolve nats store dir %q: refusing '..' past missing component", path)
					}
					prefix = filepath.Join(prefix, rem)
				}
				return prefix, nil
			}
			return "", fmt.Errorf("lstat nats store path %q: %w", next, err)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			dir := filepath.Dir(next)
			if part == "root" && isProcFS(dir) && filepath.Base(dir) != "self" {
				if syncChain != nil {
					if err := syncChain(dir); err != nil {
						return "", err
					}
				}
				procRoot := next
				prefix = procRoot
				pending := append([]string(nil), parts...)
				for len(pending) > 0 {
					rem := pending[0]
					pending = pending[1:]
					if rem == "" || rem == "." {
						continue
					}
					if rem == ".." {
						if prefix == procRoot {
							// /proc/<own-pid>/root/.. resolves by kernel
							// lookup to the caller's root parent, not to
							// filepath.Dir(procRoot) (/proc/<pid>). Resolve
							// the procfs-root symlink with the kernel and
							// back out of its target so the remainder is
							// joined against the real root.
							target, terr := filepath.EvalSymlinks(procRoot)
							if terr != nil {
								return "", fmt.Errorf("resolve nats store dir %q: resolving procfs root %q: %w", path, procRoot, terr)
							}
							parent := filepath.Dir(target)
							if parent != procRoot && syncChain != nil {
								if err := syncChain(parent); err != nil {
									return "", err
								}
							}
							prefix = parent
							continue
						}
						if prefix == "" || prefix == "." || filepath.Base(prefix) == ".." {
							return "", fmt.Errorf("resolve nats store dir %q: refusing ambiguous '..' under procfs root", path)
						}
						// A non-directory component must not be backed out of:
						// .. after a regular file would otherwise land on a sibling.
						if fi, serr := os.Lstat(prefix); serr != nil || !fi.IsDir() {
							return "", fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, prefix)
						}
						parent := filepath.Dir(prefix)
						if parent != procRoot && syncChain != nil {
							if err := syncChain(parent); err != nil {
								return "", err
							}
						}
						prefix = parent
						continue
					}
					nextRem := filepath.Join(prefix, rem)
					if prefix != procRoot {
						fi, serr := os.Lstat(prefix)
						if serr != nil {
							if allowMissingSuffix && errors.Is(serr, os.ErrNotExist) {
								if rem == ".." {
									return "", fmt.Errorf("resolve nats store dir %q: refusing '..' past missing component", path)
								}
								prefix = nextRem
								for _, suffix := range pending {
									if suffix == ".." {
										return "", fmt.Errorf("resolve nats store dir %q: refusing '..' past missing component", path)
									}
									if suffix != "" && suffix != "." {
										prefix = filepath.Join(prefix, suffix)
									}
								}
								return prefix, nil
							}
							return "", fmt.Errorf("resolve nats store dir %q: %w", path, serr)
						}
						if !fi.IsDir() {
							return "", fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, prefix)
						}
					}
					fiRem, lerr := os.Lstat(nextRem)
					if lerr != nil {
						if allowMissingSuffix && errors.Is(lerr, os.ErrNotExist) {
							prefix = nextRem
							for _, suffix := range pending {
								if suffix == ".." {
									return "", fmt.Errorf("resolve nats store dir %q: refusing '..' past missing component", path)
								}
								if suffix != "" && suffix != "." {
									prefix = filepath.Join(prefix, suffix)
								}
							}
							return prefix, nil
						}
						return "", fmt.Errorf("lstat nats store path %q: %w", nextRem, lerr)
					}
					if fiRem.Mode()&os.ModeSymlink != 0 {
						remDir := filepath.Dir(nextRem)
						if syncChain != nil {
							if err := syncChain(remDir); err != nil {
								return "", err
							}
						}
						if rem == "root" && isProcFS(remDir) && filepath.Base(remDir) != "self" {
							procRoot = nextRem
							prefix = nextRem
							continue
						}
						if procMount, ok := procMagicCwdOrFD(remDir, rem); ok {
							nextPrefix, remaining, done, err := walkProcMagicDir(path, nextRem, procMount, pending, syncChain, allowMissingSuffix, &linksFollowed, maxSymlinks)
							if err != nil {
								return "", err
							}
							if done {
								return nextPrefix, nil
							}
							prefix = nextPrefix
							pending = remaining
							continue
						}
						linksFollowed++
						if linksFollowed > maxSymlinks {
							return "", fmt.Errorf("resolve nats store dir %q: too many symbolic links", path)
						}
						target, err := os.Readlink(nextRem)
						if err != nil {
							return "", fmt.Errorf("readlink nats store path %q: %w", nextRem, err)
						}
						tVol := filepath.VolumeName(target)
						tRest := target[len(tVol):]
						if filepath.IsAbs(target) || (len(tRest) > 0 && isPathSeparator(rune(tRest[0]))) {
							// Linux resolves an absolute symlink from the caller's
							// root even when the configured path entered another root.
							prefix = string(filepath.Separator)
							tRest = strings.TrimLeftFunc(tRest, isPathSeparator)
						}
						tParts := strings.FieldsFunc(tRest, isPathSeparator)
						pending = append(tParts, pending...)
						continue
					}
					prefix = nextRem
				}
				return prefix, nil
			}
			if procMount, ok := procMagicCwdOrFD(dir, part); ok {
				if syncChain != nil {
					if err := syncChain(dir); err != nil {
						return "", err
					}
				}
				nextPrefix, remaining, done, err := walkProcMagicDir(path, next, procMount, parts, syncChain, allowMissingSuffix, &linksFollowed, maxSymlinks)
				if err != nil {
					return "", err
				}
				if done {
					return nextPrefix, nil
				}
				prefix = nextPrefix
				parts = remaining
				continue
			}
			linksFollowed++
			if linksFollowed > maxSymlinks {
				return "", fmt.Errorf("resolve nats store dir %q: too many symbolic links", path)
			}
			if syncChain != nil {
				if err := syncChain(filepath.Dir(next)); err != nil {
					return "", err
				}
			}
			target, err := os.Readlink(next)
			if err != nil {
				return "", fmt.Errorf("readlink nats store path %q: %w", next, err)
			}
			tVol := filepath.VolumeName(target)
			tRest := target[len(tVol):]
			if filepath.IsAbs(target) || (len(tRest) > 0 && isPathSeparator(rune(tRest[0]))) {
				if tVol == "" {
					tVol = filepath.VolumeName(next)
				}
				prefix = tVol + string(filepath.Separator)
				tRest = strings.TrimLeftFunc(tRest, isPathSeparator)
			}
			tParts := strings.FieldsFunc(tRest, isPathSeparator)
			parts = append(tParts, parts...)
			continue
		}
		if len(parts) > 0 && !fi.IsDir() {
			return "", fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, next)
		}
		prefix = next
	}
	return prefix, nil
}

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
		bumpAliasMutationRevForTargetLocked(target)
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

// changedResettingSnapshotsLocked returns snapshots of the resetting
// candidates in candidates that are still present in storeReservations
// but are no longer resetting with the snapshot's resetRev (their
// reset completed or advanced during the publication window). A
// candidate that released entirely does not invalidate the snapshot,
// matching the previous all-unchanged check. Callers must hold
// storeReserveMu.
func changedResettingSnapshotsLocked(candidates []reservationSnapshot) []reservationSnapshot {
	var changed []reservationSnapshot
	for _, snap := range candidates {
		if !snap.resetting || snap.res == nil {
			continue
		}
		for _, existing := range storeReservations {
			if existing == snap.res {
				if !existing.resetting || existing.resetRev != snap.resetRev {
					changed = append(changed, snap)
				}
				break
			}
		}
	}
	return changed
}

// currentChangedResettingSnapshotsLocked returns CURRENT snapshots of
// the resetting candidates in candidates whose resetRev advanced (or
// whose reset completed) since the publication snapshot. Unlike
// changedResettingSnapshotsLocked, which returns the stale snapshots,
// each returned snapshot is captured from the live reservation under
// the mutex, so the unrelatedness proof and its subsequent
// revalidation compare the same state: proving distinct targets for a
// stale snapshot while revalidating against the changed candidate
// would always fail and exhaust the publisher retries on unrelated
// churn (review 6534150863 Minor 5076934500). Callers must hold
// storeReserveMu.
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
	publishJS, err = logicalJetstreamPathBounded(storeDir, deadline)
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
		currentJS, jsErr := logicalJetstreamPathBounded(storeDir, deadline)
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

// publicationAliasTargetsProvenUnrelated proves every distinct
// non-publishJS target in tail denotes a different live directory or
// a confirmed-absent one. Untied entries fail closed. Filesystem
// probes run outside storeReserveMu; callers must not hold it.
func publicationAliasTargetsProvenUnrelated(tail []aliasMutationLogEntry, publishJS string, deadline time.Time) bool {
	seen := map[string]struct{}{}
	var targets []string
	// appendTarget queues one bumped directory for the live
	// comparison below. A target string-equal to publishJS is
	// skipped only for the published child itself: the scoped
	// revision check has already failed closed for that bump
	// (publicationAliasRevUnchangedLocked), so it needs no live
	// proof. A removal target string-equal to publishJS is the
	// opposite: the reset removed the publisher's own directory,
	// so independence can never be proven for that entry and the
	// caller retries (or fails busy) instead of publishing a
	// stale identity over the recreation.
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
		if entry.removedTarget == publishJS {
			return false
		}
		if entry.target != publishJS {
			appendTarget(entry.target)
		}
		if entry.removedTarget != "" {
			appendTarget(entry.removedTarget)
		}
	}
	probeDeadline := probeDeadlineFor(deadline)
	for _, target := range targets {
		_, res, err := runBoundedIdentityProbeResult(
			// Unique scope per proof, as in
			// wasResetCandidatesProvenUnrelated (CodeRabbit 6542176080 Minor
			// 5083631730): never join an older leader and consume a verdict
			// captured before this proof's window opened.
			identityProbeKey("publication-globalrev", target+"\x00"+logicalJetstreamPathScope(), publishJS),
			dedupeProbePaths([]string{target, publishJS}),
			probeDeadline,
			func() (identityProbeResult, error) {
				same, bothExisted, cmpErr := sameLiveFilesystemTargetStatusFn(target, publishJS)
				if cmpErr != nil {
					return identityProbeResult{}, cmpErr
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
		info, serr := statDirForIdentityBounded(target, probeDeadline)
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
	changedResetting := changedResettingSnapshotsLocked(candidates)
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
	parts := strings.Split(clean[len(vol):], string(filepath.Separator))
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
			rest := parts[i:]
			if len(rest) == 0 {
				return resolved, ""
			}
			return resolved, string(filepath.Separator) + filepath.Join(rest...)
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
	resolvedStoreDir = prefix + missing
	jsPrefix, jsMissing := splitExistingPrefix(filepath.Join(resolvedStoreDir, "jetstream"))
	resolvedJSPath = jsPrefix + jsMissing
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
