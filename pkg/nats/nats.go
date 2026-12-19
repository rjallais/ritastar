package nats

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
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
						if prefix == procRoot || prefix == "" || prefix == "." || filepath.Base(prefix) == ".." {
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
					if lerr != nil && allowMissingSuffix && errors.Is(lerr, os.ErrNotExist) {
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
					if lerr == nil && fiRem.Mode()&os.ModeSymlink != 0 {
						if syncChain != nil {
							if err := syncChain(filepath.Dir(nextRem)); err != nil {
								return "", err
							}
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
)

var errStoreBusy = errors.New("NATS store is busy")

type storeReservation struct {
	done chan struct{}
	info os.FileInfo
	tail string
}

func storeReservationKey(storeDir string) (string, os.FileInfo) {
	clean := filepath.Clean(storeDir)
	if info, err := os.Stat(filepath.Join(clean, "jetstream")); err == nil && info.IsDir() {
		return filepath.Join(clean, "jetstream") + "\x00.", info
	}
	for dir := clean; ; dir = filepath.Dir(dir) {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			child, relErr := filepath.Rel(dir, clean)
			if relErr != nil {
				return clean, nil
			}
			return filepath.Clean(dir) + "\x00" + child, info
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return clean, nil
		}
	}
}

func reserveStore(dir string, info os.FileInfo, timeout time.Duration) (*storeReservation, func(), error) {
	deadline := time.Now().Add(timeout)
	waited := false
	for {
		storeReserveMu.Lock()
		if waited && !time.Now().Before(deadline) {
			storeReserveMu.Unlock()
			return nil, nil, fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		current, busy := storeReservations[dir]
		_, tail, _ := strings.Cut(dir, "\x00")
		if !busy && info != nil {
			for _, candidate := range storeReservations {
				if candidate.info != nil && candidate.tail == tail && os.SameFile(info, candidate.info) {
					current, busy = candidate, true
					break
				}
			}
		}
		if !busy {
			reservation := &storeReservation{done: make(chan struct{}), info: info, tail: tail}
			storeReservations[dir] = reservation
			storeReserveMu.Unlock()
			return reservation, func() {
				storeReserveMu.Lock()
				if storeReservations[dir] == reservation {
					delete(storeReservations, dir)
					close(reservation.done)
				}
				storeReserveMu.Unlock()
			}, nil
		}
		storeReserveMu.Unlock()
		wait := time.Until(deadline)
		if wait <= 0 {
			return nil, nil, fmt.Errorf("%w: %s", errStoreBusy, dir)
		}
		timer := time.NewTimer(wait)
		select {
		case <-current.done:
			waited = true
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
			return nil, nil, fmt.Errorf("%w: %s", errStoreBusy, dir)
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
		reservationKey, reservationInfo = storeReservationKey(storeDir)
		var err error
		reservation, releaseStore, err = reserveStore(reservationKey, reservationInfo, timeout)
		if err != nil {
			return nil, err
		}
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
		if cfg.ClearData && explicitStoreDir {
			if filepath.Dir(storeDir) == storeDir {
				return nil, fmt.Errorf("clear NATS store dir %q: refusing to remove filesystem root", rawStoreDir)
			}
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
			if err := os.RemoveAll(storeDir); err != nil {
				return nil, fmt.Errorf("clear NATS store dir %q: %w", storeDir, err)
			}
		}
		// Match the provider's private directory permissions (0700)
		// instead of choosing more permissive modes for directories
		// the provider would otherwise create privately.
		if err := os.MkdirAll(storeDir, 0o700); err != nil {
			return nil, fmt.Errorf("create NATS store dir %q: %w", rawStoreDir, err)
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
		// Create the jetstream child NATS will use and sync its parent
		// entry before the listener opens: NATS otherwise creates it via
		// an unsynced plain MkdirAll on its default-limit path and then
		// skips its synced creation path because the directory already
		// exists, leaving acknowledged file-backed events unreachable
		// after power loss. The parent sync runs even if the child
		// already exists.
		jetstreamDir := filepath.Join(storeDir, "jetstream")
		if err := os.MkdirAll(jetstreamDir, 0o700); err != nil {
			return nil, fmt.Errorf("create jetstream store dir %q: %w", jetstreamDir, err)
		}
		if err := syncDir(storeDir); err != nil {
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
		storeDir = resolvedDir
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
			case <-timer.C:
				timedOut = true
			}
			if timedOut {
				// Startup may be blocked in synchronous filesystem I/O.
				// Join Start before Shutdown so JetStream state created
				// after the timeout is still cleaned up, and keep the
				// store reserved until that cleanup finishes.
				released = true // transfer reservation ownership to cleanup
				go func(reservation *storeReservation) {
					<-startDone
					initNS.Shutdown()
					initNS.WaitForShutdown()
					storeReserveMu.Lock()
					if storeReservations[reservationKey] == reservation {
						delete(storeReservations, reservationKey)
						close(reservation.done)
					}
					storeReserveMu.Unlock()
				}(reservation)
				return nil, fmt.Errorf("embedded NATS init server did not become ready within %s", timeout)
			}
			initNS.Shutdown()
			initNS.WaitForShutdown()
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
