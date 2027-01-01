package nats

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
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
	linksFollowed *int,
	maxSymlinks int,
) (nextPrefix string, remaining []string, err error) {
	*linksFollowed++
	if *linksFollowed > maxSymlinks {
		return "", nil, fmt.Errorf("resolve nats store dir %q: too many symbolic links", path)
	}
	fiLink, err := os.Stat(magicLink)
	if err != nil {
		return "", nil, fmt.Errorf("stat nats store path %q: %w", magicLink, err)
	}
	if !fiLink.IsDir() {
		if len(parts) > 0 {
			return "", nil, fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, magicLink)
		}
		if target, rlErr := os.Readlink(magicLink); rlErr == nil && filepath.IsAbs(target) {
			if fiTarget, tErr := os.Stat(target); tErr == nil && os.SameFile(fiLink, fiTarget) {
				tRest := strings.TrimLeftFunc(target, isPathSeparator)
				return string(filepath.Separator), strings.FieldsFunc(tRest, isPathSeparator), nil
			}
		}
		return "", nil, fmt.Errorf("resolve nats store dir %q: %q does not resolve to a live path", path, magicLink)
	}
	if target, rlErr := os.Readlink(magicLink); rlErr == nil && filepath.IsAbs(target) {
		if fiTarget, tErr := os.Stat(target); tErr == nil && fiTarget.IsDir() && os.SameFile(fiLink, fiTarget) {
			tRest := strings.TrimLeftFunc(target, isPathSeparator)
			tParts := strings.FieldsFunc(tRest, isPathSeparator)
			return string(filepath.Separator), append(tParts, parts...), nil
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
				return "", nil, fmt.Errorf("resolve nats store dir %q: stat %q: %w", path, nextCur, serr)
			}
			if !fiNext.IsDir() {
				return "", nil, fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, nextCur)
			}
			if livePath, escaped := resolveProcfsLiveDir(nextCur, procMount); escaped {
				if syncChain != nil {
					if err := syncChain(livePath); err != nil {
						return "", nil, err
					}
				}
				return livePath, parts, nil
			}
			cur = nextCur
			continue
		}

		nextCur := cur + string(filepath.Separator) + rem
		fiRem, lerr := os.Lstat(nextCur)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return "", nil, fmt.Errorf("resolve nats store dir %q: %q does not resolve to a live directory: %w", path, cur, lerr)
			}
			return "", nil, fmt.Errorf("lstat nats store path %q: %w", nextCur, lerr)
		}
		if fiRem.Mode()&os.ModeSymlink != 0 {
			if syncChain != nil && !containsDotDotSegment(cur) {
				if err := syncChain(cur); err != nil {
					return "", nil, err
				}
			}
			*linksFollowed++
			if *linksFollowed > maxSymlinks {
				return "", nil, fmt.Errorf("resolve nats store dir %q: too many symbolic links", path)
			}
			target, err := os.Readlink(nextCur)
			if err != nil {
				return "", nil, fmt.Errorf("readlink nats store path %q: %w", nextCur, err)
			}
			tVol := filepath.VolumeName(target)
			tRest := target[len(tVol):]
			if filepath.IsAbs(target) || (len(tRest) > 0 && isPathSeparator(rune(tRest[0]))) {
				tRest = strings.TrimLeftFunc(tRest, isPathSeparator)
				return string(filepath.Separator), append(strings.FieldsFunc(tRest, isPathSeparator), parts...), nil
			}
			parts = append(strings.FieldsFunc(tRest, isPathSeparator), parts...)
			continue
		}
		if len(parts) > 0 && !fiRem.IsDir() {
			return "", nil, fmt.Errorf("resolve nats store dir %q: %q is not a directory", path, nextCur)
		}
		if fiRem.IsDir() {
			if livePath, escaped := resolveProcfsLiveDir(nextCur, procMount); escaped {
				return livePath, parts, nil
			}
		}
		cur = nextCur
	}
	return "", nil, fmt.Errorf("resolve nats store dir %q: %q does not resolve to a live directory", path, cur)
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
							nextPrefix, remaining, err := walkProcMagicDir(path, nextRem, procMount, pending, syncChain, &linksFollowed, maxSymlinks)
							if err != nil {
								return "", err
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
				nextPrefix, remaining, err := walkProcMagicDir(path, next, procMount, parts, syncChain, &linksFollowed, maxSymlinks)
				if err != nil {
					return "", err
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
