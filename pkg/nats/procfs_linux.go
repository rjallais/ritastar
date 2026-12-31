//go:build linux

package nats

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// procSuperMagic is Linux's PROC_SUPER_MAGIC filesystem type identifier
// (from <linux/magic.h>).
const procSuperMagic = 0x9fa0

// isProcFS reports whether path (following symlinks) resides on a Linux
// procfs filesystem.
func isProcFS(path string) bool {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return false
	}
	return st.Type == procSuperMagic
}

// resolveProcfsLiveDir opens dirPath verbatim (without lexical cleaning),
// reads its kernel d_path via /proc/self/fd/<fd>, and returns the cleaned live
// path only if it resolves to the same directory device and inode.
func resolveProcfsLiveDir(dirPath, procMount string) (string, bool) {
	var fd int
	var err error
	for {
		fd, err = syscall.Open(dirPath, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		return "", false
	}
	defer func() { _ = syscall.Close(fd) }()

	var fdStat syscall.Stat_t
	for {
		err = syscall.Fstat(fd, &fdStat)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil || fdStat.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return "", false
	}

	fdName := strconv.Itoa(fd)
	var target string
	if procMount != "" {
		target, err = os.Readlink(filepath.Join(procMount, "self", "fd", fdName))
	} else {
		err = os.ErrNotExist
	}
	if (err != nil || target == "") && procMount != "/proc" {
		target, err = os.Readlink(filepath.Join("/proc", "self", "fd", fdName))
	}
	if err != nil || !filepath.IsAbs(target) {
		return "", false
	}

	var targetStat syscall.Stat_t
	for {
		err = syscall.Stat(target, &targetStat)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil || targetStat.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return "", false
	}
	if fdStat.Dev != targetStat.Dev || fdStat.Ino != targetStat.Ino {
		return "", false
	}
	return filepath.Clean(target), true
}
