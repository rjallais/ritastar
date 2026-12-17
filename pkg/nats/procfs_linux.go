//go:build linux

package nats

import "syscall"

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
