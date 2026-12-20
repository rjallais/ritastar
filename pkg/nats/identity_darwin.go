//go:build darwin

package nats

import (
	"os"
	"syscall"
)

// identityKey identifies a filesystem entry by device+inode so a recreated
// directory (same path, new inode) and an alias to the same inode are
// distinguished from a genuinely different store.
type identityKey struct {
	dev, ino uint64
}

func identityOf(info os.FileInfo) identityKey {
	if info == nil {
		return identityKey{}
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return identityKey{}
	}
	return identityKey{dev: uint64(st.Dev), ino: uint64(st.Ino)}
}
