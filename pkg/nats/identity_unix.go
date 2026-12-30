//go:build unix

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

// openDirForIdentity opens path non-blockingly and only when it resolves to a
// directory, so a FIFO or special file at the store or jetstream path can never
// block while storeReserveMu is held.
func openDirForIdentity(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NONBLOCK, 0)
}

// pinIdentityHandleAcrossLookup holds the first directory descriptor
// open across the second lookup on Unix: an open descriptor keeps an
// unlinked inode allocated, so it cannot be reused by an unrelated
// directory while the comparison runs (see sameLiveFilesystemTargetE).
const pinIdentityHandleAcrossLookup = true
