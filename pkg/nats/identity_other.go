//go:build !unix

package nats

import "os"

// identityKey identifies a filesystem entry by device+inode so a recreated
// directory (same path, new inode) and an alias to the same inode are
// distinguished from a genuinely different store.
type identityKey struct {
	dev, ino uint64
}

// identityOf falls back to the path when the platform does not expose
// device/inode in FileInfo.Sys(). A path key still distinguishes aliases
// through the caller's Tail/ancestor key but cannot detect recreation by
// inode on platforms without Stat_t.
func identityOf(info os.FileInfo) identityKey {
	if info == nil {
		return identityKey{}
	}
	if st, ok := info.Sys().(interface {
		GetDev() uint64
		GetIno() uint64
	}); ok {
		return identityKey{dev: st.GetDev(), ino: st.GetIno()}
	}
	return identityKey{}
}

// openDirForIdentity opens path only when it resolves to a directory.
// It skips a preflight os.Stat so Windows opens the path directly with
// FILE_SHARE_DELETE (os.Stat can open a directory symlink or junction
// without delete sharing and disrupt a concurrent reset's os.RemoveAll).
func openDirForIdentity(path string) (*os.File, error) {
	f, err := openDirHandle(path)
	if err != nil {
		return nil, err
	}
	openedInfo, err := f.Stat()
	if err != nil || !openedInfo.IsDir() {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		return nil, os.ErrInvalid
	}
	return f, nil
}

// openDirHandle opens path for identity pinning. The Windows build shares
// delete access so the pinned handle cannot block a concurrent reset's
// os.RemoveAll; other !unix platforms use os.Open.

// pinIdentityHandleAcrossLookup is false off Unix: Windows needs the
// stat-and-close form so a held handle cannot block recreation after
// a concurrent reset (see sameLiveFilesystemTargetE).
const pinIdentityHandleAcrossLookup = false
