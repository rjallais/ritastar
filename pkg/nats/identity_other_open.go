//go:build !windows && !unix

package nats

import "os"

// openDirHandle opens path with os.Open on non-Windows, non-unix platforms.
// Windows uses openDirForIdentityWindows so the pinned handle shares delete
// access and cannot block a concurrent reset's os.RemoveAll.
func openDirHandle(path string) (*os.File, error) {
	return os.Open(path)
}
