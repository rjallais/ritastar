//go:build !windows && !unix

package nats

import "os"

// openDirHandle opens path with os.Open on non-Windows, non-unix platforms.
// Windows uses openDirForIdentityWindows so the pinned handle shares delete
// access and cannot block a concurrent reset's os.RemoveAll.
//
// A preflight os.Stat rejects a non-directory before os.Open: opening a
// FIFO (or another blocking special file) for read would block until a
// writer appears, defeating the bounded identity probe that called this
// and leaking its probe-pool slot. The stat only gates the open; the
// caller's post-open f.Stat still confirms the opened handle is a
// directory, so a path swapped between the stat and the open cannot be
// misidentified as a directory.
func openDirHandle(path string) (*os.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, os.ErrInvalid
	}
	return os.Open(path)
}
