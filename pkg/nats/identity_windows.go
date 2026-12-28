//go:build windows

package nats

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf16"
)

// extendedLengthPath returns the extended-length (\\?\) form of path
// when needed, mirroring os.fixLongPath: already-prefixed paths and
// device paths (\\.\...) are returned unchanged, UNC paths get the
// \\?\UNC\ prefix, relative paths are measured against the current
// directory, and short paths are returned unchanged. Unlike
// os.fixLongPath it always applies the prefix when the path is long,
// even when the process has long-path support enabled, so the raw
// CreateFile below behaves identically regardless of that setting.
func extendedLengthPath(path string) string {
	if len(path) >= 4 {
		if path[:4] == `\??\` {
			return path
		}
		if isPathSeparatorByte(path[0]) && isPathSeparatorByte(path[1]) && path[2] == '?' && isPathSeparatorByte(path[3]) {
			return path
		}
	}
	pathLength := len(path)
	if !filepath.IsAbs(path) {
		wd, err := os.Getwd()
		if err == nil {
			pathLength += len(wd) + 1
		}
	}
	if pathLength < 248 {
		return path
	}
	var isUNC, isDevice bool
	if len(path) >= 2 && isPathSeparatorByte(path[0]) && isPathSeparatorByte(path[1]) {
		if len(path) >= 4 && path[2] == '.' && isPathSeparatorByte(path[3]) {
			isDevice = true
		} else {
			isUNC = true
		}
	}
	if isDevice {
		return path
	}
	if isUNC {
		// Strip the leading \\ (or //) and prepend \\?\UNC\.
		rest := path[2:]
		// A bare "\\" with nothing after it cannot be extended.
		if rest == "" {
			return path
		}
		return `\\?\UNC\` + filepath.FromSlash(rest)
	}
	return `\\?\` + filepath.FromSlash(path)
}

func isPathSeparatorByte(b byte) bool {
	return b == '\\' || b == '/'
}

// utf16PtrFromStringExtended converts path to a NUL-terminated UTF-16
// pointer using its extended-length form, so paths of 260 characters
// or more open even when Windows long-path support is disabled.
// strings.ContainsRune mirrors syscall.UTF16PtrFromString's NUL check.
func utf16PtrFromStringExtended(path string) (*uint16, error) {
	if strings.ContainsRune(path, '\x00') {
		return nil, syscall.Errno(87) // ERROR_INVALID_PARAMETER, as in syscall.UTF16FromString
	}
	u := utf16.Encode([]rune(extendedLengthPath(path)))
	u = append(u, 0)
	return &u[0], nil
}

// openDirForIdentityWindows opens path as a directory handle that shares
// delete access, so a handle held during the live identity comparison never
// makes a concurrent reset's os.RemoveAll fail with a sharing violation.
// os.Open on Windows shares only read/write access (no FILE_SHARE_DELETE),
// which would block that removal while storeReserveMu is not held.
func openDirForIdentityWindows(path string) (*os.File, error) {
	name, err := utf16PtrFromStringExtended(path)
	if err != nil {
		return nil, err
	}
	handle, err := syscall.CreateFile(
		name,
		syscall.GENERIC_READ,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil,
		syscall.OPEN_EXISTING,
		syscall.FILE_FLAG_BACKUP_SEMANTICS,
		0,
	)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(handle), path), nil
}

// openDirHandle opens path with delete sharing on Windows.
func openDirHandle(path string) (*os.File, error) {
	return openDirForIdentityWindows(path)
}
