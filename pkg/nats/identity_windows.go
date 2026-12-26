//go:build windows

package nats

import (
	"os"
	"syscall"
)

// openDirForIdentityWindows opens path as a directory handle that shares
// delete access, so a handle held during the live identity comparison never
// makes a concurrent reset's os.RemoveAll fail with a sharing violation.
// os.Open on Windows shares only read/write access (no FILE_SHARE_DELETE),
// which would block that removal while storeReserveMu is not held.
func openDirForIdentityWindows(path string) (*os.File, error) {
	name, err := syscall.UTF16PtrFromString(path)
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
