//go:build !linux

package nats

// isProcFS reports whether path resides on a Linux procfs filesystem.
func isProcFS(string) bool {
	return false
}

// resolveProcfsLiveDir reports no live procfs directory escape off Linux.
func resolveProcfsLiveDir(string, string) (string, bool) {
	return "", false
}
