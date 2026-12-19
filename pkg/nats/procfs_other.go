//go:build !linux

package nats

// isProcFS reports whether path resides on a Linux procfs filesystem.
func isProcFS(string) bool {
	return false
}
