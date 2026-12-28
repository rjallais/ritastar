//go:build windows

package nats

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf16"
	"unsafe"
)

// TestExtendedLengthPath covers review 6530242459 Major 5073785987:
// the raw CreateFile identity open must apply extended-length path
// handling like os.Stat did, including UNC and already-prefixed
// paths, while short paths stay unchanged.
func TestExtendedLengthPath(t *testing.T) {
	long := `C:\` + strings.Repeat("a", 300)
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"short unchanged", `C:\short\path`, `C:\short\path`},
		{"long drive gets prefix", long, `\\?\` + long},
		{"long UNC gets UNC prefix", `\\server\share\` + strings.Repeat("b", 300), `\\?\UNC\server\share\` + strings.Repeat("b", 300)},
		{"already prefixed unchanged", `\\?\` + long, `\\?\` + long},
		{"already UNC prefixed unchanged", `\\?\UNC\server\share\` + strings.Repeat("b", 300), `\\?\UNC\server\share\` + strings.Repeat("b", 300)},
		{"device path unchanged", `\\.\` + strings.Repeat("c", 300), `\\.\` + strings.Repeat("c", 300)},
		{"forward slash long gets prefix", "C:/" + strings.Repeat("d", 300), `\\?\C:/` + strings.Repeat("d", 300)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := extendedLengthPath(tc.in); got != tc.want {
				t.Fatalf("extendedLengthPath(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
	// The UTF-16 conversion must carry the extended form and reject NUL.
	p, err := utf16PtrFromStringExtended(long)
	if err != nil {
		t.Fatalf("utf16PtrFromStringExtended(long): %v", err)
	}
	// Decode the NUL-terminated slice back.
	var u []uint16
	for ptr := p; *ptr != 0; ptr = (*uint16)(unsafe.Add(unsafe.Pointer(ptr), 2)) {
		u = append(u, *ptr)
	}
	if s := string(utf16.Decode(u)); s != `\\?\`+long {
		t.Fatalf("utf16 round-trip = %q, want extended long path", s)
	}
	if _, err := utf16PtrFromStringExtended("C:\\bad\x00path"); err == nil {
		t.Fatal("expected error for NUL in path")
	}
	// Opening a real directory through the identity handle still works.
	dir := filepath.Join(t.TempDir(), "store")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := openDirHandle(dir)
	if err != nil {
		t.Fatalf("openDirHandle: %v", err)
	}
	info, err := f.Stat()
	_ = f.Close()
	if err != nil || !info.IsDir() {
		t.Fatalf("Stat after openDirHandle: info=%v err=%v", info, err)
	}
}
