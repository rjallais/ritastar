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
		{"forward slash long gets prefix", "C:/" + strings.Repeat("d", 300), `\\?\C:\` + strings.Repeat("d", 300)},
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

// TestUTF16PtrFromStringExtendedPreservesUnpairedSurrogate verifies that a
// Windows name represented in Go as WTF-8 reaches CreateFile as the original
// unpaired UTF-16 code unit, rather than U+FFFD.
func TestUTF16PtrFromStringExtendedPreservesUnpairedSurrogate(t *testing.T) {
	// ED A0 80 is the WTF-8 encoding of the unpaired high surrogate U+D800.
	path := "C:\\\xed\xa0\x80.txt"
	p, err := utf16PtrFromStringExtended(path)
	if err != nil {
		t.Fatalf("utf16PtrFromStringExtended(WTF-8 path): %v", err)
	}

	var got []uint16
	for ptr := p; *ptr != 0; ptr = (*uint16)(unsafe.Add(unsafe.Pointer(ptr), 2)) {
		got = append(got, *ptr)
	}
	want := []uint16{'C', ':', '\\', 0xd800, '.', 't', 'x', 't'}
	if len(got) != len(want) {
		t.Fatalf("UTF-16 path has %d code units, want %d: % x", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("UTF-16 path code unit %d = %#04x, want %#04x (full path: % x)", i, got[i], want[i], got)
		}
	}
}

// Exercise the native identity open with a real long path
// (CodeRabbit 6532178308 Minor 5075333510): the extended-length
// conversion must reach CreateFile, not just the string helper.
// Skipped when the host cannot create the long directory.
func TestOpenDirHandleLongPath(t *testing.T) {
	base := t.TempDir()
	// Build an absolute path of at least 260 characters with a short
	// final component so the open target itself is long.
	longDir := base
	for len(longDir) < 260 {
		longDir = filepath.Join(longDir, strings.Repeat("d", 40))
	}
	if len(longDir) < 260 {
		t.Fatalf("constructed path %q too short", longDir)
	}
	if err := os.MkdirAll(longDir, 0o755); err != nil {
		t.Skipf("host cannot create long directory %q: %v", longDir, err)
	}
	f, err := openDirHandle(longDir)
	if err != nil {
		t.Fatalf("openDirHandle(long path %d chars): %v", len(longDir), err)
	}
	info, err := f.Stat()
	_ = f.Close()
	if err != nil || !info.IsDir() {
		t.Fatalf("Stat after openDirHandle(long): info=%v err=%v", info, err)
	}
}
