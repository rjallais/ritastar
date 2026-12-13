package nats

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSyncIntermediateSymlinkParentsResolvesTargetsBeforeDotDot(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	xDeep := filepath.Join(tmp, "x", "deep")
	xz := filepath.Join(tmp, "x", "z")
	aDir := filepath.Join(tmp, "a")
	for _, dir := range []string{xDeep, xz, aDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", dir, err)
		}
	}

	if err := os.Symlink("../x/deep", filepath.Join(aDir, "sub")); err != nil {
		t.Fatalf("Symlink a/sub: %v", err)
	}
	if err := os.Symlink("sub/../z", filepath.Join(aDir, "link")); err != nil {
		t.Fatalf("Symlink a/link: %v", err)
	}

	synced := make(map[string]struct{})
	syncChain := func(dir string) error {
		for d := filepath.Clean(dir); ; d = filepath.Dir(d) {
			synced[d] = struct{}{}
			if parent := filepath.Dir(d); parent == d {
				break
			}
		}
		return nil
	}

	linkPath := filepath.Join(aDir, "link")
	if err := syncIntermediateSymlinkParents(linkPath, syncChain); err != nil {
		t.Fatalf("syncIntermediateSymlinkParents: %v", err)
	}
	if _, ok := synced[aDir]; !ok {
		t.Fatalf("expected symlink parent %q to be synced, got %v", aDir, synced)
	}
	resolved, err := filepath.EvalSymlinks(linkPath)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", linkPath, err)
	}
	if resolved != xz {
		t.Fatalf("EvalSymlinks = %q, want %q", resolved, xz)
	}
}
