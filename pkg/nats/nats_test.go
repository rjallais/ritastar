package nats

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSyncIntermediateSymlinkParentsResolvesTargetsBeforeDotDot(t *testing.T) {
	t.Parallel()

	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	xDeep := filepath.Join(tmp, "x", "deep")
	xNested := filepath.Join(xDeep, "nested")
	xz := filepath.Join(tmp, "x", "z")
	aDir := filepath.Join(tmp, "a")
	for _, dir := range []string{xNested, xz, aDir} {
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
	if err := os.Symlink("../x/deep/nested/../../z", filepath.Join(aDir, "nested-link")); err != nil {
		t.Fatalf("Symlink a/nested-link: %v", err)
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

	clear(synced)
	nestedLinkPath := filepath.Join(aDir, "nested-link")
	if err := syncIntermediateSymlinkParents(nestedLinkPath, syncChain); err != nil {
		t.Fatalf("syncIntermediateSymlinkParents(nested-link): %v", err)
	}
	if _, ok := synced[xDeep]; !ok {
		t.Fatalf("expected traversed parent %q to be synced before .., got %v", xDeep, synced)
	}
}

func TestStartClearDataRejectsDotAndDotDotPaths(t *testing.T) {
	t.Parallel()

	for _, dir := range []string{".", "./", "x/.", "x/..", "x/../y", "../x"} {
		if _, err := Start(Config{StoreDir: dir, ClearData: true}); err == nil {
			t.Fatalf("Start(StoreDir=%q, ClearData) succeeded, want refusal", dir)
		}
	}
}
