package nats

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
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
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314)) {
			t.Skipf("symlink creation requires privilege on Windows: %v", err)
		}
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
	gotLink, err := syncIntermediateSymlinkParents(linkPath, syncChain)
	if err != nil {
		t.Fatalf("syncIntermediateSymlinkParents: %v", err)
	}
	if gotLink != xz {
		t.Fatalf("syncIntermediateSymlinkParents(%q) = %q, want %q", linkPath, gotLink, xz)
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
	gotNested, err := syncIntermediateSymlinkParents(nestedLinkPath, syncChain)
	if err != nil {
		t.Fatalf("syncIntermediateSymlinkParents(nested-link): %v", err)
	}
	if gotNested != xz {
		t.Fatalf("syncIntermediateSymlinkParents(%q) = %q, want %q", nestedLinkPath, gotNested, xz)
	}
	if _, ok := synced[xDeep]; !ok {
		t.Fatalf("expected traversed parent %q to be synced before .., got %v", xDeep, synced)
	}
}

func TestSyncIntermediateSymlinkParentsRejectsFileBeforeDotDot(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	tmp, err = filepath.EvalSymlinks(tmp)
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	fixture := filepath.Join(tmp, "fixture")
	if err := os.MkdirAll(fixture, 0o755); err != nil {
		t.Fatalf("MkdirAll fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(fixture, "file"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile file: %v", err)
	}
	if err := os.Mkdir(filepath.Join(fixture, "nats"), 0o700); err != nil {
		t.Fatalf("Mkdir nats: %v", err)
	}
	path := fmt.Sprintf("/proc/%d/root%s/file/../nats", os.Getpid(), fixture)
	if _, err := syncIntermediateSymlinkParents(path, nil); err == nil {
		t.Fatalf("syncIntermediateSymlinkParents(%q) succeeded, want non-directory error", path)
	}
}

// A '..' immediately under a /proc/<own-pid>/root symlink must resolve by
// kernel lookup (to the caller's root parent), not to filepath.Dir(procRoot)
// and not rejected as ambiguous, when the remainder is an absolute path.
func TestSyncIntermediateSymlinkParentsProcfsRootDotDot(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fixture := filepath.Join(tmp, "fixture")
	if err := os.MkdirAll(filepath.Join(fixture, "nats"), 0o700); err != nil {
		t.Fatal(err)
	}
	procRoot := fmt.Sprintf("/proc/%d/root", os.Getpid())
	path := procRoot + "/.." + fixture + "/nats"
	got, err := walkSymlinkPath(path, nil, true)
	if err != nil {
		t.Fatalf("walkSymlinkPath(%q) = %v, want kernel resolution", path, err)
	}
	want, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", path, err)
	}
	if got != want {
		t.Fatalf("walkSymlinkPath(%q) = %q, want %q (kernel lookup)", path, got, want)
	}
}

func TestSyncIntermediateSymlinkParentsAllowsMissingProcSuffix(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fixture := filepath.Join(tmp, "fixture")
	if err := os.MkdirAll(filepath.Join(fixture, "existing"), 0o700); err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/proc/%d/root%s/existing/../fresh/nested", os.Getpid(), fixture)
	got, err := walkSymlinkPath(path, nil, true)
	if err != nil {
		t.Fatalf("walkSymlinkPath missing suffix: %v", err)
	}
	want := filepath.Join(fmt.Sprintf("/proc/%d/root", os.Getpid()), strings.TrimLeft(filepath.Join(fixture, "fresh", "nested"), string(filepath.Separator)))
	if got != want {
		t.Fatalf("walkSymlinkPath = %q, want %q", got, want)
	}
}

func TestSyncIntermediateSymlinkParentsFollowsProcRootChain(t *testing.T) {
	t.Parallel()

	if runtime.GOOS != "linux" || !hasProcFSMount() {
		t.Skip("procfs is not available")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	app := filepath.Join(tmp, "app")
	redirect := filepath.Join(tmp, "redirect")
	volume := filepath.Join(tmp, "volume", "nats")
	for _, dir := range []string{app, redirect, volume} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", dir, err)
		}
	}
	if err := os.Symlink("../redirect/link", filepath.Join(app, "store")); err != nil {
		t.Fatalf("Symlink app/store: %v", err)
	}
	if err := os.Symlink("../volume/nats", filepath.Join(redirect, "link")); err != nil {
		t.Fatalf("Symlink redirect/link: %v", err)
	}

	var synced []string
	syncChain := func(dir string) error {
		synced = append(synced, dir)
		return nil
	}
	procRoot := fmt.Sprintf("/proc/%d/root", os.Getpid())
	storePath := filepath.Join(procRoot, tmp, "app", "store")
	got, err := syncIntermediateSymlinkParents(storePath, syncChain)
	if err != nil {
		t.Fatalf("syncIntermediateSymlinkParents(%q): %v", storePath, err)
	}
	resolvedGot, err := filepath.EvalSymlinks(got)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", got, err)
	}
	if resolvedGot != volume {
		t.Fatalf("resolved path = %q, want %q", resolvedGot, volume)
	}
	seen := make(map[string]bool)
	for _, dir := range synced {
		if resolved, err := filepath.EvalSymlinks(dir); err == nil {
			seen[filepath.Clean(resolved)] = true
		} else {
			seen[filepath.Clean(dir)] = true
		}
	}
	if !seen[app] {
		t.Fatalf("expected app parent %q to be synced, got %v", app, synced)
	}
	if !seen[redirect] {
		t.Fatalf("expected target redirect parent %q to be synced, got %v", redirect, synced)
	}
}

func TestStartClearDataRejectsDotAndDotDotPaths(t *testing.T) {
	// Not parallel: t.Chdir changes the process-wide working directory.
	// Run inside a disposable fixture tree with sentinel files so a guard
	// regression (refusal bypassed, RemoveAll executed) is observed as
	// missing sentinels instead of deleting real files.
	tmp, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	fixture := filepath.Join(tmp, "fixture")
	work := filepath.Join(fixture, "work")
	xDir := filepath.Join(work, "x")
	yDir := filepath.Join(work, "y")
	fixtureX := filepath.Join(fixture, "x")
	for _, dir := range []string{work, xDir, yDir, fixtureX} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll %q: %v", dir, err)
		}
	}
	sentinels := map[string]string{
		filepath.Join(tmp, "sentinel.txt"):      "tmp",
		filepath.Join(fixture, "sentinel.txt"):  "fixture",
		filepath.Join(work, "sentinel.txt"):     "work",
		filepath.Join(xDir, "sentinel.txt"):     "x",
		filepath.Join(yDir, "sentinel.txt"):     "y",
		filepath.Join(fixtureX, "sentinel.txt"): "fixture-x",
	}
	for path, content := range sentinels {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("WriteFile %q: %v", path, err)
		}
	}
	t.Chdir(work)

	for _, dir := range []string{".", "./", "x/.", "x/..", "x/../y", "../x"} {
		if _, err := Start(Config{StoreDir: dir, ClearData: true}); err == nil {
			t.Fatalf("Start(StoreDir=%q, ClearData) succeeded, want refusal", dir)
		}
		for path, want := range sentinels {
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("after Start(%q): sentinel %s unreadable: %v", dir, path, err)
			}
			if string(got) != want {
				t.Fatalf("after Start(%q): sentinel %s = %q, want %q", dir, path, got, want)
			}
		}
	}
}

func TestStartEmptyStoreDirClearDataPreservesDefaultBase(t *testing.T) {
	// Not parallel: t.Setenv changes the process-wide temp-dir vars.
	// Windows os.TempDir ignores TMPDIR, so set TMP and TEMP as well and
	// verify resolution stays inside the fixture before calling Start:
	// with ClearData and an omitted StoreDir, Start must boot on the
	// default base without erasing it.
	base := t.TempDir()
	t.Setenv("TMPDIR", base)
	t.Setenv("TMP", base)
	t.Setenv("TEMP", base)
	resolvedBase, err := filepath.EvalSymlinks(base)
	if err != nil {
		resolvedBase = filepath.Clean(base)
	}
	resolvedTemp, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil {
		resolvedTemp = filepath.Clean(os.TempDir())
	}
	if resolvedTemp != resolvedBase {
		t.Fatalf("os.TempDir() = %q, want fixture %q; refusing to Start outside fixture", os.TempDir(), base)
	}
	defaultBase := filepath.Join(base, "nats")
	if err := os.MkdirAll(defaultBase, 0o755); err != nil {
		t.Fatalf("MkdirAll default base: %v", err)
	}
	sentinel := filepath.Join(defaultBase, "sentinel.txt")
	if err := os.WriteFile(sentinel, []byte("keep"), 0o644); err != nil {
		t.Fatalf("WriteFile sentinel: %v", err)
	}

	srv, err := Start(Config{ClearData: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("Start(ClearData, empty StoreDir): %v", err)
	}
	defer func() { _ = srv.Close() }()

	got, err := os.ReadFile(sentinel)
	if err != nil {
		t.Fatalf("sentinel after Start: %v (default base must be preserved)", err)
	}
	if string(got) != "keep" {
		t.Fatalf("sentinel = %q, want %q", got, "keep")
	}
	if info, err := os.Stat(filepath.Join(defaultBase, "jetstream")); err != nil || !info.IsDir() {
		t.Fatalf("jetstream dir under default base: info=%v err=%v, want existing directory", info, err)
	}
}

func TestStartClearDataWithMissingParent(t *testing.T) {
	// Not parallel: Start(ClearData) opens a bounded 4-attempt publication
	// watch, which parallel tests releasing synthetic resetting=true
	// reservations invalidate via storeAliasMutationRevUntied.

	dir := filepath.Join(t.TempDir(), "missing", "nats")
	srv, err := Start(Config{StoreDir: dir, ClearData: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("Start(ClearData, missing parent): %v", err)
	}
	defer func() { _ = srv.Close() }()

	if info, err := os.Stat(filepath.Join(dir, "jetstream")); err != nil || !info.IsDir() {
		t.Fatalf("jetstream dir: info=%v err=%v, want existing directory", info, err)
	}
}

func TestSyncDirSucceedsOnTempDir(t *testing.T) {
	t.Parallel()

	// On Windows syncDir skips the fsync that would fail on a read-only
	// directory handle; on POSIX platforms it performs a real sync.
	// Either way a first start with a new StoreDir must proceed.
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatalf("syncDir(tempdir): %v", err)
	}
}

func TestIsProcFS(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	fakeProc := filepath.Join(tmp, "proc", "sub")
	if err := os.MkdirAll(fakeProc, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", fakeProc, err)
	}
	if isProcFS(tmp) {
		t.Fatalf("isProcFS(%q) = true, want false for temp dir", tmp)
	}
	if isProcFS(fakeProc) {
		t.Fatalf("isProcFS(%q) = true, want false for non-procfs dir named proc", fakeProc)
	}

	if runtime.GOOS != "linux" {
		return
	}
	if !hasProcFSMount() {
		t.Skip("procfs is not mounted at /proc")
	}
	if !isProcFS("/proc") {
		t.Fatal(`isProcFS("/proc") = false on Linux, want true`)
	}
	alias := filepath.Join(tmp, "proc-alias")
	if err := os.Symlink("/proc", alias); err != nil {
		t.Fatalf("Symlink(/proc, %q): %v", alias, err)
	}
	if !isProcFS(alias) {
		t.Fatalf("isProcFS(%q) = false, want true for symlink alias to procfs", alias)
	}
}

func hasProcFSMount() bool {
	data, err := os.ReadFile("/proc/mounts")
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[1] == "/proc" && fields[2] == "proc" {
			return true
		}
	}
	return false
}

func TestSyncStoreDirsAfterInit(t *testing.T) {
	t.Parallel()

	storeDir := filepath.Join(t.TempDir(), "nats")
	jsDir := filepath.Join(storeDir, "jetstream")

	var got []string
	if err := syncStoreDirsAfterInit(storeDir, func(dir string) error {
		got = append(got, dir)
		return nil
	}); err != nil {
		t.Fatalf("syncStoreDirsAfterInit: %v", err)
	}
	if len(got) != 2 || got[0] != storeDir || got[1] != jsDir {
		t.Fatalf("synced dirs = %v, want [%s %s]", got, storeDir, jsDir)
	}

	sentinel := errors.New("sync failed")
	err := syncStoreDirsAfterInit(storeDir, func(dir string) error {
		if dir == jsDir {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("jetstream sync failure err = %v, want wrapped %v", err, sentinel)
	}
}

func TestStartRejectsDotDotWithoutClearDataAndAllowsDirectPath(t *testing.T) {
	// Not parallel: t.Chdir changes the process-wide working directory.
	root, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	work := filepath.Join(root, "work")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	t.Chdir(work)

	vol := filepath.VolumeName(root)
	rootedDotDot := vol + string(filepath.Separator) + ".." + root[len(vol):] + string(filepath.Separator) + "x"
	if _, err := Start(Config{StoreDir: rootedDotDot, ClearData: false}); err == nil {
		t.Fatalf("Start(StoreDir=%q, ClearData=false) succeeded, want refusal", rootedDotDot)
	}
	for _, dir := range []string{"x/..", "x/../y"} {
		srv, err := Start(Config{
			StoreDir:  dir,
			ClearData: false,
			Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if runtime.GOOS == "windows" {
			if err != nil {
				t.Fatalf("Start(StoreDir=%q, ClearData=false) on windows: %v", dir, err)
			}
			_ = srv.Close()
		} else if err == nil {
			_ = srv.Close()
			t.Fatalf("Start(StoreDir=%q, ClearData=false) succeeded, want refusal", dir)
		}
	}

	for _, dir := range []string{filepath.Join("a", "nats"), filepath.Join("..", "data", "nats")} {
		srv, err := Start(Config{
			StoreDir: dir,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("Start(StoreDir=%q, ClearData=false): %v", dir, err)
		}
		_ = srv.Close()
	}
}

func TestStartRelativeDotDotResolvesPhysicalWorkingDir(t *testing.T) {
	// Not parallel: t.Chdir and t.Setenv modify process-wide state.
	root, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs(TempDir): %v", err)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	realParent := filepath.Join(root, "real")
	realWork := filepath.Join(realParent, "work")
	symParent := filepath.Join(root, "sym")
	symWork := filepath.Join(symParent, "work")
	if err := os.MkdirAll(realWork, 0o755); err != nil {
		t.Fatalf("mkdir realWork: %v", err)
	}
	if err := os.MkdirAll(symParent, 0o755); err != nil {
		t.Fatalf("mkdir symParent: %v", err)
	}
	if err := os.Symlink(realWork, symWork); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}

	t.Chdir(symWork)
	t.Setenv("PWD", symWork)

	srv, err := Start(Config{
		StoreDir: filepath.Join("..", "data", "nats"),
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("Start(../data/nats) from symlinked PWD: %v", err)
	}
	_ = srv.Close()

	if _, err := os.Stat(filepath.Join(realParent, "data", "nats")); err != nil {
		t.Fatalf("expected physical parent store dir to exist: %v", err)
	}
	if _, err := os.Stat(filepath.Join(symParent, "data")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected symlink parent not to receive data dir, stat err = %v", err)
	}
}

func TestStartClearDataRejectsNonDirectoryAncestor(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	fileAncestor := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(fileAncestor, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file ancestor: %v", err)
	}

	for _, dir := range []string{
		filepath.Join(fileAncestor, "nats"),
		filepath.Join(fileAncestor, "nested", "nats"),
	} {
		if _, err := Start(Config{StoreDir: dir, ClearData: true}); err == nil {
			t.Fatalf("Start(StoreDir=%q, ClearData=true) succeeded, want refusal", dir)
		}
	}
}
