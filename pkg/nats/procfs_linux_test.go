//go:build linux

package nats

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestWalkSymlinkPathUnlinkedProcSelfCwd(t *testing.T) {
	// Not parallel: subtests call t.Chdir, modifying the process-wide cwd.
	if !hasProcFSMount() {
		t.Skip("procfs is not available")
	}

	t.Run("existing_store_and_pid_spellings", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		store := filepath.Join(parent, "store")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(store, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Chdir(sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		pid := os.Getpid()
		for _, p := range []string{
			"/proc/self/cwd/../store",
			fmt.Sprintf("/proc/%d/cwd/../store", pid),
			"/proc/thread-self/cwd/../store",
		} {
			var synced []string
			got, err := syncIntermediateSymlinkParents(p, func(dir string) error {
				synced = append(synced, filepath.Clean(dir))
				return nil
			})
			if err != nil {
				t.Fatalf("syncIntermediateSymlinkParents(%q): %v", p, err)
			}
			if got != store {
				t.Fatalf("syncIntermediateSymlinkParents(%q) = %q, want %q", p, got, store)
			}
			if !slices.Contains(synced, parent) {
				t.Fatalf("expected parent %q in synced dirs for %q, got %v", parent, p, synced)
			}
		}
	})

	t.Run("missing_suffix_and_dotdot_past_missing", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Chdir(sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		got, err := walkSymlinkPath("/proc/self/cwd/../fresh/nested", nil, true)
		if err != nil {
			t.Fatalf("walkSymlinkPath missing suffix: %v", err)
		}
		want := filepath.Join(parent, "fresh", "nested")
		if got != want {
			t.Fatalf("walkSymlinkPath missing suffix = %q, want %q", got, want)
		}
		if _, err := walkSymlinkPath("/proc/self/cwd/../missing/../other", nil, true); err == nil {
			t.Fatal("expected error for '..' past missing component under unlinked cwd")
		}
		for _, unescaped := range []string{
			"/proc/self/cwd",
			"/proc/self/cwd/missing",
		} {
			if _, err := walkSymlinkPath(unescaped, nil, true); err == nil || !strings.Contains(err.Error(), "does not resolve to a live directory") {
				t.Fatalf("walkSymlinkPath(%q) err = %v, want does not resolve to a live directory", unescaped, err)
			}
		}
	})

	t.Run("nested_unlinked_chain", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		deep := filepath.Join(sub, "deep")
		store := filepath.Join(parent, "store")
		if err := os.MkdirAll(deep, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(store, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Chdir(deep)
		if err := os.Remove(deep); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		var synced []string
		got, err := syncIntermediateSymlinkParents("/proc/self/cwd/../../store", func(dir string) error {
			synced = append(synced, filepath.Clean(dir))
			return nil
		})
		if err != nil {
			t.Fatalf("syncIntermediateSymlinkParents nested unlinked cwd: %v", err)
		}
		if got != store {
			t.Fatalf("nested unlinked cwd = %q, want %q", got, store)
		}
		if !slices.Contains(synced, parent) {
			t.Fatalf("expected parent %q in synced dirs, got %v", parent, synced)
		}
		for _, unescaped := range []string{
			"/proc/self/cwd/..",
			"/proc/self/cwd/../missing",
		} {
			if _, err := walkSymlinkPath(unescaped, nil, true); err == nil || !strings.Contains(err.Error(), "does not resolve to a live directory") {
				t.Fatalf("walkSymlinkPath(%q) err = %v, want does not resolve to a live directory", unescaped, err)
			}
		}
	})

	t.Run("decoy_deleted_suffix_is_ignored", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		store := filepath.Join(parent, "store")
		decoyParent := filepath.Join(tmp, "decoy")
		decoySub := filepath.Join(decoyParent, "sub")
		decoyStore := filepath.Join(decoyParent, "store")
		for _, d := range []string{sub, store, decoySub, decoyStore} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		t.Chdir(sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}
		// Place a symlink at "<parent>/sub (deleted)" pointing to decoySub so
		// following readlink without inode verification would land in decoyStore.
		if err := os.Symlink(decoySub, filepath.Join(parent, "sub (deleted)")); err != nil {
			t.Fatal(err)
		}

		got, err := walkSymlinkPath("/proc/self/cwd/../store", nil, true)
		if err != nil {
			t.Fatalf("walkSymlinkPath with decoy: %v", err)
		}
		if got != store {
			t.Fatalf("walkSymlinkPath with decoy = %q, want %q (not %q)", got, store, decoyStore)
		}
	})

	t.Run("live_dir_named_with_deleted_suffix", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		liveDeletedName := filepath.Join(parent, "sub (deleted)")
		store := filepath.Join(parent, "store")
		if err := os.MkdirAll(liveDeletedName, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(store, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Chdir(liveDeletedName)

		got, err := walkSymlinkPath("/proc/self/cwd/../store", nil, true)
		if err != nil {
			t.Fatalf("walkSymlinkPath live '(deleted)' name: %v", err)
		}
		if got != store {
			t.Fatalf("walkSymlinkPath live '(deleted)' name = %q, want %q", got, store)
		}
	})

	t.Run("symlink_loop_returns_too_many_symlinks", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/proc/self/cwd/../loop", filepath.Join(parent, "loop")); err != nil {
			t.Fatal(err)
		}
		t.Chdir(sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		_, err = walkSymlinkPath("/proc/self/cwd/../loop", nil, true)
		if err == nil || !strings.Contains(err.Error(), "too many symbolic links") {
			t.Fatalf("walkSymlinkPath loop err = %v, want too many symbolic links", err)
		}
	})

	t.Run("start_end_to_end", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Chdir(sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		srv, err := Start(Config{
			StoreDir: "/proc/self/cwd/../started-store",
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("Start via unlinked /proc/self/cwd: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })

		jsDir := filepath.Join(parent, "started-store", "jetstream")
		if fi, err := os.Stat(jsDir); err != nil || !fi.IsDir() {
			t.Fatalf("expected jetstream dir %q to exist, err=%v", jsDir, err)
		}
	})
}

func TestWalkSymlinkPathUnlinkedProcSelfFD(t *testing.T) {
	if !hasProcFSMount() {
		t.Skip("procfs is not available")
	}

	openDirFD := func(t *testing.T, dir string) int {
		t.Helper()
		fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("syscall.Open(%q): %v", dir, err)
		}
		t.Cleanup(func() { _ = syscall.Close(fd) })
		return fd
	}

	t.Run("existing_missing_and_pid_spellings", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		store := filepath.Join(parent, "store")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(store, 0o700); err != nil {
			t.Fatal(err)
		}
		fd := openDirFD(t, sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		pid := os.Getpid()
		for _, p := range []string{
			fmt.Sprintf("/proc/self/fd/%d/../store", fd),
			fmt.Sprintf("/proc/%d/fd/%d/../store", pid, fd),
			fmt.Sprintf("/proc/thread-self/fd/%d/../store", fd),
			fmt.Sprintf("/proc/%d/root/proc/self/fd/%d/../store", pid, fd),
		} {
			var synced []string
			got, err := syncIntermediateSymlinkParents(p, func(dir string) error {
				synced = append(synced, filepath.Clean(dir))
				return nil
			})
			if err != nil {
				t.Fatalf("syncIntermediateSymlinkParents(%q): %v", p, err)
			}
			if got != store {
				t.Fatalf("syncIntermediateSymlinkParents(%q) = %q, want %q", p, got, store)
			}
			if !slices.Contains(synced, parent) {
				t.Fatalf("expected parent %q in synced dirs for %q, got %v", parent, p, synced)
			}
		}

		gotMissing, err := walkSymlinkPath(fmt.Sprintf("/proc/self/fd/%d/../fresh/nested", fd), nil, true)
		if err != nil {
			t.Fatalf("walkSymlinkPath missing suffix via fd: %v", err)
		}
		wantMissing := filepath.Join(parent, "fresh", "nested")
		if gotMissing != wantMissing {
			t.Fatalf("missing suffix via fd = %q, want %q", gotMissing, wantMissing)
		}
		if _, err := walkSymlinkPath(fmt.Sprintf("/proc/self/fd/%d/../missing/../other", fd), nil, true); err == nil {
			t.Fatal("expected error for '..' past missing component under unlinked fd")
		}
		for _, unescaped := range []string{
			fmt.Sprintf("/proc/self/fd/%d", fd),
			fmt.Sprintf("/proc/self/fd/%d/missing", fd),
		} {
			if _, err := walkSymlinkPath(unescaped, nil, true); err == nil || !strings.Contains(err.Error(), "does not resolve to a live directory") {
				t.Fatalf("walkSymlinkPath(%q) err = %v, want does not resolve to a live directory", unescaped, err)
			}
		}
	})

	t.Run("nested_unlinked_chain", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		deep := filepath.Join(sub, "deep")
		store := filepath.Join(parent, "store")
		if err := os.MkdirAll(deep, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(store, 0o700); err != nil {
			t.Fatal(err)
		}
		fd := openDirFD(t, deep)
		if err := os.Remove(deep); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		got, err := syncIntermediateSymlinkParents(fmt.Sprintf("/proc/self/fd/%d/../../store", fd), nil)
		if err != nil {
			t.Fatalf("nested unlinked fd: %v", err)
		}
		if got != store {
			t.Fatalf("nested unlinked fd = %q, want %q", got, store)
		}
		for _, unescaped := range []string{
			fmt.Sprintf("/proc/self/fd/%d/..", fd),
			fmt.Sprintf("/proc/self/fd/%d/../missing", fd),
		} {
			if _, err := walkSymlinkPath(unescaped, nil, true); err == nil || !strings.Contains(err.Error(), "does not resolve to a live directory") {
				t.Fatalf("walkSymlinkPath(%q) err = %v, want does not resolve to a live directory", unescaped, err)
			}
		}
	})

	t.Run("renamed_then_unlinked_follows_new_parent", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent1 := filepath.Join(tmp, "parent1")
		parent2 := filepath.Join(tmp, "parent2")
		sub := filepath.Join(parent1, "sub")
		moved := filepath.Join(parent2, "moved")
		store1 := filepath.Join(parent1, "store")
		store2 := filepath.Join(parent2, "store")
		for _, d := range []string{sub, store1, store2} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		fd := openDirFD(t, sub)
		if err := os.Rename(sub, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(moved); err != nil {
			t.Fatal(err)
		}

		got, err := walkSymlinkPath(fmt.Sprintf("/proc/self/fd/%d/../store", fd), nil, true)
		if err != nil {
			t.Fatalf("renamed-then-unlinked fd: %v", err)
		}
		if got != store2 {
			t.Fatalf("renamed-then-unlinked fd = %q, want %q (not %q)", got, store2, store1)
		}
	})

	t.Run("non_directory_fds_rejected", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		livePath := filepath.Join(tmp, "live.txt")
		unlinkedPath := filepath.Join(tmp, "unlinked.txt")
		for _, p := range []string{livePath, unlinkedPath} {
			if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		liveFile, err := os.Open(livePath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = liveFile.Close() })
		unlinkedFile, err := os.Open(unlinkedPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unlinkedFile.Close() })
		if err := os.Remove(unlinkedPath); err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			name string
			fd   uintptr
		}{
			{name: "live", fd: liveFile.Fd()},
			{name: "unlinked", fd: unlinkedFile.Fd()},
		} {
			p := fmt.Sprintf("/proc/self/fd/%d/../store", tc.fd)
			_, err := walkSymlinkPath(p, nil, true)
			if err == nil || !strings.Contains(err.Error(), "is not a directory") {
				t.Fatalf("%s file fd walkSymlinkPath(%q) err = %v, want not a directory", tc.name, p, err)
			}
		}

		unlinkedFilePath := fmt.Sprintf("/proc/self/fd/%d", unlinkedFile.Fd())
		if _, err := walkSymlinkPath(unlinkedFilePath, nil, true); err == nil || !strings.Contains(err.Error(), "does not resolve to a live path") {
			t.Fatalf("unlinked file fd walkSymlinkPath(%q) err = %v, want does not resolve to a live path", unlinkedFilePath, err)
		}
		liveFileMagicPath := fmt.Sprintf("/proc/self/fd/%d", liveFile.Fd())
		if got, err := walkSymlinkPath(liveFileMagicPath, nil, true); err != nil || got != livePath {
			t.Fatalf("live file fd walkSymlinkPath(%q) = (%q, %v), want (%q, nil)", liveFileMagicPath, got, err, livePath)
		}
	})

	t.Run("start_end_to_end", func(t *testing.T) {
		tmp, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(tmp, "parent")
		sub := filepath.Join(parent, "sub")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		fd := openDirFD(t, sub)
		if err := os.Remove(sub); err != nil {
			t.Fatal(err)
		}

		srv, err := Start(Config{
			StoreDir: fmt.Sprintf("/proc/self/fd/%d/../started-store", fd),
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("Start via unlinked /proc/self/fd: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })

		jsDir := filepath.Join(parent, "started-store", "jetstream")
		if fi, err := os.Stat(jsDir); err != nil || !fi.IsDir() {
			t.Fatalf("expected jetstream dir %q to exist, err=%v", jsDir, err)
		}
	})
}

func TestClearDataResetExcludesUnlinkedProcFDJetStreamChildAlias(t *testing.T) {
	t.Parallel()
	if !hasProcFSMount() {
		t.Skip("procfs is not available")
	}

	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(base, "work")
	storeA := filepath.Join(base, "store-a")
	storeB := filepath.Join(base, "store-b")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(storeA, "jetstream"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeB, 0o700); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.Open(work, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("syscall.Open(%q): %v", work, err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := os.Remove(work); err != nil {
		t.Fatal(err)
	}

	procTarget := fmt.Sprintf("/proc/self/fd/%d/../store-a/jetstream", fd)
	if err := os.Symlink(procTarget, filepath.Join(storeB, "jetstream")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	kA, iA := storeReservationKey(storeA)
	rA, releaseA, _, err := reserveStoreUnblocked(t, kA, iA, storeA)
	if err != nil {
		t.Fatalf("reserve storeA: %v", err)
	}
	defer releaseA()

	storeReserveMu.Lock()
	if existing := storeReservations[kA]; existing == rA {
		existing.resetting = true
	}
	storeReserveMu.Unlock()
	if err := clearResetIdentity(kA, rA); err != nil {
		t.Fatalf("clearResetIdentity: %v", err)
	}

	kB, iB := storeReservationKey(storeB)
	if _, _, _, err := reserveStore(kB, iB, 10*time.Millisecond, storeB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("unlinked /proc/self/fd jetstream-child alias bypassed resetting reservation before removal: %v", err)
	}

	if err := os.RemoveAll(storeA); err != nil {
		t.Fatal(err)
	}
	kB2, iB2 := storeReservationKey(storeB)
	if _, _, _, err := reserveStore(kB2, iB2, 10*time.Millisecond, storeB); !errors.Is(err, errStoreBusy) {
		t.Fatalf("unlinked /proc/self/fd jetstream-child alias bypassed resetting reservation after removal: %v", err)
	}
}
