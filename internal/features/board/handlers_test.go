package board

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"

	"ritastar/internal/db"
	"ritastar/internal/features/auth"

	"github.com/alexedwards/scs/v2"
)

func TestSessionStillAuthenticated(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "board-sessions.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	ss := db.NewSessionStore(ctx, store, 0, slog.New(slog.DiscardHandler))
	defer ss.Close()

	mgr := scs.New()
	mgr.Store = ss
	h := &Handlers{session: mgr, log: slog.New(slog.DiscardHandler)}

	// Seed a stored session carrying an authenticated user.
	sessCtx, err := mgr.Load(context.Background(), "")
	if err != nil {
		t.Fatalf("Load new session: %v", err)
	}
	mgr.Put(sessCtx, auth.SessionUserIDKey, "user-1")
	if _, _, err := mgr.Commit(sessCtx); err != nil {
		t.Fatalf("Commit session: %v", err)
	}
	token := mgr.Token(sessCtx)
	if token == "" {
		t.Fatal("expected non-empty session token after Commit")
	}

	if !h.sessionStillAuthenticated(ctx, token) {
		t.Fatal("live stored session should still authenticate")
	}

	// A cancelled context must never authorize a frame, and must not even
	// start a lookup: this pins the loop-top guard against regressions
	// where a dead stream launches (and waits on) a shared lookup. Use a
	// fresh handler so the assertion is deterministic: its lookup map must
	// remain uninitialized (a shared handler's map could be emptied again
	// by a wrongly-started worker before the assertion runs).
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	fresh := &Handlers{session: mgr, log: slog.New(slog.DiscardHandler)}
	if fresh.sessionStillAuthenticated(cancelledCtx, token) {
		t.Fatal("cancelled context must not authenticate")
	}
	if fresh.sessionLookups != nil {
		t.Fatal("cancelled context must not start a session lookup")
	}
	if h.sessionStillAuthenticated(ctx, "token-that-never-existed") {
		t.Fatal("unknown token must not authenticate")
	}

	// Destroying the stored session (as logout does) revokes the stream:
	// revalidation must observe the deletion, not a cached snapshot.
	if err := ss.Delete(token); err != nil {
		t.Fatalf("Delete session: %v", err)
	}
	if h.sessionStillAuthenticated(ctx, token) {
		t.Fatal("destroyed session must not authenticate")
	}
}
