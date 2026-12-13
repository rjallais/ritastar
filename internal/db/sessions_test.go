package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/alexedwards/scs/v2"
	toolbeltdb "github.com/delaneyj/toolbelt/db"
	"zombiezen.com/go/sqlite"
)

func TestSessionStoreLifecycleAndPersistence(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "sessions.sqlite")

	store, err := Open(ctx, dbPath, false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	var mu sync.Mutex
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	ss := NewSessionStore(ctx, store, 0, nil)
	ss.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	defer ss.Close()

	// Empty token or missing token returns not found without error.
	if b, found, err := ss.Find("missing"); err != nil || found || b != nil {
		t.Fatalf("Find(missing) = (%v, %v, %v), want (nil, false, nil)", b, found, err)
	}

	// Commit and Find round-trip.
	payload := []byte("session-payload-v1")
	if err := ss.Commit("tok-1", payload, now.Add(time.Hour)); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	got, found, err := ss.Find("tok-1")
	if err != nil || !found || !bytes.Equal(got, payload) {
		t.Fatalf("Find(tok-1) = (%q, %v, %v), want (%q, true, nil)", got, found, err, payload)
	}

	// Commit overwrites existing token data and expiry.
	updated := []byte("session-payload-v2")
	if err := ss.Commit("tok-1", updated, now.Add(2*time.Hour)); err != nil {
		t.Fatalf("Commit overwrite: %v", err)
	}
	if err := ss.Commit("tok-short", []byte("short"), now.Add(5*time.Minute)); err != nil {
		t.Fatalf("Commit tok-short: %v", err)
	}

	all, err := ss.All()
	if err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(all) != 2 || !bytes.Equal(all["tok-1"], updated) {
		t.Fatalf("All = %+v, want 2 active sessions", all)
	}

	// Advance clock past tok-short expiry.
	mu.Lock()
	now = now.Add(10 * time.Minute)
	mu.Unlock()

	if _, found, err := ss.Find("tok-short"); err != nil || found {
		t.Fatalf("expected tok-short to be expired, found=%v err=%v", found, err)
	}
	if err := ss.DeleteExpired(ctx); err != nil {
		t.Fatalf("DeleteExpired: %v", err)
	}
	all, err = ss.All()
	if err != nil || len(all) != 1 || !bytes.Equal(all["tok-1"], updated) {
		t.Fatalf("All after DeleteExpired = %+v, err=%v", all, err)
	}

	// Delete is idempotent.
	if err := ss.Delete("tok-1"); err != nil {
		t.Fatalf("Delete(tok-1): %v", err)
	}
	if err := ss.Delete("tok-1"); err != nil {
		t.Fatalf("Delete(tok-1) second time: %v", err)
	}
	if all, err := ss.All(); err != nil || all == nil || len(all) != 0 {
		t.Fatalf("expected non-nil empty map after deletes, got %+v err=%v", all, err)
	}

	// End-to-end scs.SessionManager persistence across separate manager instances.
	sm1 := scs.New()
	sm1.Store = ss
	sm1.HashTokenInStore = true

	var cookie *http.Cookie
	h1 := sm1.LoadAndSave(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sm1.Put(r.Context(), "theme", "dark")
		_, _ = io.WriteString(w, "saved")
	}))
	rec1 := httptest.NewRecorder()
	h1.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/", nil))
	for _, c := range rec1.Result().Cookies() {
		if c.Name == sm1.Cookie.Name {
			cookie = c
			break
		}
	}
	if cookie == nil {
		t.Fatalf("expected session cookie from sm1")
	}

	sm2 := scs.New()
	sm2.Store = ss
	sm2.HashTokenInStore = true
	h2 := sm2.LoadAndSave(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, sm2.GetString(r.Context(), "theme"))
	}))
	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	req2.AddCookie(cookie)
	rec2 := httptest.NewRecorder()
	h2.ServeHTTP(rec2, req2)
	if rec2.Body.String() != "dark" {
		t.Fatalf("expected session value %q across manager reload, got %q", "dark", rec2.Body.String())
	}
}

func TestStorePing(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	if err := (*Store)(nil).Ping(ctx); err == nil {
		t.Fatalf("expected error from (*Store)(nil).Ping")
	}

	store, err := Open(ctx, filepath.Join(t.TempDir(), "ping.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	if err := store.Ping(ctx); err != nil {
		_ = store.Close()
		t.Fatalf("open store.Ping: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	if err := store.Ping(ctx); err == nil {
		t.Fatalf("expected error from store.Ping after Close")
	}
}

func TestSessionStoreConcurrentWriteBatchTX(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "batch.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ss := NewSessionStore(ctx, store, 0, slog.New(slog.DiscardHandler))
	t.Cleanup(ss.Close)

	const workers = 16
	errs := make(chan error, workers)
	expiry := time.Now().Add(time.Hour)
	for i := range workers {
		go func(idx int) {
			tok := fmt.Sprintf("tok-%d", idx)
			if err := ss.Commit(tok, []byte("payload"), expiry); err != nil {
				errs <- err
				return
			}
			if idx%2 == 0 {
				errs <- ss.Delete(tok)
				return
			}
			errs <- nil
		}(i)
	}
	var firstErr error
	for range workers {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		t.Fatalf("concurrent session write: %v", firstErr)
	}
}

func TestSessionStoreFindCtxHonorsCancellation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "sessions-findctx.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	ss := NewSessionStore(ctx, store, 0, nil)
	defer ss.Close()

	if err := ss.Commit("tok-ctx", []byte("payload"), time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// A live context finds the session.
	if _, found, err := ss.FindCtx(ctx, "tok-ctx"); err != nil || !found {
		t.Fatalf("FindCtx(live) = (found=%v, err=%v), want (true, nil)", found, err)
	}

	// A cancelled context fails promptly instead of querying the store:
	// stream session revalidation relies on this to stay bounded.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := ss.FindCtx(cancelledCtx, "tok-ctx"); !errors.Is(err, context.Canceled) {
		t.Fatalf("FindCtx(cancelled) err = %v, want context.Canceled", err)
	}
	if err := ss.CommitCtx(cancelledCtx, "tok-ctx-2", []byte("x"), time.Now().Add(time.Hour)); !errors.Is(err, context.Canceled) {
		t.Fatalf("CommitCtx(cancelled) err = %v, want context.Canceled", err)
	}
	if err := ss.DeleteCtx(cancelledCtx, "tok-ctx"); !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteCtx(cancelled) err = %v, want context.Canceled", err)
	}

	// Live-context commit/delete round-trip through the ctx variants.
	if err := ss.CommitCtx(ctx, "tok-ctx-2", []byte("y"), time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("CommitCtx(live): %v", err)
	}
	if err := ss.DeleteCtx(ctx, "tok-ctx-2"); err != nil {
		t.Fatalf("DeleteCtx(live): %v", err)
	}
	if _, found, err := ss.FindCtx(ctx, "tok-ctx-2"); err != nil || found {
		t.Fatalf("FindCtx after DeleteCtx = (found=%v, err=%v), want (false, nil)", found, err)
	}
}

func TestStoreWriteTXAfterCloseReturnsErrDatabaseClosed(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "closed-write.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}

	if err := store.WriteTX(ctx, func(*sqlite.Conn) error { return nil }); !errors.Is(err, toolbeltdb.ErrDatabaseClosed) {
		t.Fatalf("WriteTX after Close = %v, want ErrDatabaseClosed", err)
	}
	if err := store.WriteBatchTX(ctx, func(*sqlite.Conn) error { return nil }); !errors.Is(err, toolbeltdb.ErrDatabaseClosed) {
		t.Fatalf("WriteBatchTX after Close = %v, want ErrDatabaseClosed", err)
	}
}
