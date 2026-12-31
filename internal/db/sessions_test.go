package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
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

func sessionRowCount(t *testing.T, store *Store, token string) int64 {
	t.Helper()
	var count int64
	if err := store.ReadTX(t.Context(), func(tx *sqlite.Conn) error {
		stmt := tx.Prep(`SELECT COUNT(*) FROM sessions WHERE token = ?`)
		defer func() { _ = stmt.Finalize() }()
		stmt.BindText(1, token)
		hasRow, err := stmt.Step()
		if err != nil {
			return err
		}
		if hasRow {
			count = stmt.ColumnInt64(0)
		}
		return nil
	}); err != nil {
		t.Fatalf("count session rows for %q: %v", token, err)
	}
	return count
}

func TestSessionStoreStateTransitionTable(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	baseNow := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	newStore := func(t *testing.T) (*Store, *SessionStore, *time.Time) {
		t.Helper()
		store, err := Open(ctx, filepath.Join(t.TempDir(), "transitions.sqlite"), false)
		if err != nil {
			t.Fatalf("db.Open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		var mu sync.Mutex
		now := baseNow
		ss := NewSessionStore(ctx, store, 0, slog.New(slog.DiscardHandler))
		ss.now = func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		t.Cleanup(ss.Close)
		return store, ss, &now
	}

	type sessionState string
	const (
		stateAbsent     sessionState = "absent"
		stateActive     sessionState = "active"
		stateAtBoundary sessionState = "at-boundary"
		stateExpired    sessionState = "expired"
		stateDeleted    sessionState = "deleted"
	)

	states := []sessionState{stateAbsent, stateActive, stateAtBoundary, stateExpired, stateDeleted}
	ops := []string{"find", "all", "commit-active", "commit-at-boundary", "commit-expired", "delete", "delete-expired"}
	v1 := []byte("v1")
	v2 := []byte("v2")

	for _, st := range states {
		for _, op := range ops {
			t.Run("state="+string(st)+"/op="+op, func(t *testing.T) {
				t.Parallel()
				store, ss, now := newStore(t)
				const tok = "tok-cell"

				switch st {
				case stateAbsent:
				case stateActive:
					if err := ss.Commit(tok, v1, baseNow.Add(10*time.Minute)); err != nil {
						t.Fatalf("setup Commit active: %v", err)
					}
				case stateAtBoundary:
					if err := ss.Commit(tok, v1, baseNow); err != nil {
						t.Fatalf("setup Commit at-boundary: %v", err)
					}
				case stateExpired:
					if err := ss.Commit(tok, v1, baseNow.Add(5*time.Minute)); err != nil {
						t.Fatalf("setup Commit expired: %v", err)
					}
					*now = baseNow.Add(10 * time.Minute)
				case stateDeleted:
					if err := ss.Commit(tok, v1, baseNow.Add(10*time.Minute)); err != nil {
						t.Fatalf("setup Commit before delete: %v", err)
					}
					if err := ss.Delete(tok); err != nil {
						t.Fatalf("setup Delete: %v", err)
					}
				}

				curNow := *now
				switch op {
				case "find":
					wantFound := st == stateActive
					b1, found1, err1 := ss.Find(tok)
					b2, found2, err2 := ss.FindCtx(ctx, tok)
					if err1 != nil || err2 != nil || found1 != wantFound || found2 != wantFound {
						t.Fatalf("Find=(%v,%t,%v) FindCtx=(%v,%t,%v), want found=%t", b1, found1, err1, b2, found2, err2, wantFound)
					}
					if wantFound && (!bytes.Equal(b1, v1) || !bytes.Equal(b2, v1)) {
						t.Fatalf("Find=%q FindCtx=%q, want %q", b1, b2, v1)
					}
				case "all":
					all, err := ss.All()
					if err != nil || all == nil {
						t.Fatalf("All = (%v, %v), want non-nil map and nil err", all, err)
					}
					val, ok := all[tok]
					if ok != (st == stateActive) {
						t.Fatalf("All[%q] present=%t, want %t", tok, ok, st == stateActive)
					}
					if ok && !bytes.Equal(val, v1) {
						t.Fatalf("All[%q] = %q, want %q", tok, val, v1)
					}
				case "commit-active":
					if err := ss.Commit(tok, v2, curNow.Add(30*time.Minute)); err != nil {
						t.Fatalf("Commit active: %v", err)
					}
					if got := sessionRowCount(t, store, tok); got != 1 {
						t.Fatalf("row count = %d, want 1", got)
					}
					b, found, err := ss.Find(tok)
					if err != nil || !found || !bytes.Equal(b, v2) {
						t.Fatalf("Find after commit-active = (%q,%t,%v), want (%q,true,nil)", b, found, err, v2)
					}
					all, err := ss.All()
					if err != nil || !bytes.Equal(all[tok], v2) {
						t.Fatalf("All after commit-active = (%+v,%v), want %q", all, err, v2)
					}
				case "commit-at-boundary":
					if err := ss.Commit(tok, v2, curNow); err != nil {
						t.Fatalf("Commit at-boundary: %v", err)
					}
					if got := sessionRowCount(t, store, tok); got != 1 {
						t.Fatalf("row count = %d, want 1", got)
					}
					if _, found, err := ss.Find(tok); err != nil || found {
						t.Fatalf("Find after commit-at-boundary = (found=%t,%v), want (false,nil)", found, err)
					}
					if all, err := ss.All(); err != nil || len(all) != 0 {
						t.Fatalf("All after commit-at-boundary = (%+v,%v), want empty", all, err)
					}
					if err := ss.DeleteExpired(ctx); err != nil {
						t.Fatalf("DeleteExpired after commit-at-boundary: %v", err)
					}
					if got := sessionRowCount(t, store, tok); got != 0 {
						t.Fatalf("row count after DeleteExpired = %d, want 0", got)
					}
				case "commit-expired":
					if err := ss.Commit(tok, v2, curNow.Add(-time.Minute)); err != nil {
						t.Fatalf("Commit expired: %v", err)
					}
					if got := sessionRowCount(t, store, tok); got != 1 {
						t.Fatalf("row count = %d, want 1", got)
					}
					if _, found, err := ss.Find(tok); err != nil || found {
						t.Fatalf("Find after commit-expired = (found=%t,%v), want (false,nil)", found, err)
					}
					if all, err := ss.All(); err != nil || len(all) != 0 {
						t.Fatalf("All after commit-expired = (%+v,%v), want empty", all, err)
					}
				case "delete":
					if err := ss.Delete(tok); err != nil {
						t.Fatalf("Delete: %v", err)
					}
					if err := ss.DeleteCtx(ctx, tok); err != nil {
						t.Fatalf("DeleteCtx: %v", err)
					}
					if got := sessionRowCount(t, store, tok); got != 0 {
						t.Fatalf("row count after delete = %d, want 0", got)
					}
					if _, found, err := ss.Find(tok); err != nil || found {
						t.Fatalf("Find after delete = (found=%t,%v), want (false,nil)", found, err)
					}
					if all, err := ss.All(); err != nil || len(all) != 0 {
						t.Fatalf("All after delete = (%+v,%v), want empty", all, err)
					}
				case "delete-expired":
					if err := ss.DeleteExpired(ctx); err != nil {
						t.Fatalf("DeleteExpired: %v", err)
					}
					wantRows := int64(0)
					if st == stateActive {
						wantRows = 1
					}
					if got := sessionRowCount(t, store, tok); got != wantRows {
						t.Fatalf("row count after DeleteExpired = %d, want %d", got, wantRows)
					}
					b, found, err := ss.Find(tok)
					if err != nil || found != (st == stateActive) {
						t.Fatalf("Find after DeleteExpired = (%q,%t,%v), want found=%t", b, found, err, st == stateActive)
					}
				}
			})
		}
	}

	t.Run("guards_empty_token_and_canceled_ctx", func(t *testing.T) {
		t.Parallel()
		store, ss, _ := newStore(t)
		if err := ss.Commit("keep", v1, baseNow.Add(time.Hour)); err != nil {
			t.Fatalf("Commit keep: %v", err)
		}
		if b, found, err := ss.Find(""); err != nil || found || b != nil {
			t.Fatalf("Find(\"\") = (%v,%t,%v), want (nil,false,nil)", b, found, err)
		}
		if err := ss.Delete(""); err != nil {
			t.Fatalf("Delete(\"\"): %v", err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, _, err := ss.FindCtx(canceled, "keep"); !errors.Is(err, context.Canceled) {
			t.Fatalf("FindCtx(canceled) err = %v, want context.Canceled", err)
		}
		if err := ss.CommitCtx(canceled, "keep", v2, baseNow.Add(2*time.Hour)); !errors.Is(err, context.Canceled) {
			t.Fatalf("CommitCtx(canceled) err = %v, want context.Canceled", err)
		}
		if err := ss.DeleteCtx(canceled, "keep"); !errors.Is(err, context.Canceled) {
			t.Fatalf("DeleteCtx(canceled) err = %v, want context.Canceled", err)
		}
		b, found, err := ss.Find("keep")
		if err != nil || !found || !bytes.Equal(b, v1) || sessionRowCount(t, store, "keep") != 1 {
			t.Fatalf("keep mutated by guarded ops: (%q,%t,%v) rows=%d", b, found, err, sessionRowCount(t, store, "keep"))
		}
	})
}

func TestSessionStoreModelSequences(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	store, err := Open(ctx, filepath.Join(t.TempDir(), "session-model.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	var mu sync.Mutex
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	ss := NewSessionStore(ctx, store, 0, slog.New(slog.DiscardHandler))
	ss.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	t.Cleanup(ss.Close)

	type entry struct {
		data   []byte
		expiry int64
	}
	model := map[string]entry{}

	for seed := uint64(1); seed <= 8; seed++ {
		rng := rand.New(rand.NewPCG(seed, seed*17+3))
		tokens := make([]string, 6)
		for i := range tokens {
			tokens[i] = fmt.Sprintf("seed-%d-tok-%d", seed, i)
		}

		for step := range 40 {
			tok := tokens[rng.IntN(len(tokens))]
			curNow := now
			switch rng.IntN(6) {
			case 0, 1: // commit (future, exact boundary, or past)
				var exp time.Time
				switch rng.IntN(3) {
				case 0:
					exp = curNow.Add(time.Duration(1+rng.IntN(20)) * time.Minute)
				case 1:
					exp = curNow
				case 2:
					exp = curNow.Add(-time.Duration(1+rng.IntN(10)) * time.Minute)
				}
				payload := fmt.Appendf(nil, "s%d-step%d", seed, step)
				if err := ss.Commit(tok, payload, exp); err != nil {
					t.Fatalf("seed=%d step=%d Commit: %v", seed, step, err)
				}
				model[tok] = entry{data: payload, expiry: exp.UnixNano()}
			case 2: // find
				got, found, err := ss.Find(tok)
				if err != nil {
					t.Fatalf("seed=%d step=%d Find: %v", seed, step, err)
				}
				ent, exists := model[tok]
				wantFound := exists && ent.expiry > curNow.UnixNano()
				if found != wantFound || (wantFound && !bytes.Equal(got, ent.data)) {
					t.Fatalf("seed=%d step=%d Find(%q) = (%q,%t), want (%q,%t)", seed, step, tok, got, found, ent.data, wantFound)
				}
			case 3: // delete
				if err := ss.Delete(tok); err != nil {
					t.Fatalf("seed=%d step=%d Delete: %v", seed, step, err)
				}
				delete(model, tok)
			case 4: // delete expired
				if err := ss.DeleteExpired(ctx); err != nil {
					t.Fatalf("seed=%d step=%d DeleteExpired: %v", seed, step, err)
				}
				nowNS := curNow.UnixNano()
				for k, ent := range model {
					if ent.expiry <= nowNS {
						delete(model, k)
					}
				}
			case 5: // advance clock
				now = now.Add(time.Duration(1+rng.IntN(7)) * time.Minute)
			}

			// Verify full physical row presence and logical active visibility.
			all, err := ss.All()
			if err != nil {
				t.Fatalf("seed=%d step=%d All: %v", seed, step, err)
			}
			nowNS := now.UnixNano()
			wantActive := 0
			for k, ent := range model {
				if ent.expiry > nowNS {
					wantActive++
					if !bytes.Equal(all[k], ent.data) {
						t.Fatalf("seed=%d step=%d All[%q] = %q, want %q", seed, step, k, all[k], ent.data)
					}
				} else if _, present := all[k]; present {
					t.Fatalf("seed=%d step=%d expired token %q appeared in All", seed, step, k)
				}
			}
			if len(all) != wantActive {
				t.Fatalf("seed=%d step=%d len(All) = %d, want %d", seed, step, len(all), wantActive)
			}
			for _, tk := range tokens {
				wantRows := int64(0)
				if _, exists := model[tk]; exists {
					wantRows = 1
				}
				if gotRows := sessionRowCount(t, store, tk); gotRows != wantRows {
					t.Fatalf("seed=%d step=%d rows(%q) = %d, want %d", seed, step, tk, gotRows, wantRows)
				}
			}
		}
	}
}
