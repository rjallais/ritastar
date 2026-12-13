package board

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"ritastar/internal/db"
	"ritastar/internal/db/zz"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board/pages"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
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

func TestSetAuthEnabledClosesActiveStream(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "stream-auth.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         -1,
		StoreDir:     filepath.Join(tmpDir, "nats"),
		ReadyTimeout: 5 * time.Second,
		Logger:       log,
	})
	if err != nil {
		t.Fatalf("embeddednats.Start: %v", err)
	}
	t.Cleanup(func() { _ = natsSrv.Close() })

	reg, err := RegisterEvents()
	if err != nil {
		t.Fatalf("RegisterEvents: %v", err)
	}
	mgr, err := rita.New(natsSrv.Conn(), rita.WithRegistry(reg), rita.WithLogger(log))
	if err != nil {
		t.Fatalf("rita.New: %v", err)
	}
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    "ritastar-stream-auth",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log)
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})

	h := NewHandlers(svc, nil, log, false, "test-boot")
	r := chi.NewRouter()
	RegisterRoutes(r, h)
	srv := httptest.NewServer(r)
	defer srv.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/board/stream?a=admin&u=", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /board/stream: %v", err)
	}
	defer resp.Body.Close()

	liveCh := make(chan struct{})
	doneCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		signaledLive := false
		for scanner.Scan() {
			line := scanner.Text()
			if !signaledLive && strings.Contains(line, `"_accessMismatch":false`) {
				signaledLive = true
				close(liveCh)
			}
		}
		doneCh <- scanner.Err()
	}()

	select {
	case <-liveCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial SSE live signal")
	}

	// Flipping auth mode must close the open admin stream promptly so the
	// client reconnects and re-derives access.
	h.SetAuthEnabled(true)

	select {
	case scanErr := <-doneCh:
		if scanErr != nil {
			t.Fatalf("stream read error after SetAuthEnabled(true): %v", scanErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for open SSE stream to close after SetAuthEnabled(true)")
	}

	// Reconnecting as an unauthenticated viewer with the stale ?a=admin
	// shell tier now signals _accessMismatch:true and closes.
	req2, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/board/stream?a=admin&u=", nil)
	if err != nil {
		t.Fatalf("NewRequest reconnect: %v", err)
	}
	resp2, err := srv.Client().Do(req2)
	if err != nil {
		t.Fatalf("GET reconnect /board/stream: %v", err)
	}
	defer resp2.Body.Close()
	bodyBytes, err := io.ReadAll(resp2.Body)
	if err != nil {
		t.Fatalf("read reconnect stream: %v", err)
	}
	if !strings.Contains(string(bodyBytes), `"_accessMismatch":true`) {
		t.Fatalf("expected _accessMismatch:true on reconnect, got:\n%s", string(bodyBytes))
	}
}

func TestBoardTemplatesRenderFocusAndPendingAttributes(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	props := pages.IndexProps{
		CanMutate:   true,
		AuthEnabled: false,
		Actor:       "alice",
		Board: pages.BoardView{
			CanMutate: true,
			Items: []*zz.ItemModel{
				{Id: "item-1", Title: "Alpha", UpdatedBy: "alice", LastSeq: 1},
			},
		},
	}
	if err := pages.Index(props).Render(t.Context(), &buf); err != nil {
		t.Fatalf("pages.Index.Render: %v", err)
	}
	html := buf.String()
	for _, want := range []string{
		`id="items-heading" class="card-title" tabindex="-1"`,
		`data-text="$_pendingRenameIds.includes(&#39;item-1&#39;) ? &#39;Saving…&#39; : &#39;Save&#39;"`,
		`data-show="!$_pendingRenameIds.includes(&#39;item-1&#39;)"`,
		`without Datastar, item actions use the saved actor (alice) until Append Item submits a new name.`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("rendered HTML missing %q", want)
		}
	}
}
