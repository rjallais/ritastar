package board

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ritastar/internal/db"
	"ritastar/internal/db/zz"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board/pages"
	"ritastar/internal/static"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
)

type countingResponseWriter struct {
	http.ResponseWriter
	writes  int
	headers int
}

func (w *countingResponseWriter) WriteHeader(int)             { w.headers++ }
func (w *countingResponseWriter) Write(p []byte) (int, error) { w.writes++; return len(p), nil }

func TestRespondIndexDeadline(t *testing.T) {
	t.Run("active", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		rec := httptest.NewRecorder()
		if respondIndexDeadline(rec, ctx) || rec.Code != http.StatusOK {
			t.Fatalf("active deadline result = (%d), want no response", rec.Code)
		}
	})
	t.Run("expired", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := &countingResponseWriter{ResponseWriter: httptest.NewRecorder()}
		if !respondIndexDeadline(w, ctx) || w.writes != 0 || w.headers != 0 {
			t.Fatalf("client cancellation wrote response: headers=%d writes=%d", w.headers, w.writes)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		rec := httptest.NewRecorder()
		if !respondIndexDeadline(rec, ctx) || rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("expired deadline result = (%d), want 504", rec.Code)
		}
	})
}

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
	// revalidation must observe the deletion, not a cached snapshot. Pass
	// the stream's original session-loaded context: if runSessionLookup
	// regressed to passing the initiating context to SCS Load, it would
	// reuse the session snapshot in that context instead of checking the
	// store, and this assertion would fail.
	loadedCtx, err := mgr.Load(context.Background(), token)
	if err != nil {
		t.Fatalf("Load stored session: %v", err)
	}
	if err := ss.Delete(token); err != nil {
		t.Fatalf("Delete session: %v", err)
	}
	if h.sessionStillAuthenticated(loadedCtx, token) {
		t.Fatal("destroyed session must not authenticate")
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (n int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

type synchronizedStreamWriter struct {
	*syncBuffer
	header http.Header
}

func newSynchronizedStreamWriter() *synchronizedStreamWriter {
	return &synchronizedStreamWriter{syncBuffer: &syncBuffer{}, header: make(http.Header)}
}

func (w *synchronizedStreamWriter) Header() http.Header { return w.header }
func (w *synchronizedStreamWriter) WriteHeader(int)     {}
func (w *synchronizedStreamWriter) Flush()              {}

func TestSetAuthEnabledClosesActiveStream(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	logBuf := &syncBuffer{}
	log := logger.New(logger.Options{Level: "debug", Output: logBuf})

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

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-stream-auth"))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	h := NewHandlers(svc, nil, log, false, "test-boot")
	h.SetKeepaliveInterval(20 * time.Millisecond)
	var waitSeq atomic.Int64
	waitCh := make(chan int64, 16)
	onWait := func() {
		n := waitSeq.Add(1)
		select {
		case waitCh <- n:
		default:
		}
	}
	h.onStreamWait.Store(&onWait)
	exitReasonCh := make(chan string, 4)
	onExit := func(reason string) {
		select {
		case exitReasonCh <- reason:
		default:
		}
	}
	h.onStreamExit.Store(&onExit)
	firstHandlerDone := make(chan struct{})
	var firstStream atomic.Bool
	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/board/stream" && firstStream.CompareAndSwap(false, true) {
				defer close(firstHandlerDone)
			}
			next.ServeHTTP(w, r)
		})
	})
	RegisterRoutes(r, h)
	srv := httptest.NewServer(r)
	defer srv.Close()

	reqCtx, cancelReq := context.WithTimeout(ctx, 10*time.Second)
	defer cancelReq()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL+"/board/stream?a=admin&u=&auth=0", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /board/stream: %v", err)
	}
	defer resp.Body.Close()

	liveCh := make(chan struct{})
	keepaliveCh := make(chan struct{})
	doneCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		signaledLive := false
		signaledKeepalive := false
		for scanner.Scan() {
			line := scanner.Text()
			if !signaledLive && strings.Contains(line, `"_accessMismatch":false`) {
				signaledLive = true
				close(liveCh)
			}
			if signaledLive && !signaledKeepalive && strings.HasPrefix(line, ": keepalive") {
				signaledKeepalive = true
				close(keepaliveCh)
			}
		}
		doneCh <- scanner.Err()
	}()

	select {
	case <-liveCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial SSE live signal")
	}
	select {
	case <-keepaliveCh:
	case scanErr := <-doneCh:
		t.Fatalf("stream exited before reaching keepalive wait: %v", scanErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SSE keepalive inside subscription wait")
	}
	// Ensure the stream has entered a new subscription wait AFTER the first
	// heartbeat (wait #2+) and has not already exited before SetAuthEnabled(true).
	waitDeadline := time.After(3 * time.Second)
	for {
		select {
		case n := <-waitCh:
			if n >= 2 {
				goto readyForAuthFlip
			}
		case scanErr := <-doneCh:
			t.Fatalf("stream exited before SetAuthEnabled(true): %v", scanErr)
		case <-waitDeadline:
			t.Fatal("timed out waiting for stream to enter post-heartbeat subscription wait")
		}
	}
readyForAuthFlip:
	select {
	case <-firstHandlerDone:
		t.Fatal("original stream handler exited before SetAuthEnabled(true)")
	case scanErr := <-doneCh:
		t.Fatalf("stream exited before SetAuthEnabled(true): %v", scanErr)
	default:
	}
	if got := h.streams.Load(); got != 1 {
		t.Fatalf("active stream count before SetAuthEnabled(true) = %d, want 1", got)
	}

	// Flipping auth mode must close the open admin stream promptly so the
	// client reconnects and re-derives access.
	h.SetAuthEnabled(true)

	select {
	case <-firstHandlerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for original stream handler to exit after SetAuthEnabled(true)")
	}
	select {
	case scanErr := <-doneCh:
		if scanErr != nil {
			t.Fatalf("stream read error after SetAuthEnabled(true): %v", scanErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for open SSE stream to close after SetAuthEnabled(true)")
	}
	if err := reqCtx.Err(); err != nil {
		t.Fatalf("client request context unexpectedly ended before auth-cancel exit: %v", err)
	}
	// The original handler itself must have recorded auth_mode_changed as its
	// selected exit reason, rather than closing for another reason.
	select {
	case gotReason := <-exitReasonCh:
		if gotReason != "auth_mode_changed" {
			t.Fatalf("first stream exit reason = %q, want %q", gotReason, "auth_mode_changed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recorded stream exit reason")
	}

	// Reconnecting as an unauthenticated viewer with the stale ?a=admin
	// shell tier now signals _accessMismatch:true and closes. Use a local
	// deadline so a stuck-open stream fails this test promptly.
	req2Ctx, cancelReq2 := context.WithTimeout(ctx, 3*time.Second)
	defer cancelReq2()
	req2, err := http.NewRequestWithContext(req2Ctx, http.MethodGet, srv.URL+"/board/stream?a=admin&u=&auth=0", nil)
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

	// Same-tier, same-account reconnect across an auth-mode flip (e.g. an
	// admin session already active when auth was disabled) must also signal
	// _accessMismatch:true so the page shell reloads from actor input to banner.
	req3Ctx, cancelReq3 := context.WithTimeout(ctx, 3*time.Second)
	defer cancelReq3()
	req3, err := http.NewRequestWithContext(req3Ctx, http.MethodGet, srv.URL+"/board/stream?a=admin&u=admin-1&auth=0", nil)
	if err != nil {
		t.Fatalf("NewRequest auth-mode reconnect: %v", err)
	}
	req3 = req3.WithContext(auth.WithUser(req3.Context(), &auth.User{
		ID:          "admin-1",
		DisplayName: "Admin",
		Role:        auth.RoleAdmin,
	}))
	rec3 := httptest.NewRecorder()
	h.Stream(rec3, req3)
	if !strings.Contains(rec3.Body.String(), `"_accessMismatch":true`) {
		t.Fatalf("expected _accessMismatch:true when SSR auth mode changed for same admin user, got:\n%s", rec3.Body.String())
	}

	// Control request: matching auth=1 for the same admin user must report
	// _accessMismatch:false and remain open until canceled.
	req4Ctx, cancelReq4 := context.WithCancel(ctx)
	defer cancelReq4()
	req4, err := http.NewRequestWithContext(req4Ctx, http.MethodGet, srv.URL+"/board/stream?a=admin&u=admin-1&auth=1", nil)
	if err != nil {
		t.Fatalf("NewRequest matching auth-mode control: %v", err)
	}
	req4 = req4.WithContext(auth.WithUser(req4.Context(), &auth.User{
		ID:          "admin-1",
		DisplayName: "Admin",
		Role:        auth.RoleAdmin,
	}))
	enteredWait4 := make(chan struct{})
	completedWait4 := make(chan struct{})
	var waitCalls4 atomic.Int32
	var completedOnce4 sync.Once
	onWait4 := func() {
		if waitCalls4.Add(1) == 1 {
			close(enteredWait4)
			return
		}
		completedOnce4.Do(func() { close(completedWait4) })
	}
	h.onStreamWait.Store(&onWait4)
	defer h.onStreamWait.Store(nil)

	rec4 := httptest.NewRecorder()
	done4 := make(chan struct{})
	go func() {
		defer close(done4)
		h.Stream(rec4, req4)
	}()
	select {
	case <-enteredWait4:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for matching-auth stream to enter subscription wait")
	}
	select {
	case <-done4:
		t.Fatal("matching-auth stream returned prematurely instead of staying open")
	default:
	}
	// Wake the first wait and require the stream to complete it (reaching the
	// next wait) before canceling; the first hook runs before WaitAfterGen.
	svc.hub.NotifyScope(DefaultScope)
	select {
	case <-completedWait4:
	case <-done4:
		t.Fatal("matching-auth stream returned before completing a wait cycle")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for matching-auth stream to complete a wait cycle")
	}
	select {
	case <-done4:
		t.Fatal("matching-auth stream returned prematurely instead of staying open")
	default:
	}
	cancelReq4()
	select {
	case <-done4:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for matching-auth stream to return after cancel")
	}
	if !strings.Contains(rec4.Body.String(), `"_accessMismatch":false`) {
		t.Fatalf("expected _accessMismatch:false when SSR auth mode matches for same admin user, got:\n%s", rec4.Body.String())
	}

	t.Run("auth flip exits before heartbeat", func(t *testing.T) {
		const (
			longKeepalive = 10 * time.Second
			exitDeadline  = 2 * time.Second
		)
		h2 := NewHandlers(svc, nil, log, false, "test-boot")
		h2.SetKeepaliveInterval(longKeepalive)

		enteredWait := make(chan struct{})
		var waitOnce sync.Once
		onWait2 := func() { waitOnce.Do(func() { close(enteredWait) }) }
		h2.onStreamWait.Store(&onWait2)

		exitReason2Ch := make(chan string, 4)
		onExit2 := func(reason string) {
			select {
			case exitReason2Ch <- reason:
			default:
			}
		}
		h2.onStreamExit.Store(&onExit2)

		r2 := chi.NewRouter()
		RegisterRoutes(r2, h2)
		srv2 := httptest.NewServer(r2)
		defer srv2.Close()

		reqAuthCtx, cancelAuthReq := context.WithTimeout(ctx, longKeepalive)
		defer cancelAuthReq()
		reqAuth, err := http.NewRequestWithContext(reqAuthCtx, http.MethodGet, srv2.URL+"/board/stream?a=admin&u=&auth=0", nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		respAuth, err := srv2.Client().Do(reqAuth)
		if err != nil {
			t.Fatalf("GET /board/stream: %v", err)
		}
		defer respAuth.Body.Close()

		liveAuthCh := make(chan struct{})
		var sawKeepalive atomic.Bool
		doneAuthCh := make(chan error, 1)
		go func() {
			scanner := bufio.NewScanner(respAuth.Body)
			signaledLive := false
			for scanner.Scan() {
				line := scanner.Text()
				if !signaledLive && strings.Contains(line, `"_accessMismatch":false`) {
					signaledLive = true
					close(liveAuthCh)
				}
				if strings.HasPrefix(line, ": keepalive") {
					sawKeepalive.Store(true)
				}
			}
			doneAuthCh <- scanner.Err()
		}()

		select {
		case <-liveAuthCh:
		case <-time.After(exitDeadline):
			t.Fatal("timed out waiting for initial SSE live signal")
		}
		select {
		case <-enteredWait:
		case scanErr := <-doneAuthCh:
			t.Fatalf("stream exited before entering subscription wait: %v", scanErr)
		case <-time.After(exitDeadline):
			t.Fatal("timed out waiting for stream to enter subscription wait")
		}

		h2.SetAuthEnabled(true)

		select {
		case scanErr := <-doneAuthCh:
			if scanErr != nil {
				t.Fatalf("stream read error after SetAuthEnabled(true): %v", scanErr)
			}
		case <-time.After(exitDeadline):
			t.Fatal("stream did not exit before keepalive interval after SetAuthEnabled(true)")
		}
		if sawKeepalive.Load() {
			t.Fatal("stream emitted keepalive heartbeat before exiting on auth flip")
		}
		select {
		case gotReason := <-exitReason2Ch:
			if gotReason != "auth_mode_changed" {
				t.Fatalf("stream exit reason = %q, want %q", gotReason, "auth_mode_changed")
			}
		case <-time.After(exitDeadline):
			t.Fatal("timed out waiting for recorded stream exit reason")
		}
	})
}

func TestBoardTemplatesRenderFocusAndPendingAttributes(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	props := pages.IndexProps{
		CanMutate:     true,
		AuthEnabled:   false,
		Actor:         "alice",
		HasSavedActor: true,
		Board: pages.BoardView{
			CanMutate:   true,
			CanReplay:   true,
			StreamEpoch: 3,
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
		`style="display: none" data-show="!$_pendingRenameIds.includes(&#39;item-1&#39;)"`,
		`data-seq="1"`,
		`data-gen="`,
		`data-src="`,
		`id="board-region" class="stack" data-seq="0" data-gen="0" data-src="0" data-epoch="3"`,
		`<input type="hidden" name="epoch" value="3">`,
		`&#34;epoch&#34;:&#34;3&#34;`,
		`&#34;_boardEpoch&#34;:&#34;3&#34;`,
		`id="new-item-stale-link"`,
		`&amp;auth=0`,
		`without Datastar, item actions use your saved actor preference.`,
		`if (sourceChanged || epochChanged || regressed) { if ($_acceptedDeleteIds?.includes(rid)) { $_acceptedDeleteIds = $_acceptedDeleteIds.filter(x =&gt; x !== rid); } const row = document.getElementById(&#39;item-&#39; + rid); if (row) { row.removeAttribute(&#39;data-delete-accepted&#39;); const hadConfirm = row.hasAttribute(&#39;data-confirm-delete&#39;); const aeDel = document.activeElement; const confirmFocused = !!aeDel &amp;&amp; row.contains(aeDel) &amp;&amp; (aeDel.id === &#39;delete-confirm-&#39; + rid || aeDel.dataset?.cancelDelete === rid); row.removeAttribute(&#39;data-confirm-delete&#39;); if (hadConfirm &amp;&amp; confirmFocused) { requestAnimationFrame(() =&gt; { const cur = document.activeElement; if (!cur || cur === document.body || cur === document.documentElement || cur === aeDel) { document.getElementById(&#39;delete-trigger-&#39; + rid)?.focus(); } }); } } if (saved) { const next = { ...$_renameSaved }; delete next[rid]; $_renameSaved = next; } }`,
		`const sum = document.getElementById(&#39;rename-summary-&#39; + rid);`,
		`id="delete-form-item-1"`,
		`if (!draft || typeof draft !== &#39;object&#39; || rowEpoch === &#39;&#39; || String(draft.epoch ?? &#39;&#39;) !== rowEpoch) { if (hasBoard) delete el._renameDrafts[rid]; continue; }`,
		`if (rowEpoch !== '' && formEpoch !== rowEpoch) { delete h._renameDrafts[id]; }`,
		`const draft = (rawDraft && typeof rawDraft === 'object' && rowEpochStr !== '' && String(rawDraft.epoch ?? '') === rowEpochStr) ? rawDraft : null;`,
		`if (rowEpoch !== '' && formEpoch !== rowEpoch) { const h = document.getElementById('board-stream-host'); if (h?._renameDrafts) delete h._renameDrafts[id]; const msg = 'The board was replaced or reset. Reload to see the current items.'; $_boardError = msg; $_renameErrors = { ...($_renameErrors || {}), [id]: { message: msg, epoch: rowEpoch } }; return; }`,
		`if ($_deleteAcked && Object.hasOwn($_deleteAcked, delId) && $_deleteAcked[delId] != null)`,
		`else if ($_deleteStale && Object.hasOwn($_deleteStale, delId) && $_deleteStale[delId])`,
		`r.removeAttribute('data-confirm-delete'); if (confirmFocused) {`,
		`const epochMatches = rowEpochStr !== '' && ackEpochStr !== '' && ackEpochStr === rowEpochStr;`,
		`if (hasAck && !hasRenameErr && epochMatches)`,
		`if (rowEpochStr !== '' && savedEpochStr === rowEpochStr && projSeq < Number(saved.seq || 0))`,
		`const isCurrent = !h || !h._itemsActiveReqId || !d.el._reqId || d.el._reqId === h._itemsActiveReqId;`,
		`if ((t === 'finished' || t === 'error' || t === 'retries-failed') && isCurrent) { $_pendingDeleteId = ''; $_pendingItemId = ''; }`,
		`else if (!d.el._delRejected) { if (isCurrent) $_boardError = 'Could not confirm the delete. Check the board or try again.'; }`,
		`if (h) h._renameAlertOwner = renameId;`,
		`if (hasAck && h?._renameAlertOwner === renameId &&`,
		`String($_renameErrors?.[&#39;item-1&#39;]?.epoch ?? &#39;&#39;) === document.getElementById(&#39;rename-summary-item-1&#39;)?.dataset.epoch`,
		`const confirmFocused = !!aeDel &amp;&amp; row.contains(aeDel) &amp;&amp; (aeDel.id === &#39;delete-confirm-&#39; + rid || aeDel.dataset?.cancelDelete === rid);`,
		`if (t === 'finished') { if ($_createAcked) { $_statusNotice = 'Item appended.';`,
		`if (t === 'error' && st === '409') {`,
		`if (t === 'error' && st === '413') {`,
		`else if ($_submitConflict) { if (d.el._unresolvedSubmit) d.el._unresolvedSubmit.conflict = true; } else if ($_error !== '') { if (d.el._unresolvedSubmit) d.el._unresolvedSubmit = undefined; }`,
		`if (t === 'finished' && d.el._replayStarted && !d.el._replayFailed && !$_replayPendingResult) $_statusNotice = 'Read model replayed from JetStream.';`,
		`!$_pendingRenameIds.includes(id) && !($_pendingItemId === id && $_itemsPending)`,
		`if ($_boardError === 'Could not confirm the delete. Check the board or try again.' || $_boardError === 'Could not confirm the update. Check the board or try again.' || $_boardError === 'Request is too large to send. Shorten the actor name and try again.' || $_boardError === 'The board source changed. Reload the page to see current items.') $_boardError = '';`,
		`if (el._unresolvedSubmit.conflict) { $_submitConflict = true; return; }`,
		`if (currentEpoch !== '' && el._unresolvedSubmit.epoch !== currentEpoch) { el._unresolvedSubmit.conflict = true; $_submitConflict = true; $_submitStale = el._unresolvedSubmit.epoch;`,
		`if (hi && hi.value && hi.hasAttribute('data-preserved') && formEpoch !== '' && currentEpoch !== '' && formEpoch !== currentEpoch) { el._unresolvedSubmit = { id: hi.value, key: k, epoch: formEpoch, conflict: true }; $_submitConflict = true; $_submitStale = formEpoch;`,
		`if (hi && !canReuseID) { hi.defaultValue = ''; hi.value = ''; hi.removeAttribute('data-preserved'); }`,
		`if (hi) { hi.defaultValue = ''; hi.value = ''; hi.removeAttribute('data-preserved'); } const he = d.el.elements.namedItem('epoch');`,
		`if (k !== el._unresolvedSubmit.key) { $_submitConflict = true;`,
		`data-show="$_submitConflict && ($_submitStale === '' || ($_boardEpoch !== '' && $_boardEpoch !== $_submitStale))"`,
		`data-show="$_submitStale !== ''"`,
		`const f = el.form; if (f) { f._unresolvedSubmit = undefined; const hi = f.elements.namedItem('clientId'); if (hi) { hi.defaultValue = ''; hi.value = ''; hi.removeAttribute('data-preserved'); } const he = f.elements.namedItem('epoch'); const regionEpoch = document.getElementById('board-region')?.dataset.epoch ?? ''; if (he && regionEpoch !== '') { he.defaultValue = regionEpoch; he.value = regionEpoch; } } $_submitConflict = false; $_submitStale = ''; $_error = ''; if ($_boardError === 'The board source changed. Reload the page to see current items.') $_boardError = ''; f?.requestSubmit();`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("rendered HTML missing %q", want)
		}
	}
	for _, id := range []string{"delete-trigger-item-1", "replay-trigger"} {
		start := strings.Index(html, `id="`+id+`"`)
		if start < 0 {
			t.Fatalf("rendered HTML missing confirmation trigger %q", id)
		}
		end := strings.Index(html[start:], ">")
		if end < 0 {
			t.Fatalf("confirmation trigger %q has no opening-tag end", id)
		}
		tag := html[start : start+end]
		if !strings.Contains(tag, `type="button"`) || !strings.Contains(tag, `disabled`) {
			t.Fatalf("trigger %q can submit before initialization: %s", id, tag)
		}
	}
	if !strings.Contains(html, `data-confirm-delete`) || !strings.Contains(html, `$_confirmReplay = true`) {
		t.Fatal("rendered click handlers do not arm Delete and Replay confirmation")
	}
	delFormStart := strings.Index(html, `id="delete-form-item-1"`)
	if delFormStart < 0 {
		t.Fatal("rendered HTML missing delete form")
	}
	delFormEnd := strings.Index(html[delFormStart:], "</form>")
	if delFormEnd < 0 {
		t.Fatal("rendered delete form has no closing tag")
	}
	delFormHTML := html[delFormStart : delFormStart+delFormEnd]
	if !strings.Contains(delFormHTML, `delete-native-btn`) || !strings.Contains(delFormHTML, `data-attr:style="'display: none'"`) {
		t.Fatal("rendered delete form missing native submit fallback that hides after initialization")
	}
	nativeHTML := html
	props.FormClientID = "fresh-unused-id"
	props.FormClientIDPreserved = false
	props.FormConflict = false
	buf.Reset()
	if err := pages.Index(props).Render(t.Context(), &buf); err != nil {
		t.Fatalf("pages.Index fresh clientId render: %v", err)
	}
	if freshHTML := buf.String(); !strings.Contains(freshHTML, `<input type="hidden" name="clientId" value="fresh-unused-id">`) || strings.Contains(freshHTML, `data-preserved="true"`) {
		t.Fatal("fresh pre-minted clientId must not carry data-preserved")
	}
	props.FormClientID = "preserved-conflict-id"
	props.FormClientIDPreserved = false
	props.FormConflict = true
	buf.Reset()
	if err := pages.Index(props).Render(t.Context(), &buf); err != nil {
		t.Fatalf("pages.Index conflict clientId render: %v", err)
	}
	if !strings.Contains(buf.String(), `<input type="hidden" name="clientId" value="preserved-conflict-id" data-preserved="true">`) {
		t.Fatal("conflict clientId must carry data-preserved")
	}
	props.FormClientID = "preserved-validation-id"
	props.FormClientIDPreserved = true
	props.FormConflict = false
	buf.Reset()
	if err := pages.Index(props).Render(t.Context(), &buf); err != nil {
		t.Fatalf("pages.Index validation clientId render: %v", err)
	}
	if !strings.Contains(buf.String(), `<input type="hidden" name="clientId" value="preserved-validation-id" data-preserved="true">`) {
		t.Fatal("preserved validation clientId must carry data-preserved")
	}
	props.FormClientID = ""
	props.FormClientIDPreserved = false
	props.FormConflict = false
	props.Board.CanReplay = true
	props.Board.ReplayFailed = true
	buf.Reset()
	if err := pages.Index(props).Render(t.Context(), &buf); err != nil {
		t.Fatalf("pages.Index recovery render: %v", err)
	}
	recoveryHTML := buf.String()
	if !strings.Contains(recoveryHTML, "Replay failed. The board is available again") || strings.Contains(recoveryHTML, `id="replay-form"`) {
		t.Fatal("replay recovery page must show failure notice without another replay form")
	}
	if !strings.Contains(recoveryHTML, `replay=failed`) {
		t.Fatal("replay recovery stream URL must preserve the recovery marker across reconnects")
	}
	if !strings.Contains(recoveryHTML, `data-stream-url=`) || !strings.Contains(recoveryHTML, `ritastar-stream-reconnect`) {
		t.Fatal("rendered page must carry a reconnectable stream URL and reconnect handler")
	}
	helperURL := static.Path("js/board-stream.js")
	helperTag := `<script type="module" src="` + helperURL + `" data-ignore></script>`
	helperIdx := strings.Index(recoveryHTML, helperTag)
	datastarIdx := strings.Index(recoveryHTML, static.Path("vendor/datastar.js"))
	if helperIdx < 0 || datastarIdx < 0 || helperIdx >= datastarIdx {
		t.Fatalf("board-stream.js module tag must render before datastar.js (helperIdx=%d datastarIdx=%d)", helperIdx, datastarIdx)
	}
	if !strings.Contains(recoveryHTML, `data-on:ritastar-stream-reconnect="if (document.hidden || (el._streamInflight || 0) > 0) return; const u = el.getAttribute('data-stream-url'); if (u) { const c = (el._streamController = new AbortController()); @get(u, {retry: 'never', openWhenHidden: true, requestCancellation: c, filterSignals: {include: /^$/}}) }"`) {
		t.Fatal("reconnect handler must read data-stream-url and pass it to @get")
	}
	if !strings.Contains(recoveryHTML, "if (id === 'board-region' && t === 'datastar-patch-elements') { const region = document.getElementById('board-region'); window.__ritastarBoardStream?.syncURL(document.getElementById('board-stream-host'), region); if (region?.dataset.epoch !== undefined && $_boardEpoch !== region.dataset.epoch) $_boardEpoch = region.dataset.epoch; return; }") ||
		!strings.Contains(recoveryHTML, "if (region) { window.__ritastarBoardStream?.syncURL(el, region); if (region.dataset.epoch !== undefined &amp;&amp; $_boardEpoch !== region.dataset.epoch) $_boardEpoch = region.dataset.epoch; }") {
		t.Fatal("board updates and mutation observer must refresh s, g, and src via __ritastarBoardStream.syncURL and sync _boardEpoch")
	}
	if !strings.Contains(recoveryHTML, "if (id === 'board-stream-host') { window.__ritastarBoardStream?.handleFetch(d.el, t, d.argsRaw, $_accessMismatch, (s) => { $_streamState = s; }); return; }") {
		t.Fatal("board-stream-host fetch events must delegate to __ritastarBoardStream.handleFetch")
	}
	if !strings.Contains(recoveryHTML, "window.__ritastarBoardStream?.bindVisibility(el);") {
		t.Fatal("board-stream-host initialization must bind visibility handling via __ritastarBoardStream.bindVisibility")
	}
	if strings.Count(recoveryHTML, "openWhenHidden: true") != 2 {
		t.Fatal("initial and reconnect streams must disable stale automatic visibility resumes")
	}
	jsReq := httptest.NewRequest(http.MethodGet, helperURL, nil)
	jsRec := httptest.NewRecorder()
	static.Handler().ServeHTTP(jsRec, jsReq)
	if jsRec.Code != http.StatusOK {
		t.Fatalf("GET %s returned status %d, want 200", helperURL, jsRec.Code)
	}
	if ct := jsRec.Header().Get("Content-Type"); !strings.Contains(strings.ToLower(ct), "javascript") {
		t.Fatalf("GET %s Content-Type = %q, want javascript", helperURL, ct)
	}
	helperJS := jsRec.Body.String()
	if !strings.Contains(helperJS, "if (!host || host.id !== 'board-stream-host') return;") {
		t.Fatal("handleFetch must scope stream events strictly to #board-stream-host")
	}
	if !strings.Contains(helperJS, "u.searchParams.set('s', region.dataset.seq || '0');") ||
		!strings.Contains(helperJS, "u.searchParams.set('g', region.dataset.gen || '0');") ||
		!strings.Contains(helperJS, "u.searchParams.set('src', region.dataset.src || '0');") ||
		!strings.Contains(helperJS, "u.pathname + u.search") {
		t.Fatal("syncURL must refresh s, g, and src on data-stream-url")
	}
	if !strings.Contains(helperJS, "document.addEventListener('visibilitychange'") || !strings.Contains(helperJS, "host._streamController?.abort()") {
		t.Fatal("hidden tabs must pause the stream and resume through the current URL")
	}
	if !strings.Contains(helperJS, "host._streamPaused = false;\n\t\t\t\thost.dispatchEvent(new Event('ritastar-stream-reconnect'));") {
		t.Fatal("paused stream resume must clear _streamPaused and dispatch ritastar-stream-reconnect")
	}
	if !strings.Contains(helperJS, "else if (type === 'datastar-patch-elements') {\n\t\thost._streamSawBoard = true;\n\t\tif (!host._streamOpenedAt) host._streamOpenedAt = Date.now();\n\t\tif (!host._streamConfirmedAt) host._streamConfirmedAt = Date.now();\n\t}") {
		t.Fatal("board patches must start the stream-health clock on the first event and record confirmation time without eagerly resetting retry backoff")
	}
	if !strings.Contains(helperJS, "host._streamOpenedAt = 0;\n\t\thost._streamSignalOpenedAt = 0;\n\t\thost._streamSawBoard = false;\n\t\thost._streamSawSignal = false;") ||
		!strings.Contains(helperJS, "else if (type === 'datastar-patch-signals') {\n\t\thost._streamSawSignal = true;\n\t\tif (!host._streamOpenedAt) host._streamOpenedAt = Date.now();\n\t\tif (!host._streamSignalOpenedAt) host._streamSignalOpenedAt = Date.now();\n\t}") {
		t.Fatal("stream start must leave the health clock unset and signal patches must start it on the first event without resetting backoff")
	}
	if !strings.Contains(helperJS, "(host._streamSawBoard && host._streamConfirmedAt > 0 && host._streamOpenedAt > 0 && Date.now() - host._streamOpenedAt >= 1000) || (host._streamSawSignal && host._streamSignalOpenedAt > 0 && Date.now() - host._streamSignalOpenedAt > 5000);") ||
		!strings.Contains(helperJS, "const boardConfirmed = host._streamSawBoard && host._streamConfirmedAt > 0;") ||
		!strings.Contains(helperJS, "if (streamHealthy) host._streamRetry = 0;") {
		t.Fatal("the finished handler must reset retry backoff only after a confirmed board patch on a stream whose first event arrived at least 1000ms earlier, or after a signal-only stream stayed open past 5s")
	}
	if !strings.Contains(helperJS, "const nonRetryable4xx = statusCode >= 400 && statusCode < 500 && statusCode !== 408 && statusCode !== 429;") ||
		!strings.Contains(helperJS, "if ((host._streamInflight || 0) === 0 && !nonRetryable4xx)") {
		t.Fatal("non-transient 4xx stream responses must suppress automatic retries")
	}
	if !strings.Contains(helperJS, "Math.min((host._streamRetry || 0) + 1, 11)") ||
		!strings.Contains(helperJS, "attempt > 10 ? 60000 : Math.min(500 * Math.pow(1.5, attempt - 1), 5000)") ||
		!strings.Contains(helperJS, "Math.max(boardConfirmed ? 1000 : 0,") {
		t.Fatal("automatic stream reconnects must continue with a slow probe after the fast retry budget and keep a minimum delay after a confirmed board patch")
	}
	view := props.Board
	view.CanReplay = true
	view.ReplayFailed = true
	buf.Reset()
	if err := pages.BoardRegion(view, 0, 0, 0).Render(t.Context(), &buf); err != nil {
		t.Fatalf("pages.BoardRegion recovery render: %v", err)
	}
	if strings.Contains(buf.String(), `id="replay-form"`) {
		t.Fatal("replay recovery stream patch must not restore the replay form")
	}
	if !strings.Contains(recoveryHTML, `/board/stream?a=admin`) {
		t.Fatal("replay recovery stream must retain the admin access tier")
	}
	nativeButtonFound := false
	for offset := 0; ; {
		rel := strings.Index(nativeHTML[offset:], "<button")
		if rel < 0 {
			break
		}
		start := offset + rel
		end := strings.Index(nativeHTML[start:], ">")
		if end < 0 {
			t.Fatal("native replay button has no opening-tag end")
		}
		tag := nativeHTML[start : start+end+1]
		if strings.Contains(tag, `aria-describedby="replay-native-warning"`) {
			nativeButtonFound = true
			if !strings.Contains(tag, `type="submit"`) || !strings.Contains(tag, `data-attr:style="'display: none'"`) {
				t.Fatalf("native replay button must submit and hide after initialization: %s", tag)
			}
			break
		}
		offset = start + end + 1
	}
	if !nativeButtonFound {
		t.Fatal(`rendered replay form missing native replay button with aria-describedby="replay-native-warning"`)
	}
	const nativeWarning = `id="replay-native-warning" class="replay-hint" data-attr:style="'display: none'"`
	if !strings.Contains(nativeHTML, nativeWarning) {
		t.Errorf("rendered replay form missing native replay warning paragraph %q", nativeWarning)
	}
	for _, formID := range []string{"rename-form-item-1", "toggle-form-item-1", "delete-form-item-1"} {
		start := strings.Index(html, `id="`+formID+`"`)
		if start < 0 {
			t.Fatalf("rendered HTML missing form %q", formID)
		}
		endRel := strings.Index(html[start:], "</form>")
		if endRel < 0 {
			t.Fatalf("rendered HTML form %q has no closing tag", formID)
		}
		formHTML := html[start : start+endRel]
		if !strings.Contains(formHTML, `<input type="hidden" name="epoch" value="3">`) {
			t.Fatalf("rendered HTML form %q missing epoch input value 3: %s", formID, formHTML)
		}
	}
}

type deadlineRecordingWriter struct {
	http.ResponseWriter
	mu           sync.Mutex
	deadlines    []time.Time
	firstNonZero chan struct{}
	signalOnce   sync.Once
}

func (w *deadlineRecordingWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadlines = append(w.deadlines, t)
	w.mu.Unlock()
	if !t.IsZero() && w.firstNonZero != nil {
		w.signalOnce.Do(func() { close(w.firstNonZero) })
	}
	return nil
}

func TestMergeStreamContextDoesNotExtendEarlierDeadline(t *testing.T) {
	t.Parallel()

	shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
	authCtx, cancelAuth := context.WithCancel(t.Context())
	rec := &deadlineRecordingWriter{
		ResponseWriter: httptest.NewRecorder(),
		firstNonZero:   make(chan struct{}),
	}
	sd := &streamDeadline{w: rec}

	streamCtx, cleanup := mergeStreamContext(sd, t.Context(), 500*time.Millisecond, shutdownCtx, authCtx)
	defer cleanup()

	cancelShutdown()
	select {
	case <-streamCtx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for shutdown to cancel streamCtx")
	}
	select {
	case <-rec.firstNonZero:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for shutdown write deadline to be recorded")
	}
	cancelAuth()
	sd.setCancel(500 * time.Millisecond)
	sd.clearFrame()
	cleanup()

	rec.mu.Lock()
	got := len(rec.deadlines)
	rec.mu.Unlock()
	if got != 1 {
		t.Fatalf("SetWriteDeadline call count = %d, want 1", got)
	}
}

func TestStreamDeadlineSetCancelDoesNotExtendEarlierFrameDeadline(t *testing.T) {
	t.Parallel()

	// Controlled clock mirroring the production five-second frame budget:
	// assert the exact frame deadline, then advance until less than the
	// 500ms grace remains so cancellation must retain the original.
	fixed := time.Unix(1_700_000_000, 0)
	now := fixed
	rec := &deadlineRecordingWriter{
		ResponseWriter: httptest.NewRecorder(),
	}
	sd := &streamDeadline{w: rec, now: func() time.Time { return now }}

	sd.setFrame(5 * time.Second)
	rec.mu.Lock()
	got := append([]time.Time(nil), rec.deadlines...)
	rec.mu.Unlock()
	if len(got) != 1 || !got[0].Equal(fixed.Add(5*time.Second)) {
		t.Fatalf("frame deadlines = %v, want [%v]", got, fixed.Add(5*time.Second))
	}

	now = fixed.Add(4600 * time.Millisecond)
	sd.setCancel(500 * time.Millisecond)

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.deadlines) != 1 {
		t.Fatalf("SetWriteDeadline call count = %d, want 1 (setCancel must not extend an earlier frame deadline)", len(rec.deadlines))
	}
	if want := fixed.Add(5 * time.Second); !rec.deadlines[0].Equal(want) {
		t.Fatalf("recorded deadline = %v, want original frame deadline %v", rec.deadlines[0], want)
	}
}

func TestStreamDeadlineSetCancelShortensLaterFrameDeadline(t *testing.T) {
	t.Parallel()

	// Controlled clock: with wall-clock durations a scheduler pause of
	// more than 450ms between setFrame and setCancel would make the
	// cancel deadline later than the frame deadline and skip the
	// shortening branch this test exercises.
	fixed := time.Unix(1_700_000_000, 0)
	rec := &deadlineRecordingWriter{
		ResponseWriter: httptest.NewRecorder(),
	}
	sd := &streamDeadline{w: rec, now: func() time.Time { return fixed }}

	sd.setFrame(500 * time.Millisecond)
	sd.setCancel(50 * time.Millisecond)

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if got := len(rec.deadlines); got != 2 {
		t.Fatalf("SetWriteDeadline call count = %d, want 2 (frame deadline plus shortened shutdown deadline)", got)
	}
	if want := fixed.Add(500 * time.Millisecond); !rec.deadlines[0].Equal(want) {
		t.Fatalf("frame deadline = %v, want %v", rec.deadlines[0], want)
	}
	if want := fixed.Add(50 * time.Millisecond); !rec.deadlines[1].Equal(want) {
		t.Fatalf("shutdown deadline = %v, want %v (earlier than frame deadline)", rec.deadlines[1], want)
	}
}

func TestRespondValidationErrorSanitizesInvalidUTF8Draft(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "utf8-err.sqlite"), false)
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
		Name:    "ritastar-utf8-err",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-utf8-err"))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	h := NewHandlers(svc, nil, log, false, "test-boot")
	epochStr := strconv.FormatUint(svc.StreamEpoch(), 10)
	badDraft := strings.Repeat("a", MaxTitleRunes) + "\xff"
	rec := httptest.NewRecorder()
	clientID := "validation-retry-id"
	req := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("title="+badDraft+"&clientId="+clientID+"&epoch="+epochStr))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	h.CreateItem(rec, req)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "private, no-store" {
		t.Fatalf("Cache-Control = %q, want %q (signed-in index responses must not be stored)", got, "private, no-store")
	}
	body := rec.Body.String()
	wantTitle := strings.Repeat("a", MaxTitleRunes) + "\uFFFD"
	if !strings.Contains(body, ErrTitleTooLong.Error()) {
		t.Fatalf("expected validation error %q in body", ErrTitleTooLong.Error())
	}
	if !strings.Contains(body, wantTitle) {
		t.Fatalf("expected sanitized draft %q in signals/body", wantTitle)
	}
	if !strings.Contains(body, `value="`+wantTitle+`"`) {
		t.Fatalf("expected sanitized draft %q in input value", wantTitle)
	}
	if !strings.Contains(body, `name="clientId" value="`+clientID+`" data-preserved="true"`) {
		t.Fatalf("validation response did not preserve client ID %q with data-preserved", clientID)
	}
	if !strings.Contains(body, `<input type="hidden" name="epoch" value="`+epochStr+`">`) {
		t.Fatalf("validation response did not preserve source epoch %q", epochStr)
	}
	if !strings.Contains(body, `id="actor-name" name="actor" type="text" value=""`) {
		t.Fatalf("validation response changed the submitted blank actor: %s", body)
	}

	// A signed-in Index 200 response must carry the private cache policy
	// as well (the assertion above only covers the auth-disabled render).
	h.SetAuthEnabled(true)
	idxReq := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(auth.WithUser(ctx, &auth.User{ID: "user-1", Role: auth.RoleMember}))
	idxRec := httptest.NewRecorder()
	h.Index(idxRec, idxReq)
	if idxRec.Code != http.StatusOK {
		t.Fatalf("signed-in Index status = %d, want 200", idxRec.Code)
	}
	if got := idxRec.Header().Get("Cache-Control"); got != "private, no-store" {
		t.Fatalf("signed-in Index Cache-Control = %q, want %q", got, "private, no-store")
	}

	// Authenticated CreateItem retries: same account succeeds idempotently without
	// appending a duplicate; different accounts (even with the same display name)
	// with the same clientId get 409.
	alice := &auth.User{ID: "u-alice", DisplayName: "Alice", Role: auth.RoleMember}
	aliceSameName := &auth.User{ID: "u-alice-2", DisplayName: "Alice", Role: auth.RoleMember}
	bob := &auth.User{ID: "u-bob", DisplayName: "Bob", Role: auth.RoleMember}
	postAuthCreate := func(u *auth.User, clientID, title string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("title="+title+"&clientId="+clientID+"&epoch="+epochStr)).
			WithContext(auth.WithUser(ctx, u))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		h.CreateItem(w, r)
		return w
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_ritastar-utf8-err")
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	if w := postAuthCreate(alice, "auth-retry-id-1", "Shared Title"); w.Code != http.StatusSeeOther && w.Code != http.StatusAccepted {
		t.Fatalf("first authenticated create status = %d, want 303 or 202", w.Code)
	}
	beforeInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info before retry: %v", err)
	}
	if w := postAuthCreate(alice, "auth-retry-id-1", "Shared Title"); w.Code != http.StatusSeeOther && w.Code != http.StatusAccepted {
		t.Fatalf("exact authenticated retry status = %d, want 303 or 202", w.Code)
	}
	afterInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after retry: %v", err)
	}
	if afterInfo.State.Msgs != beforeInfo.State.Msgs {
		t.Fatalf("stream message count after exact retry = %d, want unchanged %d", afterInfo.State.Msgs, beforeInfo.State.Msgs)
	}
	if w := postAuthCreate(aliceSameName, "auth-retry-id-1", "Shared Title"); w.Code != http.StatusConflict {
		t.Fatalf("distinct account sharing display name retry status = %d, want 409", w.Code)
	}
	if w := postAuthCreate(bob, "auth-retry-id-1", "Shared Title"); w.Code != http.StatusConflict {
		t.Fatalf("cross-user authenticated retry status = %d, want 409", w.Code)
	}
	afterConflictInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after cross-user retry: %v", err)
	}
	if afterConflictInfo.State.Msgs != beforeInfo.State.Msgs {
		t.Fatalf("stream message count after cross-user retry = %d, want unchanged %d", afterConflictInfo.State.Msgs, beforeInfo.State.Msgs)
	}
	projDeadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 1 {
			break
		}
		if time.Now().After(projDeadline) {
			t.Fatalf("timed out waiting for 1-item SQLite projection (len=%d, err=%v)", len(snap.Items), snapErr)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestReplayCanceledContextReturnsNonSuccessStatus(t *testing.T) {
	t.Parallel()

	h := NewHandlers(nil, nil, slog.New(slog.DiscardHandler), false, "test-boot")
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/board/replay", nil).WithContext(canceledCtx)
	rec := httptest.NewRecorder()
	h.Replay(rec, req)
	if rec.Code != http.StatusRequestTimeout {
		t.Fatalf("Replay with canceled context status = %d, want %d", rec.Code, http.StatusRequestTimeout)
	}
}

func TestIndexRecoveryResponseRequiresActiveRecovery(t *testing.T) {
	t.Parallel()

	h := NewHandlers(nil, nil, slog.New(slog.DiscardHandler), false, "test-boot")
	req := httptest.NewRequest(http.MethodGet, "/?replay=failed", nil).WithContext(auth.WithUser(t.Context(), &auth.User{ID: "admin", Role: auth.RoleAdmin}))
	rec := httptest.NewRecorder()
	h.Index(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("recovery Index status = %d, want 503", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "still in progress") {
		t.Fatalf("recovery Index claimed active recovery without recovery: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "not confirmed") {
		t.Fatalf("recovery Index did not report unconfirmed recovery: %s", rec.Body.String())
	}
}

func TestIndexRecoveryPageRendersSnapshotWithoutReplayForm(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})
	store, err := db.Open(ctx, filepath.Join(tmpDir, "index-recovery.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	natsSrv, err := embeddednats.Start(embeddednats.Config{Host: "127.0.0.1", Port: -1, StoreDir: filepath.Join(tmpDir, "nats"), ReadyTimeout: 5 * time.Second, Logger: log})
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
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{Name: "ritastar-index-recovery", Storage: jetstream.MemoryStorage})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}
	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-index-recovery"))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	if _, _, err := svc.CreateItem(ctx, "Recovered item", "alice"); err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	itemID := ""
	for {
		snap, err := svc.Snapshot(ctx)
		if err == nil && len(snap.Items) == 1 {
			itemID = snap.Items[0].Id
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for projection")
		}
		time.Sleep(5 * time.Millisecond)
	}
	h := NewHandlers(svc, nil, log, false, "test-boot")
	req := httptest.NewRequest(http.MethodGet, "/?replay=failed", nil)
	rec := httptest.NewRecorder()
	h.Index(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("recovery Index status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, itemID) {
		t.Fatalf("recovery Index did not render the snapshot item; body: %s", body)
	}
	start := strings.Index(body, `<form id="replay-form"`)
	if start >= 0 {
		end := strings.Index(body[start:], ">")
		if end < 0 {
			t.Fatal("recovery replay form has no opening-tag end")
		}
		tag := body[start : start+end+1]
		t.Fatalf("recovery replay form can submit before initialization: %s", tag)
	}
}

func TestBuildIndexPropsRecoveryRenderError(t *testing.T) {
	t.Parallel()

	h := NewHandlers(NewService(nil, nil, slog.New(slog.DiscardHandler)), nil, slog.New(slog.DiscardHandler), false, "test-boot")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := h.buildIndexProps(ctx, indexRenderOpts{replayFailed: true, hasSnapshot: true, snap: Snapshot{}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("buildIndexProps error = %v, want context.Canceled", err)
	}
	if !strings.Contains(err.Error(), "render recovery board") {
		t.Fatalf("buildIndexProps error = %v, want render recovery board prefix", err)
	}
}

func TestReplayNativeFormPostRedirectsToBoard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "native-replay.sqlite"), false)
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
		Name:    "ritastar-native-replay",
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-native-replay"))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	h := NewHandlers(svc, nil, log, false, "test-boot")
	r := chi.NewRouter()
	RegisterRoutes(r, h)

	req := httptest.NewRequest(http.MethodPost, "/board/replay", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusSeeOther {
		t.Fatalf("native replay POST status = %d, want %d", rec.Code, http.StatusSeeOther)
	}
	if got := rec.Header().Get("Location"); got != "/" {
		t.Fatalf("native replay POST Location = %q, want %q", got, "/")
	}
	if strings.Contains(rec.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("native replay POST returned SSE Content-Type %q", rec.Header().Get("Content-Type"))
	}
}

func TestReplayDatastarRequiresFlushCapability(t *testing.T) {
	t.Parallel()

	h := NewHandlers(nil, nil, slog.New(slog.DiscardHandler), false, "test-boot")
	req := httptest.NewRequest(http.MethodPost, "/board/replay", nil).WithContext(t.Context())
	req.Header.Set("Datastar-Request", "true")
	rec := httptest.NewRecorder()
	nonFlushing := struct{ http.ResponseWriter }{ResponseWriter: rec}
	h.Replay(nonFlushing, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("Replay without flush capability status = %d, want 503", rec.Code)
	}
}

func TestStreamRejectsClosedBroadcasterBeforeOpeningSSE(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, slog.New(slog.DiscardHandler))
	svc.Broadcaster().Close()
	h := NewHandlers(svc, nil, slog.New(slog.DiscardHandler), false, "test-boot")

	req := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
	rec := httptest.NewRecorder()
	h.Stream(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("Stream on closed broadcaster status = %d, want 503", rec.Code)
	}
	if strings.Contains(rec.Body.String(), `"_streamState":"live"`) {
		t.Fatalf("closed broadcaster stream must not announce live, got:\n%s", rec.Body.String())
	}
}

func TestStreamRejectsFailedProjectorBeforeOpeningSSE(t *testing.T) {
	t.Parallel()

	svc := NewService(nil, nil, slog.New(slog.DiscardHandler))
	svc.projectorFailed.Store(true)
	h := NewHandlers(svc, nil, slog.New(slog.DiscardHandler), false, "test-boot")

	req := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
	rec := httptest.NewRecorder()
	h.Stream(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("Stream with failed projector status = %d, want 503", rec.Code)
	}
	if strings.Contains(rec.Body.String(), `"_streamState":"live"`) {
		t.Fatalf("failed projector stream must not announce live, got:\n%s", rec.Body.String())
	}
}

func TestStreamRecoveryMarkerKeepsReplayFormHidden(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})
	store, err := db.Open(ctx, filepath.Join(tmpDir, "stream-recovery.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	natsSrv, err := embeddednats.Start(embeddednats.Config{Host: "127.0.0.1", Port: -1, StoreDir: filepath.Join(tmpDir, "nats"), ReadyTimeout: 5 * time.Second, Logger: log})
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
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{Name: "ritastar-stream-recovery", Storage: jetstream.MemoryStorage})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}
	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), "ritastar-stream-recovery"))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	h := NewHandlers(svc, nil, log, false, "test-boot")
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/board/stream?replay=failed", nil).WithContext(reqCtx)
	rec := newSynchronizedStreamWriter()
	done := make(chan struct{})
	go func() { defer close(done); h.Stream(rec, req) }()

	deadline := time.After(3 * time.Second)
	for {
		body := rec.String()
		if strings.Contains(body, "datastar-patch-elements") {
			if strings.Contains(body, `id="replay-form"`) {
				t.Fatal("recovery stream patch restored replay form")
			}
			if !strings.Contains(body, "No items projected yet") {
				t.Fatalf("recovery stream patch omitted board content: %s", body)
			}
			cancel()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("stream did not stop after request cancellation")
			}
			return
		}
		select {
		case <-done:
			t.Fatalf("recovery stream exited before board patch: %s", rec.String())
		case <-deadline:
			cancel()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("stream did not stop after patch timeout cancellation")
			}
			t.Fatal("timed out waiting for recovery board patch")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestStreamClosesOnTerminalProjectorFailureBeforeKeepalive(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "stream-ready.sqlite"), false)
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
	const storeName = "ritastar-stream-ready"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), storeName))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	h := NewHandlers(svc, nil, log, false, "test-boot")
	h.SetKeepaliveInterval(20 * time.Millisecond)

	waitCh := make(chan struct{}, 16)
	var waitCycles atomic.Uint64
	var replayCycle atomic.Uint64
	var replayPhase atomic.Bool
	var deletePhase atomic.Bool
	var postDeleteKeepalives atomic.Int64
	replayWaitCh := make(chan uint64, 16)
	replayKeepaliveCh := make(chan uint64, 16)
	onWait := func() {
		cycle := waitCycles.Add(1)
		if replayPhase.Load() {
			replayCycle.Store(cycle)
			select {
			case replayWaitCh <- cycle:
			default:
			}
			return
		}
		select {
		case waitCh <- struct{}{}:
		default:
		}
	}
	h.onStreamWait.Store(&onWait)
	var armDeleteGate atomic.Bool
	atIdleCheckCh := make(chan struct{})
	releaseIdleCheckCh := make(chan struct{})
	onIdleCheck := func() {
		if armDeleteGate.CompareAndSwap(true, false) {
			close(atIdleCheckCh)
			<-releaseIdleCheckCh
		}
	}
	h.onStreamIdleCheck.Store(&onIdleCheck)
	onKeepalive := func() {
		if deletePhase.Load() {
			postDeleteKeepalives.Add(1)
		}
		if replayPhase.Load() {
			cycle := waitCycles.Load()
			if replayCycle.Load() == cycle {
				select {
				case replayKeepaliveCh <- cycle:
				default:
				}
			}
		}
	}
	h.onStreamKeepalive.Store(&onKeepalive)
	exitReasonCh := make(chan string, 4)
	onExit := func(reason string) {
		select {
		case exitReasonCh <- reason:
		default:
		}
	}
	h.onStreamExit.Store(&onExit)

	r := chi.NewRouter()
	RegisterRoutes(r, h)
	srv := httptest.NewServer(r)
	defer srv.Close()

	reqCtx, cancelReq := context.WithTimeout(ctx, 10*time.Second)
	defer cancelReq()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL+"/board/stream", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /board/stream: %v", err)
	}
	defer resp.Body.Close()

	liveCh := make(chan struct{})
	keepaliveCh := make(chan struct{}, 16)
	doneCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		signaledLive := false
		for scanner.Scan() {
			line := scanner.Text()
			if !signaledLive && strings.Contains(line, `"_streamState":"live"`) {
				signaledLive = true
				close(liveCh)
			}
			if signaledLive && strings.HasPrefix(line, ": keepalive") {
				select {
				case keepaliveCh <- struct{}{}:
				default:
				}
			}
		}
		doneCh <- scanner.Err()
	}()

	select {
	case <-liveCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial SSE live signal")
	}
	select {
	case <-waitCh:
	case scanErr := <-doneCh:
		t.Fatalf("stream exited before entering wait: %v", scanErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stream wait")
	}

	// Recoverable replay must keep the open stream alive across keepalive ticks.
	// Wait for a server-side wait entered after BeginReplay and then a
	// server-side keepalive completion recorded for that replay wait cycle.
	svc.ready.Store(false)
	svc.replayInFlight.Store(true)
	svc.verifiedComplete.Store(false)
	svc.hub.BeginReplay()
	replayPhase.Store(true)
	var replayWaitCycle uint64
	select {
	case replayWaitCycle = <-replayWaitCh:
	case scanErr := <-doneCh:
		t.Fatalf("stream exited during recoverable replay: %v", scanErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for post-BeginReplay idle tick")
	}
	select {
	case hbCycle := <-replayKeepaliveCh:
		if hbCycle != replayWaitCycle {
			t.Fatalf("keepalive cycle = %d, want replay wait cycle %d", hbCycle, replayWaitCycle)
		}
	case scanErr := <-doneCh:
		t.Fatalf("stream closed during recoverable replay: %v", scanErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server-side keepalive write during recoverable replay")
	}
	replayPhase.Store(false)
	svc.hub.EndReplay()
	svc.ready.Store(true)
	svc.verifiedComplete.Store(true)
	svc.replayInFlight.Store(false)

	// Deleting the durable consumer while the stream is parked inside an idle
	// tick causes Ready() to latch projectorFailed before sending a heartbeat,
	// closing the stream without writing another keepalive.
	rPtr := svc.activeReactor.Load()
	if rPtr == nil || *rPtr == nil {
		t.Fatal("expected active reactor")
	}
	info, err := (*rPtr).Info(ctx)
	if err != nil {
		t.Fatalf("reactor.Info: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	var releaseIdleCheckOnce sync.Once
	releaseIdleCheck := func() {
		releaseIdleCheckOnce.Do(func() { close(releaseIdleCheckCh) })
	}
	defer releaseIdleCheck()

	// Pause the handler deterministically right before its next readiness
	// check, delete the durable consumer, enable post-deletion counting,
	// then release the handler so valid pre-delete heartbeats cannot be
	// counted and no heartbeat is written after deletion.
	armDeleteGate.Store(true)
	select {
	case <-atIdleCheckCh:
	case scanErr := <-doneCh:
		t.Fatalf("stream exited before consumer deletion handshake: %v", scanErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for idle check before consumer delete")
	}
	if err := stream.DeleteConsumer(ctx, info.Name); err != nil {
		releaseIdleCheck()
		t.Fatalf("stream.DeleteConsumer: %v", err)
	}
	deletePhase.Store(true)
	releaseIdleCheck()

	select {
	case scanErr := <-doneCh:
		if scanErr != nil {
			t.Fatalf("stream read error after consumer delete: %v", scanErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stream to close after durable consumer failure")
	}
	if got := postDeleteKeepalives.Load(); got != 0 {
		t.Fatalf("stream wrote %d keepalive(s) after durable consumer delete, want 0", got)
	}
	select {
	case gotReason := <-exitReasonCh:
		if gotReason != "projector_unavailable" {
			t.Fatalf("stream exit reason = %q, want %q", gotReason, "projector_unavailable")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stream exit reason")
	}
}

func TestRowCommandsRejectStaleEpochAndPreserveSameEpochBehavior(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "row-epoch.sqlite"), false)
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
	const storeName = "ritastar-row-epoch"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}

	svc := NewService(es, store, log, streamIdentityOption(t, natsSrv.Conn(), storeName))
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = svc.Close(closeCtx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	itemID, _, err := svc.CreateItem(ctx, "Alpha", "alice")
	if err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, err := svc.Snapshot(ctx)
		if err == nil && len(snap.Items) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for created item projection")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Simulate an advanced stream epoch so epoch=0 requests are stale.
	svc.streamEpoch.Store(2)

	h := NewHandlers(svc, nil, log, false, "test-boot")
	r := chi.NewRouter()
	RegisterRoutes(r, h)

	postForm := func(path, body string, datastarReq bool) *httptest.ResponseRecorder {
		reqCtx, reqCancel := context.WithTimeout(ctx, 30*time.Second)
		defer reqCancel()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)).WithContext(reqCtx)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if datastarReq {
			req.Header.Set("Datastar-Request", "true")
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	// Mismatched epoch=0 must be rejected for toggle, rename, and delete without
	// modifying the item (both plain form 409 and Datastar SSE reload prompt).
	for _, tc := range []struct {
		name      string
		path      string
		body      string
		wantExtra string
	}{
		{name: "toggle", path: "/board/items/" + itemID + "/toggle", body: "completed=true&actor=alice&epoch=0"},
		{name: "rename", path: "/board/items/" + itemID + "/rename", body: "title=Beta&baseTitle=Alpha&actor=alice&epoch=0", wantExtra: `"_renameErrors"`},
		{name: "delete", path: "/board/items/" + itemID + "/delete", body: "actor=alice&epoch=0", wantExtra: `"_deleteStale"`},
	} {
		formRec := postForm(tc.path, tc.body, false)
		if formRec.Code != http.StatusConflict {
			t.Fatalf("%s stale-epoch form status = %d, want 409; body=%q", tc.name, formRec.Code, formRec.Body.String())
		}
		if !strings.Contains(formRec.Body.String(), "Reload") || !strings.Contains(formRec.Body.String(), `href="/"`) {
			t.Fatalf("%s stale-epoch form body = %q, want reload instruction and GET link", tc.name, formRec.Body.String())
		}

		dsRec := postForm(tc.path, tc.body, true)
		if dsRec.Code != http.StatusOK {
			t.Fatalf("%s stale-epoch datastar status = %d, want 200 SSE; body=%q", tc.name, dsRec.Code, dsRec.Body.String())
		}
		dsBody := dsRec.Body.String()
		if !strings.Contains(dsBody, "Reload") {
			t.Fatalf("%s stale-epoch datastar body missing reload instruction:\n%s", tc.name, dsBody)
		}
		if tc.wantExtra != "" && !strings.Contains(dsBody, tc.wantExtra) {
			t.Fatalf("%s stale-epoch datastar body missing %s:\n%s", tc.name, tc.wantExtra, dsBody)
		}
		if tc.name == "rename" && !strings.Contains(dsBody, `"epoch":"0"`) {
			t.Fatalf("stale-epoch rename must carry submitted epoch in _renameErrors:\n%s", dsBody)
		}
		if tc.name == "delete" && strings.Contains(dsBody, `"_deleteAcked"`) {
			t.Fatalf("stale-epoch delete must not emit _deleteAcked:\n%s", dsBody)
		}
	}

	// Invalid epoch value returns 400 Bad Request.
	if badRec := postForm("/board/items/"+itemID+"/toggle", "completed=true&epoch=not-a-number", false); badRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid epoch status = %d, want 400", badRec.Code)
	}

	// Item must remain completely unchanged after all rejected stale-epoch calls.
	snap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after stale-epoch rejections: %v", err)
	}
	if len(snap.Items) != 1 || snap.Items[0].Title != "Alpha" || snap.Items[0].Completed != 0 {
		t.Fatalf("item mutated despite stale epoch: %+v", snap.Items)
	}

	// Matching epoch=2 preserves existing same-epoch stale-view behavior:
	// 1. Toggle with already-current completed=false is an idempotent no-op.
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("js.Stream: %v", err)
	}
	beforeToggleInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info before no-op toggle: %v", err)
	}
	if rec := postForm("/board/items/"+itemID+"/toggle", "completed=false&actor=alice&epoch=2", true); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"_toggleAcked":true`) {
		t.Fatalf("same-epoch no-op toggle = (%d, %q), want (200, _toggleAcked:true)", rec.Code, rec.Body.String())
	}
	afterToggleSnap, err := svc.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after no-op toggle: %v", err)
	}
	if len(afterToggleSnap.Items) != 1 || afterToggleSnap.Items[0].Completed != 0 {
		t.Fatalf("item after no-op toggle = %+v, want Completed=0", afterToggleSnap.Items)
	}
	afterToggleInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after no-op toggle: %v", err)
	}
	if afterToggleInfo.State.LastSeq != beforeToggleInfo.State.LastSeq {
		t.Fatalf("stream LastSeq after no-op toggle = %d, want unchanged %d", afterToggleInfo.State.LastSeq, beforeToggleInfo.State.LastSeq)
	}
	// 2. Rename with mismatched baseTitle in same epoch returns ErrStaleTitle (422).
	if rec := postForm("/board/items/"+itemID+"/rename", "title=Beta&baseTitle=WrongBase&actor=alice&epoch=2", false); rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("same-epoch stale-baseTitle rename status = %d, want 422; body=%q", rec.Code, rec.Body.String())
	}
	// 2b. Rename with matching epoch=2 and baseTitle=Alpha emits decision epoch in both _renameAcked and _renameSaved.
	beforeRenameInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info before rename: %v", err)
	}
	renRec := postForm("/board/items/"+itemID+"/rename", "title=Beta&baseTitle=Alpha&actor=alice&epoch=2", true)
	if renRec.Code != http.StatusOK {
		t.Fatalf("same-epoch rename status = %d, want 200; body=%q", renRec.Code, renRec.Body.String())
	}
	afterRenameInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after rename: %v", err)
	}
	if afterRenameInfo.State.LastSeq <= beforeRenameInfo.State.LastSeq {
		t.Fatalf("stream LastSeq after rename = %d, want > %d", afterRenameInfo.State.LastSeq, beforeRenameInfo.State.LastSeq)
	}
	var renamePatch struct {
		RenameAcked map[string]string `json:"_renameAcked"`
		RenameSaved map[string]struct {
			Title string `json:"title"`
			Seq   uint64 `json:"seq"`
			Epoch string `json:"epoch"`
		} `json:"_renameSaved"`
	}
	var decodedRenamePatch bool
	for line := range strings.SplitSeq(renRec.Body.String(), "\n") {
		payload, ok := strings.CutPrefix(line, "data: signals ")
		if !ok {
			continue
		}
		if err := json.Unmarshal([]byte(payload), &renamePatch); err != nil {
			t.Fatalf("decode rename SSE signals %q: %v", payload, err)
		}
		decodedRenamePatch = true
		break
	}
	if !decodedRenamePatch {
		t.Fatalf("same-epoch rename SSE missing signals line:\n%s", renRec.Body.String())
	}
	if got := renamePatch.RenameAcked[itemID]; got != "2" {
		t.Fatalf("_renameAcked[%q] = %q, want %q", itemID, got, "2")
	}
	saved, ok := renamePatch.RenameSaved[itemID]
	if !ok {
		t.Fatalf("missing _renameSaved[%q] in patch: %+v", itemID, renamePatch.RenameSaved)
	}
	if saved.Title != "Beta" || saved.Seq != afterRenameInfo.State.LastSeq || saved.Epoch != "2" {
		t.Fatalf("_renameSaved[%q] = %+v, want {Title:Beta Seq:%d Epoch:2}", itemID, saved, afterRenameInfo.State.LastSeq)
	}

	// Bounded decide timeout must abort Evolve even when the caller context
	// has a longer deadline, return 504 at the HTTP layer, and release the lifecycle gate.
	beforeTimeoutInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info before decideTimeout: %v", err)
	}
	svc.decideTimeout = time.Nanosecond
	toggleCtx, toggleCancel := context.WithTimeout(ctx, 2*time.Second)
	defer toggleCancel()
	if _, err := svc.ToggleItem(toggleCtx, itemID, new(true), "alice", new(uint64(2))); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ToggleItem with expired decideTimeout err = %v, want context.DeadlineExceeded", err)
	}
	if toggleCtx.Err() != nil {
		t.Fatalf("caller context expired before internal decideTimeout: %v", toggleCtx.Err())
	}
	afterDirectTimeoutInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after direct decideTimeout: %v", err)
	}
	if afterDirectTimeoutInfo.State.LastSeq != beforeTimeoutInfo.State.LastSeq {
		t.Fatalf("stream LastSeq after direct decideTimeout = %d, want unchanged %d", afterDirectTimeoutInfo.State.LastSeq, beforeTimeoutInfo.State.LastSeq)
	}
	if rec := postForm("/board/items/"+itemID+"/toggle", "completed=true&actor=alice&epoch=2", false); rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("toggle with expired decideTimeout status = %d, want 504; body=%q", rec.Code, rec.Body.String())
	}
	afterHTTPTimeoutInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after HTTP decideTimeout: %v", err)
	}
	if afterHTTPTimeoutInfo.State.LastSeq != beforeTimeoutInfo.State.LastSeq {
		t.Fatalf("stream LastSeq after HTTP decideTimeout = %d, want unchanged %d", afterHTTPTimeoutInfo.State.LastSeq, beforeTimeoutInfo.State.LastSeq)
	}
	svc.decideTimeout = defaultDecideTimeout

	// 3. Delete with matching epoch=2 succeeds (proving lifecycle gate was
	// released after the timeout), appends a delete event for itemID, and emits _deleteAcked.
	beforeDelInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info before delete: %v", err)
	}
	delRec := postForm("/board/items/"+itemID+"/delete", "actor=alice&epoch=2", true)
	if delRec.Code != http.StatusOK {
		t.Fatalf("same-epoch delete status = %d, want 200; body=%q", delRec.Code, delRec.Body.String())
	}
	afterDelInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info after delete: %v", err)
	}
	if afterDelInfo.State.LastSeq <= beforeDelInfo.State.LastSeq {
		t.Fatalf("stream LastSeq after delete = %d, want > %d", afterDelInfo.State.LastSeq, beforeDelInfo.State.LastSeq)
	}
	delMsg, err := stream.GetMsg(ctx, afterDelInfo.State.LastSeq)
	if err != nil {
		t.Fatalf("stream.GetMsg(%d): %v", afterDelInfo.State.LastSeq, err)
	}
	if !strings.HasSuffix(delMsg.Subject, "."+itemID+"."+EventItemDeleted) {
		t.Fatalf("appended delete event subject = %q, want suffix %q", delMsg.Subject, "."+itemID+"."+EventItemDeleted)
	}
	var deletePatch struct {
		DeleteAcked map[string]string `json:"_deleteAcked"`
	}
	var decodedDeletePatch bool
	for line := range strings.SplitSeq(delRec.Body.String(), "\n") {
		payload, ok := strings.CutPrefix(line, "data: signals ")
		if !ok {
			continue
		}
		if err := json.Unmarshal([]byte(payload), &deletePatch); err != nil {
			t.Fatalf("decode delete SSE signals %q: %v", payload, err)
		}
		decodedDeletePatch = true
		break
	}
	if !decodedDeletePatch {
		t.Fatalf("same-epoch delete SSE missing signals line:\n%s", delRec.Body.String())
	}
	if got := deletePatch.DeleteAcked[itemID]; got != "2" {
		t.Fatalf("_deleteAcked[%q] = %q, want %q", itemID, got, "2")
	}
}

func TestRespondRenameValidationErrorCarriesVerifiedEpoch(t *testing.T) {
	t.Parallel()

	svc := &Service{hub: NewBroadcaster(0)}
	h := NewHandlers(svc, nil, slog.New(slog.DiscardHandler), false, "test-boot")
	snap := Snapshot{
		Items: []*zz.ItemModel{
			{Id: "item-1", Title: "Alpha", UpdatedBy: "alice", LastSeq: 1},
		},
		CheckpointSeq: 1,
	}

	// 1. Source epoch changes while the snapshot is being read -> plain 422.
	svc.streamEpoch.Store(2)
	h.validationSnapshotFn = func(context.Context) (Snapshot, error) {
		svc.streamEpoch.Store(3)
		return snap, nil
	}
	req := httptest.NewRequest(http.MethodPost, "/board/items/item-1/rename", nil)
	rec := httptest.NewRecorder()
	h.respondRenameValidationError(rec, req, false, "item-1", "alice", "", "Alpha", "title is required", 2, false)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mid-snapshot epoch change status = %d, want 422", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("mid-snapshot epoch change Content-Type = %q, want plain text 422", ct)
	}
	if !strings.Contains(rec.Body.String(), "title is required") {
		t.Fatalf("mid-snapshot epoch change body = %q, want validation message", rec.Body.String())
	}

	// 1b. Source epoch changed between command rejection and snapshot -> reload message (409), no draft recovery.
	recMismatch := httptest.NewRecorder()
	h.respondRenameValidationError(recMismatch, req, false, "item-1", "alice", "Stale Draft", "Alpha", "title is required", 2, false)
	if recMismatch.Code != http.StatusConflict || !strings.Contains(recMismatch.Body.String(), "Reload") {
		t.Fatalf("decision/snapshot epoch mismatch = (%d, %q), want 409 reload message", recMismatch.Code, recMismatch.Body.String())
	}

	// 2. Stable source epoch during snapshot matching decisionEpoch -> renders HTML 422 stamped with that epoch.
	svc.streamEpoch.Store(3)
	h.validationSnapshotFn = func(context.Context) (Snapshot, error) {
		return snap, nil
	}
	rec2 := httptest.NewRecorder()
	h.respondRenameValidationError(rec2, req, false, "item-1", "alice", "New Draft", "Original Base", "title is required", 3, false)
	if rec2.Code != http.StatusUnprocessableEntity {
		t.Fatalf("stable-epoch status = %d, want 422", rec2.Code)
	}
	if ct := rec2.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("stable-epoch Content-Type = %q, want text/html", ct)
	}
	body2 := rec2.Body.String()
	if !strings.Contains(body2, `data-epoch="3"`) || !strings.Contains(body2, `<input type="hidden" name="epoch" value="3">`) {
		t.Fatalf("stable-epoch HTML missing verified epoch 3:\n%s", body2)
	}
	if !strings.Contains(body2, `<input type="hidden" name="baseTitle" value="Original Base">`) {
		t.Fatalf("validation form did not preserve submitted baseTitle:\n%s", body2)
	}
	staleLinkContainer := func(body string) (openTag, elem string) {
		t.Helper()
		const prefix = `<p id="rename-stale-link-item-1"`
		start := strings.Index(body, prefix)
		if start < 0 {
			t.Fatalf("HTML missing %s:\n%s", prefix, body)
		}
		tagEnd := strings.IndexByte(body[start:], '>')
		if tagEnd < 0 {
			t.Fatalf("HTML malformed %s:\n%s", prefix, body)
		}
		closeEnd := strings.Index(body[start:], "</p>")
		if closeEnd < 0 {
			t.Fatalf("HTML unclosed %s:\n%s", prefix, body)
		}
		return body[start : start+tagEnd+1], body[start : start+closeEnd+len("</p>")]
	}
	open2, elem2 := staleLinkContainer(body2)
	if !strings.Contains(elem2, `<a href="/">Reload current board</a>`) {
		t.Fatalf("ordinary validation stale container missing GET reload link:\n%s", elem2)
	}
	if !strings.Contains(open2, "display: none") {
		t.Fatalf("ordinary validation error did not hide stale reload link container %q:\n%s", open2, body2)
	}

	// 2b. Stale title conflict -> renders HTML 422 with visible GET reload link while preserving submitted baseTitle.
	recStale := httptest.NewRecorder()
	h.respondRenameValidationError(recStale, req, false, "item-1", "alice", "New Draft", "Original Base", "That item was renamed elsewhere. Reload to see the current title.", 3, true)
	if recStale.Code != http.StatusUnprocessableEntity {
		t.Fatalf("stale-title status = %d, want 422", recStale.Code)
	}
	bodyStale := recStale.Body.String()
	openStale, elemStale := staleLinkContainer(bodyStale)
	if !strings.Contains(elemStale, `<a href="/">Reload current board</a>`) {
		t.Fatalf("stale-title HTML missing GET reload link inside %s:\n%s", openStale, elemStale)
	}
	if strings.Contains(openStale, "display: none") {
		t.Fatalf("stale-title HTML unexpectedly hid GET reload link container %q:\n%s", openStale, bodyStale)
	}
	if !strings.Contains(bodyStale, `<input type="hidden" name="baseTitle" value="Original Base">`) {
		t.Fatalf("stale-title HTML did not preserve submitted baseTitle:\n%s", bodyStale)
	}

	// 3. Source epoch changes after verification -> buildIndexProps keeps the
	// snapshot's captured epoch (including epoch 0) attached to its rows.
	svc.streamEpoch.Store(7)
	for _, captured := range []uint64{0, 3} {
		props, err := h.buildIndexProps(t.Context(), indexRenderOpts{
			snap:           snap,
			hasStreamEpoch: true,
			streamEpoch:    captured,
			actor:          "alice",
			renameItemID:   "item-1",
			renameTitle:    "",
			renameError:    "title is required",
			status:         http.StatusUnprocessableEntity,
			hasAuthSnap:    true,
			access:         boardAccessAdmin,
		})
		if err != nil {
			t.Fatalf("buildIndexProps: %v", err)
		}
		if props.Board.StreamEpoch != captured {
			t.Fatalf("buildIndexProps StreamEpoch = %d, want captured %d (live=%d)", props.Board.StreamEpoch, captured, svc.streamEpoch.Load())
		}
		var buf bytes.Buffer
		if err := pages.Index(props).Render(t.Context(), &buf); err != nil {
			t.Fatalf("pages.Index.Render: %v", err)
		}
		wantEpoch := strconv.FormatUint(captured, 10)
		wantAttr := `data-epoch="` + wantEpoch + `"`
		wantInput := `<input type="hidden" name="epoch" value="` + wantEpoch + `">`
		if !strings.Contains(buf.String(), wantAttr) || !strings.Contains(buf.String(), wantInput) {
			t.Fatalf("rendered validation page missing captured epoch %d", captured)
		}
	}
}

func TestReadCommandInputRejectsRepeatedClientID(t *testing.T) {
	t.Parallel()

	h := &Handlers{}

	// Form request with repeated clientId is rejected.
	formReq := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("title=Alpha&clientId=first&clientId=second"))
	formReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if _, err := h.readCommandInput(httptest.NewRecorder(), formReq, false); !errors.Is(err, errUnsupportedCommandBody) {
		t.Fatalf("repeated form clientId err = %v, want errUnsupportedCommandBody", err)
	}

	// Datastar JSON request with case-variant repeated clientId is rejected.
	jsonReq := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader(`{"title":"Alpha","clientId":"first","clientid":"second"}`))
	jsonReq.Header.Set("Content-Type", "application/json")
	if _, err := h.readCommandInput(httptest.NewRecorder(), jsonReq, true); !errors.Is(err, errUnsupportedCommandBody) {
		t.Fatalf("repeated JSON clientId err = %v, want errUnsupportedCommandBody", err)
	}

	// Single clientId and omitted clientId remain valid in both modes.
	singleForm := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("title=Alpha&clientId=id-1"))
	singleForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	sigs, err := h.readCommandInput(httptest.NewRecorder(), singleForm, false)
	if err != nil || sigs.ClientID != "id-1" {
		t.Fatalf("single form clientId = (%+v, %v), want ClientID=id-1", sigs, err)
	}

	singleJSON := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader(`{"title":"Alpha","clientId":"id-2"}`))
	singleJSON.Header.Set("Content-Type", "application/json")
	sigs, err = h.readCommandInput(httptest.NewRecorder(), singleJSON, true)
	if err != nil || sigs.ClientID != "id-2" {
		t.Fatalf("single JSON clientId = (%+v, %v), want ClientID=id-2", sigs, err)
	}

	omittedJSON := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader(`{"title":"Alpha"}`))
	omittedJSON.Header.Set("Content-Type", "application/json")
	sigs, err = h.readCommandInput(httptest.NewRecorder(), omittedJSON, true)
	if err != nil || sigs.ClientID != "" {
		t.Fatalf("omitted JSON clientId = (%+v, %v), want ClientID=\"\"", sigs, err)
	}

	dupNewSub := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("title=Alpha&newSubmission=a&newSubmission=b"))
	dupNewSub.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if _, err := h.readCommandInput(httptest.NewRecorder(), dupNewSub, false); !errors.Is(err, errUnsupportedCommandBody) {
		t.Fatalf("repeated form newSubmission err = %v, want errUnsupportedCommandBody", err)
	}
}

func TestCreateItemCrossStreamEpochContractHTTP(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	tmpDir := t.TempDir()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(tmpDir, "create-epoch.sqlite"), false)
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
	const storeName = "ritastar-create-epoch-http"
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("EnsureEventStore: %v", err)
	}
	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}

	svc := NewService(es, store, log, WithStreamIdentity(js, "ES_"+storeName))
	t.Cleanup(func() {
		cctx, cc := context.WithTimeout(context.Background(), 2*time.Second)
		defer cc()
		_ = svc.Close(cctx)
	})
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	h := NewHandlers(svc, nil, log, false, "test-boot")
	r := chi.NewRouter()
	RegisterRoutes(r, h)

	doGet := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}
	postForm := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}
	postJSON := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Datastar-Request", "true")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	epochA := svc.StreamEpoch()
	epochAStr := strconv.FormatUint(epochA, 10)

	// GET / stamps epochA onto #new-item-form, #board-region, and initial Datastar signals.
	idxA := doGet("/")
	if idxA.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", idxA.Code)
	}
	bodyA := idxA.Body.String()
	for _, want := range []string{
		`<input type="hidden" name="epoch" value="` + epochAStr + `">`,
		`data-epoch="` + epochAStr + `"`,
		`&#34;epoch&#34;:&#34;` + epochAStr + `&#34;`,
		`&#34;_boardEpoch&#34;:&#34;` + epochAStr + `&#34;`,
	} {
		if !strings.Contains(bodyA, want) && !strings.Contains(bodyA, strings.ReplaceAll(want, "&#34;", `"`)) {
			t.Fatalf("GET / on stream A missing %q", want)
		}
	}
	if strings.Contains(bodyA, `data-preserved="true"`) {
		t.Fatal("ordinary GET / must not mark pre-minted clientId as data-preserved")
	}

	// clientId without epoch and invalid/empty epoch return 400 in both modes.
	if rec := postForm("title=NoEpoch&clientId=cid-missing-epoch"); rec.Code != http.StatusBadRequest {
		t.Fatalf("form clientId without epoch status = %d, want 400; body=%q", rec.Code, rec.Body.String())
	}
	if rec := postJSON(`{"title":"NoEpoch","clientId":"cid-missing-epoch"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("JSON clientId without epoch status = %d, want 400; body=%q", rec.Code, rec.Body.String())
	}
	if rec := postForm("title=BadEpoch&clientId=cid-bad&epoch=abc"); rec.Code != http.StatusBadRequest {
		t.Fatalf("form invalid epoch status = %d, want 400", rec.Code)
	}
	if rec := postForm("title=EmptyEpoch&clientId=cid-empty&epoch="); rec.Code != http.StatusBadRequest {
		t.Fatalf("form empty epoch status = %d, want 400", rec.Code)
	}
	if rec := postJSON(`{"title":"EmptyEpoch","clientId":"cid-empty","epoch":""}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("JSON empty epoch status = %d, want 400", rec.Code)
	}

	// Omitted clientId and omitted epoch still succeed in both modes.
	if rec := postForm("title=UnfencedForm&actor=alice"); rec.Code != http.StatusSeeOther && rec.Code != http.StatusAccepted {
		t.Fatalf("unfenced form create status = %d, want 303 or 202; body=%q", rec.Code, rec.Body.String())
	}
	if rec := postJSON(`{"title":"UnfencedJSON","actor":"alice"}`); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"_createAcked":true`) {
		t.Fatalf("unfenced JSON create = (%d, %q), want (200, _createAcked:true)", rec.Code, rec.Body.String())
	}

	// Create + same-stream retry + same-stream 409 conflict with epochA.
	if rec := postForm("title=Alpha&actor=alice&clientId=cid-a&epoch="+epochAStr); rec.Code != http.StatusSeeOther && rec.Code != http.StatusAccepted {
		t.Fatalf("stream A form create status = %d, want 303 or 202; body=%q", rec.Code, rec.Body.String())
	}
	streamA, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("js.Stream(stream A): %v", err)
	}
	beforeRetryInfo, err := streamA.Info(ctx)
	if err != nil {
		t.Fatalf("streamA.Info before retry: %v", err)
	}
	if rec := postForm("title=Alpha&actor=alice&clientId=cid-a&epoch="+epochAStr); rec.Code != http.StatusSeeOther && rec.Code != http.StatusAccepted {
		t.Fatalf("stream A exact retry status = %d, want 303 or 202", rec.Code)
	}
	if afterRetryInfo, err := streamA.Info(ctx); err != nil || afterRetryInfo.State.Msgs != beforeRetryInfo.State.Msgs {
		t.Fatalf("stream A msg count after exact retry = (%+v, %v), want %d", afterRetryInfo, err, beforeRetryInfo.State.Msgs)
	}
	conflictRec := postForm("title=Different&actor=alice&clientId=cid-a&epoch="+epochAStr)
	if conflictRec.Code != http.StatusConflict {
		t.Fatalf("same-stream conflict status = %d, want 409", conflictRec.Code)
	}
	conflictBody := conflictRec.Body.String()
	if !strings.Contains(conflictBody, `<input type="hidden" name="clientId" value="cid-a" data-preserved="true">`) ||
		!strings.Contains(conflictBody, `<input type="hidden" name="epoch" value="`+epochAStr+`">`) ||
		!strings.Contains(conflictBody, `name="newSubmission"`) {
		t.Fatalf("same-stream 409 HTML missing preserved clientId, epoch %s, or newSubmission button", epochAStr)
	}

	// Replace stream A -> B and restart service so StreamEpoch advances to epochB.
	if err := js.DeleteStream(ctx, "ES_"+storeName); err != nil {
		t.Fatalf("DeleteStream(stream A): %v", err)
	}
	time.Sleep(2 * time.Millisecond)
	if _, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    storeName,
		Storage: jetstream.MemoryStorage,
	}); err != nil {
		t.Fatalf("EnsureEventStore(stream B): %v", err)
	}
	if err := svc.Start(ctx, false); err != nil {
		t.Fatalf("svc.Start(false) on stream B: %v", err)
	}
	epochB := svc.StreamEpoch()
	epochBStr := strconv.FormatUint(epochB, 10)
	if epochB == 0 || epochB == epochA {
		t.Fatalf("epochB = %d, want distinct non-zero epoch from %d", epochB, epochA)
	}
	streamB, err := js.Stream(ctx, "ES_"+storeName)
	if err != nil {
		t.Fatalf("js.Stream(stream B): %v", err)
	}

	// Stale form POST (clientId + epochA) and stale newSubmission (+ epochA) return 409 reload page.
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "stale clientId", body: "title=Alpha&actor=alice&clientId=cid-a&epoch=" + epochAStr},
		{name: "stale newSubmission", body: "title=Different&actor=alice&clientId=cid-a&newSubmission=cid-new&epoch=" + epochAStr},
	} {
		rec := postForm(tc.body)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s status = %d, want 409; body=%q", tc.name, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "Reload") || !strings.Contains(rec.Body.String(), `href="/"`) {
			t.Fatalf("%s body = %q, want reload instruction and GET link", tc.name, rec.Body.String())
		}
	}

	// Stale Datastar JSON POST returns 200 SSE with stale conflict signals and no _createAcked.
	staleDS := postJSON(`{"title":"Alpha","actor":"alice","clientId":"cid-a","epoch":"` + epochAStr + `"}`)
	if staleDS.Code != http.StatusOK {
		t.Fatalf("stale Datastar JSON status = %d, want 200 SSE; body=%q", staleDS.Code, staleDS.Body.String())
	}
	staleDSBody := staleDS.Body.String()
	if strings.Contains(staleDSBody, `"_createAcked"`) {
		t.Fatalf("stale Datastar create must not emit _createAcked:\n%s", staleDSBody)
	}
	var stalePatch struct {
		BoardError     string `json:"_boardError"`
		Error          string `json:"_error"`
		SubmitConflict bool   `json:"_submitConflict"`
		SubmitStale    string `json:"_submitStale"`
	}
	decodedStale := false
	for line := range strings.SplitSeq(staleDSBody, "\n") {
		payload, ok := strings.CutPrefix(line, "data: signals ")
		if !ok {
			continue
		}
		if err := json.Unmarshal([]byte(payload), &stalePatch); err != nil {
			t.Fatalf("decode stale create SSE signals %q: %v", payload, err)
		}
		decodedStale = true
		break
	}
	if !decodedStale {
		t.Fatalf("stale Datastar create SSE missing signals line:\n%s", staleDSBody)
	}
	if !strings.Contains(stalePatch.BoardError, "Reload") || stalePatch.Error == "" || !stalePatch.SubmitConflict || stalePatch.SubmitStale != epochAStr {
		t.Fatalf("stale create patch = %+v, want Reload _boardError, non-empty _error, _submitConflict=true, _submitStale=%q", stalePatch, epochAStr)
	}

	if info, err := streamB.Info(ctx); err != nil || info.State.Msgs != 0 {
		t.Fatalf("stream B after stale HTTP creates info=(%+v, %v), want 0 msgs", info, err)
	}

	// Fresh GET / renders epochB.
	idxB := doGet("/")
	if idxB.Code != http.StatusOK {
		t.Fatalf("GET / on stream B status = %d, want 200", idxB.Code)
	}
	bodyB := idxB.Body.String()
	for _, want := range []string{
		`<input type="hidden" name="epoch" value="` + epochBStr + `">`,
		`data-epoch="` + epochBStr + `"`,
		`&#34;epoch&#34;:&#34;` + epochBStr + `&#34;`,
		`&#34;_boardEpoch&#34;:&#34;` + epochBStr + `&#34;`,
	} {
		if !strings.Contains(bodyB, want) && !strings.Contains(bodyB, strings.ReplaceAll(want, "&#34;", `"`)) {
			t.Fatalf("GET / on stream B missing %q", want)
		}
	}

	// Fresh creates on stream B (form reusing stream A's cid-a + Datastar JSON with new ID) succeed.
	if rec := postForm("title=FreshOnB&actor=bob&clientId=cid-a&epoch="+epochBStr); rec.Code != http.StatusSeeOther && rec.Code != http.StatusAccepted {
		t.Fatalf("fresh form create on stream B status = %d, want 303 or 202; body=%q", rec.Code, rec.Body.String())
	}
	dsFresh := postJSON(`{"title":"FreshJSONOnB","actor":"bob","clientId":"cid-b","epoch":"` + epochBStr + `"}`)
	if dsFresh.Code != http.StatusOK {
		t.Fatalf("fresh Datastar create on stream B status = %d, want 200; body=%q", dsFresh.Code, dsFresh.Body.String())
	}
	dsFreshBody := dsFresh.Body.String()
	for _, want := range []string{`"_createAcked":true`, `"_submitConflict":false`, `"_submitStale":""`, `"clientId":""`, `"title":""`} {
		if !strings.Contains(dsFreshBody, want) {
			t.Fatalf("fresh Datastar create SSE missing %s:\n%s", want, dsFreshBody)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, snapErr := svc.Snapshot(ctx)
		if snapErr == nil && len(snap.Items) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 projected items on stream B (err=%v)", snapErr)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestCreateValidationAndConflictRejectMovedEpoch(t *testing.T) {
	t.Parallel()

	svc := &Service{hub: NewBroadcaster(0)}
	h := NewHandlers(svc, nil, slog.New(slog.DiscardHandler), false, "test-boot")
	req := httptest.NewRequest(http.MethodPost, "/board/items", nil)

	// Move streamEpoch ahead of decisionEpoch before rendering.
	svc.streamEpoch.Store(9)

	valRec := httptest.NewRecorder()
	h.respondValidationError(valRec, req, false, "alice", "alice", "Draft", "cid-old", 8, ErrTitleTooLong.Error())
	if valRec.Code != http.StatusConflict || !strings.Contains(valRec.Body.String(), "Reload") || strings.Contains(valRec.Body.String(), `value="cid-old"`) {
		t.Fatalf("respondValidationError with moved epoch = (%d, %q), want 409 reload without cid-old", valRec.Code, valRec.Body.String())
	}

	confRec := httptest.NewRecorder()
	h.respondCreateConflict(confRec, req, false, "alice", "alice", "Draft", "cid-old", 8)
	if confRec.Code != http.StatusConflict || !strings.Contains(confRec.Body.String(), "Reload") || strings.Contains(confRec.Body.String(), `value="cid-old"`) {
		t.Fatalf("respondCreateConflict with moved epoch = (%d, %q), want 409 reload without cid-old", confRec.Code, confRec.Body.String())
	}

	assertStaleCreateSSE := func(name string, rec *httptest.ResponseRecorder, wantEpoch string) {
		t.Helper()
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200 SSE; body=%q", name, rec.Code, rec.Body.String())
		}
		var patch struct {
			BoardError     string `json:"_boardError"`
			Error          string `json:"_error"`
			SubmitConflict bool   `json:"_submitConflict"`
			SubmitStale    string `json:"_submitStale"`
		}
		decoded := false
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			payload, ok := strings.CutPrefix(line, "data: signals ")
			if !ok {
				continue
			}
			if err := json.Unmarshal([]byte(payload), &patch); err != nil {
				t.Fatalf("%s decode SSE signals %q: %v", name, payload, err)
			}
			decoded = true
			break
		}
		if !decoded {
			t.Fatalf("%s SSE missing signals line:\n%s", name, rec.Body.String())
		}
		if !strings.Contains(patch.BoardError, "Reload") || patch.Error == "" || !patch.SubmitConflict || patch.SubmitStale != wantEpoch {
			t.Fatalf("%s patch = %+v, want Reload _boardError, non-empty _error, _submitConflict=true, _submitStale=%q", name, patch, wantEpoch)
		}
	}

	// Datastar responses when streamEpoch moved past decisionEpoch emit stale SSE signals.
	dsValMoved := httptest.NewRecorder()
	h.respondValidationError(dsValMoved, req, true, "alice", "alice", "Draft", "cid-old", 8, ErrTitleTooLong.Error())
	assertStaleCreateSSE("datastar respondValidationError moved epoch", dsValMoved, "8")

	dsConfMoved := httptest.NewRecorder()
	h.respondCreateConflict(dsConfMoved, req, true, "alice", "alice", "Draft", "cid-old", 8)
	assertStaleCreateSSE("datastar respondCreateConflict moved epoch", dsConfMoved, "8")

	// When streamEpoch matches decisionEpoch, existing Datastar responses are preserved.
	svc.streamEpoch.Store(8)
	dsValSame := httptest.NewRecorder()
	h.respondValidationError(dsValSame, req, true, "alice", "alice", "Draft", "cid-old", 8, ErrTitleTooLong.Error())
	if dsValSame.Code != http.StatusOK || !strings.Contains(dsValSame.Body.String(), `"`+ErrTitleTooLong.Error()+`"`) ||
		strings.Contains(dsValSame.Body.String(), `"_submitConflict"`) || strings.Contains(dsValSame.Body.String(), `"_submitStale"`) || strings.Contains(dsValSame.Body.String(), `"_boardError"`) {
		t.Fatalf("datastar respondValidationError same epoch = (%d, %q), want validation _error only", dsValSame.Code, dsValSame.Body.String())
	}

	dsConfSame := httptest.NewRecorder()
	h.respondCreateConflict(dsConfSame, req, true, "alice", "alice", "Draft", "cid-old", 8)
	if dsConfSame.Code != http.StatusConflict || !strings.Contains(dsConfSame.Body.String(), ErrItemAlreadyExists.Error()) {
		t.Fatalf("datastar respondCreateConflict same epoch = (%d, %q), want 409 %q", dsConfSame.Code, dsConfSame.Body.String(), ErrItemAlreadyExists.Error())
	}
}
