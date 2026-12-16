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
	"sync"
	"sync/atomic"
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
	r := chi.NewRouter()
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
	case scanErr := <-doneCh:
		t.Fatalf("stream exited before SetAuthEnabled(true): %v", scanErr)
	default:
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
	// The handler itself must have exited (its deferred telemetry log),
	// not merely the client scanner seeing EOF for another reason.
	if !strings.Contains(logBuf.String(), "board sse telemetry") {
		t.Fatalf("expected handler telemetry log on auth-cancel exit, got:\n%s", logBuf.String())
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
	var waitOnce4 sync.Once
	onWait4 := func() { waitOnce4.Do(func() { close(enteredWait4) }) }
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
	cancelReq4()
	select {
	case <-done4:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for matching-auth stream to return after cancel")
	}
	if !strings.Contains(rec4.Body.String(), `"_accessMismatch":false`) {
		t.Fatalf("expected _accessMismatch:false when SSR auth mode matches for same admin user, got:\n%s", rec4.Body.String())
	}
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
		`style="display: none" data-show="!$_pendingRenameIds.includes(&#39;item-1&#39;)"`,
		`data-seq="1"`,
		`&amp;auth=0`,
		`without Datastar, item actions use the saved actor (alice) until Append Item submits a new name.`,
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("rendered HTML missing %q", want)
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
	badDraft := strings.Repeat("a", MaxTitleRunes) + "\xff"
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("title="+badDraft))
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
}

func TestReplayCanceledContextReturnsNonSuccessStatus(t *testing.T) {
	t.Parallel()

	h := NewHandlers(nil, nil, slog.New(slog.DiscardHandler), false, "test-boot")
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/board/replay", nil).WithContext(canceledCtx)
	rec := httptest.NewRecorder()
	h.Replay(rec, req)
	if rec.Code < 400 {
		t.Fatalf("Replay with canceled context status = %d, want >= 400", rec.Code)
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
