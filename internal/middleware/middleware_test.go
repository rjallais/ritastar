package middleware

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"ritastar/pkg/logger"
)

func TestSecurityHeadersDefaultAndOverride(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /dynamic", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /immutable", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		w.WriteHeader(http.StatusOK)
	})

	h := Chain(mux, SecurityHeaders())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dynamic", nil))
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("expected default Cache-Control no-store, got %q", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("expected X-Content-Type-Options nosniff, got %q", got)
	}
	if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Fatalf("expected X-Frame-Options DENY, got %q", got)
	}
	if got := rec.Header().Get("Cross-Origin-Resource-Policy"); got != "same-origin" {
		t.Fatalf("expected Cross-Origin-Resource-Policy same-origin, got %q", got)
	}
	if got := rec.Header().Get("Permissions-Policy"); got == "" {
		t.Fatalf("expected Permissions-Policy header to be set")
	}
	csp := rec.Header().Get("Content-Security-Policy")
	for _, want := range []string{
		"default-src 'self'",
		"script-src 'self' 'unsafe-inline' 'unsafe-eval'",
		"style-src 'self' 'unsafe-inline'",
		"connect-src 'self'",
		"object-src 'none'",
		"base-uri 'none'",
		"form-action 'self'",
		"frame-ancestors 'none'",
	} {
		if !strings.Contains(csp, want) {
			t.Fatalf("expected CSP %q to contain %q", csp, want)
		}
	}

	recStatic := httptest.NewRecorder()
	h.ServeHTTP(recStatic, httptest.NewRequest(http.MethodGet, "/immutable", nil))
	if got := recStatic.Header().Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
		t.Fatalf("expected immutable Cache-Control to be preserved, got %q", got)
	}
}

func TestRecoverHandlesPanicsAndPreservesAbortHandler(t *testing.T) {
	t.Parallel()

	log := logger.New(logger.Options{Level: "error", Output: io.Discard})
	mw := Recover(log)

	hPanic := mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("unexpected failure")
	}))
	rec := httptest.NewRecorder()
	hPanic.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on panic, got %d", rec.Code)
	}

	hCommittedPanic := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "event: partial\n\n")
		panic("mid-stream failure")
	}))
	recCommitted := httptest.NewRecorder()
	var committedPanic any
	func() {
		defer func() { committedPanic = recover() }()
		hCommittedPanic.ServeHTTP(recCommitted, httptest.NewRequest(http.MethodGet, "/board/stream", nil))
	}()
	if committedPanic != http.ErrAbortHandler {
		t.Fatalf("expected http.ErrAbortHandler on mid-stream panic, got %v", committedPanic)
	}
	if recCommitted.Code != http.StatusOK || recCommitted.Body.String() != "event: partial\n\n" {
		t.Fatalf("expected committed body preserved on mid-stream panic, got status=%d body=%q", recCommitted.Code, recCommitted.Body.String())
	}

	earlyHintsServer := httptest.NewServer(mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		panic("failure after 103")
	})))
	defer earlyHintsServer.Close()
	reqEarly, err := http.NewRequestWithContext(t.Context(), http.MethodGet, earlyHintsServer.URL, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	respEarly, err := earlyHintsServer.Client().Do(reqEarly)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	_ = respEarly.Body.Close()
	if respEarly.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected 500 on panic after 103 Early Hints, got %d", respEarly.StatusCode)
	}

	hSwitchingPanic := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusSwitchingProtocols)
		panic("failure after 101")
	}))
	recSwitching := httptest.NewRecorder()
	var switchingPanic any
	func() {
		defer func() { switchingPanic = recover() }()
		hSwitchingPanic.ServeHTTP(recSwitching, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	}()
	if switchingPanic != http.ErrAbortHandler {
		t.Fatalf("expected http.ErrAbortHandler after 101 Switching Protocols panic, got %v", switchingPanic)
	}
	if recSwitching.Code != http.StatusSwitchingProtocols {
		t.Fatalf("expected 101 Switching Protocols preserved on panic, got %d", recSwitching.Code)
	}

	hInvalidStatusPanic := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(0)
	}))
	recInvalid := &panicOnZeroStatusRecorder{ResponseRecorder: httptest.NewRecorder()}
	hInvalidStatusPanic.ServeHTTP(recInvalid, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	if recInvalid.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when WriteHeader(0) panics, got %d", recInvalid.Code)
	}

	hAbort := mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		if r := recover(); r != http.ErrAbortHandler {
			t.Fatalf("expected http.ErrAbortHandler to re-panic, got %v", r)
		}
	}()
	hAbort.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
}

type panicOnZeroStatusRecorder struct {
	*httptest.ResponseRecorder
}

func (r *panicOnZeroStatusRecorder) WriteHeader(code int) {
	if code <= 0 {
		panic("invalid WriteHeader code")
	}
	r.ResponseRecorder.WriteHeader(code)
}

func TestCrossOriginProtection(t *testing.T) {
	t.Parallel()

	log := logger.New(logger.Options{Level: "error", Output: io.Discard})
	mw, err := CrossOriginProtection(log, "https://trusted.example")
	if err != nil {
		t.Fatalf("CrossOriginProtection: %v", err)
	}

	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Cross-site POST rejected with 403.
	crossSite := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	crossSite.Header.Set("Sec-Fetch-Site", "cross-site")
	recCross := httptest.NewRecorder()
	h.ServeHTTP(recCross, crossSite)
	if recCross.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-site POST, got %d", recCross.Code)
	}

	// Untrusted Origin header rejected with 403.
	evilOrigin := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	evilOrigin.Host = "127.0.0.1:8080"
	evilOrigin.Header.Set("Origin", "https://evil.example")
	recEvil := httptest.NewRecorder()
	h.ServeHTTP(recEvil, evilOrigin)
	if recEvil.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for untrusted Origin POST, got %d", recEvil.Code)
	}

	// Same-origin POST allowed.
	sameOrigin := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	sameOrigin.Header.Set("Sec-Fetch-Site", "same-origin")
	recSame := httptest.NewRecorder()
	h.ServeHTTP(recSame, sameOrigin)
	if recSame.Code != http.StatusOK {
		t.Fatalf("expected 200 for same-origin POST, got %d", recSame.Code)
	}

	// Configured trusted origin allowed.
	trusted := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	trusted.Host = "127.0.0.1:8080"
	trusted.Header.Set("Origin", "https://trusted.example")
	recTrusted := httptest.NewRecorder()
	h.ServeHTTP(recTrusted, trusted)
	if recTrusted.Code != http.StatusOK {
		t.Fatalf("expected 200 for trusted Origin POST, got %d", recTrusted.Code)
	}

	// Safe GET remains allowed.
	safeGet := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
	safeGet.Header.Set("Sec-Fetch-Site", "cross-site")
	recGet := httptest.NewRecorder()
	h.ServeHTTP(recGet, safeGet)
	if recGet.Code != http.StatusOK {
		t.Fatalf("expected 200 for safe GET, got %d", recGet.Code)
	}
}

func TestMaxBodyBytes(t *testing.T) {
	t.Parallel()

	h := MaxBodyBytes(16)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		if err != nil {
			if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
				http.Error(w, "too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	recOK := httptest.NewRecorder()
	h.ServeHTTP(recOK, httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("12345")))
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 within body limit, got %d", recOK.Code)
	}

	recBig := httptest.NewRecorder()
	h.ServeHTTP(recBig, httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader(strings.Repeat("a", 32))))
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 over body limit, got %d", recBig.Code)
	}
}

func TestLoggingSetsRequestIDAndLogsSSELifecycle(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	log := logger.New(logger.Options{Level: "info", Format: "text", Output: &logs})
	h := Logging(log)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, ": keepalive\n\n")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/board/stream", nil))
	if rec.Header().Get("X-Request-Id") == "" {
		t.Fatalf("expected X-Request-Id header on response")
	}
	out := logs.String()
	if !strings.Contains(out, "sse stream opened") || !strings.Contains(out, "sse stream closed") {
		t.Fatalf("expected SSE open/close log entries, got %q", out)
	}
}

func TestCompressionSkipsSSE(t *testing.T) {
	t.Parallel()

	mw, err := Compression()
	if err != nil {
		t.Fatalf("Compression(): %v", err)
	}

	payload := strings.Repeat("event: datastar-patch-elements\ndata: hello world\n\n", 20)
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, payload)
	}))

	sseReq := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
	sseReq.Header.Set("Accept-Encoding", "gzip")
	sseReq.Header.Set("Accept", "text/event-stream")
	sseRec := httptest.NewRecorder()
	h.ServeHTTP(sseRec, sseReq)
	if enc := sseRec.Header().Get("Content-Encoding"); enc != "" {
		t.Fatalf("expected SSE response not to be compressed, got Content-Encoding %q", enc)
	}

	datastarReq := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("{}"))
	datastarReq.Header.Set("Datastar-Request", "true")
	datastarReq.Header.Set("Accept-Encoding", "gzip")
	datastarRec := httptest.NewRecorder()
	h.ServeHTTP(datastarRec, datastarReq)
	if enc := datastarRec.Header().Get("Content-Encoding"); enc != "" {
		t.Fatalf("expected Datastar response not to be generically compressed, got Content-Encoding %q", enc)
	}

	called := false
	guarded := mw(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	unacceptableReq := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	unacceptableReq.Header.Set("Datastar-Request", "true")
	unacceptableReq.Header.Set("Accept-Encoding", "br;q=0, identity;q=0")
	unacceptableRec := httptest.NewRecorder()
	guarded.ServeHTTP(unacceptableRec, unacceptableReq)
	if unacceptableRec.Code != http.StatusNotAcceptable || called {
		t.Fatalf("expected unacceptable Datastar request to stop with 406 before handler, status=%d called=%v", unacceptableRec.Code, called)
	}
	if got := unacceptableRec.Header().Get("Vary"); !strings.Contains(strings.ToLower(got), "accept-encoding") {
		t.Fatalf("expected rejected response to vary on Accept-Encoding, got %q", got)
	}

	htmlReq := httptest.NewRequest(http.MethodGet, "/", nil)
	htmlReq.Header.Set("Accept-Encoding", "gzip")
	htmlReq.Header.Set("Accept", "text/html")
	htmlRec := httptest.NewRecorder()
	h.ServeHTTP(htmlRec, htmlReq)
	if enc := htmlRec.Header().Get("Content-Encoding"); enc != "gzip" {
		t.Fatalf("expected HTML response to be gzipped, got Content-Encoding %q", enc)
	}
	zr, err := gzip.NewReader(htmlRec.Body)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer func() { _ = zr.Close() }()
	decoded, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("read gzipped body: %v", err)
	}
	if string(decoded) != payload {
		t.Fatalf("decoded compressed payload mismatch")
	}
}

type flushErrorWriter struct {
	header      http.Header
	wroteHeader bool
	status      int
	flushCalls  int
	flushErr    error
	onHeader    func()
	onFlush     func()
}

func (f *flushErrorWriter) Header() http.Header { return f.header }

func (f *flushErrorWriter) WriteHeader(code int) {
	f.wroteHeader = true
	f.status = code
	if f.onHeader != nil {
		f.onHeader()
	}
}

func (f *flushErrorWriter) Write(b []byte) (int, error) {
	if !f.wroteHeader {
		f.WriteHeader(http.StatusOK)
	}
	return len(b), nil
}

func (f *flushErrorWriter) FlushError() error {
	f.flushCalls++
	if f.onFlush != nil {
		f.onFlush()
	}
	return f.flushErr
}

func TestSessionCommitBeforeFlushCommitsHeaderAndPreservesFlushError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("write timeout")
	events := make([]string, 0, 3)
	underlying := &flushErrorWriter{
		header:   make(http.Header),
		flushErr: wantErr,
	}
	underlying.onHeader = func() {
		events = append(events, "header")
	}
	underlying.onFlush = func() {
		events = append(events, "flush")
	}

	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotErr := http.NewResponseController(w).Flush()
		if !errors.Is(gotErr, wantErr) {
			t.Fatalf("expected flush error %v, got %v", wantErr, gotErr)
		}
		events = append(events, "flushed")
	}), SessionCommitBeforeFlush())

	h.ServeHTTP(underlying, httptest.NewRequest(http.MethodGet, "/events", nil))

	if !underlying.wroteHeader || underlying.status != http.StatusOK {
		t.Fatalf("expected WriteHeader(200) before flush, wroteHeader=%v status=%d", underlying.wroteHeader, underlying.status)
	}
	if underlying.flushCalls != 1 {
		t.Fatalf("expected 1 underlying flush call, got %d", underlying.flushCalls)
	}
	if strings.Join(events, ",") != "header,flush,flushed" {
		t.Fatalf("expected header before flush before completion, got %v", events)
	}
}
