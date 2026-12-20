package testkit

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"ritastar/internal/config"
	"ritastar/internal/db"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
	"ritastar/internal/middleware"
	"ritastar/internal/router"
	"ritastar/pkg/events"
	"ritastar/pkg/logger"
	embeddednats "ritastar/pkg/nats"

	"github.com/alexedwards/scs/v2"
	"github.com/andybalholm/brotli"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
)

// Options configures an isolated in-process ritastar test application.
type Options struct {
	Env         string
	BaseURL     string
	Telemetry   bool
	FileStorage bool
	DataDir     string
	StreamName  string
	BootID      string
	Limits      *middleware.LimitPolicy
	ShutdownCtx context.Context
	HashParams  *auth.HashParams
}

// App bundles an isolated SQLite store, embedded NATS JetStream, Rita EventStore,
// board/auth services, sessions, and an httptest.Server.
type App struct {
	Store    *db.Store
	NATS     *embeddednats.EmbeddedServer
	Board    *board.Service
	Auth     *auth.Service
	Sessions *scs.SessionManager
	Handler  http.Handler
	Server   *httptest.Server
	URL      string
	DataDir  string

	t              testing.TB
	ss             *db.SessionStore
	cancelShutdown context.CancelFunc
	closeOnce      sync.Once
}

// New starts a full isolated ritastar application for integration testing and registers cleanup.
func New(t testing.TB, opts Options) *App {
	t.Helper()
	ctx := t.Context()
	dataDir := cmp.Or(opts.DataDir, t.TempDir())
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(dataDir, "ritastar.sqlite"), false)
	if err != nil {
		t.Fatalf("testkit db.Open: %v", err)
	}

	natsSrv, err := embeddednats.Start(embeddednats.Config{
		Host:         "127.0.0.1",
		Port:         -1,
		StoreDir:     filepath.Join(dataDir, "nats"),
		ReadyTimeout: 5 * time.Second,
		Logger:       log,
	})
	if err != nil {
		_ = store.Close()
		t.Fatalf("testkit embeddednats.Start: %v", err)
	}

	reg, err := board.RegisterEvents()
	if err != nil {
		_ = natsSrv.Close()
		_ = store.Close()
		t.Fatalf("testkit RegisterEvents: %v", err)
	}
	mgr, err := rita.New(natsSrv.Conn(), rita.WithRegistry(reg), rita.WithLogger(log))
	if err != nil {
		_ = natsSrv.Close()
		_ = store.Close()
		t.Fatalf("testkit rita.New: %v", err)
	}
	storage := jetstream.MemoryStorage
	if opts.FileStorage {
		storage = jetstream.FileStorage
	}
	streamName := cmp.Or(opts.StreamName, "ritastar-test")
	es, err := events.EnsureEventStore(ctx, mgr, rita.EventStoreConfig{
		Name:    streamName,
		Storage: storage,
	})
	if err != nil {
		_ = natsSrv.Close()
		_ = store.Close()
		t.Fatalf("testkit EnsureEventStore: %v", err)
	}

	js, err := jetstream.New(natsSrv.Conn())
	if err != nil {
		_ = natsSrv.Close()
		_ = store.Close()
		t.Fatalf("testkit jetstream.New: %v", err)
	}
	boardSvc := board.NewService(es, store, log, board.WithStreamIdentity(js, "ES_"+streamName))
	if err := boardSvc.Start(ctx, false); err != nil {
		_ = natsSrv.Close()
		_ = store.Close()
		t.Fatalf("testkit boardSvc.Start: %v", err)
	}

	ss := db.NewSessionStore(ctx, store, 0, log)
	sessions := scs.New()
	sessions.Store = ss
	sessions.HashTokenInStore = true
	sessions.Cookie.Name = "ritastar_session"

	hp := auth.TestHashParams()
	if opts.HashParams != nil {
		hp = *opts.HashParams
	}
	authSvc := auth.NewService(store, log, auth.WithHashParams(hp))

	shutdownCtx, cancelShutdown := context.WithCancel(cmp.Or(opts.ShutdownCtx, context.Background()))

	handler, err := router.New(router.Options{
		Config: config.Config{
			Env:       cmp.Or(opts.Env, string(config.EnvDev)),
			BaseURL:   opts.BaseURL,
			Telemetry: opts.Telemetry,
		},
		BootID:      cmp.Or(opts.BootID, "testboot"),
		Board:       boardSvc,
		Auth:        authSvc,
		Sessions:    sessions,
		Logger:      log,
		ShutdownCtx: shutdownCtx,
		Limits:      opts.Limits,
		ReadyChecks: []router.ReadyCheck{
			{Name: "sqlite", Check: store.Ping},
			{Name: "nats", Check: func(context.Context) error { return natsSrv.Ready() }},
			{Name: "board", Check: boardSvc.Ready},
		},
	})
	if err != nil {
		cancelShutdown()
		ss.Close()
		_ = boardSvc.Close(context.Background())
		_ = natsSrv.Close()
		_ = store.Close()
		t.Fatalf("testkit router.New: %v", err)
	}

	srv := httptest.NewServer(handler)
	app := &App{
		Store:          store,
		NATS:           natsSrv,
		Board:          boardSvc,
		Auth:           authSvc,
		Sessions:       sessions,
		Handler:        handler,
		Server:         srv,
		URL:            srv.URL,
		DataDir:        dataDir,
		t:              t,
		ss:             ss,
		cancelShutdown: cancelShutdown,
	}
	t.Cleanup(app.Close)
	return app
}

// Close shuts down the test server, session store, board service, NATS, and SQLite.
func (a *App) Close() {
	a.closeOnce.Do(func() {
		if a.cancelShutdown != nil {
			a.cancelShutdown()
		}
		a.Server.Close()
		a.ss.Close()
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = a.Board.Close(cctx)
		_ = a.NATS.Close()
		_ = a.Store.Close()
	})
}

// Client is a cookie-jar-backed HTTP/SSE test client bound to an App.
type Client struct {
	t   testing.TB
	app *App
	hc  *http.Client
}

// NewClient creates an anonymous Client with an isolated cookie jar and non-following redirects.
func (a *App) NewClient(t testing.TB) *Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("testkit cookiejar: %v", err)
	}
	return &Client{
		t:   t,
		app: a,
		hc: &http.Client{
			Jar: jar,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// RegisterClient registers a new account via POST /register and returns its authenticated Client.
func (a *App) RegisterClient(t testing.TB, email, displayName, password string) *Client {
	t.Helper()
	c := a.NewClient(t)
	resp := c.PostForm("/register", url.Values{
		"email":        {email},
		"display_name": {displayName},
		"password":     {password},
	})
	resp.RequireStatus(http.StatusSeeOther)
	return c
}

// LoginClient signs in via POST /login and returns its authenticated Client.
func (a *App) LoginClient(t testing.TB, email, password string) *Client {
	t.Helper()
	c := a.NewClient(t)
	resp := c.PostForm("/login", url.Values{
		"email":    {email},
		"password": {password},
	})
	resp.RequireStatus(http.StatusSeeOther)
	return c
}

// Response captures an HTTP response for fluent test assertions.
type Response struct {
	t       testing.TB
	Status  int
	Header  http.Header
	Body    string
	Cookies []*http.Cookie
}

// Location returns the response Location header.
func (r *Response) Location() string {
	return r.Header.Get("Location")
}

// RequireStatus fails the test if r.Status != want.
func (r *Response) RequireStatus(want int) *Response {
	r.t.Helper()
	if r.Status != want {
		r.t.Fatalf("status = %d, want %d (body: %q)", r.Status, want, r.Body)
	}
	return r
}

// RequireContains fails the test if r.Body does not contain sub.
func (r *Response) RequireContains(sub string) *Response {
	r.t.Helper()
	if !strings.Contains(r.Body, sub) {
		r.t.Fatalf("response body missing %q (status=%d body=%q)", sub, r.Status, r.Body)
	}
	return r
}

// RequireNotContains fails the test if r.Body contains sub.
func (r *Response) RequireNotContains(sub string) *Response {
	r.t.Helper()
	if strings.Contains(r.Body, sub) {
		r.t.Fatalf("response body unexpectedly contains %q (status=%d)", sub, r.Status)
	}
	return r
}

// Get sends a GET request to path.
func (c *Client) Get(path string, headers ...[2]string) *Response {
	c.t.Helper()
	return c.do(http.MethodGet, path, nil, headers...)
}

// Cookies returns the cookies stored in c's jar for the test server URL.
func (c *Client) Cookies() []*http.Cookie {
	u, err := url.Parse(c.app.URL)
	if err != nil {
		return nil
	}
	return c.hc.Jar.Cookies(u)
}

// PostForm sends an application/x-www-form-urlencoded POST request to path.
func (c *Client) PostForm(path string, form url.Values, headers ...[2]string) *Response {
	c.t.Helper()
	all := append([][2]string{{"Content-Type", "application/x-www-form-urlencoded"}}, headers...)
	return c.do(http.MethodPost, path, strings.NewReader(form.Encode()), all...)
}

// PostDatastar sends a Datastar JSON signal POST request to path.
func (c *Client) PostDatastar(path string, payload any, headers ...[2]string) *Response {
	c.t.Helper()
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			c.t.Fatalf("testkit marshal datastar payload: %v", err)
		}
		body = bytes.NewReader(raw)
	}
	all := append([][2]string{
		{"Content-Type", "application/json"},
		{"Datastar-Request", "true"},
	}, headers...)
	return c.do(http.MethodPost, path, body, all...)
}

func (c *Client) do(method, path string, body io.Reader, headers ...[2]string) *Response {
	c.t.Helper()
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.app.URL+path, body)
	if err != nil {
		c.t.Fatalf("testkit NewRequest(%s %s): %v", method, path, err)
	}
	for _, h := range headers {
		req.Header.Set(h[0], h[1])
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		c.t.Fatalf("testkit Do(%s %s): %v", method, path, err)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		c.t.Fatalf("testkit ReadAll(%s %s): %v", method, path, err)
	}
	return &Response{
		t:       c.t,
		Status:  resp.StatusCode,
		Header:  resp.Header.Clone(),
		Body:    string(raw),
		Cookies: resp.Cookies(),
	}
}

// SSEStream wraps an active Brotli-decoded SSE response stream.
type SSEStream struct {
	t      testing.TB
	cancel context.CancelFunc
	resp   *http.Response
	lines  chan string
}

// OpenSSE opens a Brotli-compressed SSE stream at path and registers cleanup.
func (c *Client) OpenSSE(ctx context.Context, path string) *SSEStream {
	c.t.Helper()
	sctx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(sctx, http.MethodGet, c.app.URL+path, nil)
	if err != nil {
		cancel()
		c.t.Fatalf("testkit OpenSSE request: %v", err)
	}
	req.Header.Set("Accept-Encoding", "br")
	resp, err := c.hc.Do(req)
	if err != nil {
		cancel()
		c.t.Fatalf("testkit OpenSSE(%s): %v", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		cancel()
		c.t.Fatalf("testkit OpenSSE(%s) status = %d, want 200", path, resp.StatusCode)
	}

	lines := make(chan string, 64)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(brotli.NewReader(resp.Body))
		scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-sctx.Done():
				return
			}
		}
	}()

	s := &SSEStream{
		t:      c.t,
		cancel: cancel,
		resp:   resp,
		lines:  lines,
	}
	c.t.Cleanup(s.Close)
	return s
}

// WaitContains waits up to timeout for an SSE line containing needle.
func (s *SSEStream) WaitContains(needle string, timeout time.Duration) string {
	s.t.Helper()
	return s.WaitContainsForbidding(needle, "", timeout)
}

// WaitContainsForbidding waits up to timeout for needle while failing if forbidden appears.
func (s *SSEStream) WaitContainsForbidding(needle, forbidden string, timeout time.Duration) string {
	s.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			s.t.Fatalf("timed out waiting for SSE line containing %q", needle)
		case line, ok := <-s.lines:
			if !ok {
				s.t.Fatalf("SSE stream closed before receiving %q", needle)
			}
			if forbidden != "" && strings.Contains(line, forbidden) {
				s.t.Fatalf("received forbidden SSE line %q while waiting for %q", line, needle)
			}
			if strings.Contains(line, needle) {
				return line
			}
		}
	}
}

// Close cancels and closes the SSE stream.
func (s *SSEStream) Close() {
	s.cancel()
	if s.resp != nil && s.resp.Body != nil {
		_ = s.resp.Body.Close()
	}
}

// WaitUntil polls fn every 15ms until it returns true or timeout expires.
func WaitUntil(t testing.TB, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}
