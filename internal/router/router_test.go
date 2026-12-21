package router_test

import (
	"compress/gzip"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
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
	"ritastar/internal/static"

	"github.com/alexedwards/scs/v2"
)

func newTestAuthFixture(t *testing.T) (*auth.Service, *scs.SessionManager) {
	t.Helper()
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "router-test.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ss := db.NewSessionStore(ctx, store, 0, log)
	t.Cleanup(ss.Close)

	sessions := scs.New()
	sessions.Store = ss
	sessions.HashTokenInStore = true
	sessions.Cookie.Name = "ritastar_session"

	authSvc := auth.NewService(store, log, auth.WithHashParams(auth.TestHashParams()))
	return authSvc, sessions
}

func newDummyAuthOptions(log *slog.Logger) (*auth.Service, *scs.SessionManager) {
	return auth.NewService(nil, log, auth.WithHashParams(auth.TestHashParams())), scs.New()
}

func registerSessionCookies(t *testing.T, h http.Handler, email, name, password string) []*http.Cookie {
	t.Helper()
	form := url.Values{
		"email":        {email},
		"display_name": {name},
		"password":     {password},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/register", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("POST /register status = %d, want 303 (body: %q)", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("expected session cookie from POST /register")
	}
	return cookies
}

func TestRouterRoutes(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	devAuth, devSessions := newTestAuthFixture(t)
	prodAuth, prodSessions := newDummyAuthOptions(log)

	devHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvDev)},
		BootID:   "boot-current",
		Board:    svc,
		Auth:     devAuth,
		Sessions: devSessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("build dev router: %v", err)
	}
	devCookies := registerSessionCookies(t, devHandler, "admin@example.com", "Admin", "admin-pass-123")

	prodHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd)},
		BootID:   "boot-current",
		Board:    svc,
		Auth:     prodAuth,
		Sessions: prodSessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("build prod router: %v", err)
	}

	cssPath := static.Path("css/app.css")

	tests := []struct {
		name                string
		handler             http.Handler
		method              string
		path                string
		acceptEncoding      string
		cookies             []*http.Cookie
		wantStatus          int
		wantContentType     string
		wantContentEncoding string
		wantBodySubstr      string
		wantEmptyBody       bool
	}{
		{
			name:            "dev health GET",
			handler:         devHandler,
			method:          http.MethodGet,
			path:            "/up",
			wantStatus:      http.StatusOK,
			wantContentType: "text/plain; charset=utf-8",
			wantBodySubstr:  "ok\n",
		},
		{
			name:            "dev health HEAD via GetHead",
			handler:         devHandler,
			method:          http.MethodHead,
			path:            "/up",
			wantStatus:      http.StatusOK,
			wantContentType: "text/plain; charset=utf-8",
		},
		{
			name:       "dev health disallowed method",
			handler:    devHandler,
			method:     http.MethodDelete,
			path:       "/up",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:           "static asset GET",
			handler:        devHandler,
			method:         http.MethodGet,
			path:           cssPath,
			wantStatus:     http.StatusOK,
			wantBodySubstr: "color-scheme",
		},
		{
			name:          "static asset HEAD",
			handler:       devHandler,
			method:        http.MethodHead,
			path:          cssPath,
			wantStatus:    http.StatusOK,
			wantEmptyBody: true,
		},
		{
			name:       "static asset disallowed method",
			handler:    devHandler,
			method:     http.MethodPost,
			path:       "/static/css/app.css",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "board toggle URL param extracted",
			handler:    devHandler,
			method:     http.MethodPost,
			path:       "/board/items/bad.id/toggle",
			cookies:    devCookies,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "board rename URL param extracted",
			handler:    devHandler,
			method:     http.MethodPost,
			path:       "/board/items/bad.id/rename",
			cookies:    devCookies,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "board delete URL param extracted",
			handler:    devHandler,
			method:     http.MethodPost,
			path:       "/board/items/bad.id/delete",
			cookies:    devCookies,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "unknown route returns 404",
			handler:    devHandler,
			method:     http.MethodGet,
			path:       "/does-not-exist",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "dev reload mounted",
			handler:    devHandler,
			method:     http.MethodPost,
			path:       "/reload",
			wantStatus: http.StatusNoContent,
		},
		{
			name:                "dev hotreload SSE streams gzip via datastarstream",
			handler:             devHandler,
			method:              http.MethodGet,
			path:                "/hotreload?boot=boot-old",
			acceptEncoding:      "gzip",
			wantStatus:          http.StatusOK,
			wantContentEncoding: "gzip",
			wantBodySubstr:      "window.location.reload()",
		},
		{
			name:           "dev hotreload SSE identity leaves stream uncompressed",
			handler:        devHandler,
			method:         http.MethodGet,
			path:           "/hotreload?boot=boot-old",
			acceptEncoding: "identity",
			wantStatus:     http.StatusOK,
			wantBodySubstr: "window.location.reload()",
		},
		{
			name:       "prod omits reload",
			handler:    prodHandler,
			method:     http.MethodPost,
			path:       "/reload",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "prod omits hotreload",
			handler:    prodHandler,
			method:     http.MethodGet,
			path:       "/hotreload",
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			if tc.acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", tc.acceptEncoding)
			}
			for _, c := range tc.cookies {
				req.AddCookie(c)
			}
			rec := httptest.NewRecorder()
			tc.handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("%s %s status = %d, want %d (body: %q)", tc.method, tc.path, rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantContentType != "" && rec.Header().Get("Content-Type") != tc.wantContentType {
				t.Fatalf("%s %s Content-Type = %q, want %q", tc.method, tc.path, rec.Header().Get("Content-Type"), tc.wantContentType)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("missing security header X-Content-Type-Options, got %q", got)
			}
			if got := rec.Header().Get("Content-Encoding"); got != tc.wantContentEncoding {
				t.Fatalf("%s %s Content-Encoding = %q, want %q", tc.method, tc.path, got, tc.wantContentEncoding)
			}
			body := rec.Body.String()
			if tc.wantContentEncoding == "gzip" {
				zr, err := gzip.NewReader(rec.Body)
				if err != nil {
					t.Fatalf("gzip.NewReader: %v", err)
				}
				decoded, err := io.ReadAll(zr)
				_ = zr.Close()
				if err != nil {
					t.Fatalf("read gzipped body: %v", err)
				}
				body = string(decoded)
			}
			if tc.wantBodySubstr != "" && !strings.Contains(body, tc.wantBodySubstr) {
				t.Fatalf("body %q does not contain %q", body, tc.wantBodySubstr)
			}
			if tc.wantEmptyBody && rec.Body.Len() != 0 {
				t.Fatalf("expected empty body for %s %s, got %q", tc.method, tc.path, body)
			}
		})
	}
}

func TestRouterCSRFAndMaxBodyBytes(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	authSvc, sessions := newTestAuthFixture(t)

	h, err := router.New(router.Options{
		Config:       config.Config{Env: string(config.EnvProd), BaseURL: "https://board.example.com"},
		BootID:       "boot-csrf",
		Board:        svc,
		Auth:         authSvc,
		Sessions:     sessions,
		Logger:       log,
		MaxBodyBytes: 64,
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}
	userCookies := registerSessionCookies(t, h, "a@b.co", "A", "pass1234")

	// Cross-site POST is blocked with 403.
	csrfReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/board/items", strings.NewReader(`{"title":"blocked"}`))
	csrfReq.Header.Set("Content-Type", "application/json")
	csrfReq.Header.Set("Sec-Fetch-Site", "cross-site")
	csrfRec := httptest.NewRecorder()
	h.ServeHTTP(csrfRec, csrfReq)
	if csrfRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-site POST, got %d", csrfRec.Code)
	}

	// Trusted origin configured via BaseURL passes CrossOriginProtection (hits MaxBodyBytes -> 413).
	bigPayload := `{"title":"` + strings.Repeat("x", 128) + `"}`
	bigBoardReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/board/items", strings.NewReader(bigPayload))
	bigBoardReq.Host = "board.example.com"
	bigBoardReq.Header.Set("Origin", "https://board.example.com")
	bigBoardReq.Header.Set("Content-Type", "application/json")
	bigBoardReq.Header.Set("Datastar-Request", "true")
	for _, c := range userCookies {
		bigBoardReq.AddCookie(c)
	}
	bigBoardRec := httptest.NewRecorder()
	h.ServeHTTP(bigBoardRec, bigBoardReq)
	if bigBoardRec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized board payload, got %d", bigBoardRec.Code)
	}

	bigThemeReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/preferences/theme", strings.NewReader("theme="+strings.Repeat("a", 128)))
	bigThemeReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	bigThemeRec := httptest.NewRecorder()
	h.ServeHTTP(bigThemeRec, bigThemeReq)
	if bigThemeRec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized theme payload, got %d", bigThemeRec.Code)
	}
}

func TestRouterLimitsAndTrustedProxy(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	dummyAuth, dummySessions := newDummyAuthOptions(log)

	streamLimitedHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvDev), TrustProxy: false},
		BootID:   "boot-current",
		Board:    svc,
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
		Limits: &middleware.LimitPolicy{
			StreamsPerIP:     1,
			StreamsTotal:     2,
			StreamRetryAfter: 3 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("router.New (streamLimited): %v", err)
	}

	srv := httptest.NewServer(streamLimitedHandler)
	defer srv.Close()
	client := srv.Client()

	openStream := func(xff string) *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/hotreload?boot=boot-current", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET /hotreload: %v", err)
		}
		return resp
	}

	// Open first live SSE stream on /hotreload.
	resp1 := openStream("")
	if resp1.StatusCode != http.StatusOK {
		_ = resp1.Body.Close()
		t.Fatalf("first stream status = %d, want 200", resp1.StatusCode)
	}

	// Untrusted X-Forwarded-For cannot spoof a second IP to bypass StreamsPerIP=1.
	resp2 := openStream("198.51.100.77")
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusTooManyRequests {
		_ = resp1.Body.Close()
		t.Fatalf("second stream status = %d, want 429", resp2.StatusCode)
	}
	if got := resp2.Header.Get("Retry-After"); got != "3" {
		_ = resp1.Body.Close()
		t.Fatalf("429 Retry-After = %q, want 3", got)
	}

	// Exempt /up endpoint remains reachable even when stream cap is full.
	upReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/up", nil)
	upResp, err := client.Do(upReq)
	if err != nil {
		_ = resp1.Body.Close()
		t.Fatalf("GET /up: %v", err)
	}
	_ = upResp.Body.Close()
	if upResp.StatusCode != http.StatusOK {
		_ = resp1.Body.Close()
		t.Fatalf("GET /up while stream capped = %d, want 200", upResp.StatusCode)
	}

	// Close first stream and trigger reload so handler exits immediately and releases slot.
	_ = resp1.Body.Close()
	reloadReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/reload", nil)
	reloadResp, err := client.Do(reloadReq)
	if err != nil {
		t.Fatalf("POST /reload: %v", err)
	}
	_ = reloadResp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for {
		reopened := openStream("")
		status := reopened.StatusCode
		_ = reopened.Body.Close()
		if status == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stream slot did not release after closing first stream (last status=%d)", status)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Config.TrustProxy propagates into default LimitPolicy when Options.Limits is nil.
	trustedHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd), TrustProxy: true},
		BootID:   "boot-prod",
		Board:    svc,
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("router.New (trusted): %v", err)
	}

	defaultBurst := int(middleware.DefaultLimitPolicy().WriteBurst)
	sendTheme := func(xff string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/preferences/theme", strings.NewReader("theme=dark"))
		req.RemoteAddr = "10.0.0.1:41000"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Forwarded-For", xff)
		rec := httptest.NewRecorder()
		trustedHandler.ServeHTTP(rec, req)
		return rec
	}

	// Fire 2x burst writes concurrently: sequentially, token refill
	// (WriteRate/s) can replenish the bucket mid-loop on a loaded
	// race-detector run and mask the cap.
	codes := make([]int, defaultBurst*2)
	retryAfters := make([]string, defaultBurst*2)
	var wg sync.WaitGroup
	for i := range codes {
		wg.Go(func() {
			rec := sendTheme("203.0.113.10")
			codes[i] = rec.Code
			retryAfters[i] = rec.Header().Get("Retry-After")
		})
	}
	wg.Wait()
	accepted, capped := 0, 0
	for i, code := range codes {
		switch code {
		case http.StatusSeeOther:
			accepted++
		case http.StatusTooManyRequests:
			capped++
			if retryAfters[i] == "" {
				t.Fatalf("429 response missing Retry-After")
			}
		default:
			t.Fatalf("trusted write status = %d, want 303 or 429", code)
		}
	}
	if accepted < defaultBurst || capped == 0 {
		t.Fatalf("trusted writes accepted=%d capped=%d, want at least %d accepted and some capped", accepted, capped, defaultBurst)
	}
	if other := sendTheme("203.0.113.11"); other.Code != http.StatusSeeOther {
		t.Fatalf("distinct trusted XFF client blocked: status=%d, want 303", other.Code)
	}
}

func TestRouterTelemetry(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	dummyAuth, dummySessions := newDummyAuthOptions(log)
	teleAuth, teleSessions := newTestAuthFixture(t)

	teleOff, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd), Telemetry: false},
		BootID:   "boot-tele-off",
		Board:    svc,
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("router.New (teleOff): %v", err)
	}
	reqOff := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/telemetry", nil)
	recOff := httptest.NewRecorder()
	teleOff.ServeHTTP(recOff, reqOff)
	if recOff.Code != http.StatusNotFound {
		t.Fatalf("/debug/telemetry with Telemetry=false status = %d, want 404", recOff.Code)
	}

	teleOn, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd), Telemetry: true},
		BootID:   "boot-tele-on",
		Board:    svc,
		Auth:     teleAuth,
		Sessions: teleSessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("router.New (teleOn): %v", err)
	}
	adminCookies := registerSessionCookies(t, teleOn, "admin@example.com", "Admin", "admin-pass-123")

	// /debug/telemetry returns structured JSON with static, stream, board, and limiter counters.
	reqOn := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/telemetry", nil)
	for _, c := range adminCookies {
		reqOn.AddCookie(c)
	}
	recOn := httptest.NewRecorder()
	teleOn.ServeHTTP(recOn, reqOn)
	if recOn.Code != http.StatusOK {
		t.Fatalf("/debug/telemetry status = %d, want 200", recOn.Code)
	}
	if ct := recOn.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("/debug/telemetry Content-Type = %q, want application/json", ct)
	}
	if cc := recOn.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("/debug/telemetry Cache-Control = %q, want no-store", cc)
	}
	var snap router.TelemetrySnapshot
	if err := json.Unmarshal(recOn.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode telemetry JSON: %v (body: %s)", err, recOn.Body.String())
	}
	if snap.Static.Assets < 4 || snap.Static.RawBytes == 0 {
		t.Fatalf("unexpected telemetry Static snapshot: %+v", snap.Static)
	}
}

func TestRouterReadinessAndShutdownDrain(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	dummyAuth, dummySessions := newDummyAuthOptions(log)

	// 1. Default board readiness fails with 503 when service has not started.
	defaultHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd)},
		BootID:   "boot-ready-default",
		Board:    svc,
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("router.New (default): %v", err)
	}
	recDefault := httptest.NewRecorder()
	defaultHandler.ServeHTTP(recDefault, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	if recDefault.Code != http.StatusServiceUnavailable {
		t.Fatalf("unstarted default GET /readyz status = %d, want 503", recDefault.Code)
	}
	var defaultResp router.ReadinessResponse
	if err := json.Unmarshal(recDefault.Body.Bytes(), &defaultResp); err != nil {
		t.Fatalf("decode default /readyz JSON: %v", err)
	}
	if defaultResp.Status != "not_ready" || defaultResp.Checks["board"] != "failed" {
		t.Fatalf("unexpected default /readyz payload: %+v", defaultResp)
	}

	// 2. Failing explicit check returns 503 and does not leak raw error messages.
	const secretErr = "secret-db-path:/var/private/sqlite.db"
	failHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd)},
		BootID:   "boot-ready-fail",
		Board:    svc,
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
		ReadyChecks: []router.ReadyCheck{
			{Name: "dep", Check: func(context.Context) error { return errors.New(secretErr) }},
		},
	})
	if err != nil {
		t.Fatalf("router.New (fail): %v", err)
	}
	recFail := httptest.NewRecorder()
	failHandler.ServeHTTP(recFail, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	if recFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("failing /readyz status = %d, want 503", recFail.Code)
	}
	if strings.Contains(recFail.Body.String(), secretErr) || strings.Contains(recFail.Body.String(), "secret-db-path") {
		t.Fatalf("GET /readyz leaked raw internal error text: %s", recFail.Body.String())
	}
	var failResp router.ReadinessResponse
	if err := json.Unmarshal(recFail.Body.Bytes(), &failResp); err != nil {
		t.Fatalf("decode failing /readyz JSON: %v", err)
	}
	if failResp.Status != "not_ready" || failResp.Checks["dep"] != "failed" {
		t.Fatalf("unexpected failing /readyz payload: %+v", failResp)
	}

	// 2b. Non-empty ReadyChecks omitting "board" still includes opts.Board.Ready automatically.
	missingBoardHandler, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd)},
		BootID:   "boot-ready-missing-board",
		Board:    svc,
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
		ReadyChecks: []router.ReadyCheck{
			{Name: "sqlite", Check: func(context.Context) error { return nil }},
			{Name: "nats", Check: func(context.Context) error { return nil }},
		},
	})
	if err != nil {
		t.Fatalf("router.New (missingBoard): %v", err)
	}
	recMissingBoard := httptest.NewRecorder()
	missingBoardHandler.ServeHTTP(recMissingBoard, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	if recMissingBoard.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz omitting explicit board check = %d, want 503", recMissingBoard.Code)
	}
	var missingBoardResp router.ReadinessResponse
	if err := json.Unmarshal(recMissingBoard.Body.Bytes(), &missingBoardResp); err != nil {
		t.Fatalf("decode missing-board /readyz JSON: %v", err)
	}
	if missingBoardResp.Status != "not_ready" ||
		missingBoardResp.Checks["sqlite"] != "ok" ||
		missingBoardResp.Checks["nats"] != "ok" ||
		missingBoardResp.Checks["board"] != "failed" {
		t.Fatalf("unexpected missing-board /readyz payload: %+v", missingBoardResp)
	}

	// 2c. Shutdown beginning mid-check is caught by the post-loop shutdown guard.
	midShutdownCtx, cancelMid := context.WithCancel(t.Context())
	defer cancelMid()
	midHandler, err := router.New(router.Options{
		Config:      config.Config{Env: string(config.EnvProd)},
		BootID:      "boot-ready-mid-shutdown",
		Board:       svc,
		Auth:        dummyAuth,
		Sessions:    dummySessions,
		Logger:      log,
		ShutdownCtx: midShutdownCtx,
		ReadyChecks: []router.ReadyCheck{
			{Name: "dep", Check: func(context.Context) error { cancelMid(); return nil }},
		},
	})
	if err != nil {
		t.Fatalf("router.New (midShutdown): %v", err)
	}
	recMid := httptest.NewRecorder()
	midHandler.ServeHTTP(recMid, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	if recMid.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz with mid-check shutdown = %d, want 503", recMid.Code)
	}
	var midResp router.ReadinessResponse
	if err := json.Unmarshal(recMid.Body.Bytes(), &midResp); err != nil {
		t.Fatalf("decode mid-shutdown /readyz JSON: %v", err)
	}
	if midResp.Status != "not_ready" || midResp.Checks["shutdown"] != "shutting_down" {
		t.Fatalf("unexpected mid-shutdown /readyz payload: %+v", midResp)
	}

	// 3. Caller checks pass but the always-registered board check fails for
	// the unstarted service (503 on GET/HEAD), and ShutdownCtx drains SSE
	// cleanly while keeping normal HTTP handlers working.
	shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
	defer cancelShutdown()

	okHandler, err := router.New(router.Options{
		Config:      config.Config{Env: string(config.EnvDev)},
		BootID:      "boot-current",
		Board:       svc,
		Auth:        dummyAuth,
		Sessions:    dummySessions,
		Logger:      log,
		ShutdownCtx: shutdownCtx,
		ReadyChecks: []router.ReadyCheck{
			{Name: "sqlite", Check: func(context.Context) error { return nil }},
			{Name: "nats", Check: func(context.Context) error { return nil }},
		},
		Limits: &middleware.LimitPolicy{
			StreamsPerIP: 1,
			StreamsTotal: 2,
		},
	})
	if err != nil {
		t.Fatalf("router.New (ok): %v", err)
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		req := httptest.NewRequestWithContext(t.Context(), method, "/readyz", nil)
		rec := httptest.NewRecorder()
		okHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s /readyz status = %d, want 503 (unstarted board)", method, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Fatalf("%s /readyz Content-Type = %q, want application/json; charset=utf-8", method, ct)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("%s /readyz Cache-Control = %q, want no-store", method, cc)
		}
		if method == http.MethodGet {
			var okResp router.ReadinessResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &okResp); err != nil {
				t.Fatalf("decode GET /readyz JSON: %v", err)
			}
			if okResp.Status != "not_ready" || okResp.Checks["sqlite"] != "ok" || okResp.Checks["nats"] != "ok" || okResp.Checks["board"] != "failed" {
				t.Fatalf("unexpected GET /readyz payload: %+v", okResp)
			}
		} else if rec.Body.Len() != 0 {
			t.Fatalf("HEAD /readyz returned non-empty body: %q", rec.Body.String())
		}
	}

	srv := httptest.NewServer(okHandler)
	defer srv.Close()
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	streamReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/hotreload?boot=boot-current", nil)
	if err != nil {
		t.Fatalf("new /hotreload request: %v", err)
	}
	streamResp, err := client.Do(streamReq)
	if err != nil {
		t.Fatalf("GET /hotreload: %v", err)
	}
	if streamResp.StatusCode != http.StatusOK {
		_ = streamResp.Body.Close()
		t.Fatalf("initial GET /hotreload status = %d, want 200", streamResp.StatusCode)
	}

	// Stream slot is currently occupied (StreamsPerIP=1).
	capReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/hotreload?boot=boot-current", nil)
	capResp, err := client.Do(capReq)
	if err != nil {
		_ = streamResp.Body.Close()
		t.Fatalf("second GET /hotreload: %v", err)
	}
	_ = capResp.Body.Close()
	if capResp.StatusCode != http.StatusTooManyRequests {
		_ = streamResp.Body.Close()
		t.Fatalf("capped GET /hotreload status = %d, want 429", capResp.StatusCode)
	}

	eofDone := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(streamResp.Body)
		_ = streamResp.Body.Close()
		eofDone <- err
	}()

	// Trigger shutdown signal: open /hotreload closes cleanly and releases its limiter slot.
	cancelShutdown()

	select {
	case readErr := <-eofDone:
		if readErr != nil {
			t.Fatalf("reading /hotreload stream through shutdown: %v", readErr)
		}
	case <-time.After(time.Second):
		_ = streamResp.Body.Close()
		t.Fatal("timed out waiting for /hotreload SSE stream to close after ShutdownCtx cancellation")
	}

	// /readyz flips immediately to 503 shutdown state.
	readyDownReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/readyz", nil)
	readyDownResp, err := client.Do(readyDownReq)
	if err != nil {
		t.Fatalf("GET /readyz during shutdown: %v", err)
	}
	readyDownBody, _ := io.ReadAll(readyDownResp.Body)
	_ = readyDownResp.Body.Close()
	if readyDownResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz during shutdown = %d, want 503", readyDownResp.StatusCode)
	}
	var downResp router.ReadinessResponse
	if err := json.Unmarshal(readyDownBody, &downResp); err != nil {
		t.Fatalf("decode shutdown /readyz JSON: %v", err)
	}
	if downResp.Status != "not_ready" || downResp.Checks["shutdown"] != "shutting_down" {
		t.Fatalf("unexpected shutdown /readyz payload: %+v", downResp)
	}

	// Wait briefly until limiter release finishes, then verify new /hotreload gets 503 (slot released, rejected by shutdown).
	deadline := time.Now().Add(time.Second)
	for {
		postReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/hotreload?boot=boot-current", nil)
		postResp, err := client.Do(postReq)
		if err != nil {
			t.Fatalf("GET /hotreload after shutdown: %v", err)
		}
		status := postResp.StatusCode
		_ = postResp.Body.Close()
		if status == http.StatusServiceUnavailable {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET /hotreload after shutdown = %d, want 503 (limiter slot should have released)", status)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Normal non-SSE handlers still complete cleanly while ShutdownCtx is canceled.
	upReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/up", nil)
	upResp, err := client.Do(upReq)
	if err != nil {
		t.Fatalf("GET /up after ShutdownCtx cancel: %v", err)
	}
	_ = upResp.Body.Close()
	if upResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /up after ShutdownCtx cancel = %d, want 200", upResp.StatusCode)
	}

	themeReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/preferences/theme", strings.NewReader("theme=dark"))
	themeReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	themeResp, err := client.Do(themeReq)
	if err != nil {
		t.Fatalf("POST /preferences/theme after ShutdownCtx cancel: %v", err)
	}
	_ = themeResp.Body.Close()
	if themeResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /preferences/theme after ShutdownCtx cancel = %d, want 303", themeResp.StatusCode)
	}
}

type blockingDeadlineWriter struct {
	header       http.Header
	writeBlocked chan struct{}
	blockOnce    sync.Once
	deadlineSet  chan struct{}
	deadlineOnce sync.Once
}

func (w *blockingDeadlineWriter) Header() http.Header { return w.header }

func (w *blockingDeadlineWriter) WriteHeader(int) {}

func (w *blockingDeadlineWriter) Flush() {}

func (w *blockingDeadlineWriter) SetReadDeadline(time.Time) error { return nil }

func (w *blockingDeadlineWriter) SetWriteDeadline(time.Time) error {
	w.deadlineOnce.Do(func() { close(w.deadlineSet) })
	return nil
}

func (w *blockingDeadlineWriter) Write([]byte) (int, error) {
	w.blockOnce.Do(func() { close(w.writeBlocked) })
	<-w.deadlineSet
	return 0, os.ErrDeadlineExceeded
}

func TestRouterBlockedSSEWriteInterruptedThroughFullMiddlewareStack(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	dummyAuth, sessions := newDummyAuthOptions(log)

	shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
	defer cancelShutdown()

	h, err := router.New(router.Options{
		Config:      config.Config{Env: string(config.EnvDev)},
		BootID:      "boot-current",
		Board:       svc,
		Auth:        dummyAuth,
		Sessions:    sessions,
		Logger:      log,
		ShutdownCtx: shutdownCtx,
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}

	bw := &blockingDeadlineWriter{
		header:       make(http.Header),
		writeBlocked: make(chan struct{}),
		deadlineSet:  make(chan struct{}),
	}
	t.Cleanup(func() {
		bw.deadlineOnce.Do(func() { close(bw.deadlineSet) })
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/hotreload?boot=boot-old", nil)
		req.Header.Set("Accept-Encoding", "identity")
		h.ServeHTTP(bw, req)
	}()

	select {
	case <-bw.writeBlocked:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for /hotreload SSE write to block")
	}

	cancelShutdown()

	select {
	case <-bw.deadlineSet:
	case <-time.After(time.Second):
		t.Fatal("SetWriteDeadline did not propagate through full router.New middleware stack")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("router handler stayed blocked after SetWriteDeadline")
	}
}

func TestRouterAuthAndRBAC(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	boardSvc := board.NewService(nil, nil, log)

	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "router-auth.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	authSvc := auth.NewService(store, log, auth.WithHashParams(auth.TestHashParams()))

	// router.New must reject Auth == nil.
	if _, err := router.New(router.Options{
		Config: config.Config{Env: string(config.EnvProd)},
		BootID: "missing-auth",
		Board:  boardSvc,
		Logger: log,
	}); err == nil {
		t.Fatal("expected error when Auth is nil")
	}

	// router.New must reject Auth != nil without Sessions.
	if _, err := router.New(router.Options{
		Config: config.Config{Env: string(config.EnvProd)},
		BootID: "missing-sessions",
		Board:  boardSvc,
		Auth:   authSvc,
		Logger: log,
	}); err == nil {
		t.Fatal("expected error when Auth is configured without Sessions")
	}

	ss := db.NewSessionStore(ctx, store, 0, log)
	t.Cleanup(ss.Close)
	sessions := scs.New()
	sessions.Store = ss
	sessions.HashTokenInStore = true
	sessions.Cookie.Name = "ritastar_session"

	h, err := router.New(router.Options{
		Config: config.Config{
			Env:       string(config.EnvProd),
			Telemetry: true,
		},
		BootID:   "boot-rbac",
		Board:    boardSvc,
		Auth:     authSvc,
		Sessions: sessions,
		Logger:   log,
		Limits: &middleware.LimitPolicy{
			AuthRate:  0.1,
			AuthBurst: 3,
		},
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}

	// Unauthenticated protections vs public health/auth routes.
	teleAPI := httptest.NewRecorder()
	h.ServeHTTP(teleAPI, httptest.NewRequestWithContext(ctx, http.MethodGet, "/debug/telemetry", nil))
	if teleAPI.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated API GET /debug/telemetry = %d, want 401", teleAPI.Code)
	}

	teleHTMLReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/debug/telemetry", nil)
	teleHTMLReq.Header.Set("Accept", "text/html")
	teleHTML := httptest.NewRecorder()
	h.ServeHTTP(teleHTML, teleHTMLReq)
	if teleHTML.Code != http.StatusSeeOther || teleHTML.Header().Get("Location") != "/login?next=%2Fdebug%2Ftelemetry" {
		t.Fatalf("unauthenticated HTML GET /debug/telemetry = %d (%q), want 303 to login", teleHTML.Code, teleHTML.Header().Get("Location"))
	}

	unauthItem := httptest.NewRecorder()
	h.ServeHTTP(unauthItem, httptest.NewRequestWithContext(ctx, http.MethodPost, "/board/items", strings.NewReader("title=test")))
	if unauthItem.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /board/items = %d, want 401", unauthItem.Code)
	}

	unauthReplay := httptest.NewRecorder()
	h.ServeHTTP(unauthReplay, httptest.NewRequestWithContext(ctx, http.MethodPost, "/board/replay", nil))
	if unauthReplay.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /board/replay = %d, want 401", unauthReplay.Code)
	}

	crossOriginLoginReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader("email=alice@example.com&password=alice-passphrase"))
	crossOriginLoginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	crossOriginLoginReq.Header.Set("Sec-Fetch-Site", "cross-site")
	crossOriginLoginRec := httptest.NewRecorder()
	h.ServeHTTP(crossOriginLoginRec, crossOriginLoginReq)
	if crossOriginLoginRec.Code != http.StatusForbidden {
		t.Fatalf("cross-site POST /login = %d, want 403", crossOriginLoginRec.Code)
	}

	for _, pub := range []string{"/up", "/login", "/register"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, pub, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("public GET %s = %d, want 200", pub, rec.Code)
		}
	}

	// Register 1st user (admin) and 2nd user (member), exhausting 2 of 3 AuthBurst tokens.
	registerUser := func(email, name, pass string) *http.Cookie {
		form := url.Values{
			"email":        {email},
			"display_name": {name},
			"password":     {pass},
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/register", strings.NewReader(form.Encode()))
		req.RemoteAddr = "203.0.113.5:12345"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusSeeOther || len(rec.Result().Cookies()) == 0 {
			t.Fatalf("register %s failed: status=%d cookies=%d body=%q", email, rec.Code, len(rec.Result().Cookies()), rec.Body.String())
		}
		return rec.Result().Cookies()[0]
	}

	adminCookie := registerUser("alice@example.com", "Alice", "alice-passphrase")
	memberCookie := registerUser("bob@example.com", "Bob", "bob-passphrase")

	// Admin accesses /debug/telemetry (200 JSON); member gets 403 on telemetry and replay.
	adminTeleReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/debug/telemetry", nil)
	adminTeleReq.AddCookie(adminCookie)
	adminTeleRec := httptest.NewRecorder()
	h.ServeHTTP(adminTeleRec, adminTeleReq)
	if adminTeleRec.Code != http.StatusOK || !strings.HasPrefix(adminTeleRec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("admin GET /debug/telemetry = %d ct=%q", adminTeleRec.Code, adminTeleRec.Header().Get("Content-Type"))
	}

	memberTeleReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/debug/telemetry", nil)
	memberTeleReq.AddCookie(memberCookie)
	memberTeleRec := httptest.NewRecorder()
	h.ServeHTTP(memberTeleRec, memberTeleReq)
	if memberTeleRec.Code != http.StatusForbidden {
		t.Fatalf("member GET /debug/telemetry = %d, want 403", memberTeleRec.Code)
	}

	memberReplayReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/board/replay", nil)
	memberReplayReq.AddCookie(memberCookie)
	memberReplayRec := httptest.NewRecorder()
	h.ServeHTTP(memberReplayRec, memberReplayReq)
	if memberReplayRec.Code != http.StatusForbidden {
		t.Fatalf("member POST /board/replay = %d, want 403", memberReplayRec.Code)
	}

	// AuthBurst=3: 3rd auth POST succeeds (422), 4th trips ClassAuth limiter with 429 + Retry-After.
	badForm := url.Values{"email": {"alice@example.com"}, "password": {"wrong"}}
	thirdReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badForm.Encode()))
	thirdReq.RemoteAddr = "203.0.113.5:12345"
	thirdReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	thirdRec := httptest.NewRecorder()
	h.ServeHTTP(thirdRec, thirdReq)
	if thirdRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("3rd auth attempt = %d, want 422", thirdRec.Code)
	}

	fourthReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badForm.Encode()))
	fourthReq.RemoteAddr = "203.0.113.5:12345"
	fourthReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	fourthRec := httptest.NewRecorder()
	h.ServeHTTP(fourthRec, fourthReq)
	if fourthRec.Code != http.StatusTooManyRequests || fourthRec.Header().Get("Retry-After") == "" {
		t.Fatalf("4th auth attempt = %d Retry-After=%q, want 429 with Retry-After", fourthRec.Code, fourthRec.Header().Get("Retry-After"))
	}

	// Partial custom LimitPolicy omitting AuthRate/AuthBurst still backfills ClassAuth defaults when Auth != nil.
	partialLimitRouter, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd)},
		BootID:   "boot-partial-limits",
		Board:    boardSvc,
		Auth:     authSvc,
		Sessions: sessions,
		Logger:   log,
		Limits: &middleware.LimitPolicy{
			StreamsPerIP: 2,
		},
	})
	if err != nil {
		t.Fatalf("router.New (partialLimits): %v", err)
	}
	defaultAuthBurst := int(middleware.DefaultLimitPolicy().AuthBurst)
	for i := range defaultAuthBurst {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badForm.Encode()))
		req.RemoteAddr = "198.51.100.88:50000"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		partialLimitRouter.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("partial-limit auth attempt %d = %d, want 422", i+1, rec.Code)
		}
	}
	overBurstReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badForm.Encode()))
	overBurstReq.RemoteAddr = "198.51.100.88:50000"
	overBurstReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	overBurstRec := httptest.NewRecorder()
	partialLimitRouter.ServeHTTP(overBurstRec, overBurstReq)
	if overBurstRec.Code != http.StatusTooManyRequests {
		t.Fatalf("partial-limit auth attempt over default burst = %d, want 429", overBurstRec.Code)
	}

	// Single-field override (AuthBurst only, AuthRate omitted) still backfills AuthRate so throttling stays active.
	burstOnlyRouter, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd)},
		BootID:   "boot-burst-only",
		Board:    boardSvc,
		Auth:     authSvc,
		Sessions: sessions,
		Logger:   log,
		Limits: &middleware.LimitPolicy{
			AuthBurst: 2,
		},
	})
	if err != nil {
		t.Fatalf("router.New (burstOnly): %v", err)
	}
	for i := range 2 {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badForm.Encode()))
		req.RemoteAddr = "198.51.100.89:50000"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		burstOnlyRouter.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("burst-only auth attempt %d = %d, want 422", i+1, rec.Code)
		}
	}
	burstOverReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badForm.Encode()))
	burstOverReq.RemoteAddr = "198.51.100.89:50000"
	burstOverReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	burstOverRec := httptest.NewRecorder()
	burstOnlyRouter.ServeHTTP(burstOverRec, burstOverReq)
	if burstOverRec.Code != http.StatusTooManyRequests {
		t.Fatalf("burst-only 3rd auth attempt = %d, want 429", burstOverRec.Code)
	}
}

func TestRouterInspectRoutes(t *testing.T) {
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	boardSvc := board.NewService(nil, nil, log)

	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "inspect-routes.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	authSvc := auth.NewService(store, log, auth.WithHashParams(auth.TestHashParams()))
	sessions := scs.New()

	h, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd), Telemetry: true},
		BootID:   "boot-inspect",
		Board:    boardSvc,
		Auth:     authSvc,
		Sessions: sessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}

	routes, err := router.InspectRoutes(h)
	if err != nil {
		t.Fatalf("InspectRoutes: %v", err)
	}

	got := make(map[string]middleware.RequestClass, len(routes))
	for _, rt := range routes {
		got[rt.Method+" "+rt.Path] = rt.Class
	}

	want := map[string]middleware.RequestClass{
		"GET /":                         middleware.ClassPage,
		"GET /login":                    middleware.ClassPage,
		"POST /login":                   middleware.ClassAuth,
		"GET /register":                 middleware.ClassPage,
		"POST /register":                middleware.ClassAuth,
		"POST /logout":                  middleware.ClassWrite,
		"GET /board/stream":             middleware.ClassStream,
		"POST /board/items":             middleware.ClassWrite,
		"POST /board/items/{id}/toggle": middleware.ClassWrite,
		"POST /board/items/{id}/rename": middleware.ClassWrite,
		"POST /board/items/{id}/delete": middleware.ClassWrite,
		"POST /board/replay":            middleware.ClassAdmin,
		"GET /debug/telemetry":          middleware.ClassPage,
		"GET /up":                       middleware.ClassExempt,
		"GET /readyz":                   middleware.ClassExempt,
	}
	for key, wantClass := range want {
		gotClass, ok := got[key]
		if !ok {
			t.Errorf("InspectRoutes missing expected route %q", key)
			continue
		}
		if gotClass != wantClass {
			t.Errorf("InspectRoutes[%q] = %v, want %v", key, gotClass, wantClass)
		}
	}

	if _, err := router.InspectRoutes(http.NotFoundHandler()); err == nil {
		t.Fatal("expected InspectRoutes error for non-chi handler")
	}
}

func TestRouterNewRejectsNilBoardAndReservedReadyCheck(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.DiscardHandler)
	dummyAuth, dummySessions := newDummyAuthOptions(log)

	if _, err := router.New(router.Options{Auth: dummyAuth, Sessions: dummySessions, Logger: log}); err == nil {
		t.Fatal("router.New with nil Board = nil error, want rejection")
	}

	// A caller-supplied "board" check must not suppress Board.Ready.
	_, err := router.New(router.Options{
		Board:    board.NewService(nil, nil, log),
		Auth:     dummyAuth,
		Sessions: dummySessions,
		Logger:   log,
		ReadyChecks: []router.ReadyCheck{
			{Name: "board", Check: func(context.Context) error { return nil }},
		},
	})
	if err == nil {
		t.Fatal("router.New with reserved board ReadyCheck = nil error, want rejection")
	}
}
