package common_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"ritastar/internal/features/common"
	"ritastar/internal/middleware"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
)

func TestSessionThemeRoutes(t *testing.T) {
	sessions := scs.New()
	sessions.Cookie.Name = "ritastar_session"

	r := chi.NewRouter()
	r.Use(sessions.LoadAndSave)
	r.Use(middleware.SessionCommitBeforeFlush())
	common.RegisterThemeRoutes(r, sessions, nil)
	r.Get("/theme", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(common.ThemeFromSession(r.Context(), sessions)))
	})

	// 1. Datastar form POST on a fresh session commits Set-Cookie before SSE flushes.
	form := url.Values{"theme": {"dark"}}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/preferences/theme", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Datastar-Request", "true")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("POST /preferences/theme status = %d, want 200 (body: %q)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatalf("expected session Set-Cookie header before SSE flush")
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"_theme":"dark"`) {
		t.Fatalf("expected _theme signal patch in SSE body, got %q", body)
	}
	if !strings.Contains(body, `id="theme-switcher"`) || !strings.Contains(body, `value="dark" class="ui-button theme-btn" aria-pressed="true"`) {
		t.Fatalf("expected updated ThemeSwitcher element patch in SSE body, got %q", body)
	}

	// 2. Subsequent request carrying session cookie reads persisted dark theme.
	getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/theme", nil)
	for _, c := range cookies {
		getReq.AddCookie(c)
	}
	getRec := httptest.NewRecorder()
	r.ServeHTTP(getRec, getReq)
	if got := getRec.Body.String(); got != common.ThemeDark {
		t.Fatalf("persisted theme = %q, want %q", got, common.ThemeDark)
	}

	// 3. Non-JS fallback POST redirects cleanly and blocks external Referer hosts.
	fallbackForm := url.Values{"theme": {"light dark"}}
	fbReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/preferences/theme", strings.NewReader(fallbackForm.Encode()))
	fbReq.Host = "example.com"
	fbReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	fbReq.Header.Set("Referer", "https://evil.example/phish")
	for _, c := range cookies {
		fbReq.AddCookie(c)
	}
	fbRec := httptest.NewRecorder()
	r.ServeHTTP(fbRec, fbReq)
	if fbRec.Code != http.StatusSeeOther || fbRec.Header().Get("Location") != "/" {
		t.Fatalf("fallback redirect = %d (%q), want 303 to /", fbRec.Code, fbRec.Header().Get("Location"))
	}

	getReq2 := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/theme", nil)
	for _, c := range cookies {
		getReq2.AddCookie(c)
	}
	getRec2 := httptest.NewRecorder()
	r.ServeHTTP(getRec2, getReq2)
	if got := getRec2.Body.String(); got != common.ThemeAuto {
		t.Fatalf("reset theme = %q, want %q", got, common.ThemeAuto)
	}

	// 4. Reject unknown themes.
	badForm := url.Values{"theme": {"sepia"}}
	badReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/preferences/theme", strings.NewReader(badForm.Encode()))
	badReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	badRec := httptest.NewRecorder()
	r.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid theme status = %d, want 400", badRec.Code)
	}
}
