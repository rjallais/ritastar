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

// TestParseThemeByClass pins the theme equivalence classes: the three exact
// canonical values (with surrounding whitespace trimmed) are valid;
// everything else — including case variants and altered internal spacing
// in the two-word auto value — is invalid. See docs/TEST_DESIGN.md.
func TestParseThemeByClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want string
		ok   bool
	}{
		{name: "class=valid-dark", raw: "dark", want: common.ThemeDark, ok: true},
		{name: "class=valid-light", raw: "light", want: common.ThemeLight, ok: true},
		{name: "class=valid-auto-two-word", raw: "light dark", want: common.ThemeAuto, ok: true},
		{name: "class=valid-surrounding-whitespace-trimmed", raw: " dark ", want: common.ThemeDark, ok: true},
		{name: "class=invalid-empty", raw: ""},
		{name: "class=invalid-unknown-value", raw: "sepia"},
		{name: "class=invalid-case-variant", raw: "Dark"},
		{name: "class=invalid-auto-altered-spacing", raw: "light  dark"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := common.ParseTheme(tc.raw)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("ParseTheme(%q) = (%q, %v), want (%q, %v)", tc.raw, got, ok, tc.want, tc.ok)
			}
			// NormalizeThemeOrDefault: valid values pass through, all
			// invalid classes fall back to auto.
			wantDefault := tc.want
			if !tc.ok {
				wantDefault = common.ThemeAuto
			}
			if got := common.NormalizeThemeOrDefault(tc.raw); got != wantDefault {
				t.Fatalf("NormalizeThemeOrDefault(%q) = %q, want %q", tc.raw, got, wantDefault)
			}
		})
	}
}

// TestSafeRedirectPathByClass pins the open-redirect guard classes: only
// same-site absolute paths (optionally with a query) survive; absolute
// URLs, protocol-relative URLs, backslash tricks, and control characters
// all collapse to "/".
func TestSafeRedirectPathByClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "class=valid-relative-path", raw: "/reports", want: "/reports"},
		{name: "class=valid-root", raw: "/", want: "/"},
		{name: "class=valid-path-with-query", raw: "/login?next=%2Freports", want: "/login?next=%2Freports"},
		{name: "class=valid-surrounding-whitespace-trimmed", raw: "  /reports  ", want: "/reports"},
		{name: "class=invalid-empty", raw: "", want: "/"},
		{name: "class=invalid-absolute-url", raw: "https://evil.example/phish", want: "/"},
		{name: "class=invalid-protocol-relative-url", raw: "//evil.example/phish", want: "/"},
		{name: "class=invalid-backslash-after-slash", raw: `/\evil.example`, want: "/"},
		{name: "class=invalid-backslash-only", raw: `\evil.example`, want: "/"},
		{name: "class=invalid-embedded-newline", raw: "/\nevils", want: "/"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := common.SafeRedirectPath(tc.raw); got != tc.want {
				t.Fatalf("SafeRedirectPath(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

// FuzzParseTheme (Phase 2): acceptance must be exactly the canonical
// values — an accepted result equals the trimmed input and is one of
// the three themes; rejection yields "" from ParseTheme and the auto
// fallback from NormalizeThemeOrDefault.
func FuzzParseTheme(f *testing.F) {
	f.Add("dark")
	f.Add("light")
	f.Add("light dark")
	f.Add(" dark ")
	f.Add("")
	f.Add("sepia")
	f.Add("Dark")

	f.Fuzz(func(t *testing.T, raw string) {
		got, ok := common.ParseTheme(raw)
		if ok {
			switch got {
			case common.ThemeDark, common.ThemeLight, common.ThemeAuto:
			default:
				t.Fatalf("ParseTheme(%q) = %q, want a canonical theme", raw, got)
			}
			if got != strings.TrimSpace(raw) {
				t.Fatalf("ParseTheme(%q) = %q, want canonical trimmed form %q", raw, got, strings.TrimSpace(raw))
			}
		} else if got != "" {
			t.Fatalf("ParseTheme(%q) = (%q, false), want empty result on rejection", raw, got)
		}

		wantDefault := got
		if !ok {
			wantDefault = common.ThemeAuto
		}
		if dflt := common.NormalizeThemeOrDefault(raw); dflt != wantDefault {
			t.Fatalf("NormalizeThemeOrDefault(%q) = %q, want %q", raw, dflt, wantDefault)
		}
	})
}

// FuzzSafeRedirectPath (Phase 2): every result must be a same-site
// absolute path — never protocol-relative, never carrying a scheme or
// host, never containing backslash/control characters — and the
// sanitiser must be idempotent (its own output is always acceptable).
func FuzzSafeRedirectPath(f *testing.F) {
	f.Add("/reports")
	f.Add("/login?next=%2Freports")
	f.Add("")
	f.Add("https://evil.example/phish")
	f.Add("//evil.example/phish")
	f.Add("/\\evil.example")
	f.Add("/\n/evil")
	f.Add("/?x= #f")

	f.Fuzz(func(t *testing.T, raw string) {
		got := common.SafeRedirectPath(raw)

		if !strings.HasPrefix(got, "/") || strings.HasPrefix(got, "//") {
			t.Fatalf("SafeRedirectPath(%q) = %q, want a single-slash absolute path", raw, got)
		}
		if strings.ContainsAny(got, "\\\r\n\x00") {
			t.Fatalf("SafeRedirectPath(%q) = %q, want no backslash/control characters", raw, got)
		}
		u, err := url.Parse(got)
		if err != nil {
			t.Fatalf("SafeRedirectPath(%q) = %q, want a parseable URL path: %v", raw, got, err)
		}
		if u.Scheme != "" || u.Host != "" || u.User != nil {
			t.Fatalf("SafeRedirectPath(%q) = %q, want no scheme/host/user", raw, got)
		}
		if again := common.SafeRedirectPath(got); again != got {
			t.Fatalf("SafeRedirectPath not idempotent: SafeRedirectPath(%q) = %q, then %q", raw, got, again)
		}
	})
}
