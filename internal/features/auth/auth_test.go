package auth_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"ritastar/internal/db"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/common"
	"ritastar/internal/middleware"
	"ritastar/pkg/logger"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

func openTestAuthStore(t *testing.T) (*db.Store, *auth.Service, *scs.SessionManager) {
	t.Helper()
	ctx := t.Context()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "auth.sqlite"), false)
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

	svc := auth.NewService(store, log, auth.WithHashParams(auth.TestHashParams()))
	return store, svc, sessions
}

func TestPasswordHashAndVerify(t *testing.T) {
	t.Parallel()

	encoded, err := auth.HashPassword("correct horse battery staple", auth.TestHashParams())
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	if !strings.HasPrefix(encoded, "$argon2id$v=19$") {
		t.Fatalf("unexpected PHC prefix: %q", encoded)
	}
	if !auth.VerifyPassword("correct horse battery staple", encoded) {
		t.Fatal("VerifyPassword returned false for matching password")
	}
	if auth.VerifyPassword("wrong password", encoded) {
		t.Fatal("VerifyPassword returned true for wrong password")
	}

	malformed := []string{
		"",
		"not-a-hash",
		"$argon2i$v=19$m=1024,t=1,p=1$aaaaaaaaaaaaaaaaAAAAAA$bbbbbbbbbbbbbbbbbbbbbb",
		"$argon2id$v=18$m=1024,t=1,p=1$aaaaaaaaaaaaaaaaAAAAAA$bbbbbbbbbbbbbbbbbbbbbb",
		"$argon2id$v=19$m=99999999,t=1,p=1$aaaaaaaaaaaaaaaaAAAAAA$bbbbbbbbbbbbbbbbbbbbbb",
		"$argon2id$v=19$m=1024,t=99,p=1$aaaaaaaaaaaaaaaaAAAAAA$bbbbbbbbbbbbbbbbbbbbbb",
		"$argon2id$v=19$m=1024,t=1,p=1$short$bbbbbbbbbbbbbbbbbbbbbb",
		encoded + "tampered",
	}
	for _, candidate := range malformed {
		if auth.VerifyPassword("correct horse battery staple", candidate) {
			t.Errorf("VerifyPassword unexpectedly accepted malformed hash %q", candidate)
		}
	}

	// HashPassword rejects out-of-range parameters that VerifyPassword would reject.
	invalidParams := []func(*auth.HashParams){
		func(p *auth.HashParams) { p.SaltLength = 65 },
		func(p *auth.HashParams) { p.KeyLength = 129 },
		func(p *auth.HashParams) { p.Memory = 256*1024 + 1 },
		func(p *auth.HashParams) { p.Iterations = 17 },
		func(p *auth.HashParams) { p.Parallelism = 9 },
	}
	for i, mutate := range invalidParams {
		p := auth.TestHashParams()
		mutate(&p)
		if _, err := auth.HashPassword("correct horse battery staple", p); err == nil {
			t.Errorf("invalidParams[%d]: expected HashPassword error for %+v", i, p)
		}
	}
}

func TestServiceRegisterAuthenticateAndEnsureAdmin(t *testing.T) {
	ctx := t.Context()
	_, svc, _ := openTestAuthStore(t)

	// Validation rejections.
	if _, err := svc.Register(ctx, "not-an-email", "Alice", "validpass1"); !errors.Is(err, auth.ErrInvalidEmail) {
		t.Fatalf("bad email error = %v, want ErrInvalidEmail", err)
	}
	if _, err := svc.Register(ctx, "alice@example.com", "   ", "validpass1"); !errors.Is(err, auth.ErrInvalidDisplayName) {
		t.Fatalf("blank name error = %v, want ErrInvalidDisplayName", err)
	}
	if _, err := svc.Register(ctx, "alice@example.com", "Alice", "short"); !errors.Is(err, auth.ErrPasswordTooShort) {
		t.Fatalf("short password error = %v, want ErrPasswordTooShort", err)
	}
	if _, err := svc.Register(ctx, "alice@example.com", "Alice", strings.Repeat("a", auth.MaxPasswordBytes+1)); !errors.Is(err, auth.ErrPasswordTooLong) {
		t.Fatalf("long password error = %v, want ErrPasswordTooLong", err)
	}

	// First user receives admin role; Unicode display names are accepted cleanly.
	alice, err := svc.Register(ctx, " Alice@Example.COM ", "  José Alice  ", "my-passphrase-1")
	if err != nil {
		t.Fatalf("Register first user: %v", err)
	}
	if alice.Role != auth.RoleAdmin || alice.Email != "alice@example.com" || alice.DisplayName != "José Alice" {
		t.Fatalf("unexpected first user: %+v", alice)
	}

	// Duplicate email (case-insensitive) fails cleanly.
	if _, err := svc.Register(ctx, "alice@example.com", "Clone", "another-pass"); !errors.Is(err, auth.ErrEmailTaken) {
		t.Fatalf("duplicate email error = %v, want ErrEmailTaken", err)
	}

	// Second distinct user receives member role.
	bob, err := svc.Register(ctx, "bob@example.com", "Bob", "bob-passphrase")
	if err != nil {
		t.Fatalf("Register second user: %v", err)
	}
	if bob.Role != auth.RoleMember {
		t.Fatalf("second user role = %q, want member", bob.Role)
	}

	// Authentication checks.
	authed, err := svc.Authenticate(ctx, "ALICE@example.com", "my-passphrase-1")
	if err != nil || authed.ID != alice.ID || !authed.IsAdmin() {
		t.Fatalf("Authenticate valid user failed: user=%+v err=%v", authed, err)
	}
	if _, err := svc.Authenticate(ctx, "alice@example.com", "wrong-pass"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("wrong password error = %v, want ErrInvalidCredentials", err)
	}
	if _, err := svc.Authenticate(ctx, "nobody@example.com", "my-passphrase-1"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("missing user error = %v, want ErrInvalidCredentials", err)
	}

	// EnsureAdmin rejects existing non-admin accounts and creates a new admin when missing.
	createdExisting, err := svc.EnsureAdmin(ctx, "bob@example.com", "Bob Admin", "different-pass")
	if !errors.Is(err, auth.ErrAccountNotAdmin) || createdExisting {
		t.Fatalf("EnsureAdmin existing member: created=%v err=%v, want (false, ErrAccountNotAdmin)", createdExisting, err)
	}
	bobCheck, err := svc.Authenticate(ctx, "bob@example.com", "bob-passphrase")
	if err != nil || bobCheck.Role != auth.RoleMember {
		t.Fatalf("EnsureAdmin unexpectedly overwrote existing account: user=%+v err=%v", bobCheck, err)
	}

	createdNew, err := svc.EnsureAdmin(ctx, "ops@example.com", "", "ops-passphrase-1")
	if err != nil || !createdNew {
		t.Fatalf("EnsureAdmin new user: created=%v err=%v", createdNew, err)
	}
	ops, err := svc.Authenticate(ctx, "ops@example.com", "ops-passphrase-1")
	if err != nil || ops.Role != auth.RoleAdmin || ops.DisplayName != "Admin" {
		t.Fatalf("Authenticate bootstrapped admin failed: user=%+v err=%v", ops, err)
	}
}

func TestAuthHTTPFlowAndMiddleware(t *testing.T) {
	ctx := t.Context()
	store, svc, sessions := openTestAuthStore(t)

	r := chi.NewRouter()
	r.Use(sessions.LoadAndSave)
	r.Use(middleware.SessionCommitBeforeFlush())
	r.Use(auth.Middleware(svc, sessions, nil))

	common.RegisterThemeRoutes(r, sessions, nil)
	auth.RegisterRoutes(r, auth.NewHandlers(svc, sessions, nil, false, "testboot"))
	r.With(auth.RequireAuth).Get("/member", func(w http.ResponseWriter, r *http.Request) {
		u := auth.UserFromContext(r.Context())
		_, _ = w.Write([]byte("member:" + u.DisplayName))
	})
	r.With(auth.RequireRole(auth.RoleAdmin)).Get("/admin", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("admin-ok"))
	})
	r.Get("/theme-check", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(common.ThemeFromSession(r.Context(), sessions)))
	})

	// 1. Inspect /login and /register autofill & accessibility markup.
	loginPageRec := httptest.NewRecorder()
	r.ServeHTTP(loginPageRec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/login", nil))
	if loginPageRec.Code != http.StatusOK {
		t.Fatalf("GET /login status = %d", loginPageRec.Code)
	}
	loginHTML := loginPageRec.Body.String()
	for _, needle := range []string{
		`type="email"`,
		`autocomplete="username"`,
		`spellcheck="false"`,
		`autocomplete="current-password"`,
		`type="button"`,
		`aria-pressed="false"`,
		`required`,
	} {
		if !strings.Contains(loginHTML, needle) {
			t.Errorf("GET /login missing expected markup %q", needle)
		}
	}

	regPageRec := httptest.NewRecorder()
	r.ServeHTTP(regPageRec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/register", nil))
	if regPageRec.Code != http.StatusOK {
		t.Fatalf("GET /register status = %d", regPageRec.Code)
	}
	regHTML := regPageRec.Body.String()
	for _, needle := range []string{
		`autocomplete="name"`,
		`autocomplete="username"`,
		`spellcheck="false"`,
		`autocomplete="new-password"`,
		`minlength="8"`,
		`first account registered on this server automatically receives the`,
	} {
		if !strings.Contains(regHTML, needle) {
			t.Errorf("GET /register missing expected markup %q", needle)
		}
	}
	if strings.Contains(strings.ToLower(regHTML), "confirm password") {
		t.Fatal("GET /register unexpectedly included a confirm-password field")
	}

	// 2. Establish an anonymous dark-theme session before registration to test RenewToken preservation & rotation.
	themeForm := url.Values{"theme": {"dark"}}
	themeReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/preferences/theme", strings.NewReader(themeForm.Encode()))
	themeReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	themeRec := httptest.NewRecorder()
	r.ServeHTTP(themeRec, themeReq)
	if themeRec.Code != http.StatusSeeOther || len(themeRec.Result().Cookies()) == 0 {
		t.Fatalf("failed to seed pre-auth session cookie: status=%d", themeRec.Code)
	}
	preAuthCookie := themeRec.Result().Cookies()[0]

	preThemeReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/theme-check", nil)
	preThemeReq.AddCookie(preAuthCookie)
	preThemeRec := httptest.NewRecorder()
	r.ServeHTTP(preThemeRec, preThemeReq)
	if preThemeRec.Code != http.StatusOK || preThemeRec.Body.String() != common.ThemeDark {
		t.Fatalf("pre-auth theme = %d (%q), want %q", preThemeRec.Code, preThemeRec.Body.String(), common.ThemeDark)
	}

	// 3. Invalid registration returns 422 and never echoes the secret password.
	badSecret := "pw123"
	badRegForm := url.Values{
		"email":        {"bad-email"},
		"display_name": {""},
		"password":     {badSecret},
	}
	badRegReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/register", strings.NewReader(badRegForm.Encode()))
	badRegReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	badRegRec := httptest.NewRecorder()
	r.ServeHTTP(badRegRec, badRegReq)
	if badRegRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid POST /register status = %d, want 422", badRegRec.Code)
	}
	if strings.Contains(badRegRec.Body.String(), badSecret) {
		t.Fatal("POST /register error page echoed submitted password")
	}

	// 4. Open redirect targets are sanitized on POST /register; valid submission rotates session token while keeping theme.
	for _, evilNext := range []string{"https://evil.example/phish", "//evil.example/phish", `/\evil.example`, "/login"} {
		if got := auth.SafePostAuthRedirect(evilNext); got != "/" {
			t.Fatalf("SafePostAuthRedirect(%q) = %q, want /", evilNext, got)
		}
	}

	regForm := url.Values{
		"email":        {"alice@example.com"},
		"display_name": {"Alice"},
		"password":     {"correct-horse-battery"},
		"next":         {"https://evil.example/phish"},
	}
	regReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/register", strings.NewReader(regForm.Encode()))
	regReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	regReq.AddCookie(preAuthCookie)
	regRec := httptest.NewRecorder()
	r.ServeHTTP(regRec, regReq)
	if regRec.Code != http.StatusSeeOther || regRec.Header().Get("Location") != "/" {
		t.Fatalf("POST /register redirect = %d (%q), want 303 to /", regRec.Code, regRec.Header().Get("Location"))
	}
	regCookies := regRec.Result().Cookies()
	if len(regCookies) == 0 || regCookies[0].Value == preAuthCookie.Value {
		t.Fatalf("expected session token rotation on registration (old=%q new=%v)", preAuthCookie.Value, regCookies)
	}
	aliceCookie := regCookies[0]

	// Admin route passes and theme preference survived RenewToken.
	adminReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/admin", nil)
	adminReq.AddCookie(aliceCookie)
	adminRec := httptest.NewRecorder()
	r.ServeHTTP(adminRec, adminReq)
	if adminRec.Code != http.StatusOK || adminRec.Body.String() != "admin-ok" {
		t.Fatalf("admin GET /admin = %d (%q)", adminRec.Code, adminRec.Body.String())
	}

	themeCheckReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/theme-check", nil)
	themeCheckReq.AddCookie(aliceCookie)
	themeCheckRec := httptest.NewRecorder()
	r.ServeHTTP(themeCheckRec, themeCheckReq)
	if themeCheckRec.Code != http.StatusOK || themeCheckRec.Body.String() != common.ThemeDark {
		t.Fatalf("theme after RenewToken = %d (%q), want %q", themeCheckRec.Code, themeCheckRec.Body.String(), common.ThemeDark)
	}

	loginCheckReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/login", nil)
	loginCheckReq.AddCookie(aliceCookie)
	loginCheckRec := httptest.NewRecorder()
	r.ServeHTTP(loginCheckRec, loginCheckReq)
	if loginCheckRec.Code != http.StatusSeeOther || loginCheckRec.Header().Get("Location") != "/" {
		t.Fatalf("signed-in GET /login = %d (%q), want 303 to /", loginCheckRec.Code, loginCheckRec.Header().Get("Location"))
	}

	// Old pre-auth token is invalidated after RenewToken (no longer loads saved theme either).
	staleReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/member", nil)
	staleReq.AddCookie(preAuthCookie)
	staleRec := httptest.NewRecorder()
	r.ServeHTTP(staleRec, staleReq)
	if staleRec.Code != http.StatusUnauthorized {
		t.Fatalf("pre-rotation session cookie status = %d, want 401", staleRec.Code)
	}
	staleThemeReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/theme-check", nil)
	staleThemeReq.AddCookie(preAuthCookie)
	staleThemeRec := httptest.NewRecorder()
	r.ServeHTTP(staleThemeRec, staleThemeReq)
	if staleThemeRec.Code != http.StatusOK || staleThemeRec.Body.String() != common.ThemeAuto {
		t.Fatalf("pre-rotation cookie theme after RenewToken = %d (%q), want %q", staleThemeRec.Code, staleThemeRec.Body.String(), common.ThemeAuto)
	}

	// 5. Logout destroys the session.
	logoutReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/logout", nil)
	logoutReq.AddCookie(aliceCookie)
	logoutRec := httptest.NewRecorder()
	r.ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusSeeOther || logoutRec.Header().Get("Location") != "/" {
		t.Fatalf("POST /logout = %d (%q)", logoutRec.Code, logoutRec.Header().Get("Location"))
	}
	postLogoutReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/member", nil)
	postLogoutReq.AddCookie(aliceCookie)
	postLogoutRec := httptest.NewRecorder()
	r.ServeHTTP(postLogoutRec, postLogoutReq)
	if postLogoutRec.Code != http.StatusUnauthorized {
		t.Fatalf("old session cookie after POST /logout = %d, want 401", postLogoutRec.Code)
	}

	// 6. Wrong login returns 422 without echoing password; valid login preserves safe next path and rotates cookie.
	badLoginSecret := "definitely-wrong-secret"
	badLoginForm := url.Values{"email": {"alice@example.com"}, "password": {badLoginSecret}}
	badLoginReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(badLoginForm.Encode()))
	badLoginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	badLoginRec := httptest.NewRecorder()
	r.ServeHTTP(badLoginRec, badLoginReq)
	if badLoginRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad POST /login status = %d, want 422", badLoginRec.Code)
	}
	if strings.Contains(badLoginRec.Body.String(), badLoginSecret) {
		t.Fatal("POST /login error page echoed submitted password")
	}

	goodLoginForm := url.Values{"email": {"alice@example.com"}, "password": {"correct-horse-battery"}, "next": {"/member?tab=1"}}
	goodLoginReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(goodLoginForm.Encode()))
	goodLoginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	goodLoginRec := httptest.NewRecorder()
	r.ServeHTTP(goodLoginRec, goodLoginReq)
	if goodLoginRec.Code != http.StatusSeeOther || goodLoginRec.Header().Get("Location") != "/member?tab=1" {
		t.Fatalf("POST /login redirect = %d (%q), want 303 to /member?tab=1", goodLoginRec.Code, goodLoginRec.Header().Get("Location"))
	}
	loginCookies := goodLoginRec.Result().Cookies()
	if len(loginCookies) == 0 {
		t.Fatal("POST /login did not issue a session cookie")
	}
	authedMemberReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/member?tab=1", nil)
	authedMemberReq.AddCookie(loginCookies[0])
	authedMemberRec := httptest.NewRecorder()
	r.ServeHTTP(authedMemberRec, authedMemberReq)
	if authedMemberRec.Code != http.StatusOK || authedMemberRec.Body.String() != "member:Alice" {
		t.Fatalf("GET /member?tab=1 with login cookie = %d (%q), want 200 member:Alice", authedMemberRec.Code, authedMemberRec.Body.String())
	}

	// 7. Second user gets member role: /member 200, /admin 403.
	bobRegForm := url.Values{"email": {"bob@example.com"}, "display_name": {"Bob"}, "password": {"bob-passphrase"}}
	bobRegReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/register", strings.NewReader(bobRegForm.Encode()))
	bobRegReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	bobRegRec := httptest.NewRecorder()
	r.ServeHTTP(bobRegRec, bobRegReq)
	if bobRegRec.Code != http.StatusSeeOther {
		t.Fatalf("Bob register status = %d, want 303", bobRegRec.Code)
	}
	bobCookie := bobRegRec.Result().Cookies()[0]

	bobMemberReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/member", nil)
	bobMemberReq.AddCookie(bobCookie)
	bobMemberRec := httptest.NewRecorder()
	r.ServeHTTP(bobMemberRec, bobMemberReq)
	if bobMemberRec.Code != http.StatusOK || bobMemberRec.Body.String() != "member:Bob" {
		t.Fatalf("Bob GET /member = %d (%q)", bobMemberRec.Code, bobMemberRec.Body.String())
	}

	bobAdminReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/admin", nil)
	bobAdminReq.AddCookie(bobCookie)
	bobAdminRec := httptest.NewRecorder()
	r.ServeHTTP(bobAdminRec, bobAdminReq)
	if bobAdminRec.Code != http.StatusForbidden {
		t.Fatalf("Bob GET /admin = %d, want 403", bobAdminRec.Code)
	}

	// 8. HTML navigation redirects unauthenticated user to /login?next=... while Datastar/API gets 401.
	htmlNavReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/admin?view=all", nil)
	htmlNavReq.Header.Set("Accept", "text/html,application/xhtml+xml")
	htmlNavRec := httptest.NewRecorder()
	r.ServeHTTP(htmlNavRec, htmlNavReq)
	if htmlNavRec.Code != http.StatusSeeOther || htmlNavRec.Header().Get("Location") != "/login?next=%2Fadmin%3Fview%3Dall" {
		t.Fatalf("unauthenticated HTML GET /admin = %d (%q)", htmlNavRec.Code, htmlNavRec.Header().Get("Location"))
	}

	dsReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/admin", nil)
	dsReq.Header.Set("Accept", "text/html")
	dsReq.Header.Set("Datastar-Request", "true")
	dsRec := httptest.NewRecorder()
	r.ServeHTTP(dsRec, dsReq)
	if dsRec.Code != http.StatusUnauthorized {
		t.Fatalf("Datastar unauthenticated GET /admin = %d, want 401", dsRec.Code)
	}

	// 9. Deleted user row in SQLite clears stale Auth session cleanly.
	if err := store.WriteTX(ctx, func(tx *sqlite.Conn) error {
		return sqlitex.ExecuteTransient(tx, "DELETE FROM users WHERE email = 'bob@example.com'", nil)
	}); err != nil {
		t.Fatalf("delete bob row: %v", err)
	}
	deletedReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/member", nil)
	deletedReq.AddCookie(bobCookie)
	deletedRec := httptest.NewRecorder()
	r.ServeHTTP(deletedRec, deletedReq)
	if deletedRec.Code != http.StatusUnauthorized {
		t.Fatalf("deleted user GET /member = %d, want 401", deletedRec.Code)
	}
}

func TestServiceConcurrentFirstUserRegistration(t *testing.T) {
	ctx := t.Context()
	_, svc, _ := openTestAuthStore(t)

	const workers = 8
	start := make(chan struct{})
	users := make([]*auth.User, workers)
	errs := make([]error, workers)

	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			users[i], errs[i] = svc.Register(
				ctx,
				fmt.Sprintf("user-%d@example.com", i),
				fmt.Sprintf("User %d", i),
				"shared-valid-passphrase",
			)
		})
	}
	close(start)
	wg.Wait()

	var admins, members int
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("concurrent Register %d failed: %v", i, errs[i])
		}
		switch users[i].Role {
		case auth.RoleAdmin:
			admins++
		case auth.RoleMember:
			members++
		default:
			t.Fatalf("unexpected role for user %d: %q", i, users[i].Role)
		}
	}
	if admins != 1 || members != workers-1 {
		t.Fatalf("concurrent first-user promotion yielded admins=%d members=%d, want 1 admin and %d members", admins, members, workers-1)
	}
}

func TestServiceArgon2ConcurrencyBound(t *testing.T) {
	ctx := t.Context()
	log := logger.New(logger.Options{Level: "error", Output: io.Discard})

	store, err := db.Open(ctx, filepath.Join(t.TempDir(), "auth-bound.sqlite"), false)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ss := db.NewSessionStore(ctx, store, 0, log)
	t.Cleanup(ss.Close)
	sessions := scs.New()
	sessions.Store = ss

	svc := auth.NewService(store, log,
		auth.WithHashParams(auth.TestHashParams()),
		auth.WithMaxConcurrentHashes(1),
		auth.WithHashAcquireTimeout(15*time.Millisecond),
	)

	if _, err := svc.Register(ctx, "alice@example.com", "Alice", "alice-passphrase"); err != nil {
		t.Fatalf("Register Alice: %v", err)
	}

	r := chi.NewRouter()
	r.Use(sessions.LoadAndSave)
	r.Use(auth.Middleware(svc, sessions, nil))
	auth.RegisterRoutes(r, auth.NewHandlers(svc, sessions, nil, false, "testboot"))

	// Hold the single Argon2 worker slot deterministically to verify backpressure on all hashing paths.
	release, err := svc.AcquireHashSlotForTest(ctx)
	if err != nil {
		t.Fatalf("AcquireHashSlotForTest: %v", err)
	}

	if _, err := svc.Register(ctx, "bob@example.com", "Bob", "bob-passphrase"); !errors.Is(err, auth.ErrAuthBusy) {
		release()
		t.Fatalf("Register under full hash semaphore err = %v, want ErrAuthBusy", err)
	}
	if _, err := svc.Authenticate(ctx, "alice@example.com", "alice-passphrase"); !errors.Is(err, auth.ErrAuthBusy) {
		release()
		t.Fatalf("Authenticate existing user under full hash semaphore err = %v, want ErrAuthBusy", err)
	}
	if _, err := svc.Authenticate(ctx, "nobody@example.com", "alice-passphrase"); !errors.Is(err, auth.ErrAuthBusy) {
		release()
		t.Fatalf("Authenticate dummy verify under full hash semaphore err = %v, want ErrAuthBusy", err)
	}
	if _, err := svc.EnsureAdmin(ctx, "ops@example.com", "Ops", "ops-passphrase"); !errors.Is(err, auth.ErrAuthBusy) {
		release()
		t.Fatalf("EnsureAdmin under full hash semaphore err = %v, want ErrAuthBusy", err)
	}

	loginForm := url.Values{"email": {"alice@example.com"}, "password": {"alice-passphrase"}}
	busyLoginReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(loginForm.Encode()))
	busyLoginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	busyLoginRec := httptest.NewRecorder()
	r.ServeHTTP(busyLoginRec, busyLoginReq)
	if busyLoginRec.Code != http.StatusServiceUnavailable || busyLoginRec.Header().Get("Retry-After") == "" {
		release()
		t.Fatalf("POST /login under full hash semaphore = %d Retry-After=%q, want 503 with Retry-After", busyLoginRec.Code, busyLoginRec.Header().Get("Retry-After"))
	}

	regForm := url.Values{"email": {"bob@example.com"}, "display_name": {"Bob"}, "password": {"bob-passphrase"}}
	busyRegReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/register", strings.NewReader(regForm.Encode()))
	busyRegReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	busyRegRec := httptest.NewRecorder()
	r.ServeHTTP(busyRegRec, busyRegReq)
	if busyRegRec.Code != http.StatusServiceUnavailable || busyRegRec.Header().Get("Retry-After") == "" {
		release()
		t.Fatalf("POST /register under full hash semaphore = %d Retry-After=%q, want 503 with Retry-After", busyRegRec.Code, busyRegRec.Header().Get("Retry-After"))
	}

	// Releasing the worker slot unblocks normal authentication immediately.
	release()
	okLoginReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/login", strings.NewReader(loginForm.Encode()))
	okLoginReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	okLoginRec := httptest.NewRecorder()
	r.ServeHTTP(okLoginRec, okLoginReq)
	if okLoginRec.Code != http.StatusSeeOther {
		t.Fatalf("POST /login after slot release = %d, want 303", okLoginRec.Code)
	}
}

type failingDeleteSessionStore struct {
	*db.SessionStore
}

func (failingDeleteSessionStore) Delete(string) error {
	return errors.New("simulated session delete failure")
}

// DeleteCtx must fail too: scs prefers the context-aware delete when the
// store provides it, so overriding only Delete would let the embedded
// SessionStore.DeleteCtx succeed and RenewToken would not fail.
func (failingDeleteSessionStore) DeleteCtx(context.Context, string) error {
	return errors.New("simulated session delete failure")
}

func TestRegisterRenewTokenFailureOffersSignIn(t *testing.T) {
	ctx := t.Context()
	store, svc, _ := openTestAuthStore(t)

	ss := db.NewSessionStore(ctx, store, 0, slog.New(slog.DiscardHandler))
	t.Cleanup(ss.Close)

	sessions := scs.New()
	sessions.Store = failingDeleteSessionStore{SessionStore: ss}
	sessions.Cookie.Name = "ritastar_session"

	r := chi.NewRouter()
	r.Use(sessions.LoadAndSave)
	common.RegisterThemeRoutes(r, sessions, nil)
	auth.RegisterRoutes(r, auth.NewHandlers(svc, sessions, nil, false, "testboot"))

	// Seed a real session cookie so scs.RenewToken invokes Store.Delete and hits our error.
	seedReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/preferences/theme", strings.NewReader("theme=dark"))
	seedReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	seedRec := httptest.NewRecorder()
	r.ServeHTTP(seedRec, seedReq)
	if len(seedRec.Result().Cookies()) == 0 {
		t.Fatal("expected seed session cookie")
	}

	form := url.Values{
		"email":        {"pat@example.com"},
		"display_name": {"Pat"},
		"password":     {"pat-passphrase-1"},
	}
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/register", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(seedRec.Result().Cookies()[0])
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST /register with failing RenewToken status = %d, want 500", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Your account was created") ||
		!strings.Contains(body, `action="/login"`) ||
		!strings.Contains(body, "pat@example.com") {
		t.Fatalf("expected sign-in recovery page with email, got %q", body)
	}
}

// TestRequirePolicyDecisionTable is the decision table for RequirePolicy.
// Rules, in evaluation order: authentication is decided first (guest HTML
// -> 303 /login, guest otherwise -> 401), then authorisation (nil policy or
// predicate false -> 403, predicate true -> next handler). See
// docs/TEST_DESIGN.md.
func TestRequirePolicyDecisionTable(t *testing.T) {
	t.Parallel()

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	domainPolicy := func(u *auth.User) bool { return strings.HasSuffix(u.Email, "@corp.example") }

	member := func(email string) *auth.User { return &auth.User{Email: email, Role: auth.RoleMember} }

	tests := []struct {
		name         string
		user         *auth.User // nil = guest (no authenticated user in context)
		nilPolicy    bool
		accept       string
		wantStatus   int
		wantLocation string // asserted only when non-empty (303 rows)
	}{
		{name: "rule=guest-html-redirects-to-login", accept: "text/html", wantStatus: http.StatusSeeOther, wantLocation: "/login?next=%2Freports"},
		{name: "rule=guest-api-is-401", accept: "application/json", wantStatus: http.StatusUnauthorized},
		{name: "rule=guest-nil-policy-authentication-first", nilPolicy: true, accept: "text/html", wantStatus: http.StatusSeeOther, wantLocation: "/login?next=%2Freports"},
		{name: "rule=signed-in-predicate-fail-403", user: member("user@gmail.com"), accept: "text/html", wantStatus: http.StatusForbidden},
		{name: "rule=signed-in-nil-policy-403", user: member("user@gmail.com"), nilPolicy: true, accept: "text/html", wantStatus: http.StatusForbidden},
		{name: "rule=signed-in-predicate-pass-200", user: member("ops@corp.example"), accept: "text/html", wantStatus: http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			if tc.user != nil {
				ctx = auth.WithUser(ctx, tc.user)
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/reports", nil)
			req.Header.Set("Accept", tc.accept)

			handler := auth.RequirePolicy(domainPolicy)(okHandler)
			if tc.nilPolicy {
				handler = auth.RequirePolicy(nil)(okHandler)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("RequirePolicy status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if tc.wantLocation != "" && rec.Header().Get("Location") != tc.wantLocation {
				t.Fatalf("RequirePolicy Location = %q, want %q", rec.Header().Get("Location"), tc.wantLocation)
			}
		})
	}
}

func TestEnsureAdminRejectsExistingMember(t *testing.T) {
	ctx := t.Context()
	_, svc, _ := openTestAuthStore(t)

	adminUser, err := svc.Register(ctx, "admin@example.com", "Admin", "admin-pass-123")
	if err != nil || !adminUser.IsAdmin() {
		t.Fatalf("Register admin: user=%+v err=%v", adminUser, err)
	}
	memberUser, err := svc.Register(ctx, "member@example.com", "Member", "member-pass-123")
	if err != nil || memberUser.IsAdmin() {
		t.Fatalf("Register member: user=%+v err=%v", memberUser, err)
	}

	created, err := svc.EnsureAdmin(ctx, "admin@example.com", "Admin", "other-pass-123")
	if err != nil || created {
		t.Fatalf("EnsureAdmin(existing admin) = (created=%v, err=%v), want (false, nil)", created, err)
	}

	created, err = svc.EnsureAdmin(ctx, "member@example.com", "Member", "other-pass-123")
	if created || !errors.Is(err, auth.ErrAccountNotAdmin) {
		t.Fatalf("EnsureAdmin(existing member) = (created=%v, err=%v), want (false, ErrAccountNotAdmin)", created, err)
	}
	reloadedMember, err := svc.GetByID(ctx, memberUser.ID)
	if err != nil || reloadedMember.Role != auth.RoleMember {
		t.Fatalf("member role changed after EnsureAdmin: user=%+v err=%v", reloadedMember, err)
	}

	created, err = svc.EnsureAdmin(ctx, "ops@example.com", "Ops", "ops-pass-123")
	if err != nil || !created {
		t.Fatalf("EnsureAdmin(new admin) = (created=%v, err=%v), want (true, nil)", created, err)
	}
	created, err = svc.EnsureAdmin(ctx, "ops@example.com", "Ops", "ops-pass-123")
	if err != nil || created {
		t.Fatalf("EnsureAdmin(repeat ops) = (created=%v, err=%v), want (false, nil)", created, err)
	}
}

// TestCredentialValidationBoundariesByClass pins the equivalence classes and
// boundary triples for the exported credential normalisers. Password length
// is a pair of boundaries measured in different units: at least
// MinPasswordRunes runes AND at most MaxPasswordBytes bytes (é = 1 rune,
// 2 bytes, so the two bounds are independently testable). Display-name and
// email bounds are likewise exact: 32 runes / 254 bytes. These helpers were
// previously probed only indirectly through Register; see docs/TEST_DESIGN.md.
func TestCredentialValidationBoundariesByClass(t *testing.T) {
	t.Parallel()

	t.Run("email", func(t *testing.T) {
		tests := []struct {
			name    string
			raw     string
			want    string
			wantErr bool
		}{
			{name: "class=valid-canonical", raw: "alice@example.com", want: "alice@example.com"},
			{name: "class=valid-normalised-trim-and-lowercase", raw: " Alice@Example.COM ", want: "alice@example.com"},
			{name: "class=valid-exact-max-bytes-254", raw: strings.Repeat("a", 242) + "@example.com", want: strings.Repeat("a", 242) + "@example.com"},
			{name: "class=invalid-empty", raw: "", wantErr: true},
			{name: "class=invalid-whitespace-only", raw: "   ", wantErr: true},
			{name: "class=invalid-missing-at-sign", raw: "alice.example.com", wantErr: true},
			{name: "class=invalid-domain-without-dot", raw: "alice@localhost", wantErr: true},
			{name: "class=invalid-domain-leading-dot", raw: "alice@.example.com", wantErr: true},
			{name: "class=invalid-domain-trailing-dot", raw: "alice@example.com.", wantErr: true},
			{name: "class=invalid-display-name-form", raw: "Alice <alice@example.com>", wantErr: true},
			{name: "class=invalid-above-max-bytes-255", raw: strings.Repeat("a", 243) + "@example.com", wantErr: true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got, err := auth.NormalizeEmail(tc.raw)
				if tc.wantErr {
					if !errors.Is(err, auth.ErrInvalidEmail) {
						t.Fatalf("NormalizeEmail(%q) = (%q, %v), want ErrInvalidEmail", tc.raw, got, err)
					}
					return
				}
				if err != nil || got != tc.want {
					t.Fatalf("NormalizeEmail(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
				}
			})
		}
	})

	t.Run("display-name", func(t *testing.T) {
		tests := []struct {
			name    string
			raw     string
			want    string
			wantErr bool
		}{
			{name: "class=valid-single-rune-minimum", raw: "A", want: "A"},
			{name: "class=valid-exact-max-runes-multibyte", raw: strings.Repeat("é", auth.MaxDisplayNameRunes), want: strings.Repeat("é", auth.MaxDisplayNameRunes)},
			{name: "class=valid-trimmed", raw: "  Alice  ", want: "Alice"},
			{name: "class=invalid-blank", raw: "   ", wantErr: true},
			{name: "class=invalid-above-max-runes-multibyte", raw: strings.Repeat("é", auth.MaxDisplayNameRunes+1), wantErr: true},
			{name: "class=invalid-embedded-newline", raw: "Al\nice", wantErr: true},
			{name: "class=invalid-embedded-nul", raw: "Al\x00ice", wantErr: true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got, err := auth.NormalizeDisplayName(tc.raw)
				if tc.wantErr {
					if !errors.Is(err, auth.ErrInvalidDisplayName) {
						t.Fatalf("NormalizeDisplayName(%q) = (%q, %v), want ErrInvalidDisplayName", tc.raw, got, err)
					}
					return
				}
				if err != nil || got != tc.want {
					t.Fatalf("NormalizeDisplayName(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
				}
			})
		}
	})

	t.Run("password", func(t *testing.T) {
		tests := []struct {
			name    string
			raw     string
			wantErr error // nil = valid
		}{
			{name: "class=invalid-empty", raw: "", wantErr: auth.ErrPasswordTooShort},
			{name: "class=invalid-below-min-runes-multibyte-7", raw: strings.Repeat("é", auth.MinPasswordRunes-1), wantErr: auth.ErrPasswordTooShort},
			{name: "class=valid-exact-min-runes-multibyte-8", raw: strings.Repeat("é", auth.MinPasswordRunes)},
			{name: "class=valid-exact-max-bytes-128-multibyte", raw: strings.Repeat("é", auth.MaxPasswordBytes/2)},
			{name: "class=invalid-above-max-bytes-129", raw: strings.Repeat("é", auth.MaxPasswordBytes/2) + "a", wantErr: auth.ErrPasswordTooLong},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				err := auth.ValidatePassword(tc.raw)
				if tc.wantErr == nil {
					if err != nil {
						t.Fatalf("ValidatePassword(%d bytes) = %v, want nil", len(tc.raw), err)
					}
					return
				}
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("ValidatePassword(%d bytes) = %v, want %v", len(tc.raw), err, tc.wantErr)
				}
			})
		}
	})
}
