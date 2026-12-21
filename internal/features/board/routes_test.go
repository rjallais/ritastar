package board

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"ritastar/internal/features/auth"

	"github.com/go-chi/chi/v5"
)

func TestItemIDParamDecodesExactlyOnce(t *testing.T) {
	t.Parallel()

	r := chi.NewRouter()
	r.Post("/board/items/{id}/toggle", func(w http.ResponseWriter, req *http.Request) {
		id, err := itemIDParam(req)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(id))
	})

	cases := []struct {
		name string
		path string
		want string
	}{
		{name: "literal", path: "/board/items/A/toggle", want: "A"},
		{name: "escaped once", path: "/board/items/%41/toggle", want: "A"},
		{name: "escaped percent stays encoded", path: "/board/items/%2541/toggle", want: "%41"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, nil)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || rec.Body.String() != tc.want {
				t.Fatalf("POST %s = %d %q, want 200 %q", tc.path, rec.Code, rec.Body.String(), tc.want)
			}
		})
	}
}

func TestRegisterRoutesRejectsCrossOriginPosts(t *testing.T) {
	t.Parallel()

	r := chi.NewRouter()
	h := &Handlers{}
	RegisterRoutes(r, h)
	h.SetAuthEnabled(true)

	cases := []struct {
		name   string
		path   string
		origin string
		want   int
	}{
		{name: "cross-origin rejected", path: "/board/items", origin: "https://evil.example", want: http.StatusForbidden},
		{name: "same-origin reaches auth guard", path: "/board/items", origin: "http://example.com", want: http.StatusUnauthorized},
		{name: "no origin reaches auth guard", path: "/board/items", origin: "", want: http.StatusUnauthorized},
		{name: "replay cross-origin rejected", path: "/board/replay", origin: "https://evil.example", want: http.StatusForbidden},
		{name: "replay same-origin reaches auth guard", path: "/board/replay", origin: "http://example.com", want: http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, nil)
			req.Header.Set("Datastar-Request", "true")
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("POST %s Origin=%q = %d, want %d", tc.path, tc.origin, rec.Code, tc.want)
			}
		})
	}
}

func TestRegisterRoutesTrustedOriginReachesAuthGuard(t *testing.T) {
	t.Parallel()

	r := chi.NewRouter()
	h := &Handlers{}
	RegisterRoutes(r, h, RouteOptions{TrustedOrigins: []string{"https://app.example"}})
	h.SetAuthEnabled(true)

	// Trusted public origin differing from r.Host passes origin protection
	// (reaches the auth guard); untrusted origins are still rejected.
	for origin, want := range map[string]int{
		"https://app.example":  http.StatusUnauthorized,
		"https://evil.example": http.StatusForbidden,
	} {
		req := httptest.NewRequest(http.MethodPost, "/board/items", nil)
		req.Header.Set("Datastar-Request", "true")
		req.Header.Set("Origin", origin)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("POST /board/items Origin=%q = %d, want %d", origin, rec.Code, want)
		}
	}
}

func TestRegisterRoutesPanicsOnMultipleOptions(t *testing.T) {
	t.Parallel()

	defer func() {
		rec := recover()
		if rec == nil {
			t.Fatal("expected RegisterRoutes with two RouteOptions to panic, but it returned normally")
		}
		if msg, ok := rec.(string); !ok || !strings.Contains(msg, "at most one RouteOptions") {
			t.Fatalf("panic = %v, want message containing %q", rec, "at most one RouteOptions")
		}
	}()

	RegisterRoutes(chi.NewRouter(), &Handlers{}, RouteOptions{}, RouteOptions{})
}

func TestRegisterRoutesPanicsOnNilHandlers(t *testing.T) {
	t.Parallel()

	defer func() {
		rec := recover()
		if rec == nil {
			t.Fatal("expected RegisterRoutes(nil) to panic, but it returned normally")
		}
		if msg, ok := rec.(string); !ok || !strings.Contains(msg, "non-nil Handlers") {
			t.Fatalf("panic = %v, want message containing %q", rec, "non-nil Handlers")
		}
	}()

	RegisterRoutes(chi.NewRouter(), nil)
}

func TestRegisterRoutesEnforcesAuthEnabledAfterMount(t *testing.T) {
	t.Parallel()

	r := chi.NewRouter()
	h := &Handlers{}
	RegisterRoutes(r, h)

	newGuestReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/board/items", strings.NewReader("unsupported"))
		req.Header.Set("Datastar-Request", "true")
		req.Header.Set("Content-Type", "text/plain")
		return req
	}
	newMemberReq := func() *http.Request {
		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		req := httptest.NewRequest(http.MethodPost, "/board/replay", nil).WithContext(cctx)
		return req.WithContext(auth.WithUser(req.Context(), &auth.User{ID: "u1", Role: auth.RoleMember}))
	}

	// Before enabling auth, both requests pass the auth middleware and reach
	// their handlers (returning early before touching the nil service).
	guestBefore := httptest.NewRecorder()
	r.ServeHTTP(guestBefore, newGuestReq())
	if guestBefore.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("guest POST /board/items before auth flip = %d, want 415", guestBefore.Code)
	}
	memberBefore := httptest.NewRecorder()
	r.ServeHTTP(memberBefore, newMemberReq())
	if memberBefore.Code != http.StatusRequestTimeout {
		t.Fatalf("member POST /board/replay before auth flip = %d, want 408", memberBefore.Code)
	}

	h.SetAuthEnabled(true)

	guestRec := httptest.NewRecorder()
	r.ServeHTTP(guestRec, newGuestReq())
	if guestRec.Code != http.StatusUnauthorized {
		t.Fatalf("guest POST /board/items = %d, want 401", guestRec.Code)
	}

	memberRec := httptest.NewRecorder()
	r.ServeHTTP(memberRec, newMemberReq())
	if memberRec.Code != http.StatusForbidden {
		t.Fatalf("member POST /board/replay = %d, want 403", memberRec.Code)
	}
}
