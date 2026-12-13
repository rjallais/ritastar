package board

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"ritastar/internal/features/auth"

	"github.com/go-chi/chi/v5"
)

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
	h.SetAuthEnabled(true)

	guestReq := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	guestReq.Header.Set("Datastar-Request", "true")
	guestRec := httptest.NewRecorder()
	r.ServeHTTP(guestRec, guestReq)
	if guestRec.Code != http.StatusUnauthorized {
		t.Fatalf("guest POST /board/items = %d, want 401", guestRec.Code)
	}

	memberReq := httptest.NewRequest(http.MethodPost, "/board/replay", nil)
	memberReq = memberReq.WithContext(auth.WithUser(memberReq.Context(), &auth.User{ID: "u1", Role: auth.RoleMember}))
	memberRec := httptest.NewRecorder()
	r.ServeHTTP(memberRec, memberReq)
	if memberRec.Code != http.StatusForbidden {
		t.Fatalf("member POST /board/replay = %d, want 403", memberRec.Code)
	}
}
