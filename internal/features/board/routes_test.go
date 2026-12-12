package board

import (
	"strings"
	"testing"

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
