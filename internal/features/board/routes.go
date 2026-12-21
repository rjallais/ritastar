package board

import (
	"net/http"

	"ritastar/internal/features/auth"

	"github.com/go-chi/chi/v5"
)

// RouteOptions configures optional authentication and authorization middleware for board endpoints.
type RouteOptions struct {
	RequireAuth  func(http.Handler) http.Handler
	RequireAdmin func(http.Handler) http.Handler
	// TrustedOrigins are additional origins allowed to POST to board
	// endpoints, matching the router-level CrossOriginProtection config.
	// Without them, a trusted public origin is still rejected here when
	// it differs from r.Host (e.g. behind a proxy or on a public domain).
	TrustedOrigins []string
}

// RegisterRoutes mounts the board page, command endpoints, and live SSE stream on r.
func RegisterRoutes(r chi.Router, h *Handlers, opts ...RouteOptions) {
	if h == nil {
		// Fail fast at wiring time: registering routes bound to a nil
		// Handlers would otherwise panic on the first request.
		panic("board: RegisterRoutes requires non-nil Handlers")
	}
	if len(opts) > 1 {
		panic("board: RegisterRoutes accepts at most one RouteOptions")
	}
	var opt RouteOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	if h != nil {
		if opt.RequireAuth == nil {
			opt.RequireAuth = func(next http.Handler) http.Handler {
				guarded := auth.RequirePolicy(CanMutate)(next)
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if h.admittedAuthEnabled(r.Context()) {
						guarded.ServeHTTP(w, r)
						return
					}
					next.ServeHTTP(w, r)
				})
			}
		}
		baseRequireAuth := opt.RequireAuth
		opt.RequireAuth = func(next http.Handler) http.Handler {
			guarded := baseRequireAuth(next)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				authEnabled := h.authEnabled.Load()
				r = r.WithContext(withAdmittedAuthMode(r.Context(), authEnabled))
				guarded.ServeHTTP(w, r)
			})
		}
		if opt.RequireAdmin == nil {
			opt.RequireAdmin = func(next http.Handler) http.Handler {
				guarded := auth.RequirePolicy(CanReplay)(next)
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if h.authEnabled.Load() {
						guarded.ServeHTTP(w, r)
						return
					}
					next.ServeHTTP(w, r)
				})
			}
		}
	}

	r.Get("/", h.Index)
	r.Route("/board", func(r chi.Router) {
		r.Get("/stream", h.Stream)

		// Origin protection runs before the role guards on both POST
		// groups, so cross-site browser requests carrying a session
		// cookie cannot reach mutations regardless of mount wiring.
		crossOrigin := http.NewCrossOriginProtection()
		for _, origin := range opt.TrustedOrigins {
			if origin == "" {
				continue // router-level protection ignores empty entries too
			}
			if err := crossOrigin.AddTrustedOrigin(origin); err != nil {
				// Wiring error, like nil Handlers above: fail fast.
				panic("board: invalid trusted origin " + origin + ": " + err.Error())
			}
		}
		r.Group(func(r chi.Router) {
			r.Use(crossOrigin.Handler)
			if opt.RequireAuth != nil {
				r.Use(opt.RequireAuth)
			}
			r.Post("/items", h.CreateItem)
			r.Post("/items/{id}/toggle", h.ToggleItem)
			r.Post("/items/{id}/rename", h.RenameItem)
			r.Post("/items/{id}/delete", h.DeleteItem)
		})

		r.Group(func(r chi.Router) {
			r.Use(crossOrigin.Handler)
			if opt.RequireAdmin != nil {
				r.Use(opt.RequireAdmin)
			}
			r.Post("/replay", h.Replay)
		})
	})
}
