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
}

// RegisterRoutes mounts the board page, command endpoints, and live SSE stream on r.
func RegisterRoutes(r chi.Router, h *Handlers, opts ...RouteOptions) {
	var opt RouteOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	if h != nil && h.authEnabled {
		if opt.RequireAuth == nil {
			opt.RequireAuth = auth.RequireAuth
		}
		if opt.RequireAdmin == nil {
			opt.RequireAdmin = auth.RequireRole(auth.RoleAdmin)
		}
	}

	r.Get("/", h.Index)
	r.Route("/board", func(r chi.Router) {
		r.Get("/stream", h.Stream)

		r.Group(func(r chi.Router) {
			if opt.RequireAuth != nil {
				r.Use(opt.RequireAuth)
			}
			r.Post("/items", h.CreateItem)
			r.Post("/items/{id}/toggle", h.ToggleItem)
			r.Post("/items/{id}/rename", h.RenameItem)
			r.Post("/items/{id}/delete", h.DeleteItem)
		})

		r.Group(func(r chi.Router) {
			if opt.RequireAdmin != nil {
				r.Use(opt.RequireAdmin)
			}
			r.Post("/replay", h.Replay)
		})
	})
}
