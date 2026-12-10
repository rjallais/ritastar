package auth

import "github.com/go-chi/chi/v5"

// RegisterRoutes mounts login, registration, and logout routes on r.
func RegisterRoutes(r chi.Router, h *Handlers) {
	r.Get("/login", h.LoginPage)
	r.Post("/login", h.LoginSubmit)
	r.Get("/register", h.RegisterPage)
	r.Post("/register", h.RegisterSubmit)
	r.Post("/logout", h.Logout)
}
