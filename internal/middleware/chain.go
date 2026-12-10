package middleware

import "net/http"

// Middleware wraps an http.Handler to add cross-cutting behavior.
type Middleware = func(http.Handler) http.Handler

// Chain applies middlewares from outermost (first argument) to innermost.
func Chain(h http.Handler, middlewares ...Middleware) http.Handler {
	for i := len(middlewares) - 1; i >= 0; i-- {
		if middlewares[i] != nil {
			h = middlewares[i](h)
		}
	}
	return h
}
