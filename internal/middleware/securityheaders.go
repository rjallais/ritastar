package middleware

import "net/http"

// baseCSP is tuned as tightly as Datastar allows:
//
//   - script-src requires 'self', 'unsafe-inline', and 'unsafe-eval' because
//     Datastar compiles data-* attribute expressions at runtime ('unsafe-eval')
//     and executes patched/inline scripts consistently across Chrome and Firefox
//     ('unsafe-inline').
//   - style-src requires 'unsafe-inline' for Datastar data-style updates and
//     inline style attributes.
//
// The real XSS defense is templ contextual escaping and strict domain input
// validation; this policy still blocks external scripts/connections, <base>
// hijacking, plugin objects, external form targets, and clickjacking.
const baseCSP = "default-src 'self'; " +
	"script-src 'self' 'unsafe-inline' 'unsafe-eval'; " +
	"style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; " +
	"font-src 'self'; " +
	"connect-src 'self'; " +
	"object-src 'none'; " +
	"base-uri 'none'; " +
	"form-action 'self'; " +
	"frame-ancestors 'none'"

// SecurityHeaders applies baseline security headers and defaults Cache-Control to no-store
// unless a downstream handler sets an explicit caching policy (e.g. immutable hashed assets).
func SecurityHeaders() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("X-Frame-Options", "DENY")
			h.Set("Referrer-Policy", "strict-origin-when-cross-origin")
			h.Set("Cross-Origin-Opener-Policy", "same-origin")
			h.Set("Cross-Origin-Resource-Policy", "same-origin")
			h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
			h.Set("Content-Security-Policy", baseCSP)

			if h.Get("Cache-Control") == "" {
				h.Set("Cache-Control", "no-store")
			}

			next.ServeHTTP(w, r)
		})
	}
}
