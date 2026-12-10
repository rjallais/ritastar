package middleware

import "net/http"

// DefaultMaxBodyBytes bounds incoming request payloads to protect handlers from oversized bodies.
const DefaultMaxBodyBytes int64 = 64 << 10 // 64 KiB

// MaxBodyBytes wraps incoming request bodies with http.MaxBytesReader when maxBytes > 0.
func MaxBodyBytes(maxBytes int64) Middleware {
	return func(next http.Handler) http.Handler {
		if maxBytes <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil && r.Body != http.NoBody {
				r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			}
			next.ServeHTTP(w, r)
		})
	}
}
