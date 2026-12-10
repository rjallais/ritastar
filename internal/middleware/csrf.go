package middleware

import (
	"cmp"
	"fmt"
	"log/slog"
	"net/http"
)

// CrossOriginProtection blocks unsafe cross-origin browser requests using stdlib Fetch Metadata
// (Sec-Fetch-Site) and Origin checks, logging denied requests before returning 403 Forbidden.
func CrossOriginProtection(log *slog.Logger, trustedOrigins ...string) (Middleware, error) {
	logger := cmp.Or(log, slog.Default())
	cop := http.NewCrossOriginProtection()
	for _, origin := range trustedOrigins {
		if origin == "" {
			continue
		}
		if err := cop.AddTrustedOrigin(origin); err != nil {
			return nil, fmt.Errorf("add trusted origin %q: %w", origin, err)
		}
	}
	cop.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logger.WarnContext(r.Context(), "cross-origin request rejected",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.String("origin", r.Header.Get("Origin")),
			slog.String("sec_fetch_site", r.Header.Get("Sec-Fetch-Site")),
			slog.String("host", r.Host),
		)
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
	}))

	return func(next http.Handler) http.Handler {
		return cop.Handler(next)
	}, nil
}
