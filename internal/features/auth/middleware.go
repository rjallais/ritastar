package auth

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/alexedwards/scs/v2"
)

// SessionUserIDKey stores the authenticated user's ID in the SCS HTTP session.
const SessionUserIDKey = "auth_user_id"

type userContextKey struct{}

// WithUser returns a copy of ctx carrying the authenticated principal user.
func WithUser(ctx context.Context, user *User) context.Context {
	if user == nil {
		return ctx
	}
	return context.WithValue(ctx, userContextKey{}, user)
}

// UserFromContext extracts the authenticated principal from ctx, or returns nil for guests.
func UserFromContext(ctx context.Context) *User {
	if ctx == nil {
		return nil
	}
	user, _ := ctx.Value(userContextKey{}).(*User)
	return user
}

// Middleware loads the authenticated user from the SCS session into request context when present.
func Middleware(svc *Service, sessions *scs.SessionManager, log *slog.Logger) func(http.Handler) http.Handler {
	logger := cmp.Or(log, slog.Default())
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if svc == nil || sessions == nil {
				next.ServeHTTP(w, r)
				return
			}

			ctx := r.Context()
			userID := strings.TrimSpace(sessions.GetString(ctx, SessionUserIDKey))
			if userID == "" {
				next.ServeHTTP(w, r)
				return
			}

			user, err := svc.GetByID(ctx, userID)
			if err != nil {
				if errors.Is(err, ErrUserNotFound) {
					sessions.Remove(ctx, SessionUserIDKey)
					next.ServeHTTP(w, r)
					return
				}
				logger.WarnContext(ctx, "load authenticated session user",
					slog.String("user_id", userID),
					slog.Any("error", err),
				)
				http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
				return
			}

			next.ServeHTTP(w, r.WithContext(WithUser(ctx, user)))
		})
	}
}

// RequireAuth blocks unauthenticated callers with 303 See Other (/login) for HTML navigations
// or 401 Unauthorized for non-HTML / Datastar / mutation requests.
func RequireAuth(next http.Handler) http.Handler {
	return RequirePolicy(IsAuthenticated)(next)
}

// RequireRole blocks unauthenticated callers and enforces that the signed-in user holds role.
func RequireRole(role Role) func(http.Handler) http.Handler {
	return RequirePolicy(HasRole(role))
}

func respondUnauthenticated(w http.ResponseWriter, r *http.Request) {
	wantsHTML := (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
		r.Header.Get("Datastar-Request") != "true" &&
		acceptsHTML(r.Header.Values("Accept"))

	if wantsHTML {
		nextTarget := SafePostAuthRedirect(r.URL.RequestURI())
		dest := "/login"
		if nextTarget != "/" {
			dest += "?next=" + url.QueryEscape(nextTarget)
		}
		http.Redirect(w, r, dest, http.StatusSeeOther)
		return
	}

	http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
}

func acceptsHTML(values []string) bool {
	for _, raw := range values {
		for _, part := range splitUnquotedCommas(raw) {
			media, params, err := mime.ParseMediaType(strings.TrimSpace(part))
			if err != nil || !strings.EqualFold(media, "text/html") {
				continue
			}
			if qRaw, ok := params["q"]; ok {
				if q, err := strconv.ParseFloat(strings.TrimSpace(qRaw), 64); err == nil && q <= 0 {
					continue
				}
			}
			return true
		}
	}
	return false
}

func splitUnquotedCommas(s string) []string {
	var parts []string
	start := 0
	inQuote := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inQuote {
			if c == '\\' {
				escaped = true
			} else if c == '"' {
				inQuote = false
			}
			continue
		}
		if c == '"' {
			inQuote = true
		} else if c == ',' {
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}
