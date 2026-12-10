package auth

import "net/http"

// Policy decides whether an authenticated user is authorized for an action or route.
type Policy func(*User) bool

// IsAuthenticated permits any signed-in user.
func IsAuthenticated(u *User) bool {
	return u != nil
}

// IsAdmin permits signed-in users holding RoleAdmin.
func IsAdmin(u *User) bool {
	return u != nil && u.IsAdmin()
}

// HasRole returns a Policy permitting signed-in users holding role.
func HasRole(role Role) Policy {
	return func(u *User) bool {
		return u != nil && u.Role == role
	}
}

// CanViewTelemetry permits administrators to inspect /debug/telemetry.
func CanViewTelemetry(u *User) bool {
	return IsAdmin(u)
}

// RequirePolicy enforces authentication (303 /login for HTML, 401 otherwise)
// and authorizes the signed-in user against allow (403 Forbidden when denied or nil).
func RequirePolicy(allow Policy) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user := UserFromContext(r.Context())
			if user == nil {
				respondUnauthenticated(w, r)
				return
			}
			if allow == nil || !allow(user) {
				http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
