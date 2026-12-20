package board

import (
	"ritastar/internal/features/auth"
)

// CanMutate reports whether u may create, toggle, rename, or delete board items.
func CanMutate(u *auth.User) bool {
	return auth.IsAuthenticated(u)
}

// CanReplay reports whether u may rebuild the SQLite board read model from JetStream.
func CanReplay(u *auth.User) bool {
	return auth.IsAdmin(u)
}
