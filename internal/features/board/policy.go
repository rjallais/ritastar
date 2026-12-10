package board

import (
	"ritastar/internal/db/zz"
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

// CanModifyItem reports whether u may mutate item (currently all authenticated users).
func CanModifyItem(u *auth.User, _ *zz.ItemModel) bool {
	return CanMutate(u)
}
