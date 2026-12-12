package board_test

import (
	"testing"

	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
)

func TestBoardPolicies(t *testing.T) {
	t.Parallel()

	member := &auth.User{ID: "u-1", Email: "m@example.com", DisplayName: "Member", Role: auth.RoleMember}
	admin := &auth.User{ID: "u-2", Email: "a@example.com", DisplayName: "Admin", Role: auth.RoleAdmin}

	if board.CanMutate(nil) || board.CanReplay(nil) {
		t.Fatal("guest user should not pass board mutation or replay policies")
	}
	if !board.CanMutate(member) || board.CanReplay(member) {
		t.Fatal("member should mutate items but not replay")
	}
	if !board.CanMutate(admin) || !board.CanReplay(admin) {
		t.Fatal("admin should pass all board policies")
	}
}
