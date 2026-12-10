package board_test

import (
	"testing"

	"ritastar/internal/db/zz"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
)

func TestBoardPolicies(t *testing.T) {
	t.Parallel()

	member := &auth.User{ID: "u-1", Email: "m@example.com", DisplayName: "Member", Role: auth.RoleMember}
	admin := &auth.User{ID: "u-2", Email: "a@example.com", DisplayName: "Admin", Role: auth.RoleAdmin}
	item := &zz.ItemModel{Id: "item-1", Title: "Test"}

	if board.CanMutate(nil) || board.CanReplay(nil) || board.CanModifyItem(nil, item) {
		t.Fatal("guest user should not pass board mutation or replay policies")
	}
	if !board.CanMutate(member) || !board.CanModifyItem(member, item) || board.CanReplay(member) {
		t.Fatal("member should mutate items but not replay")
	}
	if !board.CanMutate(admin) || !board.CanModifyItem(admin, item) || !board.CanReplay(admin) {
		t.Fatal("admin should pass all board policies")
	}
}
