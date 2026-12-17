package board_test

import (
	"testing"

	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
)

// TestBoardPolicies is the role decision table for board mutation/replay:
// one row per user class (guest, signed-in member, admin, signed-in user
// with an unrecognised/empty role). See docs/TEST_DESIGN.md.
func TestBoardPolicies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		user       *auth.User
		wantMutate bool
		wantReplay bool
	}{
		{name: "class=guest-nil-user", user: nil, wantMutate: false, wantReplay: false},
		{name: "class=signed-in-member", user: &auth.User{ID: "u-1", Email: "m@example.com", DisplayName: "Member", Role: auth.RoleMember}, wantMutate: true, wantReplay: false},
		{name: "class=signed-in-admin", user: &auth.User{ID: "u-2", Email: "a@example.com", DisplayName: "Admin", Role: auth.RoleAdmin}, wantMutate: true, wantReplay: true},
		{name: "class=signed-in-empty-role", user: &auth.User{ID: "u-3", Email: "e@example.com", DisplayName: "Empty", Role: ""}, wantMutate: true, wantReplay: false},
		{name: "class=signed-in-unknown-role", user: &auth.User{ID: "u-4", Email: "x@example.com", DisplayName: "Unknown", Role: "superuser"}, wantMutate: true, wantReplay: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := board.CanMutate(tc.user); got != tc.wantMutate {
				t.Fatalf("CanMutate(%v) = %v, want %v", tc.user, got, tc.wantMutate)
			}
			if got := board.CanReplay(tc.user); got != tc.wantReplay {
				t.Fatalf("CanReplay(%v) = %v, want %v", tc.user, got, tc.wantReplay)
			}
		})
	}
}
