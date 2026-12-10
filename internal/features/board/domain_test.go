package board

import (
	"errors"
	"strings"
	"testing"

	"github.com/synadia-labs/rita"
)

func TestItemAggregateLifecycle(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	agg := &ItemAggregate{ID: "item-1"}

	if _, err := agg.Decide(ctx, &rita.Command{
		Data: &CmdCreateItem{Title: "   ", Actor: "alice"},
	}); !errors.Is(err, ErrTitleEmpty) {
		t.Fatalf("expected ErrTitleEmpty, got %v", err)
	}

	tooLong := strings.Repeat("a", MaxTitleRunes+1)
	if _, err := agg.Decide(ctx, &rita.Command{
		Data: &CmdCreateItem{Title: tooLong, Actor: "alice"},
	}); !errors.Is(err, ErrTitleTooLong) {
		t.Fatalf("expected ErrTitleTooLong, got %v", err)
	}

	if _, err := agg.Decide(ctx, &rita.Command{
		Data: &CmdToggleItem{Actor: "alice"},
	}); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("expected ErrItemNotFound before creation, got %v", err)
	}

	evts, err := agg.Decide(ctx, &rita.Command{
		ID:   "cmd-1",
		Data: &CmdCreateItem{Title: "  Build ritastar  ", Actor: "alice"},
	})
	if err != nil {
		t.Fatalf("CmdCreateItem unexpected error: %v", err)
	}
	if len(evts) != 1 {
		t.Fatalf("expected 1 event, got %d", len(evts))
	}
	if evts[0].ID != "cmd-1" {
		t.Fatalf("unexpected event ID %q, want %q", evts[0].ID, "cmd-1")
	}
	if evts[0].Entity != "item.item-1" {
		t.Fatalf("unexpected entity %q", evts[0].Entity)
	}
	if evts[0].Meta["actor"] != "alice" || evts[0].Meta["correlation_id"] != "cmd-1" || evts[0].Meta["schema_version"] != EventSchemaVersion {
		t.Fatalf("unexpected event metadata: %#v", evts[0].Meta)
	}

	for _, e := range evts {
		if err := agg.Evolve(ctx, e); err != nil {
			t.Fatalf("Evolve create: %v", err)
		}
	}
	if !agg.Exists || agg.Title != "Build ritastar" || agg.Completed {
		t.Fatalf("unexpected state after create: %+v", agg)
	}

	if _, err := agg.Decide(ctx, &rita.Command{
		Data: &CmdCreateItem{Title: "Duplicate", Actor: "bob"},
	}); !errors.Is(err, ErrItemAlreadyExists) {
		t.Fatalf("expected ErrItemAlreadyExists, got %v", err)
	}

	toggleEvts, err := agg.Decide(ctx, &rita.Command{Data: &CmdToggleItem{Actor: "bob"}})
	if err != nil {
		t.Fatalf("CmdToggleItem: %v", err)
	}
	_ = agg.Evolve(ctx, toggleEvts[0])
	if !agg.Completed {
		t.Fatalf("expected item to be completed after toggle")
	}

	renameEvts, err := agg.Decide(ctx, &rita.Command{Data: &CmdRenameItem{Title: "Build ritastar", Actor: "bob"}})
	if err != nil || len(renameEvts) != 0 {
		t.Fatalf("expected no-op rename for identical title, got %d events err=%v", len(renameEvts), err)
	}

	delEvts, err := agg.Decide(ctx, &rita.Command{Data: &CmdDeleteItem{Actor: "alice"}})
	if err != nil {
		t.Fatalf("CmdDeleteItem: %v", err)
	}
	_ = agg.Evolve(ctx, delEvts[0])
	if !agg.Deleted {
		t.Fatalf("expected item to be deleted")
	}

	if _, err := agg.Decide(ctx, &rita.Command{Data: &CmdToggleItem{Actor: "alice"}}); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("expected ErrItemNotFound after deletion, got %v", err)
	}
}

func TestIsValidItemID(t *testing.T) {
	t.Parallel()

	for _, invalid := range []string{"", "a.b", "a*b", "a>b", "a b", "bad\nid"} {
		if IsValidItemID(invalid) {
			t.Fatalf("expected %q to be invalid item ID", invalid)
		}
	}
	if !IsValidItemID("550e8400-e29b-41d4-a716-446655440000") {
		t.Fatalf("expected UUID item ID to be valid")
	}
}
