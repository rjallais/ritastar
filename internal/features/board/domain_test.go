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
	if len(toggleEvts) == 0 {
		t.Fatal("expected toggle event")
	}
	if err := agg.Evolve(ctx, toggleEvts[0]); err != nil {
		t.Fatalf("Evolve toggle: %v", err)
	}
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
	if len(delEvts) == 0 {
		t.Fatal("expected delete event")
	}
	if err := agg.Evolve(ctx, delEvts[0]); err != nil {
		t.Fatalf("Evolve delete: %v", err)
	}
	if !agg.Deleted {
		t.Fatalf("expected item to be deleted")
	}

	if _, err := agg.Decide(ctx, &rita.Command{Data: &CmdToggleItem{Actor: "alice"}}); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("expected ErrItemNotFound after deletion, got %v", err)
	}
}

func TestItemAggregateRenameRejectsStaleBaseline(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	agg := &ItemAggregate{ID: "item-1"}
	createEvts, err := agg.Decide(ctx, &rita.Command{Data: &CmdCreateItem{Title: "Alpha", Actor: "alice"}})
	if err != nil {
		t.Fatalf("CmdCreateItem: %v", err)
	}
	if len(createEvts) == 0 {
		t.Fatal("expected create event")
	}
	if err := agg.Evolve(ctx, createEvts[0]); err != nil {
		t.Fatalf("Evolve create: %v", err)
	}

	if _, err := agg.Decide(ctx, &rita.Command{Data: &CmdRenameItem{Title: "Beta", Actor: "bob", BaseTitle: "Other"}}); !errors.Is(err, ErrStaleTitle) {
		t.Fatalf("rename with stale baseline err = %v, want ErrStaleTitle", err)
	}

	renameEvts, err := agg.Decide(ctx, &rita.Command{Data: &CmdRenameItem{Title: "Beta", Actor: "bob", BaseTitle: "Alpha"}})
	if err != nil || len(renameEvts) != 1 {
		t.Fatalf("rename with matching baseline = %d events, err=%v; want 1, nil", len(renameEvts), err)
	}
	if err := agg.Evolve(ctx, renameEvts[0]); err != nil {
		t.Fatalf("Evolve rename: %v", err)
	}

	// Empty baseline (legacy clients) still applies.
	legacyEvts, err := agg.Decide(ctx, &rita.Command{Data: &CmdRenameItem{Title: "Gamma", Actor: "bob"}})
	if err != nil || len(legacyEvts) != 1 {
		t.Fatalf("rename with empty baseline = %d events, err=%v; want 1, nil", len(legacyEvts), err)
	}
	if err := agg.Evolve(ctx, legacyEvts[0]); err != nil {
		t.Fatalf("Evolve legacy rename: %v", err)
	}

	// Stale baseline rejects even when the requested title equals the
	// current title (would otherwise be a no-op success).
	if _, err := agg.Decide(ctx, &rita.Command{Data: &CmdRenameItem{Title: "Gamma", Actor: "bob", BaseTitle: "Alpha"}}); !errors.Is(err, ErrStaleTitle) {
		t.Fatalf("no-op rename with stale baseline err = %v, want ErrStaleTitle", err)
	}
}

func TestIsValidItemID(t *testing.T) {
	t.Parallel()

	for _, invalid := range []string{
		"", "a.b", "a*b", "a>b", "a b", "bad\nid",
		"a/b", `a\b`, "a\x00b", "a\x1fb", "a b", "café", "\xff\xfe",
	} {
		if IsValidItemID(invalid) {
			t.Fatalf("expected %q to be invalid item ID", invalid)
		}
	}
	for _, valid := range []string{"550e8400-e29b-41d4-a716-446655440000", "item-1", "ABC_123-x"} {
		if !IsValidItemID(valid) {
			t.Fatalf("expected %q to be a valid item ID", valid)
		}
	}
}

func TestIsValidItemIDLengthBound(t *testing.T) {
	t.Parallel()

	const uuid36 = "550e8400-e29b-41d4-a716-446655440000"
	if len(uuid36) != 36 {
		t.Fatalf("test setup: uuid literal len = %d, want 36", len(uuid36))
	}
	if !IsValidItemID(uuid36) {
		t.Fatalf("36-byte UUID %q rejected, want valid", uuid36)
	}
	if !IsValidItemID(strings.Repeat("a", maxItemIDLength)) {
		t.Fatalf("id at maxItemIDLength (%d) rejected, want valid", maxItemIDLength)
	}
	if IsValidItemID(strings.Repeat("a", maxItemIDLength+1)) {
		t.Fatalf("id over maxItemIDLength (%d) accepted, want invalid", maxItemIDLength+1)
	}
}

func TestItemAggregateEvolveUsesEntityID(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	agg := &ItemAggregate{}

	// The entity is authoritative: a mismatched payload ID must not
	// re-target the aggregate to a different item.
	ev := &rita.Event{
		Entity: "item.item-1",
		Data:   &ItemCreated{ID: "different-id", Title: "Built", CreatedBy: "alice"},
	}
	if err := agg.Evolve(ctx, ev); err != nil {
		t.Fatalf("Evolve: %v", err)
	}
	if agg.ID != "item-1" {
		t.Fatalf("aggregate ID = %q, want entity-derived %q", agg.ID, "item-1")
	}

	// A created event on a malformed entity cannot be folded safely.
	bad := &rita.Event{
		Entity: "bogus",
		Data:   &ItemCreated{ID: "item-1", Title: "Built", CreatedBy: "alice"},
	}
	if err := agg.Evolve(ctx, bad); !errors.Is(err, rita.ErrUnprocessable) {
		t.Fatalf("Evolve(malformed entity) err = %v, want ErrUnprocessable", err)
	}
}

func TestItemAggregateToggleDesiredState(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	agg := &ItemAggregate{ID: "item-1", Exists: true, Completed: true}
	completed := true
	reopened := false

	// Already in the desired state: idempotent no-op, no event.
	evts, err := agg.Decide(ctx, &rita.Command{Data: &CmdToggleItem{Completed: &completed, Actor: "alice"}})
	if err != nil || len(evts) != 0 {
		t.Fatalf("desired=completed on completed item = %d events, err=%v; want 0, nil", len(evts), err)
	}

	// Desired reopen: exactly one event carrying the absolute state.
	evts, err = agg.Decide(ctx, &rita.Command{Data: &CmdToggleItem{Completed: &reopened, Actor: "alice"}})
	if err != nil || len(evts) != 1 {
		t.Fatalf("desired=reopened = %d events, err=%v; want 1, nil", len(evts), err)
	}
	if tog, ok := evts[0].Data.(*ItemToggled); !ok || tog.Completed {
		t.Fatalf("toggle event = %+v, want Completed=false", evts[0].Data)
	}
	if err := agg.Evolve(ctx, evts[0]); err != nil {
		t.Fatalf("Evolve toggle: %v", err)
	}

	// Nil desired state keeps the legacy flip behaviour.
	evts, err = agg.Decide(ctx, &rita.Command{Data: &CmdToggleItem{Actor: "alice"}})
	if err != nil || len(evts) != 1 {
		t.Fatalf("flip toggle = %d events, err=%v; want 1, nil", len(evts), err)
	}
	if tog, ok := evts[0].Data.(*ItemToggled); !ok || !tog.Completed {
		t.Fatalf("flip event = %+v, want Completed=true", evts[0].Data)
	}
}

func TestNormalizeTitleReplacesEmbeddedNUL(t *testing.T) {
	t.Parallel()

	got, err := NormalizeTitle("A\x00B")
	if err != nil {
		t.Fatalf("NormalizeTitle(A\\x00B): %v", err)
	}
	if got != "A\uFFFDB" {
		t.Fatalf("NormalizeTitle(A\\x00B) = %q, want %q", got, "A\uFFFDB")
	}
	ordinary, err := NormalizeTitle("Ordinary title")
	if err != nil || ordinary != "Ordinary title" {
		t.Fatalf("NormalizeTitle(ordinary) = (%q, %v), want (%q, nil)", ordinary, err, "Ordinary title")
	}
}
