package board

import (
	"errors"
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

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

// TestIsValidItemIDCharsetBoundariesByClass probes the characters immediately
// adjacent to each allowed range ('0'-'9', 'A'-'Z', 'a'-'z', '-', '_').
// The existing TestIsValidItemID covers separators/controls/non-ASCII; these
// neighbours catch range-comparison slips (e.g. '0' <= c && c < '9').
func TestIsValidItemIDCharsetBoundariesByClass(t *testing.T) {
	t.Parallel()

	for _, valid := range []string{"0", "9", "A", "Z", "a", "z", "-", "_"} {
		if !IsValidItemID(valid) {
			t.Fatalf("class=charset-boundary-valid: expected %q to be valid", valid)
		}
	}
	// '/'=0x2F below '0'; ':'=0x3A above '9'; '@'=0x40 below 'A';
	// '`'=0x60 below 'a'; '{'=0x7B above 'z'; DEL=0x7F above all ranges.
	for _, invalid := range []string{"a/b", "a:b", "a@b", "a`b", "a{b", "a\x7fb"} {
		if IsValidItemID(invalid) {
			t.Fatalf("class=charset-boundary-invalid: expected %q to be invalid", invalid)
		}
	}
}

// TestNormalizeTitleBoundariesByClass pins the title partitions: length is
// bounded in runes (MaxTitleRunes), so the exact-max class must hold for
// multibyte input whose byte length exceeds the limit.
func TestNormalizeTitleBoundariesByClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr error
	}{
		{name: "class=valid-exact-max-runes-ascii", raw: strings.Repeat("a", MaxTitleRunes), want: strings.Repeat("a", MaxTitleRunes)},
		{name: "class=valid-exact-max-runes-multibyte", raw: strings.Repeat("é", MaxTitleRunes), want: strings.Repeat("é", MaxTitleRunes)},
		{name: "class=invalid-above-max-runes", raw: strings.Repeat("a", MaxTitleRunes+1), wantErr: ErrTitleTooLong},
		{name: "class=invalid-above-max-runes-multibyte", raw: strings.Repeat("é", MaxTitleRunes+1), wantErr: ErrTitleTooLong},
		{name: "class=invalid-empty", raw: "", wantErr: ErrTitleEmpty},
		{name: "class=invalid-whitespace-only", raw: "   ", wantErr: ErrTitleEmpty},
		{name: "class=valid-surrounding-whitespace-trimmed", raw: "  Build ritastar  ", want: "Build ritastar"},
		{name: "class=valid-newline-replaced-with-space", raw: "a\nb", want: "a b"},
		{name: "class=valid-invalid-utf8-sanitised", raw: "\xff", want: "\uFFFD"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := NormalizeTitle(tc.raw)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("NormalizeTitle(%q) = (%q, %v), want %v", tc.raw, got, err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("NormalizeTitle(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
			}
		})
	}
}

// TestItemAggregateTitleLengthBoundary adds the exact-maximum side of the
// title boundary at the Decide layer (the lifecycle test covers only +1).
func TestItemAggregateTitleLengthBoundary(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	atMax := &ItemAggregate{ID: "item-1"}
	if _, err := atMax.Decide(ctx, &rita.Command{Data: &CmdCreateItem{Title: strings.Repeat("é", MaxTitleRunes), Actor: "alice"}}); err != nil {
		t.Fatalf("class=valid-exact-max-runes: Decide err = %v, want nil", err)
	}

	aboveMax := &ItemAggregate{ID: "item-1"}
	if _, err := aboveMax.Decide(ctx, &rita.Command{Data: &CmdCreateItem{Title: strings.Repeat("é", MaxTitleRunes+1), Actor: "alice"}}); !errors.Is(err, ErrTitleTooLong) {
		t.Fatalf("class=invalid-above-max-runes: Decide err = %v, want ErrTitleTooLong", err)
	}
}

// TestNormalizeActorByClass covers the actor sanitiser: blank falls back to
// "anonymous", and over-long input is truncated to 32 runes (then re-trimmed).
func TestNormalizeActorByClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "class=empty-falls-back-to-anonymous", raw: "", want: "anonymous"},
		{name: "class=whitespace-falls-back-to-anonymous", raw: "   ", want: "anonymous"},
		{name: "class=valid-trimmed", raw: "  alice  ", want: "alice"},
		{name: "class=valid-exact-32-runes", raw: strings.Repeat("é", 32), want: strings.Repeat("é", 32)},
		{name: "class=truncated-above-32-runes", raw: strings.Repeat("é", 33), want: strings.Repeat("é", 32)},
		{name: "class=truncation-retrims-trailing-space", raw: strings.Repeat("a", 31) + " xyz", want: strings.Repeat("a", 31)},
		{name: "class=embedded-nul-sanitised", raw: "a\x00b", want: "a\uFFFDb"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := NormalizeActor(tc.raw); got != tc.want {
				t.Fatalf("NormalizeActor(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

// TestParseEntityIDByClass covers the "item.<id>" entity partition,
// delegating ID validity to IsValidItemID.
func TestParseEntityIDByClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		entity string
		wantID string
		wantOK bool
	}{
		{name: "class=valid-item-entity", entity: "item.item-1", wantID: "item-1", wantOK: true},
		{name: "class=valid-charset-boundary-id", entity: "item.ABC_123-x", wantID: "ABC_123-x", wantOK: true},
		{name: "class=invalid-empty", entity: "", wantOK: false},
		{name: "class=invalid-missing-prefix", entity: "item-1", wantOK: false},
		{name: "class=invalid-wrong-prefix", entity: "user.item-1", wantOK: false},
		{name: "class=invalid-prefix-only", entity: "item.", wantOK: false},
		{name: "class=invalid-extra-token", entity: "item.a.b", wantOK: false},
		{name: "class=invalid-id-charset", entity: "item.a b", wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := ParseEntityID(tc.entity)
			if got != tc.wantID || ok != tc.wantOK {
				t.Fatalf("ParseEntityID(%q) = (%q, %v), want (%q, %v)", tc.entity, got, ok, tc.wantID, tc.wantOK)
			}
		})
	}
}

// FuzzNormalizeTitle (Phase 2): a successful normalisation must satisfy
// the documented title invariants — trimmed, valid UTF-8, at most
// MaxTitleRunes runes, no NUL/CR/LF surviving — and failure must be one
// of the two documented errors with an empty result.
func FuzzNormalizeTitle(f *testing.F) {
	f.Add("Build ritastar")
	f.Add("")
	f.Add("   ")
	f.Add(strings.Repeat("a", MaxTitleRunes))
	f.Add(strings.Repeat("a", MaxTitleRunes+1))
	f.Add("a\x00b\r\nc")
	f.Add("\xff\xfe")

	f.Fuzz(func(t *testing.T, raw string) {
		got, err := NormalizeTitle(raw)
		got2, err2 := NormalizeTitle(raw)
		if got != got2 || (err == nil) != (err2 == nil) {
			t.Fatalf("NormalizeTitle(%q) nondeterministic: (%q, %v) then (%q, %v)", raw, got, err, got2, err2)
		}
		if err != nil {
			if got != "" {
				t.Fatalf("NormalizeTitle(%q) = (%q, %v), want empty result on error", raw, got, err)
			}
			if !errors.Is(err, ErrTitleEmpty) && !errors.Is(err, ErrTitleTooLong) {
				t.Fatalf("NormalizeTitle(%q) err = %v, want ErrTitleEmpty or ErrTitleTooLong", raw, err)
			}
			return
		}
		if !utf8.ValidString(got) {
			t.Fatalf("NormalizeTitle(%q) = %q, want valid UTF-8", raw, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("NormalizeTitle(%q) = %q, want trimmed output", raw, got)
		}
		if n := utf8.RuneCountInString(got); n == 0 || n > MaxTitleRunes {
			t.Fatalf("NormalizeTitle(%q) = %q (%d runes), want 1..%d runes", raw, got, n, MaxTitleRunes)
		}
		if strings.ContainsAny(got, "\x00\r\n") {
			t.Fatalf("NormalizeTitle(%q) = %q, want NUL/CR/LF sanitised away", raw, got)
		}
	})
}

// FuzzIsValidItemID (Phase 2): validity must match the documented token
// charset exactly. The oracle is an independently written regexp for
// the spec in IsValidItemID's contract, not a second byte loop.
func FuzzIsValidItemID(f *testing.F) {
	f.Add("item-1")
	f.Add("550e8400-e29b-41d4-a716-446655440000")
	f.Add("")
	f.Add("a.b")
	f.Add("café")
	f.Add("\xff\xfe")
	f.Add("constructor")
	f.Add(strings.Repeat("a", 65))

	oracle := regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	f.Fuzz(func(t *testing.T, id string) {
		want := len(id) <= 64 &&
			id != "__proto__" && id != "constructor" && id != "prototype" &&
			oracle.MatchString(id)
		if got := IsValidItemID(id); got != want {
			t.Fatalf("IsValidItemID(%q) = %v, want %v", id, got, want)
		}
	})
}

// FuzzNormalizeActor (Phase 2): the actor fallback must always produce a
// usable display name — non-empty, trimmed, valid UTF-8, at most 32
// runes, with NUL/CR/LF sanitised away.
func FuzzNormalizeActor(f *testing.F) {
	f.Add("alice")
	f.Add("")
	f.Add("   ")
	f.Add(strings.Repeat("é", 40))
	f.Add("a\x00b")

	f.Fuzz(func(t *testing.T, raw string) {
		got := NormalizeActor(raw)
		if got == "" {
			t.Fatalf("NormalizeActor(%q) = empty, want non-empty fallback", raw)
		}
		if !utf8.ValidString(got) {
			t.Fatalf("NormalizeActor(%q) = %q, want valid UTF-8", raw, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("NormalizeActor(%q) = %q, want trimmed output", raw, got)
		}
		if n := utf8.RuneCountInString(got); n > 32 {
			t.Fatalf("NormalizeActor(%q) = %q (%d runes), want at most 32 runes", raw, got, n)
		}
		if strings.ContainsAny(got, "\x00\r\n") {
			t.Fatalf("NormalizeActor(%q) = %q, want NUL/CR/LF sanitised away", raw, got)
		}
		if again := NormalizeActor(raw); again != got {
			t.Fatalf("NormalizeActor(%q) nondeterministic: %q then %q", raw, got, again)
		}
	})
}

type itemLifecycleState string

const (
	itemStateAbsent    itemLifecycleState = "absent"
	itemStateActive    itemLifecycleState = "active"
	itemStateCompleted itemLifecycleState = "completed"
	itemStateDeleted   itemLifecycleState = "deleted"
)

func stateOfItemAggregate(a *ItemAggregate) itemLifecycleState {
	if !a.Exists {
		return itemStateAbsent
	}
	if a.Deleted {
		return itemStateDeleted
	}
	if a.Completed {
		return itemStateCompleted
	}
	return itemStateActive
}

func makeItemAggregateInState(t *testing.T, state itemLifecycleState, deletedFromCompleted bool) *ItemAggregate {
	t.Helper()
	ctx := t.Context()
	agg := &ItemAggregate{ID: "item-1"}
	if state == itemStateAbsent {
		return agg
	}
	evts, err := agg.Decide(ctx, &rita.Command{ID: "setup-create", Data: &CmdCreateItem{Title: "Alpha", Actor: "setup"}})
	if err != nil {
		t.Fatalf("setup create: %v", err)
	}
	if err := agg.Evolve(ctx, evts[0]); err != nil {
		t.Fatalf("setup evolve create: %v", err)
	}
	if state == itemStateCompleted || (state == itemStateDeleted && deletedFromCompleted) {
		evts, err = agg.Decide(ctx, &rita.Command{ID: "setup-toggle", Data: &CmdToggleItem{Completed: new(true), Actor: "setup"}})
		if err != nil {
			t.Fatalf("setup toggle: %v", err)
		}
		if err := agg.Evolve(ctx, evts[0]); err != nil {
			t.Fatalf("setup evolve toggle: %v", err)
		}
	}
	if state == itemStateDeleted {
		evts, err = agg.Decide(ctx, &rita.Command{ID: "setup-delete", Data: &CmdDeleteItem{Actor: "setup"}})
		if err != nil {
			t.Fatalf("setup delete: %v", err)
		}
		if err := agg.Evolve(ctx, evts[0]); err != nil {
			t.Fatalf("setup evolve delete: %v", err)
		}
	}
	return agg
}

func TestItemAggregateStateTransitionTable(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tooLong := strings.Repeat("é", MaxTitleRunes+1)

	type cmdSpec struct {
		name string
		data any
	}
	cmds := []cmdSpec{
		{name: "create-valid", data: &CmdCreateItem{Title: "  New Title  ", Actor: "alice", AccountID: "acct-1"}},
		{name: "create-empty", data: &CmdCreateItem{Title: "   ", Actor: "alice"}},
		{name: "create-too-long", data: &CmdCreateItem{Title: tooLong, Actor: "alice"}},
		{name: "toggle-flip", data: &CmdToggleItem{Actor: "bob"}},
		{name: "toggle-true", data: &CmdToggleItem{Completed: new(true), Actor: "bob"}},
		{name: "toggle-false", data: &CmdToggleItem{Completed: new(false), Actor: "bob"}},
		{name: "rename-new", data: &CmdRenameItem{Title: "  Beta  ", BaseTitle: "Alpha", Actor: "bob"}},
		{name: "rename-same", data: &CmdRenameItem{Title: "  Alpha  ", BaseTitle: "Alpha", Actor: "bob"}},
		{name: "rename-stale-base", data: &CmdRenameItem{Title: "Beta", BaseTitle: "Stale", Actor: "bob"}},
		{name: "rename-same-stale-base", data: &CmdRenameItem{Title: "Alpha", BaseTitle: "Stale", Actor: "bob"}},
		{name: "rename-empty", data: &CmdRenameItem{Title: "   ", BaseTitle: "Alpha", Actor: "bob"}},
		{name: "rename-too-long", data: &CmdRenameItem{Title: tooLong, BaseTitle: "Alpha", Actor: "bob"}},
		{name: "delete", data: &CmdDeleteItem{Actor: "carol"}},
		{name: "unknown", data: struct{}{}},
	}

	type expectation struct {
		wantErr       error
		wantEventType any // nil for no-op or error
		wantState     itemLifecycleState
		wantTitle     string
		wantCompleted bool
		wantExists    bool
		wantDeleted   bool
	}

	absent := expectation{wantState: itemStateAbsent}
	active := expectation{wantState: itemStateActive, wantTitle: "Alpha", wantExists: true}
	completed := expectation{wantState: itemStateCompleted, wantTitle: "Alpha", wantCompleted: true, wantExists: true}
	deleted := expectation{wantState: itemStateDeleted, wantTitle: "Alpha", wantExists: true, wantDeleted: true}
	deletedFromCompleted := expectation{wantState: itemStateDeleted, wantTitle: "Alpha", wantCompleted: true, wantExists: true, wantDeleted: true}

	matrix := func(st itemLifecycleState, deletedFromComp bool, cmd string) expectation {
		base := map[itemLifecycleState]expectation{
			itemStateAbsent:    absent,
			itemStateActive:    active,
			itemStateCompleted: completed,
			itemStateDeleted:   deleted,
		}[st]
		if st == itemStateDeleted && deletedFromComp {
			base = deletedFromCompleted
		}
		if cmd == "unknown" {
			base.wantErr = ErrUnknownCommand
			return base
		}
		switch st {
		case itemStateAbsent:
			switch cmd {
			case "create-valid":
				return expectation{
					wantEventType: &ItemCreated{},
					wantState:     itemStateActive,
					wantTitle:     "New Title",
					wantExists:    true,
				}
			case "create-empty":
				base.wantErr = ErrTitleEmpty
			case "create-too-long":
				base.wantErr = ErrTitleTooLong
			default:
				base.wantErr = ErrItemNotFound
			}
			return base
		case itemStateActive:
			switch cmd {
			case "create-valid", "create-empty", "create-too-long":
				base.wantErr = ErrItemAlreadyExists
			case "toggle-flip", "toggle-true":
				return expectation{
					wantEventType: &ItemToggled{},
					wantState:     itemStateCompleted,
					wantTitle:     "Alpha",
					wantCompleted: true,
					wantExists:    true,
				}
			case "toggle-false":
				return base // idempotent no-op
			case "rename-new":
				return expectation{
					wantEventType: &ItemRenamed{},
					wantState:     itemStateActive,
					wantTitle:     "Beta",
					wantExists:    true,
				}
			case "rename-same":
				return base // idempotent no-op
			case "rename-stale-base", "rename-same-stale-base":
				base.wantErr = ErrStaleTitle
			case "rename-empty":
				base.wantErr = ErrTitleEmpty
			case "rename-too-long":
				base.wantErr = ErrTitleTooLong
			case "delete":
				return expectation{
					wantEventType: &ItemDeleted{},
					wantState:     itemStateDeleted,
					wantTitle:     "Alpha",
					wantExists:    true,
					wantDeleted:   true,
				}
			}
			return base
		case itemStateCompleted:
			switch cmd {
			case "create-valid", "create-empty", "create-too-long":
				base.wantErr = ErrItemAlreadyExists
			case "toggle-flip", "toggle-false":
				return expectation{
					wantEventType: &ItemToggled{},
					wantState:     itemStateActive,
					wantTitle:     "Alpha",
					wantExists:    true,
				}
			case "toggle-true":
				return base // idempotent no-op
			case "rename-new":
				return expectation{
					wantEventType: &ItemRenamed{},
					wantState:     itemStateCompleted,
					wantTitle:     "Beta",
					wantCompleted: true,
					wantExists:    true,
				}
			case "rename-same":
				return base // idempotent no-op
			case "rename-stale-base", "rename-same-stale-base":
				base.wantErr = ErrStaleTitle
			case "rename-empty":
				base.wantErr = ErrTitleEmpty
			case "rename-too-long":
				base.wantErr = ErrTitleTooLong
			case "delete":
				return expectation{
					wantEventType: &ItemDeleted{},
					wantState:     itemStateDeleted,
					wantTitle:     "Alpha",
					wantCompleted: true,
					wantExists:    true,
					wantDeleted:   true,
				}
			}
			return base
		case itemStateDeleted:
			switch cmd {
			case "create-valid", "create-empty", "create-too-long":
				base.wantErr = ErrItemAlreadyExists
			default:
				base.wantErr = ErrItemNotFound
			}
			return base
		}
		t.Fatalf("unhandled state %q cmd %q", st, cmd)
		return expectation{}
	}

	states := []struct {
		label           string
		state           itemLifecycleState
		deletedFromComp bool
	}{
		{label: "absent", state: itemStateAbsent},
		{label: "active", state: itemStateActive},
		{label: "completed", state: itemStateCompleted},
		{label: "deleted", state: itemStateDeleted, deletedFromComp: false},
		{label: "deleted-from-completed", state: itemStateDeleted, deletedFromComp: true},
	}

	for _, st := range states {
		for _, cmd := range cmds {
			name := "state=" + st.label + "/cmd=" + cmd.name
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				agg := makeItemAggregateInState(t, st.state, st.deletedFromComp)
				want := matrix(st.state, st.deletedFromComp, cmd.name)

				evts, err := agg.Decide(ctx, &rita.Command{ID: "cmd-cell", Data: cmd.data})
				if want.wantErr != nil {
					if !errors.Is(err, want.wantErr) {
						t.Fatalf("Decide err = %v, want %v", err, want.wantErr)
					}
					if len(evts) != 0 {
						t.Fatalf("expected 0 events on error, got %d", len(evts))
					}
				} else {
					if err != nil {
						t.Fatalf("Decide unexpected err = %v", err)
					}
					if want.wantEventType == nil {
						if len(evts) != 0 {
							t.Fatalf("expected no-op (0 events), got %d (%T)", len(evts), evts[0].Data)
						}
					} else {
						if len(evts) != 1 {
							t.Fatalf("expected 1 event, got %d", len(evts))
						}
						if evts[0].Entity != EntityID(agg.ID) {
							t.Fatalf("event entity = %q, want %q", evts[0].Entity, EntityID(agg.ID))
						}
						switch want.wantEventType.(type) {
						case *ItemCreated:
							if _, ok := evts[0].Data.(*ItemCreated); !ok {
								t.Fatalf("event data = %T, want *ItemCreated", evts[0].Data)
							}
						case *ItemToggled:
							if _, ok := evts[0].Data.(*ItemToggled); !ok {
								t.Fatalf("event data = %T, want *ItemToggled", evts[0].Data)
							}
						case *ItemRenamed:
							if _, ok := evts[0].Data.(*ItemRenamed); !ok {
								t.Fatalf("event data = %T, want *ItemRenamed", evts[0].Data)
							}
						case *ItemDeleted:
							if _, ok := evts[0].Data.(*ItemDeleted); !ok {
								t.Fatalf("event data = %T, want *ItemDeleted", evts[0].Data)
							}
						}
						if err := agg.Evolve(ctx, evts[0]); err != nil {
							t.Fatalf("Evolve: %v", err)
						}
					}
				}

				if gotState := stateOfItemAggregate(agg); gotState != want.wantState {
					t.Fatalf("post-state = %q, want %q", gotState, want.wantState)
				}
				if agg.Title != want.wantTitle || agg.Completed != want.wantCompleted || agg.Exists != want.wantExists || agg.Deleted != want.wantDeleted {
					t.Fatalf("post-aggregate = {Title:%q Completed:%t Exists:%t Deleted:%t}, want {Title:%q Completed:%t Exists:%t Deleted:%t}",
						agg.Title, agg.Completed, agg.Exists, agg.Deleted,
						want.wantTitle, want.wantCompleted, want.wantExists, want.wantDeleted)
				}
			})
		}
	}

	// Invalid aggregate ID guard rejects every command kind before state checks.
	for _, badID := range []string{"", "bad.id"} {
		for _, cmd := range cmds {
			t.Run("invalid-id="+badID+"/cmd="+cmd.name, func(t *testing.T) {
				t.Parallel()
				agg := &ItemAggregate{ID: badID}
				if evts, err := agg.Decide(ctx, &rita.Command{Data: cmd.data}); !errors.Is(err, ErrInvalidItemID) || len(evts) != 0 {
					t.Fatalf("Decide(id=%q, %s) = (%d events, %v), want (0, ErrInvalidItemID)", badID, cmd.name, len(evts), err)
				}
			})
		}
	}
}

func TestItemAggregateModelSequences(t *testing.T) {
	t.Parallel()

	type model struct {
		exists    bool
		deleted   bool
		completed bool
		title     string
	}

	ctx := t.Context()
	validTitles := []string{"Alpha", "Beta", "  Gamma  ", "Delta", "Epsilon"}
	tooLong := strings.Repeat("é", MaxTitleRunes+1)

	for seed := uint64(1); seed <= 16; seed++ {
		rng := rand.New(rand.NewPCG(seed, seed*31+7))
		agg := &ItemAggregate{ID: "item-model"}
		var ref model

		for step := range 50 {
			var cmd any
			var wantErr error
			var wantEvent bool
			nextRef := ref

			switch rng.IntN(10) {
			case 0: // create valid
				raw := validTitles[rng.IntN(len(validTitles))]
				cmd = &CmdCreateItem{Title: raw, Actor: "alice"}
				if ref.exists {
					wantErr = ErrItemAlreadyExists
				} else {
					title, _ := NormalizeTitle(raw)
					wantEvent = true
					nextRef.exists = true
					nextRef.title = title
					nextRef.completed = false
					nextRef.deleted = false
				}
			case 1: // create invalid
				if rng.IntN(2) == 0 {
					cmd = &CmdCreateItem{Title: "   ", Actor: "alice"}
					if ref.exists {
						wantErr = ErrItemAlreadyExists
					} else {
						wantErr = ErrTitleEmpty
					}
				} else {
					cmd = &CmdCreateItem{Title: tooLong, Actor: "alice"}
					if ref.exists {
						wantErr = ErrItemAlreadyExists
					} else {
						wantErr = ErrTitleTooLong
					}
				}
			case 2: // toggle flip
				cmd = &CmdToggleItem{Actor: "bob"}
				if !ref.exists || ref.deleted {
					wantErr = ErrItemNotFound
				} else {
					wantEvent = true
					nextRef.completed = !ref.completed
				}
			case 3, 4: // toggle desired state
				desired := rng.IntN(2) == 1
				cmd = &CmdToggleItem{Completed: new(desired), Actor: "bob"}
				if !ref.exists || ref.deleted {
					wantErr = ErrItemNotFound
				} else if desired != ref.completed {
					wantEvent = true
					nextRef.completed = desired
				}
			case 5: // rename new/same without stale base
				raw := validTitles[rng.IntN(len(validTitles))]
				cmd = &CmdRenameItem{Title: raw, Actor: "bob"}
				if !ref.exists || ref.deleted {
					wantErr = ErrItemNotFound
				} else {
					title, _ := NormalizeTitle(raw)
					if title != ref.title {
						wantEvent = true
						nextRef.title = title
					}
				}
			case 6: // rename with matching or stale base
				raw := validTitles[rng.IntN(len(validTitles))]
				base := ref.title
				if rng.IntN(2) == 0 {
					base = "Stale-Base"
				}
				cmd = &CmdRenameItem{Title: raw, BaseTitle: base, Actor: "bob"}
				if !ref.exists || ref.deleted {
					wantErr = ErrItemNotFound
				} else if base != "" && base != ref.title {
					wantErr = ErrStaleTitle
				} else {
					title, _ := NormalizeTitle(raw)
					if title != ref.title {
						wantEvent = true
						nextRef.title = title
					}
				}
			case 7: // rename invalid
				if rng.IntN(2) == 0 {
					cmd = &CmdRenameItem{Title: "   ", Actor: "bob"}
					if !ref.exists || ref.deleted {
						wantErr = ErrItemNotFound
					} else {
						wantErr = ErrTitleEmpty
					}
				} else {
					cmd = &CmdRenameItem{Title: tooLong, Actor: "bob"}
					if !ref.exists || ref.deleted {
						wantErr = ErrItemNotFound
					} else {
						wantErr = ErrTitleTooLong
					}
				}
			case 8: // delete
				cmd = &CmdDeleteItem{Actor: "carol"}
				if !ref.exists || ref.deleted {
					wantErr = ErrItemNotFound
				} else {
					wantEvent = true
					nextRef.deleted = true
				}
			case 9: // unknown
				cmd = struct{}{}
				wantErr = ErrUnknownCommand
			}

			evts, err := agg.Decide(ctx, &rita.Command{Data: cmd})
			if wantErr != nil {
				if !errors.Is(err, wantErr) || len(evts) != 0 {
					t.Fatalf("seed=%d step=%d cmd=%T: Decide = (%d events, %v), want (0, %v)", seed, step, cmd, len(evts), err, wantErr)
				}
			} else if err != nil {
				t.Fatalf("seed=%d step=%d cmd=%T: Decide unexpected err = %v", seed, step, cmd, err)
			} else if wantEvent {
				if len(evts) != 1 {
					t.Fatalf("seed=%d step=%d cmd=%T: got %d events, want 1", seed, step, cmd, len(evts))
				}
				if err := agg.Evolve(ctx, evts[0]); err != nil {
					t.Fatalf("seed=%d step=%d Evolve: %v", seed, step, err)
				}
			} else if len(evts) != 0 {
				t.Fatalf("seed=%d step=%d cmd=%T: expected no-op, got %d events", seed, step, cmd, len(evts))
			}

			ref = nextRef
			if agg.Exists != ref.exists || agg.Deleted != ref.deleted || agg.Completed != ref.completed || agg.Title != ref.title {
				t.Fatalf("seed=%d step=%d state mismatch: got %+v, want %+v", seed, step, agg, ref)
			}
		}
	}
}
