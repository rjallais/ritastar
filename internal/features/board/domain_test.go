package board

import (
	"errors"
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
