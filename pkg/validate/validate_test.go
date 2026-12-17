package validate_test

import (
	"errors"
	"testing"

	"ritastar/pkg/validate"
)

func TestErrorsNilSafetyAndFirstErrorWins(t *testing.T) {
	t.Parallel()

	var errs validate.Errors
	if errs.Any() || errs.Has("email") || errs.Get("email") != "" || errs.First("email") != "" || errs.Err() != nil || errs.Error() != "" {
		t.Fatalf("nil Errors should be empty, got %+v", errs)
	}

	errs.Add("email", "first error")
	errs.Add("email", "second error")
	if errs.Get("email") != "first error" {
		t.Fatalf("Get(email) = %q, want first error", errs.Get("email"))
	}
	if !errs.Any() || !errs.Has("email") || errs.Err() == nil {
		t.Fatal("expected non-empty Errors state")
	}

	if got, ok := errors.AsType[validate.Errors](errs.Err()); !ok || got.Get("email") != "first error" {
		t.Fatalf("errors.AsType[validate.Errors] failed: ok=%v got=%+v", ok, got)
	}
}

func TestErrorsHelpersAndOrdering(t *testing.T) {
	t.Parallel()

	var errs validate.Errors
	errs.Required("name", "   ", "name required")
	errs.MinRunes("pw", "éé", 3, "too short")
	errs.MaxRunes("bio", "ééé", 2, "too long")
	errs.MaxBytes("raw", "abcd", 3, "too many bytes")

	if !errs.Has("name") || !errs.Has("pw") || !errs.Has("bio") || !errs.Has("raw") {
		t.Fatalf("missing expected helper errors: %+v", errs)
	}
	if got := errs.First("missing", "pw", "name"); got != "too short" {
		t.Fatalf("First(missing, pw, name) = %q, want too short", got)
	}
	if got := errs.First(); got != "too long" {
		t.Fatalf("First() deterministic fallback = %q, want too long (key bio)", got)
	}
	if errs.Error() == "" {
		t.Fatal("Error() returned empty string for non-empty Errors")
	}
}

// TestValidationBoundariesByClass pins the equivalence classes and boundary
// triples for the per-field helpers. Rune-based helpers must count runes,
// not bytes (é is 1 rune but 2 bytes); MaxBytes must count bytes.
func TestValidationBoundariesByClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		field string
		run   func(*validate.Errors)
		want  string // expected Get(field); "" means no error recorded
	}{
		// Required: empty / whitespace-only / present.
		{name: "class=required-empty", field: "f", run: func(e *validate.Errors) { e.Required("f", "", "required") }, want: "required"},
		{name: "class=required-whitespace-only", field: "f", run: func(e *validate.Errors) { e.Required("f", " \t\n", "required") }, want: "required"},
		{name: "class=required-present", field: "f", run: func(e *validate.Errors) { e.Required("f", " x ", "required") }, want: ""},

		// MinRunes boundary triple at min=3 (2 runes in éé is below despite being 4 bytes).
		{name: "class=min-runes-below-multibyte", field: "f", run: func(e *validate.Errors) { e.MinRunes("f", "éé", 3, "too short") }, want: "too short"},
		{name: "class=min-runes-exact", field: "f", run: func(e *validate.Errors) { e.MinRunes("f", "ééé", 3, "too short") }, want: ""},
		{name: "class=min-runes-above", field: "f", run: func(e *validate.Errors) { e.MinRunes("f", "éééé", 3, "too short") }, want: ""},

		// MaxRunes boundary triple at max=2 (éé is exactly 2 runes / 4 bytes).
		{name: "class=max-runes-below", field: "f", run: func(e *validate.Errors) { e.MaxRunes("f", "é", 2, "too long") }, want: ""},
		{name: "class=max-runes-exact-multibyte", field: "f", run: func(e *validate.Errors) { e.MaxRunes("f", "éé", 2, "too long") }, want: ""},
		{name: "class=max-runes-above", field: "f", run: func(e *validate.Errors) { e.MaxRunes("f", "ééé", 2, "too long") }, want: "too long"},

		// MaxBytes boundary triple at max=3 bytes (éx is exactly 3 bytes; éé is 4 bytes).
		{name: "class=max-bytes-below", field: "f", run: func(e *validate.Errors) { e.MaxBytes("f", "é", 3, "too many bytes") }, want: ""},
		{name: "class=max-bytes-exact-multibyte", field: "f", run: func(e *validate.Errors) { e.MaxBytes("f", "éx", 3, "too many bytes") }, want: ""},
		{name: "class=max-bytes-above-multibyte", field: "f", run: func(e *validate.Errors) { e.MaxBytes("f", "éé", 3, "too many bytes") }, want: "too many bytes"},

		// Add/Check guards: empty field or empty message records nothing; Check(true) is a no-op.
		{name: "class=add-empty-field-ignored", field: "", run: func(e *validate.Errors) { e.Add("", "msg") }, want: ""},
		{name: "class=add-empty-message-ignored", field: "f", run: func(e *validate.Errors) { e.Add("f", "") }, want: ""},
		{name: "class=check-true-ignored", field: "f", run: func(e *validate.Errors) { e.Check(true, "f", "msg") }, want: ""},
		{name: "class=check-false-recorded", field: "f", run: func(e *validate.Errors) { e.Check(false, "f", "msg") }, want: "msg"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var errs validate.Errors
			tc.run(&errs)
			if got := errs.Get(tc.field); got != tc.want {
				t.Fatalf("Get(%q) = %q, want %q (errs=%+v)", tc.field, got, tc.want, errs)
			}
			if errs.Any() != (tc.want != "") {
				t.Fatalf("Any() = %v, want %v (errs=%+v)", errs.Any(), tc.want != "", errs)
			}
		})
	}
}
