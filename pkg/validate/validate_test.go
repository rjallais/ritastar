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
