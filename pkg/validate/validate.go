package validate

import (
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

// Errors collects per-field validation messages (first error per field wins).
type Errors map[string]string

// Add records msg for field when field does not already have an error and msg is non-empty.
func (e *Errors) Add(field, msg string) {
	if field == "" || msg == "" {
		return
	}
	if *e == nil {
		*e = make(Errors)
	}
	if _, exists := (*e)[field]; !exists {
		(*e)[field] = msg
	}
}

// Check records msg for field when ok is false.
func (e *Errors) Check(ok bool, field, msg string) {
	if !ok {
		e.Add(field, msg)
	}
}

// Required records msg when val is empty after trimming whitespace.
func (e *Errors) Required(field, val, msg string) {
	e.Check(strings.TrimSpace(val) != "", field, msg)
}

// MinRunes records msg when val has fewer than min Unicode runes.
func (e *Errors) MinRunes(field, val string, min int, msg string) {
	e.Check(utf8.RuneCountInString(val) >= min, field, msg)
}

// MaxRunes records msg when val has more than max Unicode runes.
func (e *Errors) MaxRunes(field, val string, max int, msg string) {
	e.Check(utf8.RuneCountInString(val) <= max, field, msg)
}

// MaxBytes records msg when val exceeds max bytes.
func (e *Errors) MaxBytes(field, val string, max int, msg string) {
	e.Check(len(val) <= max, field, msg)
}

// Get returns the validation error for field, or empty string if none.
func (e Errors) Get(field string) string {
	return e[field]
}

// Has reports whether field has a validation error.
func (e Errors) Has(field string) bool {
	return e[field] != ""
}

// Any reports whether at least one validation error was recorded.
func (e Errors) Any() bool {
	return len(e) > 0
}

// First returns the first error matching fields in order, or the lexicographically first error.
func (e Errors) First(fields ...string) string {
	if len(e) == 0 {
		return ""
	}
	for _, f := range fields {
		if msg := e[f]; msg != "" {
			return msg
		}
	}
	keys := slices.Sorted(maps.Keys(e))
	return e[keys[0]]
}

// Err returns nil when no errors are recorded, or e itself as an error.
func (e Errors) Err() error {
	if len(e) == 0 {
		return nil
	}
	return e
}

// Error implements error with a deterministic field-sorted summary.
func (e Errors) Error() string {
	if len(e) == 0 {
		return ""
	}
	keys := slices.Sorted(maps.Keys(e))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+": "+e[k])
	}
	return strings.Join(parts, "; ")
}
