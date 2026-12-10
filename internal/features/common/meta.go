package common

import (
	"cmp"
	"encoding/json/v2"
)

// NavUser carries minimal authenticated principal info for base layout rendering.
type NavUser struct {
	ID          string
	Email       string
	DisplayName string
	Role        string
}

// IsAdmin reports whether u holds the admin role.
func (u *NavUser) IsAdmin() bool {
	return u != nil && u.Role == "admin"
}

// PageMeta describes page-level head metadata for Base layout rendering.
type PageMeta struct {
	Title       string
	Description string
	Theme       string
	BootID      string
	IsDev       bool
	AuthEnabled bool
	User        *NavUser
}

// ResolvedTitle returns the full document title.
func (m PageMeta) ResolvedTitle() string {
	title := cmp.Or(m.Title, "Real-Time Hypermedia")
	return title + " — ritastar"
}

// ResolvedDescription returns the meta description fallback.
func (m PageMeta) ResolvedDescription() string {
	return cmp.Or(m.Description, "CQRS & Event-Sourced Hypermedia starter with Go, Datastar, Rita (NATS JetStream), SQLite, and Air.")
}

// ResolvedTheme returns the validated session theme preference, defaulting to system auto ("light dark").
func (m PageMeta) ResolvedTheme() string {
	return NormalizeThemeOrDefault(m.Theme)
}

// ThemeRootClass returns the OPUI root class corresponding to the active theme override, or empty for auto.
func (m PageMeta) ThemeRootClass() string {
	switch m.ResolvedTheme() {
	case ThemeLight:
		return "ui-light"
	case ThemeDark:
		return "ui-dark"
	default:
		return ""
	}
}

// InitialThemeSignalsJSON encodes the initial frontend theme signal hydrated from SSR/session state.
func InitialThemeSignalsJSON(theme string) string {
	raw, err := json.Marshal(struct {
		Theme string `json:"_theme"`
	}{
		Theme: NormalizeThemeOrDefault(theme),
	})
	if err != nil {
		return `{"_theme":"light dark"}`
	}
	return string(raw)
}
