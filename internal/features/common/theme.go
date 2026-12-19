package common

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"ritastar/internal/datastarstream"
	"ritastar/internal/features/common/components"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	"github.com/starfederation/datastar-go/datastar"
)

const (
	// ThemeAuto follows the user's operating system color scheme.
	ThemeAuto = "light dark"
	// ThemeLight forces light mode regardless of OS setting.
	ThemeLight = "light"
	// ThemeDark forces dark mode regardless of OS setting.
	ThemeDark = "dark"
	// SessionThemeKey stores the active color-scheme override in the HTTP session.
	SessionThemeKey = "theme"
)

// ParseTheme validates and canonicalizes a requested color-scheme value.
func ParseTheme(raw string) (string, bool) {
	switch strings.TrimSpace(raw) {
	case ThemeAuto:
		return ThemeAuto, true
	case ThemeLight:
		return ThemeLight, true
	case ThemeDark:
		return ThemeDark, true
	default:
		return "", false
	}
}

// NormalizeThemeOrDefault returns a valid color-scheme string, falling back to ThemeAuto.
func NormalizeThemeOrDefault(raw string) string {
	if theme, ok := ParseTheme(raw); ok {
		return theme
	}
	return ThemeAuto
}

// ThemeFromSession resolves the current color theme preference from the SCS session.
func ThemeFromSession(ctx context.Context, sessions *scs.SessionManager) string {
	if sessions == nil {
		return ThemeAuto
	}
	return NormalizeThemeOrDefault(sessions.GetString(ctx, SessionThemeKey))
}

// RegisterThemeRoutes mounts the session-backed theme preference handler on r.
func RegisterThemeRoutes(r chi.Router, sessions *scs.SessionManager, log *slog.Logger) {
	logger := slog.Default()
	if log != nil {
		logger = log
	}

	r.Post("/preferences/theme", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		rawTheme, err := readThemeInput(r)
		if err != nil {
			if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
				http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "invalid theme payload", http.StatusBadRequest)
			return
		}

		theme, ok := ParseTheme(rawTheme)
		if !ok {
			http.Error(w, "invalid color theme", http.StatusBadRequest)
			return
		}

		isDatastar := r.Header.Get("Datastar-Request") == "true"
		if isDatastar && !datastarstream.Acceptable(r) {
			datastarstream.VaryAcceptEncoding(w.Header())
			http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
			return
		}

		if sessions != nil {
			if theme == ThemeAuto {
				sessions.Remove(ctx, SessionThemeKey)
			} else {
				sessions.Put(ctx, SessionThemeKey, theme)
			}
		}

		if isDatastar {
			sse, err := datastarstream.NewSSE(w, r)
			if err != nil {
				logger.DebugContext(ctx, "initialize theme Datastar SSE", slog.Any("error", err))
				return
			}
			defer func() {
				if err := sse.Close(); err != nil {
					logger.DebugContext(ctx, "close theme Datastar SSE", slog.Any("error", err))
				}
			}()
			if err := sse.MarshalAndPatchSignals(map[string]any{"_theme": theme}); err != nil {
				logger.DebugContext(ctx, "patch theme signal", slog.Any("error", err))
				return
			}
			if err := sse.PatchElementTempl(components.ThemeSwitcher(theme)); err != nil {
				logger.DebugContext(ctx, "patch theme switcher", slog.Any("error", err))
			}
			return
		}

		http.Redirect(w, r, safeRefererPath(r), http.StatusSeeOther)
	})
}

func readThemeInput(r *http.Request) (string, error) {
	if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
		var payload struct {
			Theme string `json:"theme"`
		}
		if err := datastar.ReadSignals(r, &payload); err != nil {
			return "", err
		}
		return payload.Theme, nil
	}

	if err := r.ParseForm(); err != nil {
		return "", err
	}
	return r.PostFormValue("theme"), nil
}

// SafeRedirectPath validates a relative redirect target, preventing open redirects.
func SafeRedirectPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "//") {
		return "/"
	}
	if strings.ContainsAny(trimmed, "\\\r\n\x00") {
		return "/"
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme != "" || u.Host != "" || u.Opaque != "" || u.User != nil {
		return "/"
	}
	target := strings.TrimSpace(u.RequestURI())
	if !strings.HasPrefix(target, "/") || strings.HasPrefix(target, "//") {
		return "/"
	}
	return target
}

func safeRefererPath(r *http.Request) string {
	ref := strings.TrimSpace(r.Referer())
	if ref == "" {
		return "/"
	}
	u, err := url.Parse(ref)
	if err != nil {
		return "/"
	}
	if u.Host != "" && u.Host != r.Host {
		return "/"
	}
	return SafeRedirectPath(u.RequestURI())
}
