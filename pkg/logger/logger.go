package logger

import (
	"cmp"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/lmittmann/tint"
)

// Options configures the application structured logger.
type Options struct {
	Level  string
	Format string // "text" or "json"
	Output io.Writer
}

// New constructs a context-aware *slog.Logger using tint for text output or JSON for structured logs.
func New(opts Options) *slog.Logger {
	out := cmp.Or[io.Writer](opts.Output, os.Stdout)

	var level slog.Level
	if err := level.UnmarshalText([]byte(cmp.Or(strings.TrimSpace(opts.Level), "info"))); err != nil {
		level = slog.LevelInfo
	}

	var base slog.Handler
	if strings.EqualFold(strings.TrimSpace(opts.Format), "json") {
		base = slog.NewJSONHandler(out, &slog.HandlerOptions{
			Level: level,
		})
	} else {
		base = tint.NewTextHandler(out, &tint.Options{
			Level:      level,
			TimeFormat: time.TimeOnly,
		})
	}

	return slog.New(NewContextHandler(base))
}
