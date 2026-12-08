package logger

import (
	"context"
	"log/slog"
)

// ContextHandler enriches log records with slog attributes stored in context.
type ContextHandler struct {
	next slog.Handler
}

// NewContextHandler wraps next so every log record receives context-scoped attributes.
func NewContextHandler(next slog.Handler) *ContextHandler {
	return &ContextHandler{next: next}
}

func (h *ContextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *ContextHandler) Handle(ctx context.Context, record slog.Record) error {
	if attrs := Attrs(ctx); len(attrs) > 0 {
		r := record.Clone()
		r.AddAttrs(attrs...)
		return h.next.Handle(ctx, r)
	}
	return h.next.Handle(ctx, record)
}

func (h *ContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &ContextHandler{next: h.next.WithAttrs(attrs)}
}

func (h *ContextHandler) WithGroup(name string) slog.Handler {
	return &ContextHandler{next: h.next.WithGroup(name)}
}
