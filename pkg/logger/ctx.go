package logger

import (
	"context"
	"log/slog"
	"slices"
)

type ctxKey struct{}

// WithAttrs returns a child context carrying additional slog attributes.
func WithAttrs(ctx context.Context, attrs ...slog.Attr) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	existing := Attrs(ctx)
	combined := make([]slog.Attr, 0, len(existing)+len(attrs))
	combined = append(combined, existing...)
	combined = append(combined, attrs...)
	return context.WithValue(ctx, ctxKey{}, combined)
}

// Attrs returns the slog attributes attached to ctx, if any.
func Attrs(ctx context.Context) []slog.Attr {
	if ctx == nil {
		return nil
	}
	attrs, _ := ctx.Value(ctxKey{}).([]slog.Attr)
	return slices.Clone(attrs)
}

// StringAttr returns the last string value attached to ctx for key, or empty if absent.
func StringAttr(ctx context.Context, key string) string {
	if ctx == nil || key == "" {
		return ""
	}
	attrs, _ := ctx.Value(ctxKey{}).([]slog.Attr)
	for i := len(attrs) - 1; i >= 0; i-- {
		if attrs[i].Key == key && attrs[i].Value.Kind() == slog.KindString {
			return attrs[i].Value.String()
		}
	}
	return ""
}
