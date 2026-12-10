package middleware

import (
	"cmp"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"uuid"

	"ritastar/pkg/logger"

	"github.com/felixge/httpsnoop"
)

// Logging attaches a request ID to the request context and logs method, status, duration, and bytes written.
func Logging(log *slog.Logger) Middleware {
	l := cmp.Or(log, slog.Default())
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqID := uuid.New().String()
			ctx := logger.WithAttrs(r.Context(), slog.String("request_id", reqID))
			w.Header().Set("X-Request-Id", reqID)
			r = r.WithContext(ctx)

			isStream := isLongLivedStreamRequest(r)
			if isStream {
				l.InfoContext(ctx, "sse stream opened",
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
				)
			}

			start := time.Now()
			metrics := httpsnoop.Metrics{Code: http.StatusOK}
			var wroteHeader bool
			sw := httpsnoop.Wrap(w, httpsnoop.Hooks{
				WriteHeader: func(next httpsnoop.WriteHeaderFunc) httpsnoop.WriteHeaderFunc {
					return func(code int) {
						next(code)
						if !wroteHeader && (code >= http.StatusOK || code == http.StatusSwitchingProtocols) {
							metrics.Code = code
							wroteHeader = true
						}
					}
				},
				Write: func(next httpsnoop.WriteFunc) httpsnoop.WriteFunc {
					return func(p []byte) (int, error) {
						if !wroteHeader {
							wroteHeader = true
						}
						n, err := next(p)
						metrics.Written += int64(n)
						return n, err
					}
				},
				Flush: func(next httpsnoop.FlushFunc) httpsnoop.FlushFunc {
					return func() {
						if !wroteHeader {
							wroteHeader = true
						}
						next()
					}
				},
				ReadFrom: func(next httpsnoop.ReadFromFunc) httpsnoop.ReadFromFunc {
					return func(src io.Reader) (int64, error) {
						if !wroteHeader {
							wroteHeader = true
						}
						n, err := next(src)
						metrics.Written += n
						return n, err
					}
				},
			})

			defer func() {
				metrics.Duration = time.Since(start)
				attrs := []any{
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Int("status", metrics.Code),
					slog.Duration("duration", metrics.Duration),
					slog.Int64("bytes", metrics.Written),
				}

				switch {
				case metrics.Code >= http.StatusInternalServerError:
					l.ErrorContext(ctx, "http request", attrs...)
				case metrics.Code >= http.StatusBadRequest:
					l.WarnContext(ctx, "http request", attrs...)
				case isStream:
					l.InfoContext(ctx, "sse stream closed", attrs...)
				case strings.HasPrefix(r.URL.Path, "/static/"), r.URL.Path == "/up", r.URL.Path == "/readyz":
					l.DebugContext(ctx, "http request", attrs...)
				default:
					l.InfoContext(ctx, "http request", attrs...)
				}
			}()

			next.ServeHTTP(sw, r)
		})
	}
}

func isLongLivedStreamRequest(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	if r.URL.Path == "/hotreload" || strings.HasSuffix(r.URL.Path, "/stream") {
		return true
	}
	return strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/event-stream")
}
