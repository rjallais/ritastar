package middleware

import (
	"cmp"
	"log/slog"
	"net/http"
	"runtime/debug"
)

// Recover turns unexpected handler panics into structured 500 responses while
// preserving http.ErrAbortHandler for intentional stream aborts.
func Recover(log *slog.Logger) Middleware {
	logger := cmp.Or(log, slog.Default())
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rw := &recoverWriter{ResponseWriter: w}
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				if rec == http.ErrAbortHandler {
					panic(rec)
				}

				logger.ErrorContext(r.Context(), "panic recovered",
					slog.Any("panic", rec),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Bool("committed", rw.committed),
					slog.String("stack", string(debug.Stack())),
				)
				if rw.committed {
					panic(http.ErrAbortHandler)
				}
				http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			}()

			next.ServeHTTP(rw, r)
		})
	}
}

type recoverWriter struct {
	http.ResponseWriter
	committed bool
}

func (rw *recoverWriter) WriteHeader(code int) {
	rw.ResponseWriter.WriteHeader(code)
	if code >= http.StatusOK || code == http.StatusSwitchingProtocols {
		rw.committed = true
	}
}

func (rw *recoverWriter) Write(p []byte) (int, error) {
	rw.committed = true
	return rw.ResponseWriter.Write(p)
}

func (rw *recoverWriter) FlushError() error {
	rw.committed = true
	return http.NewResponseController(rw.ResponseWriter).Flush()
}

func (rw *recoverWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}
