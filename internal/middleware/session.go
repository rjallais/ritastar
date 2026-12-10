package middleware

import "net/http"

// SessionCommitBeforeFlush ensures scs session headers (Set-Cookie) are committed before an SSE
// handler calls ResponseController.Flush without an explicit preceding WriteHeader/Write call.
func SessionCommitBeforeFlush() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(&sessionFlushWriter{ResponseWriter: w}, r)
		})
	}
}

type sessionFlushWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (fw *sessionFlushWriter) WriteHeader(code int) {
	fw.wroteHeader = true
	fw.ResponseWriter.WriteHeader(code)
}

func (fw *sessionFlushWriter) Write(b []byte) (int, error) {
	fw.wroteHeader = true
	return fw.ResponseWriter.Write(b)
}

func (fw *sessionFlushWriter) Flush() {
	_ = fw.FlushError()
}

func (fw *sessionFlushWriter) FlushError() error {
	if !fw.wroteHeader {
		fw.WriteHeader(http.StatusOK)
	}
	target := fw.ResponseWriter
	if unwrapper, ok := target.(interface{ Unwrap() http.ResponseWriter }); ok {
		if inner := unwrapper.Unwrap(); inner != nil {
			target = inner
		}
	}
	return http.NewResponseController(target).Flush()
}

func (fw *sessionFlushWriter) Unwrap() http.ResponseWriter {
	return fw.ResponseWriter
}
