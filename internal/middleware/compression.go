package middleware

import (
	"net/http"
	"strings"

	"ritastar/internal/datastarstream"
	"ritastar/internal/httpencode"

	"github.com/CAFxX/httpcompression"
)

// Compression compresses buffered HTML/JSON responses (preferring zstd > br > gzip > deflate
// on equal client preference) while skipping SSE streams and /static/* assets.
func Compression() (Middleware, error) {
	compress, err := httpcompression.DefaultAdapter(httpcompression.Prefer(httpcompression.PreferClient))
	if err != nil {
		return nil, err
	}

	return func(next http.Handler) http.Handler {
		compressed := compress(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/static/") {
				next.ServeHTTP(w, r)
				return
			}
			if isSSERequest(r) {
				datastarstream.VaryAcceptEncoding(w.Header())
				if !datastarstream.Acceptable(r) {
					http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			encoding, ok := httpencode.Negotiate(r.Header.Values("Accept-Encoding"), httpencode.LiveOrder)
			if !ok {
				httpencode.VaryAcceptEncoding(w.Header())
				http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
				return
			}
			if encoding == "identity" {
				httpencode.VaryAcceptEncoding(w.Header())
				next.ServeHTTP(w, r)
				return
			}
			compressed.ServeHTTP(w, r)
		})
	}, nil
}

func isSSERequest(r *http.Request) bool {
	if strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/event-stream") {
		return true
	}
	return r.Header.Get("Datastar-Request") == "true" || r.URL.Path == "/hotreload" || strings.HasSuffix(r.URL.Path, "/stream")
}
