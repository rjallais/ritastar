package middleware

import (
	"context"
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
	compressMin0, err := httpcompression.DefaultAdapter(httpcompression.MinSize(0), httpcompression.Prefer(httpcompression.PreferClient))
	if err != nil {
		return nil, err
	}

	return func(next http.Handler) http.Handler {
		sniffNext := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			orig, _ := r.Context().Value(origResponseWriterKey{}).(http.ResponseWriter)
			next.ServeHTTP(&contentTypeSniffWriter{ResponseWriter: w, orig: orig}, r)
		})
		compressed := compress(sniffNext)
		compressedMin0 := compressMin0(sniffNext)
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
			acceptEncoding := r.Header.Values("Accept-Encoding")
			encoding, ok := httpencode.Negotiate(acceptEncoding, httpencode.LiveOrder)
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
			req := r.Clone(context.WithValue(r.Context(), origResponseWriterKey{}, w))
			req.Header.Set("Accept-Encoding", encoding)
			if _, identityOK := httpencode.Negotiate(acceptEncoding, []string{"identity"}); !identityOK {
				compressedMin0.ServeHTTP(w, req)
				return
			}
			compressed.ServeHTTP(w, req)
		})
	}, nil
}

func isSSERequest(r *http.Request) bool {
	if strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/event-stream") {
		return true
	}
	return r.Header.Get("Datastar-Request") == "true" || r.URL.Path == "/hotreload" || strings.HasSuffix(r.URL.Path, "/stream")
}

type origResponseWriterKey struct{}

type contentTypeSniffWriter struct {
	http.ResponseWriter
	orig        http.ResponseWriter
	wroteHeader bool
}

func (w *contentTypeSniffWriter) WriteHeader(code int) {
	if code >= 100 && code < http.StatusOK && code != http.StatusSwitchingProtocols {
		if w.orig != nil {
			w.orig.WriteHeader(code)
			return
		}
	}
	if !w.wroteHeader && (code >= http.StatusOK || code == http.StatusSwitchingProtocols) {
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *contentTypeSniffWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if !w.wroteHeader {
		if w.Header().Get("Content-Type") == "" && w.Header().Get("Content-Encoding") == "" {
			w.Header().Set("Content-Type", http.DetectContentType(p))
		}
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

func (w *contentTypeSniffWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
