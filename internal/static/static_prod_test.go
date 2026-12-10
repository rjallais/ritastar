//go:build !dev

package static

import (
	"compress/gzip"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func TestPrecompressedStaticAssets(t *testing.T) {
	t.Parallel()

	h := Handler()
	jsURL := Path("vendor/datastar.js")
	rawWant, err := fs.ReadFile(subFilesFS(), "vendor/datastar.js")
	if err != nil {
		t.Fatalf("read embedded datastar.js: %v", err)
	}

	t.Run("brotli preferred and decodes identically", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, jsURL, nil)
		req.Header.Set("Accept-Encoding", "gzip, br")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("Content-Encoding"); got != "br" {
			t.Fatalf("Content-Encoding = %q, want br", got)
		}
		if got := rec.Header().Get("Cache-Control"); !strings.Contains(got, "immutable") {
			t.Fatalf("Cache-Control = %q, want immutable", got)
		}
		if got := rec.Header().Get("Vary"); !strings.Contains(got, "Accept-Encoding") {
			t.Fatalf("Vary = %q, want Accept-Encoding", got)
		}
		if cl, err := strconv.Atoi(rec.Header().Get("Content-Length")); err != nil || cl != rec.Body.Len() || cl >= len(rawWant) {
			t.Fatalf("Content-Length=%q body=%d raw=%d", rec.Header().Get("Content-Length"), rec.Body.Len(), len(rawWant))
		}

		decoded, err := io.ReadAll(brotli.NewReader(rec.Body))
		if err != nil {
			t.Fatalf("brotli decode: %v", err)
		}
		if string(decoded) != string(rawWant) {
			t.Fatalf("decoded brotli mismatch (got %d bytes, want %d)", len(decoded), len(rawWant))
		}
	})

	t.Run("q=0 excludes brotli and falls back to gzip", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, jsURL, nil)
		req.Header.Set("Accept-Encoding", "br;q=0, gzip")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
			t.Fatalf("Content-Encoding = %q, want gzip", got)
		}

		zr, err := gzip.NewReader(rec.Body)
		if err != nil {
			t.Fatalf("gzip.NewReader: %v", err)
		}
		decoded, err := io.ReadAll(zr)
		_ = zr.Close()
		if err != nil {
			t.Fatalf("gzip decode: %v", err)
		}
		if string(decoded) != string(rawWant) {
			t.Fatalf("decoded gzip mismatch (got %d bytes, want %d)", len(decoded), len(rawWant))
		}
	})

	t.Run("identity serves uncompressed bytes", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, jsURL, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("Content-Encoding"); got != "" {
			t.Fatalf("Content-Encoding = %q, want empty", got)
		}
		if rec.Body.String() != string(rawWant) {
			t.Fatalf("identity body mismatch (got %d bytes, want %d)", rec.Body.Len(), len(rawWant))
		}
	})

	t.Run("HEAD returns precompressed Content-Length and empty body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodHead, jsURL, nil)
		req.Header.Set("Accept-Encoding", "br")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
			t.Fatalf("HEAD status=%d bodyLen=%d, want 200/0", rec.Code, rec.Body.Len())
		}
		if got := rec.Header().Get("Content-Encoding"); got != "br" {
			t.Fatalf("HEAD Content-Encoding = %q, want br", got)
		}
		getReq := httptest.NewRequest(http.MethodGet, jsURL, nil)
		getReq.Header.Set("Accept-Encoding", "br")
		getRec := httptest.NewRecorder()
		h.ServeHTTP(getRec, getReq)
		if cl, err := strconv.Atoi(rec.Header().Get("Content-Length")); err != nil || cl == 0 || cl >= len(rawWant) || cl != getRec.Body.Len() {
			t.Fatalf("HEAD Content-Length = %q, GET body=%d raw=%d", rec.Header().Get("Content-Length"), getRec.Body.Len(), len(rawWant))
		}
	})

	t.Run("Range serves partial raw content cleanly", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, jsURL, nil)
		req.Header.Set("Accept-Encoding", "br")
		req.Header.Set("Range", "bytes=0-15")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusPartialContent {
			t.Fatalf("Range status = %d, want 206", rec.Code)
		}
		if got := rec.Header().Get("Content-Encoding"); got != "" {
			t.Fatalf("Range Content-Encoding = %q, want empty", got)
		}
		if rec.Body.String() != string(rawWant[:16]) {
			t.Fatalf("Range body = %q, want %q", rec.Body.String(), string(rawWant[:16]))
		}
	})

	t.Run("all encodings q=0 returns 406 Not Acceptable", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, jsURL, nil)
		req.Header.Set("Accept-Encoding", "br;q=0, gzip;q=0, identity;q=0")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotAcceptable {
			t.Fatalf("status = %d, want 406", rec.Code)
		}
		if got := rec.Header().Get("Vary"); !strings.Contains(strings.ToLower(got), "accept-encoding") {
			t.Fatalf("Vary = %q, want Accept-Encoding", got)
		}
		if got := rec.Header().Get("Cache-Control"); strings.Contains(got, "immutable") {
			t.Fatalf("406 response should not be immutable cached, Cache-Control=%q", got)
		}
		if strings.Contains(rec.Body.String(), "datastar") {
			t.Fatalf("406 response unexpectedly served raw asset body")
		}
	})

	t.Run("zstd supported and br preferred on tie", func(t *testing.T) {
		reqTie := httptest.NewRequest(http.MethodGet, jsURL, nil)
		reqTie.Header.Set("Accept-Encoding", "zstd, br")
		recTie := httptest.NewRecorder()
		h.ServeHTTP(recTie, reqTie)
		if recTie.Code != http.StatusOK || recTie.Header().Get("Content-Encoding") != "br" {
			t.Fatalf("tie status=%d Content-Encoding=%q, want 200/br", recTie.Code, recTie.Header().Get("Content-Encoding"))
		}

		req := httptest.NewRequest(http.MethodGet, jsURL, nil)
		req.Header.Set("Accept-Encoding", "br;q=0, zstd")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "zstd" {
			t.Fatalf("zstd status=%d Content-Encoding=%q, want 200/zstd", rec.Code, rec.Header().Get("Content-Encoding"))
		}
		zr, err := zstd.NewReader(rec.Body)
		if err != nil {
			t.Fatalf("zstd.NewReader: %v", err)
		}
		defer zr.Close()
		decoded, err := io.ReadAll(zr)
		if err != nil || string(decoded) != string(rawWant) {
			t.Fatalf("decoded zstd mismatch (err=%v len=%d/%d)", err, len(decoded), len(rawWant))
		}

		etag := rec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("expected ETag header on precompressed static asset")
		}
		req304 := httptest.NewRequest(http.MethodGet, jsURL, nil)
		req304.Header.Set("Accept-Encoding", "br;q=0, zstd")
		req304.Header.Set("If-None-Match", etag)
		rec304 := httptest.NewRecorder()
		h.ServeHTTP(rec304, req304)
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("If-None-Match status = %d, want 304", rec304.Code)
		}
	})

	st := CurrentStats()
	if st.Assets < 4 || st.RawBytes == 0 || st.BrotliBytes == 0 || st.ZstdBytes == 0 || st.GzipBytes == 0 {
		t.Fatalf("unexpected static Stats: %+v", st)
	}
	if st.BrotliBytes >= st.RawBytes || st.ZstdBytes >= st.RawBytes || st.GzipBytes >= st.RawBytes {
		t.Fatalf("expected compressed sizes below raw size: %+v", st)
	}
}
