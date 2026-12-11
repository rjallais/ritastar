package httpencode

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func TestNegotiate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		header string
		order  []string
		want   string
		ok     bool
	}{
		{name: "missing", order: StaticOrder, want: "identity", ok: true},
		{name: "static prefers br over zstd", header: "gzip, zstd, br", order: StaticOrder, want: "br", ok: true},
		{name: "live prefers zstd over br", header: "gzip, zstd, br", order: LiveOrder, want: "zstd", ok: true},
		{name: "client q-value overrides order", header: "br;q=0.5, gzip;q=0.9", order: StaticOrder, want: "gzip", ok: true},
		{name: "explicit identity beats lower compressed", header: "br;q=0.1, identity;q=0.9", order: LiveOrder, want: "identity", ok: true},
		{name: "all excluded returns false", header: "*;q=0", order: LiveOrder, ok: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var vals []string
			if tc.header != "" {
				vals = []string{tc.header}
			}
			got, ok := Negotiate(vals, tc.order)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("Negotiate(%q) = (%q, %v), want (%q, %v)", tc.header, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestEncodeHTMLRoundTrip(t *testing.T) {
	t.Parallel()

	enc, err := NewEncoders(EncoderOptions{
		BrotliQuality: 5,
		BrotliWindow:  17,
		ZstdLevel:     zstd.SpeedFastest,
		ZstdWindow:    17,
		GzipLevel:     gzip.DefaultCompression,
		Parallel:      2,
	})
	if err != nil {
		t.Fatalf("NewEncoders: %v", err)
	}
	t.Cleanup(func() { _ = enc.Close() })

	raw := []byte("<html><head><style>body{margin:0}</style></head><body><h1>Board</h1>" +
		strings.Repeat("<p>Item row content for compression testing.</p>", 300) +
		"</body></html>")

	t.Run("brotli early flush decodes identically", func(t *testing.T) {
		out, err := enc.EncodeHTML(t.Context(), "br", raw, []byte("</h1>"), 8<<10)
		if err != nil {
			t.Fatalf("EncodeHTML(br): %v", err)
		}
		decoded, err := io.ReadAll(brotli.NewReader(strings.NewReader(string(out))))
		if err != nil || string(decoded) != string(raw) {
			t.Fatalf("brotli decode mismatch: err=%v len=%d/%d", err, len(decoded), len(raw))
		}
	})

	t.Run("zstd multi-frame decodes identically", func(t *testing.T) {
		out, err := enc.EncodeHTML(t.Context(), "zstd", raw, []byte("</h1>"), 4<<10)
		if err != nil {
			t.Fatalf("EncodeHTML(zstd): %v", err)
		}
		zr, err := zstd.NewReader(strings.NewReader(string(out)))
		if err != nil {
			t.Fatalf("zstd.NewReader: %v", err)
		}
		defer zr.Close()
		decoded, err := io.ReadAll(zr)
		if err != nil || string(decoded) != string(raw) {
			t.Fatalf("zstd decode mismatch: err=%v len=%d/%d", err, len(decoded), len(raw))
		}
	})

	t.Run("gzip decodes identically", func(t *testing.T) {
		out, err := enc.EncodeHTML(t.Context(), "gzip", raw, []byte("</h1>"), 8<<10)
		if err != nil {
			t.Fatalf("EncodeHTML(gzip): %v", err)
		}
		gr, err := gzip.NewReader(strings.NewReader(string(out)))
		if err != nil {
			t.Fatalf("gzip.NewReader: %v", err)
		}
		defer func() { _ = gr.Close() }()
		decoded, err := io.ReadAll(gr)
		if err != nil || string(decoded) != string(raw) {
			t.Fatalf("gzip decode mismatch: err=%v", err)
		}
	})
}

func TestEncodeHTMLPoolAcquisitionRespectsContext(t *testing.T) {
	t.Parallel()

	enc, err := NewEncoders(EncoderOptions{Parallel: 1})
	if err != nil {
		t.Fatalf("NewEncoders: %v", err)
	}
	t.Cleanup(func() { _ = enc.Close() })

	raw := []byte("<html><body><h1>Board</h1></body></html>")

	// Exhaust each single-writer pool, then prove a cancelled context
	// fails acquisition immediately instead of blocking past its deadline.
	brWriter := <-enc.br
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := enc.EncodeHTML(ctx, "br", raw, []byte("</h1>"), 8<<10); !errors.Is(err, context.Canceled) {
		t.Fatalf("EncodeHTML(br) with exhausted pool + cancelled ctx = %v, want context.Canceled", err)
	}
	enc.br <- brWriter

	gzWriter := <-enc.gzip
	if _, err := enc.EncodeHTML(ctx, "gzip", raw, []byte("</h1>"), 8<<10); !errors.Is(err, context.Canceled) {
		t.Fatalf("EncodeHTML(gzip) with exhausted pool + cancelled ctx = %v, want context.Canceled", err)
	}
	enc.gzip <- gzWriter
}

func TestETagAndWriteEncoded(t *testing.T) {
	t.Parallel()

	tag := WeakETag([]byte("hello"))
	if !strings.HasPrefix(tag, `W/"`) {
		t.Fatalf("expected weak ETag, got %q", tag)
	}
	if !MatchesETag([]string{`W/"other", ` + tag}, tag) {
		t.Fatalf("expected MatchesETag to match %q", tag)
	}
	if !MatchesETag([]string{"*"}, tag) {
		t.Fatalf("expected wildcard ETag match")
	}
	if MatchesETag([]string{`W/"nope"`}, tag) {
		t.Fatalf("unexpected ETag match")
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodHead, "/", nil)
	if err := WriteEncoded(rec, req, http.StatusOK, "zstd", []byte("12345")); err != nil {
		t.Fatalf("WriteEncoded HEAD: %v", err)
	}
	if rec.Body.Len() != 0 || rec.Header().Get("Content-Encoding") != "zstd" || rec.Header().Get("Content-Length") != "5" {
		t.Fatalf("unexpected HEAD response: len=%d enc=%q cl=%q", rec.Body.Len(), rec.Header().Get("Content-Encoding"), rec.Header().Get("Content-Length"))
	}
}
