package httpencode

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func TestNegotiate(t *testing.T) {
	t.Parallel()

	// Equivalence classes: header presence (missing/blank), server-order
	// preference and its per-order reversal, client q-value precedence
	// (including boundary q=1 and minimum positive q), explicit exclusions
	// (q=0, wildcard), malformed quality values, and duplicate encodings.
	// parseQuality accepts only RFC 9110 qvalues: 0 to 1, at most three
	// fraction digits; anything else is treated as q=0 (excluded).
	tests := []struct {
		name   string
		header string
		order  []string
		want   string
		ok     bool
	}{
		{name: "missing", order: StaticOrder, want: "identity", ok: true},
		{name: "blank header value", header: " ", order: StaticOrder, want: "identity", ok: true},
		{name: "static prefers br over zstd", header: "gzip, zstd, br", order: StaticOrder, want: "br", ok: true},
		{name: "live prefers zstd over br", header: "gzip, zstd, br", order: LiveOrder, want: "zstd", ok: true},
		{name: "client q-value overrides order", header: "br;q=0.5, gzip;q=0.9", order: StaticOrder, want: "gzip", ok: true},
		{name: "explicit identity beats lower compressed", header: "br;q=0.1, identity;q=0.9", order: LiveOrder, want: "identity", ok: true},
		{name: "all excluded returns false", header: "*;q=0", order: LiveOrder, ok: false},
		{name: "quality at maximum q=1", header: "br;q=1", order: LiveOrder, want: "br", ok: true},
		{name: "quality above maximum treated as excluded", header: "br;q=1.001", order: StaticOrder, want: "identity", ok: true},
		{name: "quality with excess precision treated as excluded", header: "br;q=0.1234", order: StaticOrder, want: "identity", ok: true},
		{name: "malformed quality treated as excluded", header: "br;q=bogus", order: StaticOrder, want: "identity", ok: true},
		{name: "explicit identity overrides wildcard exclusion", header: "*;q=0, identity;q=1", order: LiveOrder, want: "identity", ok: true},
		{name: "identity excluded but compressed available", header: "br, identity;q=0", order: StaticOrder, want: "br", ok: true},
		{name: "duplicate encodings use best quality", header: "br;q=0, br;q=0.5, identity;q=0.2", order: StaticOrder, want: "br", ok: true},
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

// TestMatchesETagByClass pins the If-None-Match equivalence classes: exact
// (weak or strong form), list membership, wildcard, quoted-comma handling,
// and the empty-target guard (which must win even over "*").
func TestMatchesETagByClass(t *testing.T) {
	t.Parallel()

	tag := WeakETag([]byte("hello"))
	strong := strings.TrimPrefix(tag, "W/")

	// WeakETag itself: deterministic, body-sensitive, weak-prefixed.
	if !strings.HasPrefix(tag, `W/"`) || WeakETag([]byte("hello")) != tag || WeakETag([]byte("hellp")) == tag {
		t.Fatalf("WeakETag determinism/shape broken: %q", tag)
	}

	tests := []struct {
		name    string
		headers []string
		etag    string
		want    bool
	}{
		{name: "class=exact-weak-in-list", headers: []string{`W/"other", ` + tag}, etag: tag, want: true},
		{name: "class=exact-strong-form", headers: []string{strong}, etag: tag, want: true},
		{name: "class=strong-target-weak-header", headers: []string{tag}, etag: strong, want: true},
		{name: "class=wildcard", headers: []string{"*"}, etag: tag, want: true},
		{name: "class=quoted-comma-before-match", headers: []string{`"a,b", ` + tag}, etag: tag, want: true},
		{name: "class=quoted-comma-only-mismatch", headers: []string{`"a,b"`}, etag: tag, want: false},
		{name: "class=mismatch", headers: []string{`W/"nope"`}, etag: tag, want: false},
		{name: "class=no-headers", headers: nil, etag: tag, want: false},
		{name: "class=empty-target-beats-wildcard", headers: []string{"*"}, etag: "", want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := MatchesETag(tc.headers, tc.etag); got != tc.want {
				t.Fatalf("MatchesETag(%q, %q) = %v, want %v", tc.headers, tc.etag, got, tc.want)
			}
		})
	}
}

// TestNegotiateGeneratedHeaders is the Phase 2 structured property test
// (docs/TEST_DESIGN.md): headers are assembled from generated tokens, and
// the expected winner is computed from those tokens by an oracle restated
// from RFC 9110 negotiation rules — explicit q beats wildcard, implicit
// identity sits below every positive q, ties break by server order, and
// malformed q-values (bogus, >1, >3 fraction digits) count as excluded.
// The oracle works from the generated token list, never from re-parsing
// the header string, so parser bugs cannot leak into expectations.
func TestNegotiateGeneratedHeaders(t *testing.T) {
	t.Parallel()

	type quality struct {
		raw string // as written after "q="; "" means no parameter (defaults to 1)
		q   float64
	}
	qualities := []quality{
		{raw: "", q: 1},
		{raw: "0", q: 0},
		{raw: "0.001", q: 0.001},
		{raw: "0.5", q: 0.5},
		{raw: "0.9", q: 0.9},
		{raw: "1", q: 1},
		{raw: "bogus", q: 0},
		{raw: "1.001", q: 0},
		{raw: "0.1234", q: 0},
	}
	names := []string{"br", "zstd", "gzip", "deflate", "identity", "*", "compress"}
	orders := [][]string{StaticOrder, LiveOrder, StreamOrder}

	rng := rand.New(rand.NewPCG(42, 7))
	for i := range 3000 {
		order := orders[i%len(orders)]

		type entry struct {
			name string
			q    float64
		}
		var entries []entry
		var header strings.Builder
		for j := range rng.IntN(7) {
			name := names[rng.IntN(len(names))]
			qual := qualities[rng.IntN(len(qualities))]
			entries = append(entries, entry{name: name, q: qual.q})

			if j > 0 {
				if rng.IntN(2) == 0 {
					header.WriteString(", ")
				} else {
					header.WriteString(",")
				}
			}
			token := name
			if rng.IntN(4) == 0 {
				token = strings.ToUpper(token)
			}
			header.WriteString(token)
			if qual.raw != "" {
				if rng.IntN(4) == 0 {
					header.WriteString(" ; q=")
				} else {
					header.WriteString(";q=")
				}
				header.WriteString(qual.raw)
			}
		}

		// Oracle: best explicit q per name, best wildcard q, then the
		// effective q per candidate in server order.
		explicit := map[string]float64{}
		wildcard := -1.0
		for _, e := range entries {
			if e.name == "*" {
				wildcard = max(wildcard, e.q)
				continue
			}
			if prev, ok := explicit[e.name]; !ok || e.q > prev {
				explicit[e.name] = e.q
			}
		}
		const implicitIdentity = 0.0005 // below every legitimate positive q
		want, wantOK := "", false
		bestQ := 0.0
		for _, candidate := range order {
			q, ok := explicit[candidate]
			if !ok {
				switch {
				case candidate != "identity":
					q = wildcard
				case wildcard == 0:
					q = 0
				case wildcard > 0:
					q = wildcard
				default:
					q = implicitIdentity
				}
			}
			if q > bestQ {
				want, wantOK, bestQ = candidate, true, q
			}
		}

		got, ok := Negotiate([]string{header.String()}, order)
		if got != want || ok != wantOK {
			t.Fatalf("case %d: Negotiate(%q, %v) = (%q, %v), want (%q, %v)", i, header.String(), order, got, ok, want, wantOK)
		}
	}
}

// FuzzNegotiate exercises Negotiate with arbitrary header bytes (Phase 2).
// Unlike the structured property test above it has no oracle beyond the
// invariants: ok iff a result was produced, the result is always a member
// of the server order, and negotiation is deterministic.
func FuzzNegotiate(f *testing.F) {
	f.Add("br;q=0.5, gzip;q=0.9", uint8(0))
	f.Add("gzip, zstd, br", uint8(2))
	f.Add("*;q=0", uint8(1))
	f.Add("", uint8(0))
	f.Add("br;q=1.001", uint8(0))
	f.Add("identity;q=0, br", uint8(2))

	orders := [][]string{StaticOrder, LiveOrder, StreamOrder}
	f.Fuzz(func(t *testing.T, header string, orderIdx uint8) {
		order := orders[int(orderIdx)%len(orders)]

		got, ok := Negotiate([]string{header}, order)
		if ok == (got == "") {
			t.Fatalf("Negotiate(%q) = (%q, %v): ok must hold exactly when a result is produced", header, got, ok)
		}
		if ok && !slices.Contains(order, got) {
			t.Fatalf("Negotiate(%q) = %q, want a member of order %v", header, got, order)
		}
		if got2, ok2 := Negotiate([]string{header}, order); got2 != got || ok2 != ok {
			t.Fatalf("Negotiate(%q) nondeterministic: (%q, %v) then (%q, %v)", header, got, ok, got2, ok2)
		}
	})
}
