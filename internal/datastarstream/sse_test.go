package datastarstream

import (
	"bytes"
	stdgzip "compress/gzip"
	stdzlib "compress/zlib"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"ritastar/internal/httpencode"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func TestNegotiateEncoding(t *testing.T) {
	t.Parallel()

	// Equivalence classes: header presence (missing/unsupported),
	// server-order preference (StreamOrder: br > zstd > gzip > deflate),
	// client q-value precedence and boundaries (q=0 excluded, minimum
	// positive q, q=1 maximum, malformed/over-precise values excluded),
	// wildcard interaction, explicit identity handling, and lexical
	// classes (case-insensitivity, whitespace, duplicates). The parser is
	// httpencode.Negotiate; see docs/TEST_DESIGN.md.
	tests := []struct {
		name   string
		header string
		want   string
		ok     bool
	}{
		{name: "missing", want: "identity", ok: true},
		{name: "unsupported encoding", header: "compress", want: "identity", ok: true},
		{name: "brotli", header: "br", want: "br", ok: true},
		{name: "zstd", header: "zstd", want: "zstd", ok: true},
		{name: "gzip", header: "gzip", want: "gzip", ok: true},
		{name: "deflate", header: "deflate", want: "deflate", ok: true},
		{name: "server priority prefers brotli over zstd/gzip", header: "gzip, deflate, zstd, br", want: "br", ok: true},
		{name: "client q-value overrides server priority", header: "br;q=0.5, gzip;q=0.9", want: "gzip", ok: true},
		{name: "minimum non-zero q-value beats implicit identity", header: "br;q=0.001", want: "br", ok: true},
		{name: "brotli excluded", header: "br;q=0", want: "identity", ok: true},
		{name: "both excluded", header: "br;q=0, identity;q=0", ok: false},
		{name: "identity excluded", header: "br;q=1, identity;q=0", want: "br", ok: true},
		{name: "identity preferred", header: "br;q=0.4, identity;q=0.8", want: "identity", ok: true},
		{name: "brotli preferred", header: "br;q=0.8, identity;q=0.4", want: "br", ok: true},
		{name: "wildcard tie", header: "*", want: "br", ok: true},
		{name: "wildcard excluded", header: "*;q=0", ok: false},
		{name: "identity overrides wildcard exclusion", header: "*;q=0, identity;q=1", want: "identity", ok: true},
		{name: "explicit encoding overrides wildcard", header: "*;q=1, br;q=0", want: "zstd", ok: true},
		{name: "all compressed excluded falls back to identity", header: "*;q=1, br;q=0, zstd;q=0, gzip;q=0, deflate;q=0", want: "identity", ok: true},
		{name: "malformed quality", header: "br;q=bogus", want: "identity", ok: true},
		{name: "equal quality prefers brotli", header: "br;q=0.7, identity;q=0.7", want: "br", ok: true},
		{name: "case insensitive", header: "BR;Q=1, IDENTITY;Q=0", want: "br", ok: true},
		{name: "duplicate encodings use best quality", header: "br;q=0, br;q=0.5, identity;q=0.2", want: "br", ok: true},
		{name: "quality above maximum treated as excluded", header: "br;q=1.001", want: "identity", ok: true},
		{name: "quality with excess precision treated as excluded", header: "br;q=0.1234", want: "identity", ok: true},
		{name: "whitespace around tokens tolerated", header: " br ; q=0.8 ", want: "br", ok: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := httptest.NewRequest(http.MethodGet, "/events", nil)
			if tt.header != "" {
				r.Header.Set("Accept-Encoding", tt.header)
			}
			got, ok := negotiateEncoding(r.Header.Values("Accept-Encoding"))
			if got != tt.want || ok != tt.ok {
				t.Fatalf("negotiateEncoding(%q) = (%q, %v), want (%q, %v)", tt.header, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestBrotliStreamIsIncrementalFinalizedAndMergesVary(t *testing.T) {
	t.Parallel()

	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Accept-Encoding", "br")
	w := newFlushResponseWriter()
	w.header.Add("Vary", "Origin")
	w.header.Add("Vary", "ACCEPT-ENCODING")

	sse, err := NewSSE(w, r)
	if err != nil {
		t.Fatalf("NewSSE: %v", err)
	}
	if err := sse.Send("test", []string{"incremental payload"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if len(w.flushSizes) < 2 || w.flushSizes[1] <= w.flushSizes[0] {
		t.Fatalf("expected event bytes to reach the writer by the second flush, sizes=%v", w.flushSizes)
	}
	if err := sse.Keepalive(); err != nil {
		t.Fatalf("Keepalive: %v", err)
	}
	if err := sse.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := w.header.Get("Content-Encoding"); got != "br" {
		t.Fatalf("Content-Encoding = %q, want br", got)
	}
	if got := strings.Join(w.header.Values("Vary"), ","); !strings.Contains(got, "Origin") || strings.Count(strings.ToLower(got), "accept-encoding") != 1 {
		t.Fatalf("Vary = %q, want existing Origin and one Accept-Encoding value", got)
	}
	decoded, err := io.ReadAll(brotli.NewReader(bytes.NewReader(w.body.Bytes())))
	if err != nil {
		t.Fatalf("decode Brotli response: %v", err)
	}
	wantDecoded := "event: test\ndata: incremental payload\n\n\n: keepalive\n\n"
	if string(decoded) != wantDecoded {
		t.Fatalf("decoded SSE body = %q, want %q", decoded, wantDecoded)
	}
}

func TestMultiEncodingStreamsAreIncrementalAndFinalized(t *testing.T) {
	t.Parallel()

	decode := func(t *testing.T, encoding string, raw []byte) string {
		t.Helper()
		switch encoding {
		case "zstd":
			zr, err := zstd.NewReader(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("zstd.NewReader: %v", err)
			}
			defer zr.Close()
			out, err := io.ReadAll(zr)
			if err != nil {
				t.Fatalf("read zstd: %v", err)
			}
			return string(out)
		case "gzip":
			gr, err := stdgzip.NewReader(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("gzip.NewReader: %v", err)
			}
			defer func() { _ = gr.Close() }()
			out, err := io.ReadAll(gr)
			if err != nil {
				t.Fatalf("read gzip: %v", err)
			}
			return string(out)
		case "deflate":
			dr, err := stdzlib.NewReader(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("zlib.NewReader: %v", err)
			}
			defer func() { _ = dr.Close() }()
			out, err := io.ReadAll(dr)
			if err != nil {
				t.Fatalf("read deflate: %v", err)
			}
			return string(out)
		default:
			t.Fatalf("unexpected encoding %q", encoding)
			return ""
		}
	}

	for _, encoding := range []string{"zstd", "gzip", "deflate"} {
		t.Run(encoding, func(t *testing.T) {
			t.Parallel()
			r := httptest.NewRequest(http.MethodGet, "/events", nil)
			r.Header.Set("Accept-Encoding", encoding)
			w := newFlushResponseWriter()

			sse, err := NewSSE(w, r)
			if err != nil {
				t.Fatalf("NewSSE(%s): %v", encoding, err)
			}
			if err := sse.Send("test", []string{"multi-encoding payload"}); err != nil {
				t.Fatalf("Send(%s): %v", encoding, err)
			}
			if len(w.flushSizes) < 2 || w.flushSizes[1] <= w.flushSizes[0] {
				t.Fatalf("expected flushed %s bytes after Send, sizes=%v", encoding, w.flushSizes)
			}
			if err := sse.Keepalive(); err != nil {
				t.Fatalf("Keepalive(%s): %v", encoding, err)
			}
			if err := sse.Close(); err != nil {
				t.Fatalf("Close(%s): %v", encoding, err)
			}
			if got := w.header.Get("Content-Encoding"); got != encoding {
				t.Fatalf("Content-Encoding = %q, want %q", got, encoding)
			}
			wantDecoded := "event: test\ndata: multi-encoding payload\n\n\n: keepalive\n\n"
			if got := decode(t, encoding, w.body.Bytes()); got != wantDecoded {
				t.Fatalf("decoded %s SSE body = %q, want %q", encoding, got, wantDecoded)
			}
		})
	}
}

func TestSSEPropagatesFlushErrors(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("flush failed")
	w := newFlushResponseWriter()
	w.flushErrAt = 2
	w.flushErr = wantErr
	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Accept-Encoding", "br")
	sse, err := NewSSE(w, r)
	if err != nil {
		t.Fatalf("NewSSE: %v", err)
	}

	if err := sse.Send("test", []string{"payload"}); !errors.Is(err, wantErr) {
		t.Fatalf("Send error = %v, want %v", err, wantErr)
	}
	if err := sse.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNewSSEReturnsInitialFlushError(t *testing.T) {
	t.Parallel()

	w := newFlushResponseWriter()
	w.flushErrAt = 1
	w.flushErr = errors.New("initial flush failed")
	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Accept-Encoding", "br")
	if sse, err := NewSSE(w, r); err == nil || sse != nil {
		t.Fatalf("NewSSE = (%v, %v), want an initialization error and nil stream", sse, err)
	}
}

func TestCanceledSSEFinalizesBrotliStream(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	r := httptest.NewRequest(http.MethodGet, "/events", nil).WithContext(ctx)
	r.Header.Set("Accept-Encoding", "br")
	w := newFlushResponseWriter()
	sse, err := NewSSE(w, r)
	if err != nil {
		t.Fatalf("NewSSE: %v", err)
	}
	cancel()
	if err := sse.Send("test", []string{"must not be sent"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Send error = %v, want context.Canceled", err)
	}
	if err := sse.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	decoded, err := io.ReadAll(brotli.NewReader(bytes.NewReader(w.body.Bytes())))
	if err != nil {
		t.Fatalf("decode canceled stream: %v", err)
	}
	if len(decoded) != 0 {
		t.Fatalf("canceled stream unexpectedly contains event data %q", decoded)
	}
}

func TestNewSSERejectsUnsupportedEncodings(t *testing.T) {
	t.Parallel()

	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Accept-Encoding", "br;q=0, identity;q=0")
	w := httptest.NewRecorder()
	if _, err := NewSSE(w, r); !errors.Is(err, ErrNotAcceptable) {
		t.Fatalf("NewSSE error = %v, want ErrNotAcceptable", err)
	}
	if w.Code != http.StatusNotAcceptable {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusNotAcceptable)
	}
	if got := w.Header().Get("Vary"); !strings.Contains(strings.ToLower(got), "accept-encoding") {
		t.Fatalf("Vary = %q, want Accept-Encoding", got)
	}
}

func TestStreamAndGlobalTelemetryStats(t *testing.T) {
	before := Stats()

	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Accept-Encoding", "br")
	w := newFlushResponseWriter()

	sse, err := NewSSE(w, r)
	if err != nil {
		t.Fatalf("NewSSE: %v", err)
	}

	during := Stats()
	if during.StreamsOpened != before.StreamsOpened+1 || during.ActiveStreams != before.ActiveStreams+1 {
		t.Fatalf("during Stats = %+v, before = %+v", during, before)
	}

	payload := strings.Repeat("repeated hypermedia board row ", 20)
	if err := sse.Send("datastar-patch-elements", []string{payload}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := sse.Keepalive(); err != nil {
		t.Fatalf("Keepalive: %v", err)
	}
	if err := sse.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st := sse.Stats()
	if st.Encoding != "br" || st.Keepalives != 1 {
		t.Fatalf("per-stream Stats = %+v, want br + 1 keepalive", st)
	}
	if st.RawBytes == 0 || st.WireBytes == 0 || st.WireBytes >= st.RawBytes {
		t.Fatalf("expected compressed WireBytes < RawBytes, got %+v", st)
	}
	if st.WireBytes != uint64(w.body.Len()) {
		t.Fatalf("WireBytes = %d, recorded body = %d", st.WireBytes, w.body.Len())
	}

	after := Stats()
	if after.StreamsClosed != before.StreamsClosed+1 || after.ActiveStreams != before.ActiveStreams {
		t.Fatalf("after Stats = %+v, before = %+v", after, before)
	}
	if after.RawBytes < before.RawBytes+st.RawBytes || after.WireBytes < before.WireBytes+st.WireBytes {
		t.Fatalf("global byte counters did not advance: before=%+v after=%+v stream=%+v", before, after, st)
	}
}

func TestSSEConcurrentSendKeepaliveClose(t *testing.T) {
	t.Parallel()

	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	r.Header.Set("Accept-Encoding", "br")
	w := newFlushResponseWriter()

	sse, err := NewSSE(w, r)
	if err != nil {
		t.Fatalf("NewSSE: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 40 {
			_ = sse.Send("test", []string{"concurrent event payload"})
		}
	}()
	go func() {
		defer wg.Done()
		for range 40 {
			_ = sse.Keepalive()
		}
	}()
	go func() {
		defer wg.Done()
		_ = sse.Close()
	}()
	wg.Wait()

	decoded, err := io.ReadAll(brotli.NewReader(bytes.NewReader(w.body.Bytes())))
	if err != nil {
		t.Fatalf("decode concurrent brotli stream: %v", err)
	}
	if len(decoded) > 0 && !strings.Contains(string(decoded), "event: test") && !strings.Contains(string(decoded), ": keepalive") {
		t.Fatalf("unexpected corrupted decoded SSE output: %q", decoded)
	}
}

type flushResponseWriter struct {
	header     http.Header
	body       bytes.Buffer
	flushSizes []int
	flushErrAt int
	flushErr   error
	status     int
}

func newFlushResponseWriter() *flushResponseWriter {
	return &flushResponseWriter{header: make(http.Header)}
}

func (w *flushResponseWriter) Header() http.Header { return w.header }

func (w *flushResponseWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *flushResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.body.Write(p)
}

func (w *flushResponseWriter) FlushError() error {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	w.flushSizes = append(w.flushSizes, w.body.Len())
	if w.flushErrAt != 0 && len(w.flushSizes) == w.flushErrAt {
		return w.flushErr
	}
	return nil
}

// FuzzNegotiateEncoding exercises the SSE wrapper (httpencode.Negotiate
// with StreamOrder) over arbitrary header bytes (Phase 2). Invariants:
// ok iff a result was produced, the result is always a StreamOrder
// member, and negotiation is deterministic. The structured oracle for
// the shared parser lives in httpencode's TestNegotiateGeneratedHeaders.
func FuzzNegotiateEncoding(f *testing.F) {
	f.Add("br")
	f.Add("br;q=0, identity;q=0")
	f.Add("*;q=0, identity;q=1")
	f.Add("")

	f.Fuzz(func(t *testing.T, header string) {
		got, ok := negotiateEncoding([]string{header})
		if ok == (got == "") {
			t.Fatalf("negotiateEncoding(%q) = (%q, %v): ok must hold exactly when a result is produced", header, got, ok)
		}
		if ok && !slices.Contains(httpencode.StreamOrder, got) {
			t.Fatalf("negotiateEncoding(%q) = %q, want a member of StreamOrder %v", header, got, httpencode.StreamOrder)
		}
		if got2, ok2 := negotiateEncoding([]string{header}); got2 != got || ok2 != ok {
			t.Fatalf("negotiateEncoding(%q) nondeterministic: (%q, %v) then (%q, %v)", header, got, ok, got2, ok2)
		}
	})
}
