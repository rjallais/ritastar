package datastarstream

import (
	stdgzip "compress/gzip"
	stdzlib "compress/zlib"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"

	"ritastar/internal/httpencode"

	"github.com/CAFxX/httpcompression"
	"github.com/CAFxX/httpcompression/contrib/andybalholm/brotli"
	"github.com/CAFxX/httpcompression/contrib/compress/gzip"
	"github.com/CAFxX/httpcompression/contrib/compress/zlib"
	"github.com/CAFxX/httpcompression/contrib/klauspost/zstd"
	"github.com/starfederation/datastar-go/datastar"
)

var ErrNotAcceptable = errors.New("no acceptable SSE content encoding")

// brotliLevel trades a little ratio for roughly gzip-level CPU cost on long-lived streams;
// the shared window across events does most of the work, not the quality setting.
const brotliLevel = 5

var sseTelemetry struct {
	lifecycleMu sync.Mutex
	opened      uint64
	closed      uint64
	active      int64
	rawBytes    atomic.Uint64
	wireBytes   atomic.Uint64
	keepalives  atomic.Uint64
}

// StreamStats reports compression and framing telemetry for a single SSE connection.
type StreamStats struct {
	Encoding   string `json:"encoding"`
	RawBytes   uint64 `json:"raw_bytes"`
	WireBytes  uint64 `json:"wire_bytes"`
	Keepalives uint64 `json:"keepalives"`
}

// TelemetryStats reports aggregate SSE stream lifecycle and compression savings counters.
type TelemetryStats struct {
	StreamsOpened uint64  `json:"streams_opened"`
	StreamsClosed uint64  `json:"streams_closed"`
	ActiveStreams int64   `json:"active_streams"`
	RawBytes      uint64  `json:"raw_bytes"`
	WireBytes     uint64  `json:"wire_bytes"`
	SavingsRatio  float64 `json:"savings_ratio"`
	Keepalives    uint64  `json:"keepalives"`
}

// Stats returns aggregate SSE compression and stream lifecycle counters across all connections.
func Stats() TelemetryStats {
	sseTelemetry.lifecycleMu.Lock()
	opened := sseTelemetry.opened
	closed := sseTelemetry.closed
	active := max(0, sseTelemetry.active)
	sseTelemetry.lifecycleMu.Unlock()
	raw := sseTelemetry.rawBytes.Load()
	wire := sseTelemetry.wireBytes.Load()
	var savings float64
	if raw > 0 && wire <= raw {
		savings = float64(raw-wire) / float64(raw)
	}
	return TelemetryStats{
		StreamsOpened: opened,
		StreamsClosed: closed,
		ActiveStreams: active,
		RawBytes:      raw,
		WireBytes:     wire,
		SavingsRatio:  savings,
		Keepalives:    sseTelemetry.keepalives.Load(),
	}
}

var getCompressorProviders = sync.OnceValues(func() (map[string]httpcompression.CompressorProvider, error) {
	br, err := brotli.New(brotli.Options{Quality: brotliLevel})
	if err != nil {
		return nil, fmt.Errorf("init brotli compressor: %w", err)
	}
	zs, err := zstd.New()
	if err != nil {
		return nil, fmt.Errorf("init zstd compressor: %w", err)
	}
	gz, err := gzip.New(gzip.Options{Level: stdgzip.DefaultCompression})
	if err != nil {
		return nil, fmt.Errorf("init gzip compressor: %w", err)
	}
	df, err := zlib.New(zlib.Options{Level: stdzlib.DefaultCompression})
	if err != nil {
		return nil, fmt.Errorf("init deflate compressor: %w", err)
	}
	return map[string]httpcompression.CompressorProvider{
		brotli.Encoding: br,
		zstd.Encoding:   zs,
		gzip.Encoding:   gz,
		zlib.Encoding:   df,
	}, nil
})

// Stream wraps a Datastar SSE generator with negotiated pooled compression
// (br, zstd, gzip, deflate, or identity) and proper stream finalization.
type Stream struct {
	*datastar.ServerSentEventGenerator
	writer *streamWriter
}

// Acceptable reports whether an SSE response can satisfy the client's Accept-Encoding header.
func Acceptable(r *http.Request) bool {
	_, ok := negotiateEncoding(r.Header.Values("Accept-Encoding"))
	return ok
}

// NewSSE creates a Datastar SSE stream, negotiating pooled br/zstd/gzip/deflate
// compression via RFC 9110 Accept-Encoding rules while keeping Keepalive and Close
// inside the active compressed stream.
func NewSSE(w http.ResponseWriter, r *http.Request) (stream *Stream, err error) {
	encoding, ok := negotiateEncoding(r.Header.Values("Accept-Encoding"))
	if !ok {
		VaryAcceptEncoding(w.Header())
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return nil, ErrNotAcceptable
	}

	VaryAcceptEncoding(w.Header())
	w.Header().Set("X-Accel-Buffering", "no")

	writer := &streamWriter{
		ResponseWriter: w,
		encoding:       encoding,
	}
	wireWriter := &wireCounterWriter{
		ResponseWriter: w,
		streamWire:     &writer.wireBytes,
	}
	writer.wireTarget = wireWriter

	if encoding != "identity" {
		providers, provErr := getCompressorProviders()
		if provErr != nil {
			return nil, provErr
		}
		if provider, exists := providers[encoding]; exists {
			w.Header().Set("Content-Encoding", encoding)
			writer.compressor = provider.Get(wireWriter)
		} else {
			writer.encoding = "identity"
		}
	}

	defer func() {
		if recovered := recover(); recovered != nil {
			_ = writer.Close()
			stream = nil
			err = fmt.Errorf("initialize Datastar SSE: %v", recovered)
		}
	}()

	gen := datastar.NewSSE(writer, r)
	writer.counted = true
	sseTelemetry.lifecycleMu.Lock()
	sseTelemetry.opened++
	sseTelemetry.active++
	sseTelemetry.lifecycleMu.Unlock()
	stream = &Stream{ServerSentEventGenerator: gen, writer: writer}
	return stream, nil
}

// Stats returns per-stream encoding, raw bytes, post-compression wire bytes, and keepalives.
func (s *Stream) Stats() StreamStats {
	if s == nil || s.writer == nil {
		return StreamStats{}
	}
	return StreamStats{
		Encoding:   s.writer.encoding,
		RawBytes:   s.writer.rawBytes.Load(),
		WireBytes:  s.writer.wireBytes.Load(),
		Keepalives: s.writer.keepalives.Load(),
	}
}

// IsClosed reports whether the stream has been explicitly closed or its underlying generator is closed.
func (s *Stream) IsClosed() bool {
	if s == nil {
		return true
	}
	if s.writer != nil {
		s.writer.mu.Lock()
		closed := s.writer.closed
		s.writer.mu.Unlock()
		if closed {
			return true
		}
	}
	if s.ServerSentEventGenerator == nil {
		return true
	}
	return s.ServerSentEventGenerator.IsClosed()
}

// Close finalizes the compressed stream, returns any pooled compressor, and flushes final bytes.
func (s *Stream) Close() error {
	if s == nil || s.writer == nil {
		return nil
	}
	return s.writer.Close()
}

// Keepalive writes an SSE comment heartbeat through the active compressor and flushes it
// immediately to keep idle proxy connections open.
func (s *Stream) Keepalive() error {
	if s == nil || s.writer == nil {
		return nil
	}
	if s.IsClosed() {
		return io.ErrClosedPipe
	}
	if err := s.writer.writeAndFlush([]byte(": keepalive\n\n")); err != nil {
		return err
	}
	s.writer.keepalives.Add(1)
	sseTelemetry.keepalives.Add(1)
	return nil
}

func negotiateEncoding(headerValues []string) (string, bool) {
	return httpencode.Negotiate(headerValues, httpencode.StreamOrder)
}

// VaryAcceptEncoding adds Accept-Encoding to Vary without removing existing values.
func VaryAcceptEncoding(header http.Header) {
	httpencode.VaryAcceptEncoding(header)
}

type errFlusher interface {
	Flush() error
}

type wireCounterWriter struct {
	http.ResponseWriter
	streamWire *atomic.Uint64
}

func (c *wireCounterWriter) Write(p []byte) (int, error) {
	n, err := c.ResponseWriter.Write(p)
	if n > 0 {
		c.streamWire.Add(uint64(n))
		sseTelemetry.wireBytes.Add(uint64(n))
	}
	return n, err
}

func (c *wireCounterWriter) Flush() error {
	return http.NewResponseController(c.ResponseWriter).Flush()
}

func (c *wireCounterWriter) FlushError() error {
	return http.NewResponseController(c.ResponseWriter).Flush()
}

func (c *wireCounterWriter) Unwrap() http.ResponseWriter {
	return c.ResponseWriter
}

type streamWriter struct {
	http.ResponseWriter
	mu         sync.Mutex
	wireTarget io.Writer
	compressor io.WriteCloser
	encoding   string
	counted    bool
	closed     bool

	rawBytes   atomic.Uint64
	wireBytes  atomic.Uint64
	keepalives atomic.Uint64
}

func (w *streamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeLocked(p)
}

func (w *streamWriter) writeLocked(p []byte) (int, error) {
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	var (
		n   int
		err error
	)
	if w.compressor != nil {
		n, err = w.compressor.Write(p)
	} else {
		n, err = w.wireTarget.Write(p)
	}
	if n > 0 {
		w.rawBytes.Add(uint64(n))
		sseTelemetry.rawBytes.Add(uint64(n))
	}
	return n, err
}

func (w *streamWriter) writeAndFlush(p []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.writeLocked(p); err != nil {
		return err
	}
	return w.flushErrorLocked()
}

func (w *streamWriter) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushCompressorLocked()
}

func (w *streamWriter) flushCompressorLocked() error {
	if w.closed {
		return nil
	}
	if f, ok := w.compressor.(errFlusher); ok {
		return f.Flush()
	}
	return nil
}

func (w *streamWriter) flushErrorLocked() error {
	if w.closed {
		return io.ErrClosedPipe
	}
	return errors.Join(w.flushCompressorLocked(), http.NewResponseController(w.ResponseWriter).Flush())
}

func (w *streamWriter) FlushError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushErrorLocked()
}

func (w *streamWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *streamWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true

	var compressErr error
	if w.compressor != nil {
		compressErr = w.compressor.Close()
		w.compressor = nil
	}
	flushErr := http.NewResponseController(w.ResponseWriter).Flush()
	if w.counted {
		sseTelemetry.lifecycleMu.Lock()
		sseTelemetry.closed++
		sseTelemetry.active--
		sseTelemetry.lifecycleMu.Unlock()
	}
	return errors.Join(compressErr, flushErr)
}
