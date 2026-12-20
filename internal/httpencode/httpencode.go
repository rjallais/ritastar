package httpencode

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

const (
	maxPooledBufferCap = 256 << 10
	maxHTMLSplitScan   = 32 << 10
)

var (
	// StaticOrder prefers smallest precompressed payloads (br > zstd > gzip > identity).
	StaticOrder = []string{"br", "zstd", "gzip", "identity"}
	// LiveOrder prefers fastest dynamic encoder (zstd > br > gzip > identity).
	LiveOrder = []string{"zstd", "br", "gzip", "identity"}
	// StreamOrder keeps Brotli first for shared-window long-lived SSE streams.
	StreamOrder = []string{"br", "zstd", "gzip", "deflate", "identity"}
)

var renderBuffers = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

// AcquireBuffer returns a reset bytes.Buffer from the pool.
func AcquireBuffer() *bytes.Buffer {
	buf := renderBuffers.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

// ReleaseBuffer returns buf to the pool if its capacity is within maxPooledBufferCap.
func ReleaseBuffer(buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	if buf.Cap() <= maxPooledBufferCap {
		buf.Reset()
		renderBuffers.Put(buf)
	}
}

// Negotiate selects the best content encoding from order according to RFC 9110 Accept-Encoding rules.
func Negotiate(headerValues []string, order []string) (string, bool) {
	if len(headerValues) == 0 || strings.TrimSpace(strings.Join(headerValues, ",")) == "" {
		return "identity", true
	}

	qualities := make(map[string]float64)
	wildcardQuality := -1.0
	for _, value := range headerValues {
		for item := range strings.SplitSeq(value, ",") {
			parts := strings.Split(item, ";")
			name := strings.ToLower(strings.TrimSpace(parts[0]))
			if name == "" {
				continue
			}

			quality := 1.0
			for _, param := range parts[1:] {
				key, val, found := strings.Cut(strings.TrimSpace(param), "=")
				if found && strings.EqualFold(strings.TrimSpace(key), "q") {
					quality = parseQuality(strings.TrimSpace(val))
					break
				}
			}

			if name == "*" {
				if quality > wildcardQuality {
					wildcardQuality = quality
				}
				continue
			}
			if previous, exists := qualities[name]; !exists || quality > previous {
				qualities[name] = quality
			}
		}
	}

	const implicitIdentityFallback = 0.0005

	bestEncoding := ""
	bestQuality := 0.0
	for _, candidate := range order {
		q, explicit := qualities[candidate]
		if !explicit {
			if candidate == "identity" {
				switch {
				case wildcardQuality == 0:
					q = 0
				case wildcardQuality > 0:
					q = wildcardQuality
				default:
					q = implicitIdentityFallback
				}
			} else {
				q = wildcardQuality
			}
		}
		if q > bestQuality {
			bestEncoding = candidate
			bestQuality = q
		}
	}
	if bestQuality <= 0 {
		return "", false
	}
	return bestEncoding, true
}

func parseQuality(raw string) float64 {
	if raw == "1" || raw == "1." {
		return 1
	}
	if raw == "0" || raw == "0." {
		return 0
	}
	whole, fraction, hasFraction := strings.Cut(raw, ".")
	if !hasFraction || len(fraction) > 3 {
		return 0
	}
	for _, digit := range fraction {
		if digit < '0' || digit > '9' {
			return 0
		}
	}
	if whole == "1" {
		for _, digit := range fraction {
			if digit != '0' {
				return 0
			}
		}
		return 1
	}
	if whole != "0" {
		return 0
	}
	quality, err := strconv.ParseFloat(raw, 64)
	if err != nil || quality < 0 || quality > 1 {
		return 0
	}
	return quality
}

// VaryAcceptEncoding adds Accept-Encoding to Vary without removing existing values.
func VaryAcceptEncoding(h http.Header) {
	Vary(h, "Accept-Encoding")
}

// Vary adds token to the Vary header if not already present (case-insensitive) or covered by "*".
func Vary(h http.Header, token string) {
	for _, existing := range h.Values("Vary") {
		for part := range strings.SplitSeq(existing, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "*" || strings.EqualFold(trimmed, token) {
				return
			}
		}
	}
	h.Add("Vary", token)
}

// WeakETag returns a weak ETag (`W/"<hex>"`) computed from the SHA-256 digest of body.
func WeakETag(body []byte) string {
	sum := sha256.Sum256(body)
	return `W/` + strconv.Quote(hex.EncodeToString(sum[:16]))
}

// MatchesETag reports whether any If-None-Match header value matches etag (ignoring W/ weak prefix).
func MatchesETag(ifNoneMatch []string, etag string) bool {
	target := strings.TrimPrefix(strings.TrimSpace(etag), "W/")
	if target == "" {
		return false
	}
	for _, header := range ifNoneMatch {
		for _, tag := range splitQuotedETags(header) {
			if tag == "*" {
				return true
			}
			if strings.TrimPrefix(tag, "W/") == target {
				return true
			}
		}
	}
	return false
}

func splitQuotedETags(header string) []string {
	var tags []string
	inQuotes := false
	start := 0
	for i := 0; i < len(header); i++ {
		c := header[i]
		if c == '"' {
			inQuotes = !inQuotes
			continue
		}
		if c == ',' && !inQuotes {
			if t := strings.TrimSpace(header[start:i]); t != "" {
				tags = append(tags, t)
			}
			start = i + 1
		}
	}
	if t := strings.TrimSpace(header[start:]); t != "" {
		tags = append(tags, t)
	}
	return tags
}

// WriteEncoded writes a pre-encoded response body with Content-Encoding and Content-Length,
// skipping the body for HEAD requests.
func WriteEncoded(w http.ResponseWriter, r *http.Request, status int, coding string, body []byte) error {
	if coding != "" && coding != "identity" {
		w.Header().Set("Content-Encoding", coding)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r.Method == http.MethodHead {
		return nil
	}
	n, err := w.Write(body)
	if err == nil && n != len(body) {
		return io.ErrShortWrite
	}
	return err
}

// EncoderOptions configures pooled Brotli, Zstandard, and Gzip encoders.
type EncoderOptions struct {
	BrotliQuality int
	BrotliWindow  int
	ZstdLevel     zstd.EncoderLevel
	ZstdWindow    int
	GzipLevel     int
	Parallel      int
}

// Encoders provides bounded, concurrency-safe Brotli, Zstandard, and Gzip encoding.
type Encoders struct {
	br      chan *brotli.Writer
	zstd    *zstd.Encoder
	zstdSem chan struct{}
	gzip    chan *gzip.Writer
}

// NewEncoders constructs pooled encoders with bounded concurrency.
func NewEncoders(opts EncoderOptions) (*Encoders, error) {
	parallel := opts.Parallel
	if parallel <= 0 {
		parallel = min(8, max(1, runtime.GOMAXPROCS(0)))
	}
	brWin := opts.BrotliWindow
	if brWin <= 0 {
		brWin = 17
	}
	zWin := opts.ZstdWindow
	if zWin <= 0 {
		zWin = 17
	} else if zWin > 23 {
		// Browsers cap HTTP zstd window size at 8 MiB (2^23).
		zWin = 23
	}
	gzLevel := opts.GzipLevel
	if gzLevel == 0 {
		gzLevel = gzip.DefaultCompression
	}

	brQuality := opts.BrotliQuality
	if brQuality <= 0 {
		brQuality = 5
	}
	zLevel := opts.ZstdLevel
	if zLevel <= 0 {
		zLevel = zstd.SpeedDefault
	}
	if _, err := gzip.NewWriterLevel(io.Discard, gzLevel); err != nil {
		return nil, err
	}

	z, err := zstd.NewWriter(nil,
		zstd.WithWindowSize(1<<zWin),
		zstd.WithEncoderLevel(zLevel),
		zstd.WithEncoderConcurrency(parallel),
	)
	if err != nil {
		return nil, err
	}

	writers := make(chan *brotli.Writer, parallel)
	for range parallel {
		writers <- brotli.NewWriterOptions(io.Discard, brotli.WriterOptions{
			Quality: brQuality,
			LGWin:   brWin,
		})
	}

	gzWriters := make(chan *gzip.Writer, parallel)
	for range parallel {
		w, err := gzip.NewWriterLevel(io.Discard, gzLevel)
		if err != nil {
			_ = z.Close()
			return nil, err
		}
		gzWriters <- w
	}

	return &Encoders{
		br:      writers,
		zstd:    z,
		zstdSem: make(chan struct{}, parallel),
		gzip:    gzWriters,
	}, nil
}

// Close releases the underlying Zstandard encoder resources.
func (e *Encoders) Close() error {
	if e == nil || e.zstd == nil {
		return nil
	}
	return e.zstd.Close()
}

// Encode compresses raw using coding ("br", "zstd", "gzip", or "identity").
func (e *Encoders) Encode(coding string, raw []byte) ([]byte, error) {
	return e.encode(context.Background(), coding, raw)
}

func (e *Encoders) encode(ctx context.Context, coding string, raw []byte) ([]byte, error) {
	switch coding {
	case "identity", "":
		return raw, nil
	case "zstd":
		select {
		case e.zstdSem <- struct{}{}:
			defer func() { <-e.zstdSem }()
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return e.zstd.EncodeAll(raw, nil), nil
	case "br":
		return e.encodeBrotli(ctx, raw, 0)
	case "gzip":
		return e.encodeGzip(ctx, raw)
	default:
		return nil, errors.New("unsupported encoding: " + coding)
	}
}

// EncodeHTML compresses HTML with an early decodable frame so the browser can parse and paint
// above-the-fold content (inline CSS + main heading) before the full document finishes arriving.
// Pool/permit acquisition observes ctx: if ctx expires while every Brotli,
// gzip, or Zstandard worker slot is in use, EncodeHTML returns ctx.Err()
// instead of waiting past the caller's deadline (compression already in
// progress is not interrupted).
func (e *Encoders) EncodeHTML(ctx context.Context, coding string, raw, flushMarker []byte, firstFrame int) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if coding == "identity" || coding == "" {
		return raw, nil
	}
	if coding == "br" && len(flushMarker) > 0 {
		if before, _, found := bytes.Cut(raw, flushMarker); found {
			return e.encodeBrotli(ctx, raw, len(before)+len(flushMarker))
		}
	}
	if coding == "zstd" {
		splitAt := firstFrame
		if splitAt <= 0 {
			splitAt = 8 << 10
		}
		if len(flushMarker) > 0 {
			if before, _, found := bytes.Cut(raw, flushMarker); found {
				end := len(before) + len(flushMarker)
				if end > splitAt && end <= maxHTMLSplitScan {
					splitAt = end
				}
			}
		}
		if len(raw) > splitAt {
			select {
			case e.zstdSem <- struct{}{}:
				defer func() { <-e.zstdSem }()
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			first := e.zstd.EncodeAll(raw[:splitAt], nil)
			return e.zstd.EncodeAll(raw[splitAt:], first), nil
		}
	}
	return e.encode(ctx, coding, raw)
}

func (e *Encoders) encodeBrotli(ctx context.Context, raw []byte, flushAt int) ([]byte, error) {
	var buf bytes.Buffer
	var writer *brotli.Writer
	select {
	case writer = <-e.br:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() {
		writer.Reset(io.Discard)
		e.br <- writer
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	writer.Reset(&buf)

	if flushAt > 0 && flushAt < len(raw) {
		if _, err := writer.Write(raw[:flushAt]); err != nil {
			return nil, err
		}
		if err := writer.Flush(); err != nil {
			return nil, err
		}
		raw = raw[flushAt:]
	}

	if n, err := writer.Write(raw); err != nil || n != len(raw) {
		if err != nil {
			return nil, err
		}
		return nil, io.ErrShortWrite
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (e *Encoders) encodeGzip(ctx context.Context, raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	var writer *gzip.Writer
	select {
	case writer = <-e.gzip:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() {
		writer.Reset(io.Discard)
		e.gzip <- writer
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	writer.Reset(&buf)

	if n, err := writer.Write(raw); err != nil || n != len(raw) {
		if err != nil {
			return nil, err
		}
		return nil, io.ErrShortWrite
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
