//go:build !dev

package static

import (
	"bytes"
	"compress/gzip"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"ritastar/internal/httpencode"

	"github.com/a-h/templ"
	"github.com/andybalholm/brotli"
	"github.com/benbjohnson/hashfs"
	"github.com/klauspost/compress/zstd"
)

var hashedFS = hashfs.NewFS(subFilesFS())

type precompressedAsset struct {
	name   string
	hashed string
	ctype  string
	raw    []byte
	br     []byte
	zstd   []byte
	gz     []byte
	inline templ.Component
}

type staticBundle struct {
	byHashed map[string]*precompressedAsset
	byClean  map[string]*precompressedAsset
	stats    Stats
}

var loadStaticBundle = sync.OnceValue(func() staticBundle {
	fsys := subFilesFS()
	bundle := staticBundle{
		byHashed: make(map[string]*precompressedAsset),
		byClean:  make(map[string]*precompressedAsset),
	}

	zenc, _ := zstd.NewWriter(nil,
		zstd.WithWindowSize(1<<16),
		zstd.WithEncoderLevel(zstd.SpeedBestCompression),
		zstd.WithEncoderConcurrency(1),
	)
	if zenc != nil {
		defer func() { _ = zenc.Close() }()
	}

	_ = fs.WalkDir(fsys, ".", func(relPath string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		raw, readErr := fs.ReadFile(fsys, relPath)
		if readErr != nil {
			return nil
		}

		hashedPath := hashedFS.HashName(relPath)
		br := compressBrotliBest(raw)
		zs := compressZstdBest(zenc, raw)
		gz := compressGzipBest(raw)

		ctype := mime.TypeByExtension(path.Ext(relPath))
		if ctype == "" {
			ctype = http.DetectContentType(raw)
		}
		asset := &precompressedAsset{
			name:   path.Base(relPath),
			hashed: hashedPath,
			ctype:  ctype,
			raw:    raw,
			br:     br,
			zstd:   zs,
			gz:     gz,
		}
		if path.Ext(relPath) == ".css" {
			asset.inline = inlineStyleComponent(relPath, raw)
		}
		bundle.byHashed[hashedPath] = asset
		bundle.byClean[cleanAssetPath(relPath)] = asset

		bundle.stats.Assets++
		bundle.stats.RawBytes += int64(len(raw))
		if br != nil {
			bundle.stats.BrotliBytes += int64(len(br))
		} else {
			bundle.stats.BrotliBytes += int64(len(raw))
		}
		if zs != nil {
			bundle.stats.ZstdBytes += int64(len(zs))
		} else {
			bundle.stats.ZstdBytes += int64(len(raw))
		}
		if gz != nil {
			bundle.stats.GzipBytes += int64(len(gz))
		} else {
			bundle.stats.GzipBytes += int64(len(raw))
		}
		return nil
	})

	return bundle
})

func compressZstdBest(w *zstd.Encoder, raw []byte) []byte {
	if w == nil {
		return nil
	}
	out := w.EncodeAll(raw, nil)
	if len(out) >= len(raw) {
		return nil
	}
	return out
}

func compressBrotliBest(raw []byte) []byte {
	var buf bytes.Buffer
	w := brotli.NewWriterOptions(&buf, brotli.WriterOptions{Quality: 11, LGWin: 16})
	if _, err := w.Write(raw); err != nil {
		return nil
	}
	if err := w.Close(); err != nil {
		return nil
	}
	if buf.Len() >= len(raw) {
		return nil
	}
	return buf.Bytes()
}

func compressGzipBest(raw []byte) []byte {
	var buf bytes.Buffer
	w, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil
	}
	if _, err := w.Write(raw); err != nil {
		return nil
	}
	if err := w.Close(); err != nil {
		return nil
	}
	if buf.Len() >= len(raw) {
		return nil
	}
	return buf.Bytes()
}

// Path returns the content-hashed browser URL for a static asset in production builds.
func Path(name string) string {
	return "/static/" + hashedFS.HashName(cleanAssetPath(name))
}

// InlineCSS returns a <style> component containing the embedded stylesheet's raw CSS.
func InlineCSS(name string) templ.Component {
	if asset, ok := loadStaticBundle().byClean[cleanAssetPath(name)]; ok && asset.inline != nil {
		return asset.inline
	}
	return templ.NopComponent
}

// AssetVersion returns a stable cache-busting identifier for name in production builds.
func AssetVersion(name string) string {
	return hashedFS.HashName(cleanAssetPath(name))
}

// CurrentStats reports embedded static asset count and raw vs pre-compressed byte totals.
func CurrentStats() Stats {
	return loadStaticBundle().stats
}

// Handler serves embedded static assets with pre-compressed Brotli/Gzip payloads and
// immutable caching headers via hashfs.
func Handler() http.Handler {
	bundle := loadStaticBundle()
	fallback := http.StripPrefix("/static/", hashfs.FileServer(hashedFS))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/static/") {
			http.NotFound(w, r)
			return
		}
		rel := strings.TrimPrefix(path.Clean("/"+strings.TrimPrefix(r.URL.Path, "/static/")), "/")
		if asset, ok := bundle.byHashed[rel]; ok {
			servePrecompressedAsset(w, r, asset)
			return
		}
		f, err := hashedFS.Open(rel)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		_ = f.Close()
		httpencode.VaryAcceptEncoding(w.Header())
		if _, ok := httpencode.Negotiate(r.Header.Values("Accept-Encoding"), []string{"identity"}); !ok {
			http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
			return
		}
		req := r
		if r.Method != http.MethodGet && r.Header.Get("Range") != "" {
			req = r.Clone(r.Context())
			req.Header.Del("Range")
		}
		fallback.ServeHTTP(w, req)
	})
}

func servePrecompressedAsset(w http.ResponseWriter, r *http.Request, asset *precompressedAsset) {
	h := w.Header()
	httpencode.VaryAcceptEncoding(h)
	httpencode.Vary(h, "Range")

	req := r
	stripRange := func() {
		if req == r {
			req = r.Clone(r.Context())
		}
		req.Header.Del("Range")
	}
	body := asset.raw
	encoding := "identity"
	rangeHeader := r.Header.Get("Range")
	isRange := r.Method == http.MethodGet && strings.HasPrefix(rangeHeader, "bytes=")
	if rangeHeader != "" && !isRange {
		stripRange()
	}
	if isRange {
		if _, ok := httpencode.Negotiate(r.Header.Values("Accept-Encoding"), []string{"identity"}); !ok {
			isRange = false
			stripRange()
		}
	}
	if !isRange {
		candidates := make([]string, 0, 4)
		if asset.br != nil {
			candidates = append(candidates, "br")
		}
		if asset.zstd != nil {
			candidates = append(candidates, "zstd")
		}
		if asset.gz != nil {
			candidates = append(candidates, "gzip")
		}
		candidates = append(candidates, "identity")

		var ok bool
		encoding, ok = httpencode.Negotiate(r.Header.Values("Accept-Encoding"), candidates)
		if !ok {
			http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
			return
		}
	}

	if asset.ctype != "" {
		h.Set("Content-Type", asset.ctype)
	}
	h.Set("Cache-Control", "public, max-age=31536000, immutable")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("ETag", strconv.Quote(path.Base(asset.hashed)+"-"+encoding))

	switch encoding {
	case "br":
		body = asset.br
		h.Set("Content-Encoding", "br")
	case "zstd":
		body = asset.zstd
		h.Set("Content-Encoding", "zstd")
	case "gzip":
		body = asset.gz
		h.Set("Content-Encoding", "gzip")
	}
	if !isRange && r.Header.Get("If-Match") == "" && r.Header.Get("If-Unmodified-Since") == "" {
		// net/http's ServeContent skips Content-Length when Content-Encoding is pre-set,
		// so set it explicitly for full responses.
		h.Set("Content-Length", strconv.Itoa(len(body)))
	}

	http.ServeContent(w, req, asset.name, time.Time{}, bytes.NewReader(body))
}
