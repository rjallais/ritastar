//go:build dev

package static

import (
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/a-h/templ"
)

const devStaticDir = "internal/static/files"

// Path returns the browser URL for a static asset. In dev builds, URLs avoid
// content hashes so edited CSS/JS reloads directly from disk.
func Path(name string) string {
	clean := cleanAssetPath(name)
	if clean == "" {
		return "/static/"
	}
	parts := strings.Split(clean, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return "/static/" + strings.Join(parts, "/")
}

// Handler serves static files from disk during development when available,
// falling back to embedded assets otherwise.
func Handler() http.Handler {
	var fsys http.FileSystem = http.FS(subFilesFS())
	if info, err := os.Stat(devStaticDir); err == nil && info.IsDir() {
		fsys = http.Dir(devStaticDir)
	}
	fs := http.StripPrefix("/static/", http.FileServer(fsys))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		req := r
		if r.Method != http.MethodGet && r.Header.Get("Range") != "" {
			req = r.Clone(r.Context())
			req.Header.Del("Range")
		}
		fs.ServeHTTP(w, req)
	})
}

// InlineCSS returns a <style> component reading live from disk during development when available.
func InlineCSS(name string) templ.Component {
	clean := cleanAssetPath(name)
	if raw, err := os.ReadFile(filepath.Join(devStaticDir, filepath.FromSlash(clean))); err == nil {
		return inlineStyleComponent(clean, raw)
	}
	if raw, err := fs.ReadFile(subFilesFS(), clean); err == nil {
		return inlineStyleComponent(clean, raw)
	}
	return templ.NopComponent
}

// AssetVersion returns a live file-mtime version in dev builds so inlined CSS edits invalidate caches.
func AssetVersion(name string) string {
	clean := cleanAssetPath(name)
	if info, err := os.Stat(filepath.Join(devStaticDir, filepath.FromSlash(clean))); err == nil {
		return fmt.Sprintf("%x-%x", info.Size(), info.ModTime().UnixNano())
	}
	return clean
}

// CurrentStats reports live static file count and uncompressed byte size in dev builds.
func CurrentStats() Stats {
	var fsys fs.FS = subFilesFS()
	if info, err := os.Stat(devStaticDir); err == nil && info.IsDir() {
		fsys = os.DirFS(devStaticDir)
	}
	var stats Stats
	_ = fs.WalkDir(fsys, ".", func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return nil
		}
		stats.Assets++
		stats.RawBytes += info.Size()
		return nil
	})
	return stats
}
