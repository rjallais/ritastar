package static

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestStaticAssetsServed(t *testing.T) {
	t.Parallel()

	h := Handler()
	for _, asset := range []string{"vendor/datastar.js", "vendor/opui.css", "css/app.css", "assets/favicon.svg"} {
		url := Path(asset)
		if !strings.HasPrefix(url, "/static/") {
			t.Fatalf("expected /static/ prefix for %s, got %q", asset, url)
		}

		req := httptest.NewRequest(http.MethodGet, url, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Fatalf("GET %s returned status=%d bodyLen=%d", url, rec.Code, rec.Body.Len())
		}
	}
}

func TestAppCSSCustomPropertiesDefined(t *testing.T) {
	t.Parallel()

	fsys := subFilesFS()
	vendorCSS, err := fs.ReadFile(fsys, "vendor/opui.css")
	if err != nil {
		t.Fatalf("read vendor/opui.css: %v", err)
	}
	appCSS, err := fs.ReadFile(fsys, "css/app.css")
	if err != nil {
		t.Fatalf("read css/app.css: %v", err)
	}

	commentRe := regexp.MustCompile(`/\*[\s\S]*?\*/`)
	stringRe := regexp.MustCompile(`"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'`)
	defRe := regexp.MustCompile(`(--[a-z0-9-]+)\s*:`)
	defined := make(map[string]struct{})
	for _, src := range [][]byte{vendorCSS, appCSS} {
		stripped := stringRe.ReplaceAll(commentRe.ReplaceAll(src, nil), nil)
		for _, m := range defRe.FindAllSubmatch(stripped, -1) {
			defined[string(m[1])] = struct{}{}
		}
	}

	useRe := regexp.MustCompile(`var\(\s*(--[a-z0-9-]+)\s*([,)])`)
	var missing []string
	appStripped := stringRe.ReplaceAll(commentRe.ReplaceAll(appCSS, nil), nil)
	for _, m := range useRe.FindAllSubmatch(appStripped, -1) {
		if string(m[2]) == "," {
			continue
		}
		name := string(m[1])
		if _, ok := defined[name]; !ok && !slices.Contains(missing, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("css/app.css references undefined custom properties: %v", missing)
	}
}
