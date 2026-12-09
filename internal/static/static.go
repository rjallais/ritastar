package static

import (
	"embed"
	"html"
	"io/fs"
	"path"
	"strings"

	"github.com/a-h/templ"
)

//go:embed files
var embeddedFiles embed.FS

func subFilesFS() fs.FS {
	sub, err := fs.Sub(embeddedFiles, "files")
	if err != nil {
		panic(err)
	}
	return sub
}

// Stats summarizes static asset inventory and pre-compressed payload sizes.
type Stats struct {
	Assets      int   `json:"assets"`
	RawBytes    int64 `json:"raw_bytes"`
	BrotliBytes int64 `json:"brotli_bytes"`
	ZstdBytes   int64 `json:"zstd_bytes"`
	GzipBytes   int64 `json:"gzip_bytes"`
}

func cleanAssetPath(name string) string {
	return strings.TrimPrefix(path.Clean("/"+name), "/")
}

func inlineStyleComponent(name string, raw []byte) templ.Component {
	css := string(raw)
	if strings.Contains(strings.ToLower(css), "</style") {
		return templ.Raw(`<link rel="stylesheet" href="` + html.EscapeString(Path(name)) + `"/>`)
	}
	return templ.Raw("<style>" + css + "</style>")
}
