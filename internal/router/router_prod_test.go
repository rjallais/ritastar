//go:build !dev

package router_test

import (
	"compress/gzip"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"ritastar/internal/config"
	"ritastar/internal/features/board"
	"ritastar/internal/router"
	"ritastar/internal/static"

	"github.com/andybalholm/brotli"
)

func TestRouterPrecompressedStaticAndTelemetry(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	svc := board.NewService(nil, nil, log)
	authSvc, sessions := newTestAuthFixture(t)

	h, err := router.New(router.Options{
		Config:   config.Config{Env: string(config.EnvProd), Telemetry: true},
		BootID:   "boot-prod-static",
		Board:    svc,
		Auth:     authSvc,
		Sessions: sessions,
		Logger:   log,
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}
	adminCookies := registerSessionCookies(t, h, "admin@example.com", "Admin", "admin-pass-123")

	// Pre-compressed static assets pass cleanly through router middleware without double compression.
	jsURL := static.Path("vendor/datastar.js")
	brReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, jsURL, nil)
	brReq.Header.Set("Accept-Encoding", "br, gzip")
	brRec := httptest.NewRecorder()
	h.ServeHTTP(brRec, brReq)
	if brRec.Code != http.StatusOK || brRec.Header().Get("Content-Encoding") != "br" {
		t.Fatalf("static br status=%d Content-Encoding=%q, want 200/br", brRec.Code, brRec.Header().Get("Content-Encoding"))
	}
	brDecoded, err := io.ReadAll(brotli.NewReader(brRec.Body))
	if err != nil || !strings.Contains(string(brDecoded), "datastar") {
		t.Fatalf("failed to decode static br payload (err=%v len=%d)", err, len(brDecoded))
	}

	gzReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, jsURL, nil)
	gzReq.Header.Set("Accept-Encoding", "br;q=0, gzip")
	gzRec := httptest.NewRecorder()
	h.ServeHTTP(gzRec, gzReq)
	if gzRec.Code != http.StatusOK || gzRec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("static gzip status=%d Content-Encoding=%q, want 200/gzip", gzRec.Code, gzRec.Header().Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(gzRec.Body)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	gzDecoded, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil || string(gzDecoded) != string(brDecoded) {
		t.Fatalf("decoded gzip static asset mismatch (err=%v)", err)
	}

	reqOn := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/telemetry", nil)
	for _, c := range adminCookies {
		reqOn.AddCookie(c)
	}
	recOn := httptest.NewRecorder()
	h.ServeHTTP(recOn, reqOn)
	if recOn.Code != http.StatusOK {
		t.Fatalf("/debug/telemetry status = %d, want 200", recOn.Code)
	}
	var snap router.TelemetrySnapshot
	if err := json.Unmarshal(recOn.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode telemetry JSON: %v", err)
	}
	if snap.Static.Assets < 4 || snap.Static.BrotliBytes == 0 || snap.Static.ZstdBytes == 0 || snap.Static.BrotliBytes >= snap.Static.RawBytes || snap.Static.ZstdBytes >= snap.Static.RawBytes {
		t.Fatalf("unexpected prod telemetry Static snapshot: %+v", snap.Static)
	}
}
