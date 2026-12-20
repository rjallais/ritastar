package testkit_test

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"

	"ritastar/internal/testkit"
)

func TestKitAppAndClients(t *testing.T) {
	app := testkit.New(t, testkit.Options{Telemetry: true})

	guest := app.NewClient(t)
	guest.Get("/").RequireStatus(http.StatusOK).RequireNotContains(`id="new-item-form"`)
	guest.PostDatastar("/board/items", map[string]string{"title": "Blocked"}).RequireStatus(http.StatusUnauthorized)

	admin := app.RegisterClient(t, "admin@example.com", "Admin User", "admin-pass-123")
	admin.Get("/debug/telemetry").RequireStatus(http.StatusOK)

	sse := guest.OpenSSE(t.Context(), "/board/stream")
	sse.WaitContains("No items projected yet.", 3*time.Second)

	admin.PostDatastar("/board/items", map[string]string{"title": "TestKit SSE item", "actor": "spoofed"}).
		RequireStatus(http.StatusOK)
	sse.WaitContains("TestKit SSE item", 3*time.Second)

	relogged := app.LoginClient(t, "admin@example.com", "admin-pass-123")
	relogged.Get("/debug/telemetry").RequireStatus(http.StatusOK)
	relogged.PostForm("/logout", url.Values{}).RequireStatus(http.StatusSeeOther)
	relogged.Get("/debug/telemetry").RequireStatus(http.StatusUnauthorized)
}

func TestKitExplicitCloseDrainsBackgroundSSE(t *testing.T) {
	app := testkit.New(t, testkit.Options{})
	sse := app.NewClient(t).OpenSSE(context.Background(), "/board/stream")
	sse.WaitContains("No items projected yet.", 3*time.Second)

	done := make(chan struct{})
	go func() {
		defer close(done)
		app.Close()
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("app.Close() hung while background SSE stream was active")
	}
}
