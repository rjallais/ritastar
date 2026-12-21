package router_test

import (
	"log/slog"
	"testing"

	"ritastar/internal/config"
	"ritastar/internal/router"
)

func TestNewRejectsNilBoard(t *testing.T) {
	h, err := router.New(router.Options{
		Config: config.Config{Env: string(config.EnvProd)},
		Logger: slog.New(slog.DiscardHandler),
	})
	if err == nil {
		t.Fatalf("router.New without Board = (%v, nil), want error", h)
	}
}
