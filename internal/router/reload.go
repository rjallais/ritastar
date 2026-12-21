package router

import (
	"context"
	"sync"
)

// ReloadHub notifies connected dev browsers to reload when static assets change.
type ReloadHub struct {
	mu      sync.Mutex
	gen     uint64
	changed chan struct{}
}

// NewReloadHub constructs a ready dev reload hub.
func NewReloadHub() *ReloadHub {
	return &ReloadHub{
		changed: make(chan struct{}),
	}
}

// Trigger wakes all connected /hotreload SSE listeners.
func (h *ReloadHub) Trigger() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gen++
	close(h.changed)
	h.changed = make(chan struct{})
}

// Subscribe returns the current reload notification channel.
func (h *ReloadHub) Subscribe() <-chan struct{} {
	h.mu.Lock()
	ch := h.changed
	h.mu.Unlock()
	return ch
}

// Wait blocks until Trigger is called or ctx is canceled.
func (h *ReloadHub) Wait(ctx context.Context) error {
	ch := h.Subscribe()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}
