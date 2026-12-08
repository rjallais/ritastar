package events

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
)

// EnsureEventStore returns an existing Rita event store or creates it when missing.
func EnsureEventStore(ctx context.Context, mgr *rita.Manager, cfg rita.EventStoreConfig) (*rita.EventStore, error) {
	es, err := mgr.GetEventStore(ctx, cfg.Name)
	if err == nil {
		return es, nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, fmt.Errorf("lookup event store %q: %w", cfg.Name, err)
	}

	es, err = mgr.CreateEventStore(ctx, cfg)
	if err != nil {
		// Guard against a startup race where another instance created it concurrently.
		if existing, getErr := mgr.GetEventStore(ctx, cfg.Name); getErr == nil {
			return existing, nil
		}
		return nil, fmt.Errorf("create event store %q: %w", cfg.Name, err)
	}
	return es, nil
}
