package board

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"ritastar/internal/features/board/pages"
	"ritastar/internal/httpencode"
)

const (
	maxCachedBoardRenders = 24
	maxCachedGuestPages   = 96
	maxCachedPageBytes    = 256 << 10
	sharedRenderTimeout   = 5 * time.Second
)

// RenderCacheStats reports single-flight board render cache counters.
type RenderCacheStats struct {
	Hits   uint64 `json:"hits"`
	Misses uint64 `json:"misses"`
	Waits  uint64 `json:"waits"`
}

type renderedBoard struct {
	HTML   string
	Digest string
	Seq    uint64
	Gen    uint64
	Src    uint64
	Epoch  uint64
}

func (r renderedBoard) cachedBytes() int { return len(r.HTML) }

type renderedGuestPage struct {
	body []byte
	etag string
}

func (r renderedGuestPage) cachedBytes() int { return len(r.body) }

func renderBoardRegion(ctx context.Context, view pages.BoardView, gen, src uint64) (renderedBoard, error) {
	buf := httpencode.AcquireBuffer()
	defer httpencode.ReleaseBuffer(buf)
	if err := pages.BoardRegion(view, view.CheckpointSeq, gen, src).Render(ctx, buf); err != nil {
		return renderedBoard{}, err
	}
	sum := sha256.Sum256(buf.Bytes())
	return renderedBoard{
		HTML:   buf.String(),
		Digest: hex.EncodeToString(sum[:]),
		Seq:    view.CheckpointSeq,
		Gen:    gen,
		Src:    src,
		Epoch:  view.StreamEpoch,
	}, nil
}

type flight[V any] struct {
	ready chan struct{}
	val   V
	err   error
}

// flightCache deduplicates concurrent snapshot/render work per key so N SSE viewers
// woken by one projection share a single SQLite read and templ render.
type flightCache[K comparable, V any] struct {
	mu     sync.Mutex
	max    int
	m      map[K]*flight[V]
	hits   atomic.Uint64
	misses atomic.Uint64
	waits  atomic.Uint64
}

func newFlightCache[K comparable, V any]() *flightCache[K, V] {
	return newFlightCacheWithCap[K, V](maxCachedBoardRenders)
}

func newFlightCacheWithCap[K comparable, V any](maxEntries int) *flightCache[K, V] {
	if maxEntries <= 0 {
		maxEntries = maxCachedBoardRenders
	}
	return &flightCache[K, V]{
		max: maxEntries,
		m:   make(map[K]*flight[V], maxEntries),
	}
}

func (c *flightCache[K, V]) get(ctx context.Context, key K, fn func(context.Context) (V, error)) (V, error) {
	val, _, err := c.getWithHit(ctx, key, fn)
	return val, err
}

func (c *flightCache[K, V]) getWithHit(ctx context.Context, key K, fn func(context.Context) (V, error)) (V, bool, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if c == nil {
		val, err := fn(ctx)
		return val, false, err
	}

	c.mu.Lock()
	if e, ok := c.m[key]; ok {
		c.mu.Unlock()
		select {
		case <-e.ready:
		default:
			c.waits.Add(1)
			select {
			case <-e.ready:
			case <-ctx.Done():
				return zero, false, ctx.Err()
			}
		}
		if e.err != nil {
			c.misses.Add(1)
			return zero, false, e.err
		}
		c.hits.Add(1)
		return e.val, true, nil
	}

	e := &flight[V]{ready: make(chan struct{})}
	c.m[key] = e
	c.mu.Unlock()

	c.misses.Add(1)
	// The shared fill runs independently of the initiating request (it keeps
	// its own timeout), so every caller, including the one that started the
	// miss, can stop waiting when its own context ends.
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sharedRenderTimeout)
	go func() {
		defer cancel()
		c.fill(key, e, readCtx, fn)
	}()
	select {
	case <-e.ready:
	case <-ctx.Done():
		return zero, false, ctx.Err()
	}
	if e.err != nil {
		return zero, false, e.err
	}
	return e.val, false, nil
}

// fill computes one flight's value, publishes it to waiters, and trims the
// cache. A panic in fn is converted into the flight's error so the cache
// never leaves an unpublished flight behind.
func (c *flightCache[K, V]) fill(key K, e *flight[V], readCtx context.Context, fn func(context.Context) (V, error)) {
	done := false
	defer func() {
		if !done {
			rec := recover()
			e.err = fmt.Errorf("render cache panic: %v", rec)
			c.mu.Lock()
			if cur, ok := c.m[key]; ok && cur == e {
				delete(c.m, key)
			}
			c.mu.Unlock()
			close(e.ready)
		}
	}()
	e.val, e.err = fn(readCtx)
	if e.err == nil && readCtx.Err() != nil {
		e.err = readCtx.Err()
	}
	done = true

	// Remove failed and oversized entries from the map BEFORE publishing
	// the result: a lookup that slips in between close(ready) and the
	// deletion would otherwise take the existing-flight branch and receive
	// the stored error (or oversized value) as a hit. Waiters already
	// holding this flight pointer still receive the result normally.
	oversized := false
	if e.err == nil {
		if sized, ok := any(e.val).(interface{ cachedBytes() int }); ok && sized.cachedBytes() > maxCachedPageBytes {
			oversized = true
		}
	}
	c.mu.Lock()
	if e.err != nil || oversized {
		if cur, ok := c.m[key]; ok && cur == e {
			delete(c.m, key)
		}
	} else {
		// Evict before publishing so a successful fill is never visible
		// above the cap. Waiters already holding this flight still receive it.
		for k, existing := range c.m {
			if len(c.m) <= c.max {
				break
			}
			if existing == e {
				continue
			}
			select {
			case <-existing.ready:
				delete(c.m, k)
			default:
			}
		}
	}
	close(e.ready)
	c.mu.Unlock()
}

func (c *flightCache[K, V]) stats() RenderCacheStats {
	if c == nil {
		return RenderCacheStats{}
	}
	return RenderCacheStats{
		Hits:   c.hits.Load(),
		Misses: c.misses.Load(),
		Waits:  c.waits.Load(),
	}
}
