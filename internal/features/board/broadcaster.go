package board

import (
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"time"
)

// ErrBroadcasterClosed is returned by unsatisfied broadcaster waits after Close.
var ErrBroadcasterClosed = errors.New("board broadcaster closed")

// DefaultScope identifies the root board read-model invalidation scope.
const DefaultScope = ""

// BroadcasterOption configures a Broadcaster.
type BroadcasterOption func(*Broadcaster)

// WithCoalesceWindow sets the minimum interval between consecutive SSE wakeups
// on a given scope. The first update after an idle gap releases immediately;
// burst updates arriving inside the window coalesce into a single trailing-edge
// wakeup so rapid writes never drop the final state or stampede SSE renders.
func WithCoalesceWindow(d time.Duration) BroadcasterOption {
	return func(b *Broadcaster) {
		if d >= 0 {
			b.coalesceWindow = d
		}
	}
}

// BroadcasterStats reports read-model invalidation and coalescing counters.
type BroadcasterStats struct {
	ActiveScopes int    `json:"active_scopes"`
	Publishes    uint64 `json:"publishes"`
	Releases     uint64 `json:"releases"`
	Coalesced    uint64 `json:"coalesced"`
}

type seqRange struct {
	floor uint64
	seq   uint64
}

type scopeState struct {
	seq         uint64
	pendingSeq  uint64
	gen         uint64
	changed     chan struct{}
	dirty       bool
	lastRelease time.Time
	timer       *time.Timer
	timerEpoch  uint64
	refs        int
	pinned      bool
}

// ScopeSubscription keeps a scoped invalidation channel registered while an SSE
// stream or listener is active and releases non-default scope state on Close.
// A subscription belongs to the broadcaster epoch in which it was created:
// after the broadcaster is closed and reopened (see Reopen), subscriptions
// from the earlier epoch stay closed and report ErrBroadcasterClosed instead
// of silently resuming against the new epoch's scopes.
type ScopeSubscription struct {
	b        *Broadcaster
	scope    string
	epoch    uint64
	closed   bool
	closedCh chan struct{}
	once     sync.Once
}

// State returns the scope's latest released sequence and generation.
func (s *ScopeSubscription) State() (seq, gen uint64) {
	seq, gen, _ = s.StateWithStatus()
	return seq, gen
}

// StateWithStatus is State plus an explicit terminal flag: a closed,
// broadcaster-closed, or epoch-replaced subscription reports closed=true,
// distinct from a valid (0, 0) cursor on a live subscription.
func (s *ScopeSubscription) StateWithStatus() (seq, gen uint64, closed bool) {
	if s == nil || s.b == nil {
		return 0, 0, true
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if s.closed || s.b.closed || s.epoch != s.b.epoch {
		return 0, 0, true
	}
	if st, ok := s.b.scopes[s.scope]; ok {
		return st.seq, st.gen, false
	}
	return 0, 0, false
}

// WaitAfterGen blocks until this scope's generation exceeds afterGen or ctx ends.
func (s *ScopeSubscription) WaitAfterGen(ctx context.Context, afterGen uint64) (seq, gen uint64, err error) {
	if s == nil || s.b == nil {
		return 0, 0, ErrBroadcasterClosed
	}
	return s.b.waitAfterScopeGen(ctx, s.scope, afterGen, s.epoch, true, s)
}

// Close releases this subscription reference. Safe to call multiple times.
func (s *ScopeSubscription) Close() {
	if s == nil || s.b == nil {
		return
	}
	s.once.Do(func() {
		s.b.mu.Lock()
		s.closed = true
		if s.closedCh != nil {
			close(s.closedCh)
		}
		s.b.releaseSubscriptionLocked(s.scope, s.epoch)
		s.b.mu.Unlock()
	})
}

// Broadcaster coordinates real-time read-model updates between the Rita SQLite reactor,
// synchronous progressive-enhancement waiters, and scoped Datastar SSE streams.
type Broadcaster struct {
	mu       sync.Mutex
	epoch    uint64
	gen      uint64
	seq      uint64
	rev      uint64
	replayed uint64
	// replayBaseSeq is the checkpoint sequence at the start of the
	// current replay epoch (0 after BeginReplay/Reset, the seeded
	// checkpoint after Seed): redeliveries of events committed above
	// it were already counted by the apply path in this epoch.
	// liveAppliedFloor..liveAppliedSeq tracks the contiguous range of
	// sequences applied live in this epoch when ordered delivery proves
	// they were counted without retaining every sequence in
	// recordedDeliveries.
	replayBaseSeq      uint64
	liveAppliedFloor   uint64
	liveAppliedSeq     uint64
	priorAppliedRanges []seqRange
	recordedDeliveries map[uint64]struct{}
	suppressBroadcast  bool
	closed             bool
	closedCh           chan struct{}
	coalesceWindow     time.Duration
	projected          chan struct{}
	scopes             map[string]*scopeState

	publishes uint64
	releases  uint64
	coalesced uint64
}

// NewBroadcaster constructs a ready Broadcaster seeded with the initial projected sequence.
func NewBroadcaster(initialSeq uint64, opts ...BroadcasterOption) *Broadcaster {
	b := &Broadcaster{
		seq:              initialSeq,
		replayBaseSeq:    initialSeq,
		liveAppliedFloor: initialSeq,
		liveAppliedSeq:   initialSeq,
		closedCh:         make(chan struct{}),
		projected:        make(chan struct{}),
		scopes: map[string]*scopeState{
			DefaultScope: {
				seq:     initialSeq,
				changed: make(chan struct{}),
			},
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	return b
}

// Close stops any pending coalescing timers cleanly on shutdown.
func (b *Broadcaster) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	close(b.closedCh)
	for _, s := range b.scopes {
		stopScopeTimerLocked(s)
		s.dirty = false
	}
}

// Reopen re-enables publishing after Close. Only a closed-to-open
// transition starts a new subscription epoch: subscriptions created before
// that Close keep reporting ErrBroadcasterClosed and no longer hold scope
// references, while new subscriptions work against the reopened
// broadcaster. When the broadcaster is already open (a restart or replay
// without a preceding Close), existing subscriptions and waits stay bound
// to the current epoch so live streams survive the restart and observe the
// usual replay-completion release. In both cases the revision advances so
// renders cached under pre-restart keys are never served again.
func (b *Broadcaster) Reopen() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		// A closed service has ended the period for exact delivery
		// deduplication. Keep the live-applied ranges for restart
		// validation but reset them to the new epoch baseline so deliveries
		// after the reopen are deduplicated by this epoch's history
		// alone: a sequence retained from the previous epoch must not be
		// deduped here (it is re-delivered to the new consumer and counts
		// once toward replayTarget), and it must not be double counted
		// either once the new epoch tracks it.
		if !b.suppressBroadcast {
			clear(b.recordedDeliveries)
			b.liveAppliedFloor = b.seq
			b.liveAppliedSeq = b.seq
			b.priorAppliedRanges = nil
		}
		b.epoch++
		b.closed = false
		b.closedCh = make(chan struct{})
		for scope, s := range b.scopes {
			stopScopeTimerLocked(s)
			s.dirty = false
			s.refs = 0
			if scope != DefaultScope {
				// The owners are epoch-invalidated and their deferred Close is
				// a no-op in the new epoch, so nothing else can ever remove
				// these entries (scope names can be client-supplied).
				delete(b.scopes, scope)
			}
		}
	}
	b.rev++
	close(b.projected)
	b.projected = make(chan struct{})
}

// suppressingBroadcast reports whether replay suppression is active
// (between BeginReplay and EndReplay).
func (b *Broadcaster) suppressingBroadcast() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.suppressBroadcast
}

const (
	// maxPriorAppliedRanges bounds the number of non-adjacent applied sequence
	// ranges retained for redelivery deduplication within an epoch.
	maxPriorAppliedRanges = 256
)

// RecordDelivery counts a redelivered, already-checkpointed event toward
// replay progress: it was applied in an earlier epoch so it must not
// publish (no revision or scope change), but startup catch-up targets
// count unacknowledged deliveries that still need processing, and a
// duplicate acknowledgement is processed work. A redelivery of an event
// already committed in the current replay period is not counted again;
// outside an active replay bracket (BeginReplay..EndReplay), exact
// tracking of non-adjacent applied ranges is bounded to the most recent
// maxPriorAppliedRanges ranges so long-running gapped streams stay bounded.
func (b *Broadcaster) appendPriorAppliedRangeLocked(r seqRange) {
	if !b.suppressBroadcast && len(b.priorAppliedRanges) >= maxPriorAppliedRanges {
		copy(b.priorAppliedRanges, b.priorAppliedRanges[1:])
		b.priorAppliedRanges[len(b.priorAppliedRanges)-1] = r
		return
	}
	b.priorAppliedRanges = append(b.priorAppliedRanges, r)
}

func (b *Broadcaster) inAppliedRangesLocked(seq uint64) bool {
	if seq > b.liveAppliedFloor && seq <= b.liveAppliedSeq {
		return true
	}
	i := sort.Search(len(b.priorAppliedRanges), func(i int) bool { return b.priorAppliedRanges[i].seq >= seq })
	return i < len(b.priorAppliedRanges) && seq > b.priorAppliedRanges[i].floor
}

func (b *Broadcaster) RecordDelivery(seq uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inAppliedRangesLocked(seq) {
		return
	}
	if _, seen := b.recordedDeliveries[seq]; seen {
		return
	}
	if b.recordedDeliveries == nil {
		b.recordedDeliveries = make(map[uint64]struct{})
	}
	b.recordedDeliveries[seq] = struct{}{}
	b.replayed++
	if b.closed {
		return
	}
	close(b.projected)
	b.projected = make(chan struct{})
}

// AdvanceRevision bumps the render revision without waking scopes or changing
// any sequence/generation. It is used after the read-model tables are cleared
// so renders cached under the pre-clear revision can no longer be served.
func (b *Broadcaster) AdvanceRevision() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.rev++
}

// Stats returns a snapshot of active scope count and publish/coalesce counters.
func (b *Broadcaster) Stats() BroadcasterStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return BroadcasterStats{
		ActiveScopes: len(b.scopes),
		Publishes:    b.publishes,
		Releases:     b.releases,
		Coalesced:    b.coalesced,
	}
}

// Subscribe registers interest in scope so invalidations targeting that scope
// are tracked until Close is called.
func (b *Broadcaster) Subscribe(scope string) *ScopeSubscription {
	sub, ok := b.TrySubscribe(scope)
	if !ok {
		return &ScopeSubscription{}
	}
	return sub
}

// TrySubscribe registers interest in scope and reports false if the
// broadcaster is already closed.
func (b *Broadcaster) TrySubscribe(scope string) (*ScopeSubscription, bool) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, false
	}
	s := b.ensureScopeLocked(scope)
	s.refs++
	epoch := b.epoch
	b.mu.Unlock()
	return &ScopeSubscription{b: b, scope: scope, epoch: epoch, closedCh: make(chan struct{})}, true
}

// Seed initializes the broadcaster's sequence and revision from a startup checkpoint
// without incrementing the projected-event counter used by Replayed(). When
// the seed advances the default scope's released sequence it releases that
// scope (new generation) so State() only ever reports released sequences
// and waiters blocked on the previous generation wake up.
func (b *Broadcaster) Seed(seq uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	prevSeq := b.seq
	advanced := seq > prevSeq
	if advanced {
		if b.liveAppliedSeq == prevSeq {
			if b.liveAppliedSeq > b.liveAppliedFloor {
				b.appendPriorAppliedRangeLocked(seqRange{
					floor: b.liveAppliedFloor,
					seq:   b.liveAppliedSeq,
				})
			}
			b.liveAppliedFloor = seq
			b.liveAppliedSeq = seq
		}
		b.seq = seq
	}
	if seq > b.replayBaseSeq {
		b.replayBaseSeq = seq
	}
	b.rev++
	if def, ok := b.scopes[DefaultScope]; ok && seq > def.seq {
		// Stop any pending coalesce timer before releasing: leaving it
		// armed would let it fire later, see dirty=false, and return
		// without clearing s.timer — the next publish would then mistake
		// the expired timer for a scheduled trailing release and never
		// wake waiters for the final update. Release the greater of the
		// seed and any newer coalesced pending sequence so seeding never
		// regresses a pending publication. During a replay bracket the
		// sequence state advances silently (projection waiters still wake
		// via the rotation below); EndReplay owns the scope release.
		stopScopeTimerLocked(def)
		releaseSeq := seq
		if def.pendingSeq > releaseSeq {
			releaseSeq = def.pendingSeq
		}
		if !b.suppressBroadcast {
			b.gen++
			b.releaseScopeLocked(def, releaseSeq, b.gen, time.Now())
		}
	}
	if advanced {
		close(b.projected)
		b.projected = make(chan struct{})
	}
}

// ProjectedSeq returns the broadcaster's latest committed projection sequence.
func (b *Broadcaster) ProjectedSeq() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seq
}

// Revision returns a monotonic counter advancing on every committed projection,
// replay transition, or reset, independent of SSE notification coalescing.
func (b *Broadcaster) Revision() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rev
}

// Replayed returns the number of events projected since the last BeginReplay or Reset.
func (b *Broadcaster) Replayed() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.replayed
}

// State returns the default board scope's projected JetStream sequence and monotonic generation.
func (b *Broadcaster) State() (seq, gen uint64) {
	return b.ScopeState(DefaultScope)
}

// ScopeState returns the projected sequence and monotonic generation for scope.
func (b *Broadcaster) ScopeState(scope string) (seq, gen uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s, ok := b.scopes[scope]; ok {
		return s.seq, s.gen
	}
	return 0, 0
}

// BeginReplay mutes intermediate SSE stream wakeups while the read model rebuilds from JetStream.
func (b *Broadcaster) BeginReplay() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.suppressBroadcast = true
	b.seq = 0
	b.rev++
	b.replayed = 0
	b.replayBaseSeq = 0
	b.liveAppliedFloor = 0
	b.liveAppliedSeq = 0
	b.priorAppliedRanges = nil
	clear(b.recordedDeliveries)
	for _, s := range b.scopes {
		stopScopeTimerLocked(s)
		s.dirty = false
		s.pendingSeq = 0
	}
	close(b.projected)
	b.projected = make(chan struct{})
}

// EndReplay re-enables SSE broadcasts and wakes all active scopes once with the rebuilt state.
func (b *Broadcaster) EndReplay() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || !b.suppressBroadcast {
		return
	}
	b.suppressBroadcast = false
	b.rev++
	b.gen++
	for seq := range b.recordedDeliveries {
		if b.inAppliedRangesLocked(seq) {
			delete(b.recordedDeliveries, seq)
		}
	}
	if len(b.priorAppliedRanges) > maxPriorAppliedRanges {
		b.priorAppliedRanges = append([]seqRange(nil), b.priorAppliedRanges[len(b.priorAppliedRanges)-maxPriorAppliedRanges:]...)
	}
	gen := b.gen
	now := time.Now()
	for _, s := range b.scopes {
		stopScopeTimerLocked(s)
		// Release the exact rebuilt sequence: a scope's pre-replay
		// released/pending sequence must not leak into the new baseline.
		s.seq = b.seq
		b.releaseScopeLocked(s, b.seq, gen, now)
	}
	close(b.projected)
	b.projected = make(chan struct{})
}

// Publish records a committed projection update through seq on the default board scope.
func (b *Broadcaster) Publish(seq uint64) {
	b.PublishScopes(seq, DefaultScope)
}

// PublishScopes records a committed projection update through seq and wakes the given scopes.
// Unwatched non-default scopes are ignored so dynamic entity keys never grow memory.
func (b *Broadcaster) PublishScopes(seq uint64, scopes ...string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	prevSeq := b.seq
	if seq > prevSeq && b.liveAppliedSeq == prevSeq {
		if seq > prevSeq+1 {
			if b.liveAppliedSeq > b.liveAppliedFloor {
				b.appendPriorAppliedRangeLocked(seqRange{
					floor: b.liveAppliedFloor,
					seq:   b.liveAppliedSeq,
				})
			}
			b.liveAppliedFloor = seq - 1
		}
		b.seq = seq
		b.liveAppliedSeq = seq
		delete(b.recordedDeliveries, seq)
	} else {
		if seq > prevSeq {
			b.seq = seq
		}
		if b.recordedDeliveries == nil {
			b.recordedDeliveries = make(map[uint64]struct{})
		}
		b.recordedDeliveries[seq] = struct{}{}
	}
	b.rev++
	b.replayed++
	if b.closed {
		return
	}
	close(b.projected)
	b.projected = make(chan struct{})

	if b.suppressBroadcast {
		return
	}

	b.publishes++
	var releaseGen uint64
	nextGen := func() uint64 {
		if releaseGen == 0 {
			b.gen++
			releaseGen = b.gen
		}
		return releaseGen
	}
	now := time.Now()
	seen := scopes[:0:0]
	for _, scope := range scopes {
		if slices.Contains(seen, scope) {
			continue
		}
		seen = append(seen, scope)

		s, ok := b.scopes[scope]
		if !ok {
			continue
		}
		b.notifyScopeLocked(scope, s, seq, nextGen, now)
	}
}

// NotifyScope wakes waiters on scope without advancing the projected sequence
// or incrementing publish/replay counters (used when reads reopen after a
// non-destructive fallback).
func (b *Broadcaster) NotifyScope(scope string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.suppressBroadcast {
		return
	}
	if scope == "" {
		scope = DefaultScope
	}
	s, ok := b.scopes[scope]
	if !ok {
		return
	}
	stopScopeTimerLocked(s)
	b.gen++
	b.releaseScopeLocked(s, max(s.seq, s.pendingSeq), b.gen, time.Now())
}

// NotifyAllScopes wakes waiters on every tracked scope once, used when
// the board-wide read gate reopens (e.g. a fallback bind) so item streams
// waiting through the gate recheck reads immediately instead of at their
// next keepalive. Normal item publications remain scoped.
func (b *Broadcaster) NotifyAllScopes() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.suppressBroadcast {
		return
	}
	b.gen++
	now := time.Now()
	for _, s := range b.scopes {
		stopScopeTimerLocked(s)
		b.releaseScopeLocked(s, max(s.seq, s.pendingSeq), b.gen, now)
	}
}

// Reset notifies waiters after the read model was cleared back to sequence 0.
func (b *Broadcaster) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.suppressBroadcast = false
	b.seq = 0
	b.rev++
	b.replayed = 0
	b.replayBaseSeq = 0
	b.liveAppliedFloor = 0
	b.liveAppliedSeq = 0
	b.priorAppliedRanges = nil
	clear(b.recordedDeliveries)
	b.gen++
	gen := b.gen
	now := time.Now()
	for _, s := range b.scopes {
		stopScopeTimerLocked(s)
		s.seq = 0
		s.pendingSeq = 0
		b.releaseScopeLocked(s, 0, gen, now)
	}
	close(b.projected)
	b.projected = make(chan struct{})
}

// WaitAfterGen blocks until the default board scope generation exceeds afterGen or ctx ends.
func (b *Broadcaster) WaitAfterGen(ctx context.Context, afterGen uint64) (seq, gen uint64, err error) {
	return b.WaitAfterScopeGen(ctx, DefaultScope, afterGen)
}

// WaitAfterScopeGen blocks until the given scope's generation exceeds afterGen or ctx ends.
// A successful raw wait (no ScopeSubscription) leaves a single cursor pin
// retaining its scope registration, so a later wait resumed with the
// returned generation observes publishes made in between instead of blocking
// on a recreated scope at generation 0. Canceled or failed raw waits retain
// nothing. Pinned scopes are dropped when Close is followed by Reopen (new
// epoch). The wait is bound to the broadcaster epoch current when it starts: a
// replacement epoch (Close followed by Reopen) terminates blocked waits
// with ErrBroadcasterClosed instead of leaving them watching a scope
// whose references were reset, so callers should retry against the
// reopened broadcaster. A Reopen while already open keeps the epoch and
// lets waits continue across the restart.
func (b *Broadcaster) WaitAfterScopeGen(ctx context.Context, scope string, afterGen uint64) (seq, gen uint64, err error) {
	return b.waitAfterScopeGen(ctx, scope, afterGen, 0, false, nil)
}

func (b *Broadcaster) waitAfterScopeGen(ctx context.Context, scope string, afterGen uint64, boundEpoch uint64, hasBoundEpoch bool, sub *ScopeSubscription) (seq, gen uint64, err error) {
	b.mu.Lock()
	if sub != nil && sub.closed {
		b.mu.Unlock()
		return 0, 0, ErrBroadcasterClosed
	}
	if hasBoundEpoch && boundEpoch != b.epoch {
		b.mu.Unlock()
		return 0, 0, ErrBroadcasterClosed
	}
	epoch := boundEpoch
	if !hasBoundEpoch {
		epoch = b.epoch
	}
	if b.closed {
		defer b.mu.Unlock()
		if existing, ok := b.scopes[scope]; ok && existing.gen > afterGen {
			return existing.seq, existing.gen, nil
		}
		return 0, 0, ErrBroadcasterClosed
	}
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return 0, 0, err
	}
	s := b.ensureScopeLocked(scope)
	s.refs++
	b.mu.Unlock()
	// Every wait holds a temporary reference while blocked. Subscription
	// waits release it on return (the subscription itself keeps the scope
	// registered until Close). A successful raw wait on a non-default
	// scope converts its temporary reference into the scope's single
	// cursor pin, keeping the scope registered between calls so a resumed
	// wait observes publishes made while no wait was active; canceled or
	// failed raw waits release without retaining anything. The default
	// scope is never deleted, so its raw waits release as before.
	defer func() {
		if sub == nil && scope != DefaultScope && err == nil {
			b.mu.Lock()
			if cur, ok := b.scopes[scope]; ok && cur == s {
				if cur.pinned {
					if cur.refs > 0 {
						cur.refs--
					}
				} else {
					cur.pinned = true
				}
			}
			b.mu.Unlock()
			return
		}
		b.releaseSubscription(scope, epoch)
	}()

	var subClosedCh <-chan struct{}
	if sub != nil {
		subClosedCh = sub.closedCh
	}

	for {
		b.mu.Lock()
		curSeq := s.seq
		curGen := s.gen
		ch := s.changed
		closed := b.closed
		closedCh := b.closedCh
		curEpoch := b.epoch
		subClosed := sub != nil && sub.closed
		b.mu.Unlock()

		if subClosed || curEpoch != epoch {
			return curSeq, curGen, ErrBroadcasterClosed
		}
		if curGen > afterGen {
			return curSeq, curGen, nil
		}
		if closed {
			return curSeq, curGen, ErrBroadcasterClosed
		}

		select {
		case <-ctx.Done():
			return curSeq, curGen, ctx.Err()
		case <-subClosedCh:
		case <-closedCh:
		case <-ch:
		}
	}
}

// WaitAtLeast blocks until the projected sequence reaches at least targetSeq or ctx ends.
// The wait is bound to the epoch current when it starts: a replacement
// epoch terminates the wait with ErrBroadcasterClosed even if the new
// epoch's counters have already reached the target. Within the starting
// epoch a satisfied wait still succeeds, including after Close.
func (b *Broadcaster) WaitAtLeast(ctx context.Context, targetSeq uint64) error {
	b.mu.Lock()
	epoch := b.epoch
	b.mu.Unlock()
	for {
		b.mu.Lock()
		cur := b.seq
		ch := b.projected
		closed := b.closed
		closedCh := b.closedCh
		curEpoch := b.epoch
		b.mu.Unlock()

		if curEpoch != epoch {
			return ErrBroadcasterClosed
		}
		if cur >= targetSeq {
			return nil
		}
		if closed {
			return ErrBroadcasterClosed
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closedCh:
		case <-ch:
		}
	}
}

// WaitReplayed blocks until at least targetCount events have been projected since BeginReplay or ctx ends.
// Like WaitAtLeast, it is bound to its starting epoch (a replacement epoch
// wins over counter success); within the starting epoch a satisfied wait
// still succeeds, including after Close.
func (b *Broadcaster) WaitReplayed(ctx context.Context, targetCount uint64) error {
	b.mu.Lock()
	epoch := b.epoch
	b.mu.Unlock()
	for {
		b.mu.Lock()
		cur := b.replayed
		ch := b.projected
		closed := b.closed
		closedCh := b.closedCh
		curEpoch := b.epoch
		b.mu.Unlock()

		if curEpoch != epoch {
			return ErrBroadcasterClosed
		}
		if cur >= targetCount {
			return nil
		}
		if closed {
			return ErrBroadcasterClosed
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closedCh:
		case <-ch:
		}
	}
}

func (b *Broadcaster) ensureScopeLocked(scope string) *scopeState {
	if s, ok := b.scopes[scope]; ok {
		return s
	}
	initSeq := b.seq
	if b.suppressBroadcast {
		initSeq = 0
	}
	s := &scopeState{
		seq:     initSeq,
		changed: make(chan struct{}),
	}
	b.scopes[scope] = s
	return s
}

func (b *Broadcaster) releaseSubscription(scope string, epoch uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.releaseSubscriptionLocked(scope, epoch)
}

func (b *Broadcaster) releaseSubscriptionLocked(scope string, epoch uint64) {
	if epoch != b.epoch {
		// The subscription belonged to a pre-reopen epoch whose references
		// were already reset by Reopen; releasing now would corrupt the new
		// epoch's reference counts.
		return
	}
	s, ok := b.scopes[scope]
	if !ok {
		return
	}
	if s.refs > 0 {
		s.refs--
	}
	if scope != DefaultScope && s.refs == 0 && !s.pinned {
		stopScopeTimerLocked(s)
		s.dirty = false
		delete(b.scopes, scope)
	}
}

func (b *Broadcaster) notifyScopeLocked(scope string, s *scopeState, seq uint64, nextGen func() uint64, now time.Time) {
	if seq > s.pendingSeq {
		s.pendingSeq = seq
	}

	if b.coalesceWindow <= 0 || s.lastRelease.IsZero() || now.Sub(s.lastRelease) >= b.coalesceWindow {
		stopScopeTimerLocked(s)
		b.releaseScopeLocked(s, s.pendingSeq, nextGen(), now)
		return
	}

	if s.dirty {
		b.coalesced++
	}
	s.dirty = true
	if s.timer == nil {
		epoch := s.timerEpoch
		delay := b.coalesceWindow - now.Sub(s.lastRelease)
		s.timer = time.AfterFunc(delay, func() {
			b.flushScope(scope, s, epoch)
		})
	}
}

func (b *Broadcaster) flushScope(scope string, target *scopeState, epoch uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.suppressBroadcast {
		return
	}
	s, ok := b.scopes[scope]
	if !ok || s != target || !s.dirty || s.timerEpoch != epoch {
		return
	}
	s.timer = nil
	b.gen++
	b.releaseScopeLocked(s, s.pendingSeq, b.gen, time.Now())
}

func (b *Broadcaster) releaseScopeLocked(s *scopeState, seq, gen uint64, now time.Time) {
	if seq > s.seq {
		s.seq = seq
	}
	s.pendingSeq = s.seq
	s.dirty = false
	s.lastRelease = now
	if gen > s.gen {
		s.gen = gen
	} else {
		s.gen++
	}
	b.releases++
	close(s.changed)
	s.changed = make(chan struct{})
}

func stopScopeTimerLocked(s *scopeState) {
	s.timerEpoch++
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}
