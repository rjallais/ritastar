package board

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"ritastar/internal/db"
	"ritastar/internal/db/zz"
	"ritastar/pkg/logger"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/synadia-labs/rita"
	"zombiezen.com/go/sqlite"
)

const (
	ReactorName              = "board-sqlite-projector"
	MaxRecentEvents          = 25
	maxDecideTries           = 3
	maxProvisionAttempts     = 3
	defaultCoalesceWindow    = 20 * time.Millisecond
	defaultReplayWaitTimeout = 10 * time.Second
	defaultDecideTimeout     = 5 * time.Second
)

// ErrReplayPending is returned when a replay cleared and rebound the
// projector, but the bounded catch-up wait expired while replay is still
// progressing in the background.
var ErrReplayPending = errors.New("board replay is still catching up")

// ErrProjectorUnavailable is returned when a command cannot be accepted
// because no verified projection consumer is currently available to apply it.
var ErrProjectorUnavailable = errors.New("board projector is unavailable")

// ErrStaleEpoch is returned when an epoch-fenced command targets a stream epoch
// that no longer matches the board's current event stream.
var ErrStaleEpoch = errors.New("board source changed; reload to see current items")

// ErrEpochRequired is returned when a client-ID create/retry request omits the
// source stream epoch needed to distinguish stale cross-stream retries from
// fresh creates after stream replacement.
var ErrEpochRequired = errors.New("board source epoch is required for client-ID create requests")

// errReactorIdentityMismatch marks a bind attempt whose stream identity
// does not match the identity validated by startLocked's preflight. It is
// returned before Bind, so no consumer was ever bound.
var errReactorIdentityMismatch = errors.New("reactor identity mismatch")

// errStreamIdentityUnconfigured is returned when Start or Replay runs without
// a JetStream handle to read the event stream's creation time from.
var errStreamIdentityUnconfigured = errors.New("board stream identity source is not configured")

// ServiceOption configures optional board Service settings.
type ServiceOption func(*serviceOptions)

type serviceOptions struct {
	coalesceWindow time.Duration
	streamJS       jetstream.JetStream
	streamName     string
}

// WithServiceCoalesceWindow sets the broadcaster's trailing-edge coalescing window
// for SSE wakeups (0 disables coalescing).
func WithServiceCoalesceWindow(d time.Duration) ServiceOption {
	return func(o *serviceOptions) {
		if d >= 0 {
			o.coalesceWindow = d
		}
	}
}

// WithStreamIdentity sets the JetStream handle and backing stream name whose
// creation time identifies the event source. Start and Replay require it.
func WithStreamIdentity(js jetstream.JetStream, stream string) ServiceOption {
	return func(o *serviceOptions) {
		o.streamJS = js
		o.streamName = stream
	}
}

// Snapshot captures a consistent point-in-time read-model view from SQLite.
type Snapshot struct {
	Items         []*zz.ItemModel
	Events        []*zz.EventLogModel
	CheckpointSeq uint64
}

// CreateResult reports the outcome of a board item creation or idempotent retry.
// On domain validation, conflict, or stale-epoch errors, Epoch still carries the
// stream epoch observed when the decision was evaluated.
type CreateResult struct {
	ID       string
	Synced   bool
	Appended bool
	Epoch    uint64
}

// ActiveCount returns the number of incomplete items in the snapshot.
func (s Snapshot) ActiveCount() int {
	n := 0
	for _, item := range s.Items {
		if item.Completed == 0 {
			n++
		}
	}
	return n
}

// Service coordinates write-side Rita commands and the read-side SQLite reactor projection.
type Service struct {
	es                  *rita.EventStore
	db                  *db.Store
	log                 *slog.Logger
	hub                 *Broadcaster
	readyMu             sync.Mutex // Leaf lock for ready/bound/replayTarget transitions; never hold across I/O or Unbind.
	ready               atomic.Bool
	bound               atomic.Bool
	startAttempted      atomic.Bool
	verifiedComplete    atomic.Bool
	stoppedDuringReplay atomic.Bool
	// projectorStopped is set by Close before draining and cleared only
	// when a replacement binding passes verification in startLocked: while
	// set, the page read gate reports rebuilding/unavailable instead of
	// serving the last snapshot as current.
	projectorStopped atomic.Bool
	// projectorFailed is latched by Ready when it confirms the bound
	// consumer was replaced (identity mismatch): a terminal projector
	// failure, distinguishable from ordinary lag while SQLite still
	// responds. Cleared when Ready sees the expected identity again or
	// a replacement binding passes verification in startLocked.
	projectorFailed atomic.Bool
	replayInFlight  atomic.Bool
	replayTarget    atomic.Uint64
	// replayGen identifies the current rebuild lifecycle: every
	// destructive rebuild claims a fresh generation in
	// resetReactorCursor, and a forced-rebuild timeout installs that
	// claimed generation alongside its outstanding target. Stale
	// completion callbacks from a previous lifecycle (same numeric
	// target after a restart) therefore cannot publish readiness or
	// delete the new lifecycle's marker.
	replayGen         atomic.Uint64
	streamJS          jetstream.JetStream
	streamName        string
	consumerCreatedNS atomic.Int64
	// streamIdentityNS is the JetStream stream creation time the projection
	// was validated against. Command confirmation requires the live stream to
	// still carry it; durable consumer recreation does not change it.
	streamIdentityNS atomic.Int64
	// bindMu guards consumerCreatedNS/streamIdentityNS publication and
	// projectorFailed latch/clear so a stale Ready observation cannot latch
	// failure for a binding that has already been replaced and cleared.
	bindMu sync.Mutex
	// streamEpoch identifies the event stream a command decision was
	// made against: it advances only when startup verification detects a
	// replaced stream, never on durable consumer recreation alone.
	// waitSynced and the decide append guard compare against it, while
	// consumerCreatedNS (durable creation) remains for bind validation in
	// Ready and startLocked.
	streamEpoch   atomic.Uint64
	activeReactor atomic.Pointer[rita.Reactor]
	// replayRetryGen/replayRetryActive/replayRetryClosed/replayRetryCancel/replayRetryWG
	// track the marker-clear retry worker: ownership is per-generation
	// (active distinguishes "no worker" from "worker for generation 0"),
	// and Close disables admission and cancels/joins any running worker
	// before returning.
	replayRetryMu     sync.Mutex
	replayRetryGen    uint64
	replayRetryToken  uint64
	replayRetryActive bool
	replayRetryClosed bool
	replayRetryCancel context.CancelFunc
	replayRetryWG     sync.WaitGroup
	// replayRetryJoin retains the in-flight wait on replayRetryWG when a
	// lifecycle operation times out waiting for a canceled retry worker.
	// Retry admission stays closed and later lifecycle calls must cross
	// this join before reopening admission or registering a worker:
	// reusing the WaitGroup while a previous Wait is still active panics.
	replayRetryJoin        chan struct{}
	rebindRetryMu          sync.Mutex
	rebindRetryGen         uint64
	rebindRetryToken       uint64
	rebindRetryActive      bool
	rebindRetryClosed      bool
	rebindRetryCancel      context.CancelFunc
	rebindRetryWG          sync.WaitGroup
	rebindRetryJoin        chan struct{}
	rebindLifecycleGen     atomic.Uint64
	replayRetryCleanupHook atomic.Pointer[func()]
	replayRetryAfter       atomic.Pointer[func(time.Duration) (<-chan time.Time, func())]
	decodeVerifyMu         sync.Mutex
	decodeVerifiedStream   int64
	decodeVerifiedSeq      uint64
	decodeCheckHook        atomic.Pointer[func(context.Context, uint64) error]
	replayRetryOpTimeout   time.Duration
	// projMu guards projection-callback admission (projClosing) and the
	// retained Close join channel (projJoin): Close joins projWG
	// independently of reactor Unbind, whose drain signal can complete
	// early after a forced connection close.
	projMu            sync.Mutex
	projClosing       bool
	projWG            sync.WaitGroup
	projJoin          chan struct{}
	replayWaitTimeout time.Duration
	decideTimeout     time.Duration
	resetMu           sync.Mutex
	resetDone         chan struct{}
	beforeProject     atomic.Pointer[func(context.Context)]

	// mu is a one-token channel used as a context-aware lifecycle lock:
	// Start/Replay/Close can abandon lock acquisition when their context
	// ends instead of blocking past their caller's deadline.
	mu      chan struct{}
	reactor rita.Reactor
}

// NewService constructs a board CQRS Service backed by Rita EventStore es and SQLite store.
func NewService(es *rita.EventStore, store *db.Store, log *slog.Logger, opts ...ServiceOption) *Service {
	cfg := serviceOptions{
		coalesceWindow: defaultCoalesceWindow,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Service{
		es:                es,
		db:                store,
		log:               cmp.Or(log, slog.Default()),
		hub:               NewBroadcaster(0, WithCoalesceWindow(cfg.coalesceWindow)),
		replayWaitTimeout: defaultReplayWaitTimeout,
		decideTimeout:     defaultDecideTimeout,
		mu:                make(chan struct{}, 1),
		streamJS:          cfg.streamJS,
		streamName:        cfg.streamName,
	}
}

// lockLifecycle acquires the lifecycle lock or returns ctx.Err() when the
// caller's context ends first, so a request queued behind a long-running
// Start/Replay returns at its own deadline instead of after the fact. The
// returned release func must be called exactly once. Callers re-check
// ctx.Err() after acquiring, as before.
func (s *Service) lockLifecycle(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case s.mu <- struct{}{}:
		return func() { <-s.mu }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// detachForRebuild derives the bounded context for the destructive part of
// an admitted replay: it survives request disconnect, but keeps the
// original request budget when ctx carries a deadline.
func detachForRebuild(ctx context.Context) (context.Context, context.CancelFunc) {
	// Preserve an existing deadline exactly — including one that has
	// already expired, which must fail fast instead of being renewed to
	// a fresh timeout. The 30-second fallback applies only when the
	// caller carries no deadline at all.
	if deadline, ok := ctx.Deadline(); ok {
		return context.WithDeadline(context.WithoutCancel(ctx), deadline)
	}
	return context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
}

// Start initializes the projection checkpoint and binds the durable Rita reactor into SQLite.
func (s *Service) Start(ctx context.Context, forceReplay bool) error {
	release, err := s.lockLifecycle(ctx)
	if err != nil {
		return err
	}
	defer release()
	return s.startWithLifecycleLock(ctx, forceReplay, true)
}

func (s *Service) startWithLifecycleLock(ctx context.Context, forceReplay, advanceLifecycleGen bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.reopenRebindRetry(ctx); err != nil {
		return err
	}
	// Mark startup attempted before preflight so an unverified service
	// that fails history/provisioning preflight keeps reads closed, while
	// an already-verified incumbent (verifiedComplete == true) stays readable.
	s.startAttempted.Store(true)

	// Preflight JetStream provisioning before draining an incumbent reactor
	// so a transient provisioning failure leaves the running projector and
	// SQLite snapshot intact.
	if err := s.preflightIncumbentRestart(ctx); err != nil {
		return err
	}
	// Verify JetStream still retains full history from sequence 1 before
	// unbinding the incumbent or clearing the working SQLite projection
	// whenever startup cannot retain the existing checkpoint.
	if err := s.verifyStartupHistory(ctx, forceReplay); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	inheritedRebindRecovery := false
	if advanceLifecycleGen {
		oldGen := s.rebindLifecycleGen.Load()
		s.rebindRetryMu.Lock()
		inheritedRebindRecovery = s.rebindRetryActive && s.rebindRetryGen == oldGen && !s.rebindRetryClosed
		s.rebindRetryMu.Unlock()
		s.rebindLifecycleGen.Add(1)
	}

	// Preserve an outstanding replay target from a timed-out Replay: a
	// normal restart must resume that rebuild (waited on below) rather
	// than forgetting it and reporting ready mid-rebuild.
	outstanding := s.replayTarget.Load()
	s.readyMu.Lock()
	s.ready.Store(false)
	s.bound.Store(false)
	if outstanding == 0 || forceReplay {
		// A forced start re-derives the whole backlog (and BeginReplay
		// rebaselines the counter to 0): any preserved absolute target
		// from the old baseline would be unreachable, so drop it here
		// rather than letting a failed forced start strand it.
		s.replayTarget.Store(0)
	}
	s.readyMu.Unlock()

	hadIncumbent, err := s.unbindIncumbent(ctx, "unbind existing reactor before start")
	if err != nil {
		return err
	}
	// Reopen publishing: every Start advances the render revision so
	// pre-restart renders are never served, and a Start after Close also
	// bumps the broadcaster epoch so projections committed afterwards
	// notify SSE streams again. Subscriptions from before a Close stay
	// closed via their stale epoch; subscriptions across a plain restart
	// (no Close) survive it.
	// A marker-selected rebuild (previous forced rebuild timed out) is
	// bracketed like a forced replay so live streams do not observe the
	// cleared/partial projection mid-rebuild; EndReplay releases them
	// once, at catch-up.
	s.hub.Reopen()
	// waitTarget is an absolute replayed-counter value (sampled pre-bind
	// inside startLocked plus the consumer backlog), so a normal restart
	// waits for its backlog to be applied before reporting ready. The
	// preserved outstanding target stays reachable across that restart:
	// the replayed counter is monotonic here (only BeginReplay and Reset
	// zero it, and both pair with a fresh consumer pending count), and
	// publishes only increment it for applied events, so skipped
	// re-deliveries of already-checkpointed events do not count. A forced
	// start re-derives the whole backlog from a fresh consumer, so the
	// stale preserved target (which retention may have made unreachable)
	// does not apply there.
	streamLastSeq, rebuilt, err := s.startLocked(ctx, forceReplay)
	if err != nil {
		// A failed takeover that already retired the only restoring worker
		// must leave a retry even when this Start found no incumbent.
		// A first Start with nothing to inherit still returns as-is.
		if hadIncumbent || inheritedRebindRecovery {
			if ctx.Err() == nil {
				if histErr := s.verifyStartupHistory(ctx, false); histErr == nil {
					fbTarget, _, fbErr := s.startLocked(ctx, false)
					if fbErr == nil {
						complete, clearErr := s.completeFallbackBind(ctx, fbTarget)
						if complete && clearErr != nil {
							s.launchReplayRetry(fbTarget, s.replayGen.Load())
						}
						return err
					}
				}
			}
			if s.activeReactor.Load() == nil {
				s.launchRebindRetry()
			}
		}
		return err
	}
	waitTarget := streamLastSeq
	if waitTarget > 0 {
		waitTimeout := cmp.Or(s.replayWaitTimeout, defaultReplayWaitTimeout)
		waitCtx, cancel := context.WithTimeout(ctx, waitTimeout)
		err := s.hub.WaitAtLeast(waitCtx, waitTarget)
		cancel()
		if err != nil {
			// Register late recovery BEFORE publishing the target, but
			// without a synchronous SQLite write: this branch is reached
			// on catch-up timeout, often with the caller context already
			// expired. A rebuilt start already committed its marker in
			// the reset transaction at the reset-claimed generation, so
			// reuse that generation. An ordinary retained start claims a
			// fresh generation in memory only (successive targets must
			// not share one, or a retry worker for the earlier target
			// would suppress recovery for the later one); a surviving
			// older marker is adopted by the retry worker when late
			// catch-up completes, and no marker is created for ordinary
			// backlog timeouts that had none.
			gen := s.replayGen.Load()
			if !rebuilt {
				gen = s.replayGen.Add(1)
			}
			s.readyMu.Lock()
			s.bound.Store(true)
			s.replayTarget.Store(waitTarget)
			s.replayGen.Store(gen)
			completed := s.hub.ProjectedSeq() >= waitTarget
			s.readyMu.Unlock()
			if completed {
				if clearErr := s.clearReplayIncomplete(ctx); clearErr != nil {
					// Defer marker cleanup to the retry worker instead of
					// failing on a synchronous write past the caller's
					// deadline; the target registered above keeps late
					// recovery active.
					s.log.WarnContext(ctx, "clear replay incomplete marker after startup catch-up; scheduling retry", slog.Any("error", clearErr))
					s.launchReplayRetry(waitTarget, gen)
					return fmt.Errorf("wait for startup replay catch-up (%d events): %w", waitTarget, err)
				}
				s.verifiedComplete.Store(true)
				if s.hub.suppressingBroadcast() {
					s.hub.EndReplay()
				} else {
					s.hub.NotifyScope(DefaultScope)
				}
				s.readyMu.Lock()
				s.replayTarget.Store(0)
				s.ready.Store(true)
				s.readyMu.Unlock()
				return nil
			}
			return fmt.Errorf("wait for startup replay catch-up (%d events): %w", waitTarget, err)
		}
	}
	if err := s.clearReplayIncomplete(ctx); err != nil {
		if errors.Is(err, errStreamHistoryIncomplete) {
			return err
		}
		// Register late recovery instead of returning with no target:
		// the retry worker re-attempts marker cleanup and publishes
		// readiness on success.
		gen := s.replayGen.Load()
		s.readyMu.Lock()
		s.bound.Store(true)
		s.replayTarget.Store(waitTarget)
		s.replayGen.Store(gen)
		s.readyMu.Unlock()
		s.log.WarnContext(ctx, "clear replay incomplete marker; scheduling retry", slog.Any("error", err))
		s.launchReplayRetry(waitTarget, gen)
		return fmt.Errorf("clear replay incomplete marker: %w", err)
	}
	s.verifiedComplete.Store(true)
	if s.hub.suppressingBroadcast() {
		s.hub.EndReplay()
	} else {
		s.hub.NotifyScope(DefaultScope)
	}
	s.readyMu.Lock()
	s.replayTarget.Store(0)
	s.bound.Store(true)
	s.ready.Store(true)
	s.readyMu.Unlock()
	return nil
}

func (s *Service) streamSourceReplaced(ctx context.Context) bool {
	if s.projectorFailed.Load() {
		return true
	}
	if s.streamJS == nil {
		return false
	}
	if expectedNS := s.streamIdentityNS.Load(); expectedNS != 0 {
		if liveNS, liveErr := s.liveStreamCreatedNS(ctx); liveErr == nil && liveNS != expectedNS {
			return true
		}
	}
	return false
}

// Replay clears the SQLite read tables, re-projects every event from JetStream,
// and publishes a single coalesced SSE update once caught up.
func (s *Service) Replay(ctx context.Context) error {
	release, err := s.lockLifecycle(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.reopenRebindRetry(ctx); err != nil {
		return err
	}
	// Marker cleanup still active for the current generation counts as
	// pending even when every event has been delivered and acknowledged
	// (Info would report zero pending): starting another rebuild would
	// discard the completed projection instead of letting cleanup finish.
	cleanupPendingState := func() (active, bound, ready bool, gen uint64) {
		s.readyMu.Lock()
		bound = s.bound.Load()
		ready = s.ready.Load()
		gen = s.replayGen.Load()
		s.replayRetryMu.Lock()
		active = s.replayRetryActive && s.replayRetryGen == gen
		s.replayRetryMu.Unlock()
		s.readyMu.Unlock()
		return active, bound, ready, gen
	}
	cleanupActive, bound, ready, gen := cleanupPendingState()
	replacedCleanup := false
	if cleanupActive && bound && !ready {
		if !s.streamSourceReplaced(ctx) {
			if verifyErr := s.verifyReplayCompletionSource(ctx); errors.Is(verifyErr, errStreamHistoryIncomplete) {
				return verifyErr
			}
			consumerMissing := false
			if s.reactor != nil {
				info, infoErr := s.reactor.Info(ctx)
				consumerMissing = errors.Is(infoErr, rita.ErrReactorNotFound) || errors.Is(infoErr, jetstream.ErrConsumerNotFound)
				if info != nil && info.Created.UnixNano() != s.consumerCreatedNS.Load() {
					consumerMissing = true
				}
			}
			if consumerMissing {
				replacedCleanup = true
			} else if a2, b2, r2, g2 := cleanupPendingState(); a2 && b2 && !r2 && g2 == gen {
				return ErrReplayPending
			}
		} else {
			replacedCleanup = true
		}
	}
	s.readyMu.Lock()
	pendingReplay := s.bound.Load() && s.replayTarget.Load() > 0 && s.hub.suppressingBroadcast() && s.reactor != nil
	s.readyMu.Unlock()
	if pendingReplay {
		info, infoErr := s.reactor.Info(ctx)
		consumerMissing := errors.Is(infoErr, rita.ErrReactorNotFound) || errors.Is(infoErr, jetstream.ErrConsumerNotFound)
		// A same-named consumer recreated after the bound one was deleted
		// is not this replay: its backlog must not keep Replay pending.
		if info != nil && info.Created.UnixNano() != s.consumerCreatedNS.Load() {
			consumerMissing = true
		}
		if !consumerMissing && (infoErr != nil || info == nil || info.NumPending > 0 || info.NumAckPending > 0) {
			if !s.streamSourceReplaced(ctx) {
				s.readyMu.Lock()
				stillPending := s.bound.Load() && s.replayTarget.Load() > 0 && s.hub.suppressingBroadcast()
				s.readyMu.Unlock()
				if stillPending {
					return ErrReplayPending
				}
			}
		}
	}

	// Mark startup attempted before preflight so an unverified service
	// that fails history/provisioning preflight keeps reads closed, while
	// an already-verified incumbent (verifiedComplete == true) stays readable.
	s.startAttempted.Store(true)

	// Preflight JetStream provisioning before draining an incumbent reactor
	// so a transient provisioning failure leaves the running projector and
	// SQLite snapshot intact.
	if err := s.preflightIncumbentRestart(ctx); err != nil {
		return err
	}
	// Verify JetStream still retains full history from sequence 1 before
	// unbinding the incumbent or clearing the working SQLite projection.
	if err := s.verifyReplayHistory(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Admission (lifecycle lock, pending guard, preflight) ran on the
	// request context, so a disconnect before this point prevented the
	// rebuild. The rebuild itself is destructive: continue on a bounded
	// context that survives disconnect so it cannot be interrupted
	// half-reset.
	var cancelRebuild context.CancelFunc
	ctx, cancelRebuild = detachForRebuild(ctx)
	defer cancelRebuild()
	// Nothing destructive has happened yet (admission above only locks,
	// inspects, and preflights idempotent provisioning), so an already
	// expired deadline aborts cleanly here with the incumbent projector
	// and SQLite snapshot intact; the caller retries Replay with a fresh
	// context. Checking before the ready/bound transition avoids
	// stranding the service unready on an expired budget.
	if err := ctx.Err(); err != nil {
		return err
	}
	if replacedCleanup {
		if err := s.stopReplayRetryForRestart(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.rebindLifecycleGen.Add(1)

	s.readyMu.Lock()
	s.ready.Store(false)
	s.bound.Store(false)
	s.replayTarget.Store(0)
	s.readyMu.Unlock()

	s.replayInFlight.Store(true)
	defer s.replayInFlight.Store(false)
	if _, err := s.unbindIncumbent(ctx, "unbind reactor for replay"); err != nil {
		return err
	}

	// Same reopen contract as Start: a Replay after Close must publish again.
	s.hub.Reopen()

	pending, _, err := s.startLocked(ctx, true)
	if err != nil {
		if ctx.Err() == nil {
			// Attempt to restore/rebind the projector so the board does not
			// remain stopped if SQLite/JetStream is still healthy (including
			// when resetReactorCursor cleared SQLite before a transient
			// DeleteReactor/bind failure).
			if histErr := s.verifyStartupHistory(ctx, false); histErr == nil {
				if fbTarget, fbRebuilt, fbErr := s.startLocked(ctx, false); fbErr == nil {
					complete, clearErr := s.completeFallbackBind(ctx, fbTarget)
					if complete {
						if clearErr != nil {
							s.log.WarnContext(ctx, "clear replay incomplete marker after fallback; scheduling retry", slog.Any("error", clearErr))
							s.launchReplayRetry(fbTarget, s.replayGen.Load())
							if !fbRebuilt {
								return err
							}
							return fmt.Errorf("%w: %v", ErrReplayPending, err)
						}
						if !fbRebuilt {
							return err
						}
						return nil
					}
					if !fbRebuilt {
						return err
					}
					// Fallback rebuilt with backlog outstanding: late
					// catch-up will publish readiness, so report pending
					// rather than the forced attempt's failure.
					return fmt.Errorf("%w: %v", ErrReplayPending, err)
				} else {
					s.launchRebindRetry()
				}
			} else if s.activeReactor.Load() == nil {
				// Schedule history-validated recovery so a transient history
				// check error after unbinding/clearing does not strand the board.
				s.launchRebindRetry()
			}
		} else if s.activeReactor.Load() == nil {
			s.launchRebindRetry()
		}
		return err
	}
	if pending > 0 {
		waitTimeout := cmp.Or(s.replayWaitTimeout, defaultReplayWaitTimeout)
		waitCtx, cancel := context.WithTimeout(ctx, waitTimeout)
		err := s.hub.WaitAtLeast(waitCtx, pending)
		cancel()
		if err != nil {
			// Register late recovery without a synchronous write (same
			// ordering as Start): the reset already committed its
			// marker at the claimed generation, so reuse it. The
			// gen==0 fallback only claims a generation in memory; a
			// late completion's clear/verify plus retry-worker adoption
			// handles any surviving marker.
			gen := s.replayGen.Load()
			if gen == 0 {
				gen = s.replayGen.Add(1)
			}
			s.readyMu.Lock()
			s.bound.Store(true)
			s.replayTarget.Store(pending)
			s.replayGen.Store(gen)
			completed := s.hub.ProjectedSeq() >= pending
			s.readyMu.Unlock()
			if completed {
				if clearErr := s.clearReplayIncomplete(ctx); clearErr != nil {
					if errors.Is(clearErr, errStreamHistoryIncomplete) {
						return clearErr
					}
					// Defer marker cleanup to the retry worker (target
					// already registered above) instead of failing on a
					// synchronous write past the caller's deadline.
					s.log.WarnContext(ctx, "clear replay incomplete marker; scheduling retry", slog.Any("error", clearErr))
					s.launchReplayRetry(pending, gen)
					return fmt.Errorf("%w (%d events): %w", ErrReplayPending, pending, err)
				}
				s.verifiedComplete.Store(true)
				if s.hub.suppressingBroadcast() {
					s.hub.EndReplay()
				}
				s.readyMu.Lock()
				s.replayTarget.Store(0)
				s.ready.Store(true)
				s.readyMu.Unlock()
				return nil
			}
			return fmt.Errorf("%w (%d events): %w", ErrReplayPending, pending, err)
		}
	}
	if err := s.clearReplayIncomplete(ctx); err != nil {
		if errors.Is(err, errStreamHistoryIncomplete) {
			return err
		}
		// Register late recovery instead of returning with no target:
		// the retry worker re-attempts marker cleanup and publishes
		// readiness on success.
		gen := s.replayGen.Load()
		s.readyMu.Lock()
		s.bound.Store(true)
		s.replayTarget.Store(pending)
		s.replayGen.Store(gen)
		s.readyMu.Unlock()
		s.log.WarnContext(ctx, "clear replay incomplete marker; scheduling retry", slog.Any("error", err))
		s.launchReplayRetry(pending, gen)
		// Catch-up finished and marker cleanup is queued, so this is pending
		// work rather than a failure that stops the replay.
		return errors.Join(ErrReplayPending, fmt.Errorf("clear replay incomplete marker: %w", err))
	}
	s.verifiedComplete.Store(true)
	if s.hub.suppressingBroadcast() {
		s.hub.EndReplay()
	} else {
		s.hub.NotifyScope(DefaultScope)
	}
	s.readyMu.Lock()
	s.replayTarget.Store(0)
	s.bound.Store(true)
	s.ready.Store(true)
	s.readyMu.Unlock()
	return nil
}

// Close gracefully drains in-flight reactor deliveries and stops broadcaster timers.
func (s *Service) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := s.lockLifecycle(ctx)
	if err != nil {
		return err
	}
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	s.rebindRetryMu.Lock()
	s.rebindRetryClosed = true
	rebindCancel := s.rebindRetryCancel
	rebindDone := s.rebindRetryJoin
	if rebindDone == nil {
		rebindDone = make(chan struct{})
		s.rebindRetryJoin = rebindDone
		go func() {
			s.rebindRetryWG.Wait()
			close(rebindDone)
		}()
	}
	s.rebindRetryMu.Unlock()
	if rebindCancel != nil {
		rebindCancel()
	}
	select {
	case <-rebindDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	// Stop admitting new projection callbacks before draining: callbacks
	// already admitted are joined below independently of reactor Unbind.
	s.projMu.Lock()
	s.projClosing = true
	s.projMu.Unlock()
	s.projectorStopped.Store(true)

	// Preserve any outstanding replay target across shutdown: clearing
	// it here would let the next Start(false) report ready before the
	// restarted projector applies the remaining backlog. The next Start
	// resumes (or re-derives) the wait from the preserved value.
	s.readyMu.Lock()
	s.ready.Store(false)
	s.bound.Store(false)
	s.readyMu.Unlock()
	s.cancelReplayRetry(true)
	s.hub.Close()

	hadIncumbent := s.reactor != nil
	if hadIncumbent {
		s.activeReactor.Store(nil)
		if err := s.reactor.Unbind(ctx); err != nil {
			// Retain the reactor handle and outstanding retry join so a
			// later Close can finish draining them.
			return err
		}
		s.reactor = nil
	} else {
		s.activeReactor.Store(nil)
	}
	// Join retry workers and in-flight projection callbacks under the
	// caller's deadline. The join is retained on the service: if the
	// deadline expires, Close returns the context error (never nil while
	// work is outstanding) and a later Close reuses the same join.
	s.projMu.Lock()
	done := s.projJoin
	if done == nil {
		done = make(chan struct{})
		s.projJoin = done
		go func() {
			s.replayRetryWG.Wait()
			s.projWG.Wait()
			close(done)
		}()
	}
	s.projMu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// Keep the lifecycle lock held until the WaitGroup join completes so
		// a later Start/Replay cannot reopen retry admission while Wait is
		// still active.
		released = true
		go func() {
			<-done
			release()
		}()
		return ctx.Err()
	}
}

// probeActiveConsumer checks whether the currently bound durable consumer still
// exists during an active replay rebuild, latching projectorFailed when missing.
func (s *Service) probeActiveConsumer(ctx context.Context) error {
	s.bindMu.Lock()
	rPtr := s.activeReactor.Load()
	expected := s.consumerCreatedNS.Load()
	s.bindMu.Unlock()
	if rPtr == nil || *rPtr == nil {
		return nil
	}
	info, err := (*rPtr).Info(ctx)
	if err != nil {
		if errors.Is(err, rita.ErrReactorNotFound) || errors.Is(err, jetstream.ErrConsumerNotFound) {
			s.bindMu.Lock()
			current := s.activeReactor.Load() == rPtr && s.consumerCreatedNS.Load() == expected
			if current {
				s.projectorFailed.Store(true)
			}
			s.bindMu.Unlock()
			if current {
				return fmt.Errorf("board projector reactor missing during replay: %w", err)
			}
		}
		return nil
	}
	if info != nil && expected != 0 && info.Created.UnixNano() != expected {
		s.bindMu.Lock()
		current := s.activeReactor.Load() == rPtr && s.consumerCreatedNS.Load() == expected
		if current {
			s.projectorFailed.Store(true)
		}
		s.bindMu.Unlock()
		if current {
			return errors.New("board projector reactor consumer was replaced during replay")
		}
	}
	return nil
}

// Ready reports whether the board projector reactor is bound and its backing SQLite store responds.
func (s *Service) Ready(ctx context.Context) error {
	if s == nil {
		return errors.New("board service is not initialized")
	}
	if !s.ready.Load() {
		return errors.New("board projector reactor is not ready")
	}
	// Capture the bound reactor and its expected identity together,
	// then re-verify under bindMu before latching/clearing failure: a
	// rebind completing during Info must not let this stale observation
	// mark the new binding failed.
	s.bindMu.Lock()
	rPtr := s.activeReactor.Load()
	expected := s.consumerCreatedNS.Load()
	if rPtr == nil || *rPtr == nil {
		s.projectorFailed.Store(true)
		s.bindMu.Unlock()
		return errors.New("board projector reactor is not bound")
	}
	if s.projectorFailed.Load() {
		s.bindMu.Unlock()
		return errors.New("board projector is unavailable pending a verified rebind")
	}
	s.bindMu.Unlock()

	info, err := (*rPtr).Info(ctx)
	if err != nil {
		if errors.Is(err, rita.ErrReactorNotFound) || errors.Is(err, jetstream.ErrConsumerNotFound) {
			s.bindMu.Lock()
			if s.activeReactor.Load() == rPtr && s.consumerCreatedNS.Load() == expected {
				s.projectorFailed.Store(true)
			}
			s.bindMu.Unlock()
		}
		return fmt.Errorf("board projector reactor info: %w", err)
	}
	if info != nil {
		s.bindMu.Lock()
		current := s.activeReactor.Load() == rPtr && s.consumerCreatedNS.Load() == expected
		if current && expected != 0 && info.Created.UnixNano() != expected {
			s.projectorFailed.Store(true)
			s.bindMu.Unlock()
			return errors.New("board projector reactor consumer was replaced")
		}
		s.bindMu.Unlock()
	}
	if s.db == nil {
		return errors.New("board read store is not initialized")
	}
	if err := s.db.Ping(ctx); err != nil {
		return fmt.Errorf("board read store ping: %w", err)
	}
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	if !s.ready.Load() {
		return errors.New("board projector reactor is not ready")
	}
	if s.activeReactor.Load() != rPtr || s.consumerCreatedNS.Load() != expected {
		return errors.New("board projector reactor binding changed")
	}
	if s.projectorFailed.Load() {
		return errors.New("board projector is unavailable pending a verified rebind")
	}
	return nil
}

// Broadcaster returns the read-model change broadcaster used by SSE streams.
func (s *Service) Broadcaster() *Broadcaster {
	return s.hub
}

// StreamEpoch returns the current event-stream source epoch. It advances only
// on verified stream replacement, never on durable consumer recreation or
// same-stream replay.
func (s *Service) StreamEpoch() uint64 {
	return s.streamEpoch.Load()
}

// Snapshot reads the current projected board items, recent event log, and checkpoint sequence.
func (s *Service) Snapshot(ctx context.Context) (Snapshot, error) {
	var snap Snapshot
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		items, err := zz.OnceListItems(tx)
		if err != nil {
			return fmt.Errorf("list items: %w", err)
		}
		events, err := zz.OnceListRecentEvents(tx, MaxRecentEvents)
		if err != nil {
			return fmt.Errorf("list recent events: %w", err)
		}
		seq, err := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
		if err != nil {
			return fmt.Errorf("read projection checkpoint: %w", err)
		}

		snap = Snapshot{
			Items:         items,
			Events:        events,
			CheckpointSeq: uint64(max(0, seq)),
		}
		return nil
	})
	return snap, err
}

// CreateItem validates and records a new item through Rita, returning its
// generated ID and whether the SQLite projection caught up within the bounded wait.
func (s *Service) CreateItem(ctx context.Context, title, actor string) (string, bool, error) {
	res, err := s.CreateItemWithAccount(ctx, "", title, actor, "", false, nil)
	return res.ID, res.Synced, err
}

// CreateItemWithID is like CreateItem, but uses clientID when it is a valid
// item ID so retrying an unconfirmed submission returns the original item
// instead of appending a duplicate. A non-empty clientID requires a non-nil
// expectedEpoch (returning ErrEpochRequired otherwise) so stale cross-stream
// retries can be distinguished from fresh creates after stream replacement.
// actorExplicit indicates whether the actor was explicitly part of the
// submitted command: for an idempotent retry, an implicit current preference
// reuses the original event actor, while an explicit actor change conflicts.
// CreateResult.Appended reports whether this call newly appended the item
// (false for an idempotent acknowledgment), so callers can avoid side effects
// such as saving the actor preference on a retry.
func (s *Service) CreateItemWithID(ctx context.Context, clientID, title, actor string, actorExplicit bool, expectedEpoch *uint64) (CreateResult, error) {
	return s.CreateItemWithAccount(ctx, clientID, title, actor, "", actorExplicit, expectedEpoch)
}

// CreateItemWithAccount is like CreateItemWithID, but also binds authenticated
// accountID to the created item so idempotent retries match by account ID
// rather than display name alone.
func (s *Service) CreateItemWithAccount(ctx context.Context, clientID, title, actor, accountID string, actorExplicit bool, expectedEpoch *uint64) (CreateResult, error) {
	id := uuid.New().String()
	idempotent := false
	if clientID != "" {
		if !IsValidItemID(clientID) {
			return CreateResult{}, ErrInvalidItemID
		}
		if expectedEpoch == nil {
			return CreateResult{}, ErrEpochRequired
		}
		id = clientID
		idempotent = true
	}
	_, synced, epoch, appended, err := s.decideWithDuplicateCreate(ctx, id, &CmdCreateItem{
		Title:     title,
		Actor:     actor,
		AccountID: accountID,
	}, expectedEpoch, idempotent, actorExplicit)
	if err != nil {
		return CreateResult{Epoch: epoch}, err
	}
	return CreateResult{
		ID:       id,
		Synced:   synced,
		Appended: appended,
		Epoch:    epoch,
	}, nil
}

// ToggleItem sets completion on an existing item through Rita, returning
// whether the SQLite projection caught up within the bounded wait. A nil
// completed flips the current state (legacy clients); a non-nil value sets
// the absolute desired state, so a stale control acting on an outdated
// view is an idempotent no-op instead of flipping the wrong way. When
// expectedEpoch is non-nil, the command is rejected with ErrStaleEpoch
// under the lifecycle gate if the current stream epoch differs.
func (s *Service) ToggleItem(ctx context.Context, id string, completed *bool, actor string, expectedEpoch *uint64) (bool, error) {
	_, synced, _, err := s.decide(ctx, id, &CmdToggleItem{Completed: completed, Actor: actor}, expectedEpoch)
	return synced, err
}

// RenameItem renames an existing item through Rita, returning the authoritative
// stream sequence for the item and whether the SQLite projection caught up
// within the bounded wait (including no-op renames against a lagging
// projection), so the handler can surface pending state and keep the client
// rename editor seeded with the acknowledged title. When expectedEpoch is
// non-nil, the command is rejected with ErrStaleEpoch under the lifecycle
// gate if the current stream epoch differs.
func (s *Service) RenameItem(ctx context.Context, id, title, actor, baseTitle string, expectedEpoch *uint64) (uint64, bool, uint64, error) {
	return s.decide(ctx, id, &CmdRenameItem{Title: title, Actor: actor, BaseTitle: baseTitle}, expectedEpoch)
}

// DeleteItem removes an existing item through Rita, returning whether the
// SQLite projection caught up within the bounded wait. When expectedEpoch is
// non-nil, the command is rejected with ErrStaleEpoch under the lifecycle
// gate if the current stream epoch differs.
func (s *Service) DeleteItem(ctx context.Context, id, actor string, expectedEpoch *uint64) (bool, uint64, error) {
	_, synced, epoch, err := s.decide(ctx, id, &CmdDeleteItem{Actor: actor}, expectedEpoch)
	return synced, epoch, err
}

// startLocked provisions and binds the reactor and returns the absolute
// replayed-counter value callers should wait for: the counter sampled
// before binding plus the consumer backlog measured at bind time. With
// no backlog it returns the current counter (already satisfied). The
// second result reports whether the projection was destructively rebuilt
// (cursor reset), in which case callers must not apply a preserved
// absolute replay target from the pre-rebuild counter baseline.
func (s *Service) preflightIncumbentRestart(ctx context.Context) error {
	if s.reactor == nil {
		return nil
	}
	if s.es == nil {
		return errStreamIdentityUnconfigured
	}
	preflight, err := s.es.CreateOrUpdateReactor(ctx, reactorConfig())
	if err != nil {
		return fmt.Errorf("provision reactor %q: %w", ReactorName, err)
	}
	if _, err := preflight.Info(ctx); err != nil {
		return fmt.Errorf("inspect reactor %q: %w", ReactorName, err)
	}
	// Exercise the same filter-subject tail lookup startLocked uses so
	// missing message-get permissions fail before unbinding the incumbent.
	if _, _, err := s.liveStreamState(ctx, true); err != nil {
		return fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	return ctx.Err()
}

func (s *Service) startLocked(ctx context.Context, forceReplay bool) (uint64, bool, error) {
	s.startAttempted.Store(true)
	// (Re)binding reopens projection-callback admission and drops any
	if err := s.waitReplayRetryJoin(ctx); err != nil {
		return 0, false, err
	}
	s.cancelReplayRetry(false)
	if s.reactor != nil {
		if _, err := s.unbindIncumbent(ctx, "drain rejected reactor before bind"); err != nil {
			return 0, false, err
		}
	}
	// Clear any completed Close join only after any retained rejected
	// reactor has finished draining, so a late callback from the old handle
	// cannot enter projection during restart.
	s.projMu.Lock()
	s.projClosing = false
	s.projJoin = nil
	s.projMu.Unlock()
	checkpoint, err := s.readCheckpoint(ctx)
	if err != nil {
		return 0, false, err
	}

	// A durable incomplete marker from a previous forced rebuild means
	// the positive checkpoint cannot prove completeness (retention may
	// have discarded the missing events): restart the rebuild.
	if incomplete, err := s.replayIncomplete(ctx); err != nil {
		return 0, false, fmt.Errorf("read replay incomplete marker: %w", err)
	} else if incomplete {
		s.verifiedComplete.Store(false)
		checkpoint = 0
	}

	// Provision (but do not bind) the reactor durable before any reset so a
	// JetStream provisioning failure aborts the restart with the existing
	// readable projection and checkpoint intact, instead of leaving the
	// board empty. The handle is discarded here; createAndBindReactor below
	// provisions the handle it actually binds.
	preflightReactor, err := s.es.CreateOrUpdateReactor(ctx, reactorConfig())
	if err != nil {
		return 0, false, fmt.Errorf("provision reactor %q: %w", ReactorName, err)
	}
	preflightInfo, err := preflightReactor.Info(ctx)
	if err != nil {
		return 0, false, fmt.Errorf("inspect reactor %q: %w", ReactorName, err)
	}
	var preflightCreatedNS int64
	if preflightInfo != nil {
		preflightCreatedNS = preflightInfo.Created.UnixNano()
	}
	streamNS, streamLastSeq, err := s.liveStreamState(ctx, true)
	if err != nil {
		return 0, false, fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	savedStreamNS, savedStreamVersion, err := s.readStreamCreatedNS(ctx)
	if err != nil {
		return 0, false, fmt.Errorf("read stream identity: %w", err)
	}
	legacyConsumerMatch := savedStreamVersion < streamIdentityVersion &&
		savedStreamNS != 0 &&
		preflightCreatedNS != 0 &&
		preflightCreatedNS == savedStreamNS
	// Detect source replacement regardless of checkpoint: a command
	// appended to the predecessor stream may not be reflected in the
	// checkpoint yet (checkpoint==0), so gating detection on
	// checkpoint>0 would miss the replacement and let the new
	// stream's sequences confirm the old command in waitSynced.
	// Legacy v1 rows stored the durable consumer's creation time: when
	// that matches the live durable on the verified stream, preserve the
	// checkpoint and migrate the stored row to the stream identity.
	identityMismatch := !legacyConsumerMatch && ((savedStreamNS == 0 && checkpoint > 0) ||
		(savedStreamNS != 0 && streamNS != savedStreamNS))
	if identityMismatch {
		// The JetStream stream was replaced (or no stream identity was
		// persisted) since this SQLite checkpoint was written; rebuild
		// from scratch instead of seeding an unverified checkpoint.
		// Durable consumer recreation on the same stream does not
		// change the stream identity and does not change streamEpoch.
		if !forceReplay {
			s.verifiedComplete.Store(false)
			checkpoint = 0
		}
	}

	rebuilt := false
	if forceReplay || checkpoint == 0 {
		if err := s.verifyReplayHistory(ctx); err != nil {
			return 0, false, err
		}
		s.verifiedComplete.Store(false)
		if err := s.resetReactorCursor(ctx); err != nil {
			return 0, false, err
		}
		checkpoint = 0
		rebuilt = true
	} else {
		// Do not mark verified yet: reads stay gated until the retained
		// checkpoint's consumer passes bind verification below.
		s.hub.Seed(checkpoint)
	}

	// Publish the source epoch only after any destructive replacement reset has
	// claimed its generation and installed the reset barrier. Stream renderers
	// can then never pair old SQLite rows with the new source epoch.
	s.streamEpoch.Store(uint64(streamNS))
	if rebuilt || savedStreamNS != streamNS || savedStreamVersion < streamIdentityVersion {
		if err := s.saveStreamCreatedNS(ctx, streamNS); err != nil {
			return 0, false, fmt.Errorf("save stream identity: %w", err)
		}
	}
	s.bindMu.Lock()
	s.streamIdentityNS.Store(streamNS)
	s.bindMu.Unlock()

	expectedCreatedNS := preflightCreatedNS
	if rebuilt {
		expectedCreatedNS = 0
	}
	reactor, pending, _, replayedBeforeBind, err := s.createAndBindReactor(ctx, expectedCreatedNS, streamNS, !rebuilt)
	if errors.Is(err, errReactorIdentityMismatch) {
		// createAndBindReactor returned before accepting any callbacks, so
		// no events from an unvalidated source reached the projection and
		// there is no consumer to unbind. Re-read the live stream identity
		// first: recreating only the durable consumer on the same stream
		// keeps the retained checkpoint and streamEpoch intact, while a
		// replaced stream advances streamEpoch, resets the projection, and
		// persists the new stream identity before rebinding.
		liveNS, liveLastSeq, liveErr := s.liveStreamState(ctx, true)
		if liveErr != nil {
			return 0, false, fmt.Errorf("inspect stream %q: %w", s.streamName, liveErr)
		}
		if liveNS != streamNS {
			if err := s.verifyReplayHistory(ctx); err != nil {
				return 0, false, err
			}
			s.verifiedComplete.Store(false)
			s.streamEpoch.Store(uint64(liveNS))
			if err := s.resetReactorCursor(ctx); err != nil {
				return 0, false, err
			}
			checkpoint = 0
			rebuilt = true
			streamNS = liveNS
			streamLastSeq = liveLastSeq
			if err := s.saveStreamCreatedNS(ctx, streamNS); err != nil {
				return 0, false, fmt.Errorf("save stream identity: %w", err)
			}
			s.bindMu.Lock()
			s.streamIdentityNS.Store(streamNS)
			s.bindMu.Unlock()
		} else if rebuilt {
			return 0, false, err
		}
		reactor, pending, _, replayedBeforeBind, err = s.createAndBindReactor(ctx, 0, streamNS, !rebuilt)
		if err != nil {
			return 0, false, err
		}
	} else if err != nil {
		return 0, false, err
	}
	s.reactor = reactor
	if !rebuilt {
		s.verifiedComplete.Store(true)
	}
	s.projectorStopped.Store(false)
	// Wake streams waiting in WaitAfterGen: reopening reads without a
	// rebuild (fallback/retained bind) changes no scope generation, and
	// Seed does not release when the checkpoint matches the already
	// released sequence. NotifyAllScopes is a no-op while a destructive
	// rebuild suppresses broadcast (EndReplay owns that release).
	s.hub.NotifyAllScopes()
	_ = replayedBeforeBind
	s.log.Info("board CQRS projector started",
		slog.String("reactor", ReactorName),
		slog.Uint64("checkpoint_seq", checkpoint),
		slog.Uint64("pending", pending),
		slog.Uint64("stream_last_seq", streamLastSeq),
	)
	return streamLastSeq, rebuilt, nil
}

func reactorConfig() rita.ReactorConfig {
	return rita.ReactorConfig{
		Name:          ReactorName,
		Description:   "Projects item domain events into SQLite read tables",
		Filters:       []string{"item"},
		MaxAckPending: 1,
		MaxDeliver:    -1,
		AckWait:       15 * time.Second,
		BackOff:       []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second},
	}
}

// createAndBindReactor provisions a fresh reactor handle, reads its pending
// backlog, and binds the projection handler, retrying transient JetStream
// failures with a short bounded backoff. Discarding a failed attempt's
// handle is safe: Rita's Bind cleans up fully on failure (bound stays
// false, handler context cancelled), so no failed attempt leaves a live
// consumer behind; only the returned handle ever needs Unbind. Retrying
// here is the service-owned
// recovery for a provisioning failure that happens after resetReactorCursor
// has cleared the read model: a successful retry rebinds a fresh consumer
// that replays every event, and a persistent failure leaves the checkpoint
// at 0 so the next Start/Replay always rebuilds from scratch.
func (s *Service) createAndBindReactor(ctx context.Context, expectedCreatedNS, expectedStreamNS int64, retainSQLite bool) (rita.Reactor, uint64, int64, uint64, error) {
	var lastErr error
	for attempt := range maxProvisionAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, 0, 0, 0, ctx.Err()
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
		reactor, err := s.es.CreateOrUpdateReactor(ctx, reactorConfig())
		if err != nil {
			lastErr = fmt.Errorf("provision reactor %q: %w", ReactorName, err)
			continue
		}
		info, err := reactor.Info(ctx)
		if err != nil {
			lastErr = fmt.Errorf("inspect reactor %q: %w", ReactorName, err)
			continue
		}
		preStreamNS, err := s.liveStreamCreatedNS(ctx)
		if err != nil {
			lastErr = fmt.Errorf("inspect stream %q: %w", s.streamName, err)
			continue
		}
		if expectedStreamNS != 0 && preStreamNS != expectedStreamNS {
			// Return before Bind: the backing stream was replaced since
			// startLocked validated it.
			return nil, 0, 0, 0, fmt.Errorf("stream %q identity mismatch: %w", s.streamName, errReactorIdentityMismatch)
		}
		var pending uint64
		var createdNS int64
		if info != nil {
			// Target only work SQLite still needs: NumPending messages
			// not yet delivered. NumAckPending are already-delivered
			// acknowledgment bookkeeping (their projection is already
			// reflected in the checkpoint when fully caught up), so
			// including them would delay readiness past full projection;
			// any redelivered duplicates are deduped by checkpoint.
			pending = info.NumPending
			createdNS = info.Created.UnixNano()
		}
		replayedBeforeBind := s.hub.Replayed()
		matchesExpected := expectedCreatedNS == 0 || createdNS == expectedCreatedNS
		if !matchesExpected {
			// Return before Bind: the durable consumer changed since
			// preflight; startLocked re-checks stream identity before
			// deciding whether to retain the checkpoint or reset.
			return nil, 0, 0, 0, fmt.Errorf("reactor %q identity mismatch: %w", ReactorName, errReactorIdentityMismatch)
		}
		// Bind starts delivery before its post-bind identity check. Hold
		// callbacks at the service boundary until Info verifies that both
		// this consumer and its backing stream still match; rejected
		// attempts must not write rows/checkpoints that a later source
		// could inherit.
		bindingReady := make(chan struct{})
		var bindingAccepted atomic.Bool
		releaseBinding := sync.OnceFunc(func() { close(bindingReady) })
		verifiedProject := func(projectCtx context.Context, event *rita.Event) error {
			select {
			case <-bindingReady:
			case <-projectCtx.Done():
				return projectCtx.Err()
			}
			if !bindingAccepted.Load() {
				return errors.New("reactor binding failed post-bind verification")
			}
			return s.projectEvent(projectCtx, event)
		}
		if err := reactor.Bind(ctx, verifiedProject); err != nil {
			releaseBinding()
			lastErr = fmt.Errorf("bind reactor %q: %w", ReactorName, err)
			continue
		}
		s.reactor = reactor
		// Keep stoppedDuringReplay set until the post-bind verification
		// below passes and this consumer is accepted: clearing it here
		// would reopen the read gate for a consumer that verification
		// may still reject (and a failed fallback bind must remain
		// unavailable until a consumer passes verification).
		postInfo, err := reactor.Info(ctx)
		var postStreamNS int64
		var streamErr error
		if err == nil {
			postStreamNS, streamErr = s.liveStreamCreatedNS(ctx)
		}
		consumerReplaced := postInfo != nil && createdNS != 0 && postInfo.Created.UnixNano() != createdNS
		streamReplaced := streamErr == nil && expectedStreamNS != 0 && postStreamNS != expectedStreamNS
		var coverageErr error
		retainedUncovered := false
		retainedRowMismatch := false
		var retainedCheckpoint uint64
		if err == nil && streamErr == nil && !consumerReplaced && !streamReplaced && retainSQLite {
			retainedCheckpoint, coverageErr = s.readCheckpoint(ctx)
			if coverageErr == nil && postInfo != nil && s.streamJS != nil {
				var ackFloor uint64
				ackFloor, coverageErr = s.consumerAckFloor(ctx, postInfo.Name)
				if coverageErr == nil && ackFloor > retainedCheckpoint {
					retainedUncovered = true
				}
			}
			var covered bool
			if coverageErr == nil && !retainedUncovered {
				covered, coverageErr = s.unappliedEventsCoveredAt(ctx, retainedCheckpoint)
			}
			if coverageErr == nil && !covered {
				retainedUncovered = true
			}
			if coverageErr == nil && !retainedUncovered {
				var recoverable bool
				recoverable, coverageErr = s.liveRowsRecoverableAt(ctx, retainedCheckpoint)
				if coverageErr == nil && !recoverable {
					retainedRowMismatch = true
				}
			}
		}
		if err == nil && streamErr == nil && coverageErr == nil && !consumerReplaced && !streamReplaced && !retainedUncovered && !retainedRowMismatch {
			postInfo, err = reactor.Info(ctx)
			if err == nil {
				postStreamNS, streamErr = s.liveStreamCreatedNS(ctx)
			}
			consumerReplaced = postInfo != nil && createdNS != 0 && postInfo.Created.UnixNano() != createdNS
			streamReplaced = streamErr == nil && expectedStreamNS != 0 && postStreamNS != expectedStreamNS
			if err == nil && streamErr == nil && !consumerReplaced && !streamReplaced && retainSQLite && postInfo != nil && s.streamJS != nil {
				var ackFloor uint64
				ackFloor, coverageErr = s.consumerAckFloor(ctx, postInfo.Name)
				if coverageErr == nil && ackFloor > retainedCheckpoint {
					retainedUncovered = true
				}
			}
		}
		if err != nil || streamErr != nil || coverageErr != nil || consumerReplaced || streamReplaced || retainedUncovered || retainedRowMismatch {
			// Open the callback gate as rejected before Unbind so any
			// delivery already waiting on it returns an error without
			// mutating the projection.
			releaseBinding()
			unbindCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			unbindErr := reactor.Unbind(unbindCtx)
			cancel()
			if unbindErr != nil {
				return nil, 0, 0, 0, fmt.Errorf("unbind replaced reactor %q: %w", ReactorName, unbindErr)
			}
			s.reactor = nil
			if err != nil {
				lastErr = fmt.Errorf("verify reactor %q after bind: %w", ReactorName, err)
			} else if streamErr != nil {
				lastErr = fmt.Errorf("verify stream %q after bind: %w", s.streamName, streamErr)
			} else if coverageErr != nil {
				return nil, 0, 0, 0, fmt.Errorf("verify retained history after bind: %w", coverageErr)
			} else if retainedRowMismatch {
				return nil, 0, 0, 0, fmt.Errorf("retained rows mismatch stream history after bind: %w", errStreamHistoryIncomplete)
			} else if retainedUncovered {
				return nil, 0, 0, 0, fmt.Errorf("unapplied events missing after bind: %w", errStreamHistoryIncomplete)
			} else if streamReplaced {
				return nil, 0, 0, 0, fmt.Errorf("stream %q replaced during bind: %w", s.streamName, errReactorIdentityMismatch)
			} else if expectedCreatedNS != 0 {
				return nil, 0, 0, 0, fmt.Errorf("reactor %q replaced during bind: %w", ReactorName, errReactorIdentityMismatch)
			} else {
				// Same stream, durable consumer replaced before any gated
				// callback was accepted: retry binding a fresh durable
				// without resetting a retained checkpoint.
				lastErr = fmt.Errorf("reactor %q replaced during bind", ReactorName)
			}
			continue
		}
		s.reactor = reactor
		rCopy := reactor
		s.bindMu.Lock()
		if createdNS != 0 {
			s.consumerCreatedNS.Store(createdNS)
		}
		s.activeReactor.Store(&rCopy)
		s.projectorFailed.Store(false)
		s.bindMu.Unlock()
		s.projectorStopped.Store(false)
		bindingAccepted.Store(true)
		releaseBinding()
		s.stoppedDuringReplay.Store(false)
		return reactor, pending, createdNS, replayedBeforeBind, nil
	}
	return nil, 0, 0, 0, lastErr
}

// rebuildState atomically reports whether a destructive SQLite clear or replay
// rebuild is active, returning the reset barrier channel when a SQLite clear
// transaction is currently in flight.
func (s *Service) rebuildState() (rebuilding bool, resetCh <-chan struct{}) {
	s.resetMu.Lock()
	ch := s.resetDone
	s.resetMu.Unlock()
	if ch != nil {
		return true, ch
	}
	return s.hub.suppressingBroadcast() || s.stoppedDuringReplay.Load() || s.projectorStopped.Load() || s.projectorFailed.Load() || (s.startAttempted.Load() && !s.verifiedComplete.Load()), nil
}

func (s *Service) rebuildGeneration() uint64 {
	return s.replayGen.Load()
}

// captureRebuildGeneration reads the generation and whether a reset is active
// together, so a reset that starts before the capture is not mistaken for a
// completed lifecycle.
func (s *Service) captureRebuildGeneration() (uint64, bool) {
	s.resetMu.Lock()
	defer s.resetMu.Unlock()
	return s.replayGen.Load(), s.resetDone != nil
}

// ProjectorStopped reports whether the projector was stopped by Close and
// no replacement binding has passed verification since.
func (s *Service) ProjectorStopped() bool {
	if s == nil {
		return false
	}
	return s.projectorStopped.Load()
}

// ProjectorUnavailable reports whether the projector was stopped by Close or
// latched a terminal failure with no replacement binding verified since.
func (s *Service) ProjectorUnavailable() bool {
	if s == nil {
		return false
	}
	return s.projectorStopped.Load() || s.projectorFailed.Load()
}

func (s *Service) resetBarrierCh() <-chan struct{} {
	s.resetMu.Lock()
	ch := s.resetDone
	s.resetMu.Unlock()
	return ch
}

// activeRecovery reports whether a reset barrier, pending replay target, or
// rebind retry worker is actively running. Unlike isRebuilding, a failed
// replay that left broadcast suppression enabled with no bound consumer or
// retry worker does not count as active recovery. A retained replay target
// alone does not mask a latched projector failure after confirmed consumer
// loss.
func (s *Service) activeRecovery() bool {
	s.resetMu.Lock()
	resetting := s.resetDone != nil
	s.resetMu.Unlock()
	if resetting || s.replayInFlight.Load() {
		return true
	}
	if s.hub.suppressingBroadcast() {
		if s.replayTarget.Load() > 0 && s.bound.Load() && s.activeReactor.Load() != nil && !s.projectorFailed.Load() {
			return true
		}
		curGen := s.replayGen.Load()
		s.replayRetryMu.Lock()
		cleanupActive := s.replayRetryActive && s.replayRetryGen == curGen
		s.replayRetryMu.Unlock()
		if cleanupActive {
			return true
		}
	}
	s.rebindRetryMu.Lock()
	retrying := s.rebindRetryActive
	s.rebindRetryMu.Unlock()
	return retrying
}

// isRebuilding reports whether a destructive SQLite clear or replay rebuild is
// currently in progress, starting before the SQLite clear commits and ending
// when EndReplay releases the rebuilt state.
func (s *Service) isRebuilding() bool {
	s.resetMu.Lock()
	resetting := s.resetDone != nil
	s.resetMu.Unlock()
	return resetting || s.hub.suppressingBroadcast()
}

func (s *Service) waitResetBarrier(ctx context.Context) bool {
	for {
		s.resetMu.Lock()
		ch := s.resetDone
		s.resetMu.Unlock()
		if ch == nil {
			return true
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return false
		}
	}
}

func (s *Service) waitSynced(ctx context.Context, targetSeq uint64, sourceEpoch uint64) bool {
	if targetSeq == 0 {
		return true
	}
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.waitSyncedCtx(waitCtx, targetSeq, sourceEpoch)
}

func (s *Service) waitSyncedCtx(waitCtx context.Context, targetSeq uint64, sourceEpoch uint64) bool {
	if targetSeq == 0 {
		return true
	}
	for {
		// Wait for any in-progress destructive SQLite clear to finish
		// resetting the broadcaster before checking WaitAtLeast.
		if !s.waitResetBarrier(waitCtx) {
			return false
		}
		if s.streamEpoch.Load() != sourceEpoch {
			return false
		}
		if err := s.hub.WaitAtLeast(waitCtx, targetSeq); err != nil {
			return false
		}
		if !s.waitResetBarrier(waitCtx) {
			return false
		}
		if s.streamEpoch.Load() != sourceEpoch {
			return false
		}
		s.resetMu.Lock()
		resetting := s.resetDone != nil
		seq := s.hub.ProjectedSeq()
		sourceChanged := s.streamEpoch.Load() != sourceEpoch
		s.resetMu.Unlock()
		if sourceChanged {
			return false
		}
		if !resetting && seq >= targetSeq {
			rp := s.activeReactor.Load()
			if rp == nil || *rp == nil {
				return false
			}
			streamNS, err := s.liveStreamCreatedNS(waitCtx)
			if err != nil || streamNS != s.streamIdentityNS.Load() {
				return false
			}
			s.resetMu.Lock()
			resettingAfter := s.resetDone != nil
			seqAfter := s.hub.ProjectedSeq()
			sourceChangedAfter := s.streamEpoch.Load() != sourceEpoch
			s.resetMu.Unlock()
			if resettingAfter || sourceChangedAfter || seqAfter < targetSeq {
				return false
			}
			return true
		}
	}
}

func (s *Service) verifyLiveStreamForCommand(ctx context.Context) error {
	expectedStreamNS := s.streamIdentityNS.Load()
	if expectedStreamNS == 0 {
		return nil
	}
	liveStreamNS, err := s.liveStreamCreatedNS(ctx)
	if err != nil {
		return fmt.Errorf("verify stream %q: %w", s.streamName, err)
	}
	if liveStreamNS != expectedStreamNS {
		s.bindMu.Lock()
		if s.streamIdentityNS.Load() == expectedStreamNS {
			s.projectorFailed.Store(true)
		}
		s.bindMu.Unlock()
		return ErrProjectorUnavailable
	}
	return nil
}

func (s *Service) decide(ctx context.Context, itemID string, payload any, expectedEpoch *uint64) (uint64, bool, uint64, error) {
	seq, synced, epoch, _, err := s.decideWithDuplicateCreate(ctx, itemID, payload, expectedEpoch, false, false)
	return seq, synced, epoch, err
}

func (s *Service) decideWithDuplicateCreate(
	ctx context.Context,
	itemID string,
	payload any,
	expectedEpoch *uint64,
	idempotentCreate bool,
	actorExplicit bool,
) (uint64, bool, uint64, bool, error) {
	if !IsValidItemID(itemID) {
		return 0, false, 0, false, ErrInvalidItemID
	}
	// Serialize against stream replacement (Start/Replay bind paths hold
	// the same lifecycle lock): the append is fenced to the stream that
	// supplied this decision, not merely checked against it afterwards.
	release, err := s.lockLifecycle(ctx)
	if err != nil {
		return 0, false, 0, false, err
	}
	released := false
	releaseGate := func() {
		if !released {
			released = true
			release()
		}
	}
	defer releaseGate()

	if s.projectorStopped.Load() || s.stoppedDuringReplay.Load() || s.projectorFailed.Load() || s.activeReactor.Load() == nil {
		return 0, false, 0, false, ErrProjectorUnavailable
	}
	if expectedEpoch != nil && s.streamEpoch.Load() != *expectedEpoch {
		return 0, false, s.streamEpoch.Load(), false, ErrStaleEpoch
	}

	// Bound the locked decision critical section (Evolve catch-up read,
	// live stream check, and Append across retries) so a stalled JetStream
	// call cannot hold the lifecycle gate indefinitely and block other
	// commands or Start/Replay/Close. Any catch-up timeout or error exits
	// immediately and releases the gate via defer releaseGate without
	// appending.
	decideCtx, cancelDecide := context.WithTimeout(ctx, cmp.Or(s.decideTimeout, defaultDecideTimeout))
	defer cancelDecide()
	if err := s.probeActiveConsumer(decideCtx); err != nil {
		return 0, false, 0, false, ErrProjectorUnavailable
	}

	corrID := cmp.Or(logger.StringAttr(ctx, "request_id"), uuid.New().String())
	cmd := &rita.Command{
		ID:   uuid.New().String(),
		Data: payload,
		Meta: map[string]string{"correlation_id": corrID},
	}

	var lastErr error
	for range maxDecideTries {
		sourceEpoch := s.streamEpoch.Load()
		if expectedEpoch != nil && sourceEpoch != *expectedEpoch {
			return 0, false, sourceEpoch, false, ErrStaleEpoch
		}
		agg := &ItemAggregate{ID: itemID}
		model := rita.NewModel(agg)
		evolveSeq, err := s.es.Evolve(decideCtx, model, rita.WithFilters(EntityID(itemID)))
		if err != nil {
			return 0, false, sourceEpoch, false, fmt.Errorf("load aggregate %s: %w", itemID, err)
		}

		if idempotentCreate && !agg.Exists && s.db != nil {
			used, usedErr := s.isUsedItemID(decideCtx, itemID)
			if usedErr != nil {
				return 0, false, sourceEpoch, false, usedErr
			}
			if used {
				// The reservation belongs to the stream that wrote it.
				// A replaced stream with no events for this ID is projector
				// unavailability, not a submission conflict.
				if verifyErr := s.verifyLiveStreamForCommand(decideCtx); verifyErr != nil {
					return 0, false, sourceEpoch, false, verifyErr
				}
				return 0, false, sourceEpoch, false, ErrItemAlreadyExists
			}
		}

		emitted, err := model.Decide(decideCtx, cmd)
		var seq uint64
		if err == nil && len(emitted) == 0 {
			err = rita.ErrNoEvents
		}
		if err == nil {
			// Stream-identity precondition: if the stream was replaced
			// since Evolve supplied this decision, the sequence
			// precondition alone could coincidentally pass against the
			// new stream's subject history. Fail as a conflict so the
			// retry reloads the aggregate and decides again, and reject
			// without appending if the live JetStream stream no longer
			// matches the validated stream identity. Consumer recreation
			// alone does not advance the epoch or change stream identity.
			if s.streamEpoch.Load() != sourceEpoch {
				err = rita.ErrSequenceConflict
			} else if verifyErr := s.verifyLiveStreamForCommand(decideCtx); verifyErr != nil {
				return 0, false, sourceEpoch, false, verifyErr
			} else if _, isCreate := payload.(*CmdCreateItem); !isCreate && s.db != nil {
				var checkpoint int64
				var projLastSeq int64
				var projTitle string
				var projCompleted bool
				var found bool
				readErr := s.db.ReadTX(decideCtx, func(tx *sqlite.Conn) error {
					cp, cpErr := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
					if cpErr != nil {
						return cpErr
					}
					checkpoint = cp
					stmt := tx.Prep(`SELECT last_seq, title, completed FROM items WHERE id = ?`)
					defer func() { _ = stmt.Finalize() }()
					stmt.BindText(1, itemID)
					hasRow, stepErr := stmt.Step()
					if stepErr != nil || !hasRow {
						return stepErr
					}
					found = true
					projLastSeq = stmt.ColumnInt64(0)
					projTitle = stmt.ColumnText(1)
					projCompleted = stmt.ColumnInt64(2) != 0
					return nil
				})
				if readErr != nil {
					return 0, false, sourceEpoch, false, fmt.Errorf("verify item %q projection: %w", itemID, readErr)
				}
				if checkpoint >= int64(evolveSeq) && !found {
					return 0, false, sourceEpoch, false, ErrItemNotFound
				}
				if found && projLastSeq > int64(evolveSeq) {
					return 0, false, sourceEpoch, false, fmt.Errorf("item %q projection ahead of stream history: %w", itemID, errStreamHistoryIncomplete)
				}
				if found && projLastSeq == int64(evolveSeq) && (!agg.Exists || agg.Deleted || agg.Title != projTitle || agg.Completed != projCompleted) {
					return 0, false, sourceEpoch, false, fmt.Errorf("item %q fold disagrees with projection: %w", itemID, errStreamHistoryIncomplete)
				}
				if found && projLastSeq < int64(evolveSeq) {
					projAgg := &ItemAggregate{ID: itemID}
					projModel := rita.NewModel(projAgg)
					if _, foldErr := s.es.Evolve(decideCtx, projModel, rita.WithFilters(EntityID(itemID)), rita.WithStopSequence(uint64(projLastSeq))); foldErr != nil {
						return 0, false, sourceEpoch, false, fmt.Errorf("verify item %q fold at projection sequence: %w", itemID, foldErr)
					}
					if !projAgg.Exists || projAgg.Deleted || projAgg.Title != projTitle || projAgg.Completed != projCompleted {
						return 0, false, sourceEpoch, false, fmt.Errorf("item %q fold at projected sequence disagrees with projection: %w", itemID, errStreamHistoryIncomplete)
					}
				}
				if renameCmd, ok := payload.(*CmdRenameItem); ok && renameCmd.BaseTitle != "" && found && projLastSeq == int64(evolveSeq) && projTitle != renameCmd.BaseTitle {
					return 0, false, sourceEpoch, false, ErrStaleTitle
				}
				if toggleCmd, ok := payload.(*CmdToggleItem); ok && toggleCmd.Completed == nil && found && projLastSeq == int64(evolveSeq) && projCompleted != agg.Completed {
					return 0, false, sourceEpoch, false, fmt.Errorf("legacy toggle item %q state disagrees with projection: %w", itemID, errStreamHistoryIncomplete)
				}
				emitted[0].Expect = rita.ExpectSequenceSubject(evolveSeq, EntityID(itemID))
				seq, err = s.es.Append(decideCtx, emitted)
			} else {
				emitted[0].Expect = rita.ExpectSequenceSubject(evolveSeq, EntityID(itemID))
				seq, err = s.es.Append(decideCtx, emitted)
			}
		}
		if err == nil {
			if _, isCreate := payload.(*CmdCreateItem); isCreate && s.db != nil {
				if recErr := s.recordUsedItemID(decideCtx, itemID); recErr != nil {
					s.log.WarnContext(decideCtx, "record used item ID", slog.String("id", itemID), slog.Any("error", recErr))
				}
			}
			// Append is fenced by the gate + epoch precondition above:
			// release before the projection wait so other commands and
			// Close are not blocked for the wait's duration. waitSynced
			// retains its epoch/reset checks against a concurrent
			// rebuild confirming this sequence.
			releaseGate()
			synced := true
			if len(emitted) > 0 && seq > 0 {
				synced = s.waitSynced(ctx, seq, sourceEpoch)
			}
			return seq, synced, sourceEpoch, true, nil
		}
		if idempotentCreate && errors.Is(err, ErrItemAlreadyExists) {
			createCmd, ok := payload.(*CmdCreateItem)
			if !ok {
				return evolveSeq, false, sourceEpoch, false, err
			}
			// Verify the duplicate under the same source-admission rules
			// as a no-op rename before acknowledging it.
			if s.streamEpoch.Load() != sourceEpoch {
				lastErr = rita.ErrSequenceConflict
				continue
			}
			if verifyErr := s.verifyLiveStreamForCommand(decideCtx); verifyErr != nil {
				return 0, false, sourceEpoch, false, verifyErr
			}
			normTitle, normErr := NormalizeTitle(createCmd.Title)
			if normErr != nil {
				return 0, false, sourceEpoch, false, normErr
			}
			normActor := NormalizeActor(createCmd.Actor)
			actorMatches := !actorExplicit || agg.CreatedBy == normActor
			if createCmd.AccountID != "" || agg.CreatedByAccountID != "" {
				actorMatches = createCmd.AccountID != "" && agg.CreatedByAccountID == createCmd.AccountID
			}
			if !agg.Deleted && agg.CreatedTitle == normTitle && actorMatches {
				waitSeq := cmp.Or(agg.CreatedSeq, evolveSeq)
				if s.db != nil {
					var cpPre int64
					var foundPre bool
					readErr := s.db.ReadTX(decideCtx, func(tx *sqlite.Conn) error {
						cp, cpErr := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
						if cpErr != nil {
							return cpErr
						}
						cpPre = cp
						stmt := tx.Prep(`SELECT 1 FROM items WHERE id = ?`)
						defer func() { _ = stmt.Finalize() }()
						stmt.BindText(1, itemID)
						hasRow, stepErr := stmt.Step()
						if stepErr != nil {
							return stepErr
						}
						foundPre = hasRow
						return nil
					})
					if readErr != nil {
						return 0, false, sourceEpoch, false, fmt.Errorf("verify duplicate item %q projection: %w", itemID, readErr)
					}
					if cpPre >= int64(waitSeq) && !foundPre {
						return evolveSeq, false, sourceEpoch, false, ErrItemAlreadyExists
					}
				}
				confirmCtx, cancelConfirm := context.WithTimeout(ctx, 2*time.Second)
				defer cancelConfirm()
				releaseGate()
				synced := s.waitSyncedCtx(confirmCtx, waitSeq, sourceEpoch)
				if synced && s.db != nil {
					genAfterWait, resetActive := s.captureRebuildGeneration()
					if resetActive {
						return waitSeq, false, sourceEpoch, false, nil
					}
					var checkpoint int64
					var found bool
					readErr := s.db.ReadTX(confirmCtx, func(tx *sqlite.Conn) error {
						cp, err := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
						if err != nil {
							return err
						}
						checkpoint = cp
						stmt := tx.Prep(`SELECT 1 FROM items WHERE id = ?`)
						defer func() { _ = stmt.Finalize() }()
						stmt.BindText(1, itemID)
						hasRow, err := stmt.Step()
						if err != nil {
							return err
						}
						found = hasRow
						return nil
					})
					confirmCtxErr := confirmCtx.Err()
					cancelConfirm()
					if readErr != nil {
						if ctx.Err() == nil && errors.Is(confirmCtxErr, context.DeadlineExceeded) {
							return waitSeq, false, sourceEpoch, false, nil
						}
						return waitSeq, false, sourceEpoch, false, fmt.Errorf("verify duplicate item %q projection: %w", itemID, readErr)
					}
					if s.streamEpoch.Load() != sourceEpoch || s.rebuildGeneration() != genAfterWait || checkpoint < int64(waitSeq) {
						return waitSeq, false, sourceEpoch, false, nil
					}
					if !found {
						return evolveSeq, false, sourceEpoch, false, ErrItemAlreadyExists
					}
				}
				return waitSeq, synced, sourceEpoch, false, nil
			}
			return evolveSeq, false, sourceEpoch, false, ErrItemAlreadyExists
		}
		if errors.Is(err, rita.ErrNoEvents) {
			// Revalidate the stream epoch and live stream identity before
			// acknowledging a no-op: if the source changed since Evolve,
			// reload/reject instead of reporting the old decision as saved.
			if s.streamEpoch.Load() != sourceEpoch {
				lastErr = rita.ErrSequenceConflict
				continue
			}
			if verifyErr := s.verifyLiveStreamForCommand(decideCtx); verifyErr != nil {
				return 0, false, sourceEpoch, false, verifyErr
			}
			// Check for an already-ahead projected row while still holding the
			// lifecycle gate: no local command can advance this item here, so
			// SQLite being ahead indicates pruned stream history rather than a
			// concurrent update after the gate is released.
			if s.db != nil {
				var checkpoint int64
				var projLastSeq int64
				var projTitle string
				var projCompleted bool
				var found bool
				readErr := s.db.ReadTX(decideCtx, func(tx *sqlite.Conn) error {
					cp, cpErr := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
					if cpErr != nil {
						return cpErr
					}
					checkpoint = cp
					stmt := tx.Prep(`SELECT last_seq, title, completed FROM items WHERE id = ?`)
					defer func() { _ = stmt.Finalize() }()
					stmt.BindText(1, itemID)
					hasRow, stepErr := stmt.Step()
					if stepErr != nil || !hasRow {
						return stepErr
					}
					found = true
					projLastSeq = stmt.ColumnInt64(0)
					projTitle = stmt.ColumnText(1)
					projCompleted = stmt.ColumnInt64(2) != 0
					return nil
				})
				if readErr != nil {
					return 0, false, sourceEpoch, false, fmt.Errorf("verify no-op item %q projection: %w", itemID, readErr)
				}
				if checkpoint >= int64(evolveSeq) && !found {
					return 0, false, sourceEpoch, false, ErrItemNotFound
				}
				if found && projLastSeq > int64(evolveSeq) {
					return 0, false, sourceEpoch, false, fmt.Errorf("no-op item %q projection ahead of stream history: %w", itemID, errStreamHistoryIncomplete)
				}
				if found && projLastSeq == int64(evolveSeq) && (projTitle != agg.Title || projCompleted != agg.Completed) {
					return 0, false, sourceEpoch, false, fmt.Errorf("cannot verify no-op for item %q against projection: %w", itemID, errStreamHistoryIncomplete)
				}
			}
			// No-op command (e.g. rename to the same title): nothing was
			// appended, but still wait until the projection has caught
			// up to the loaded sequence before reporting success.
			// Release the gate before that wait (see append path).
			confirmCtx, cancelConfirm := context.WithTimeout(ctx, 2*time.Second)
			defer cancelConfirm()
			releaseGate()
			synced := s.waitSyncedCtx(confirmCtx, evolveSeq, sourceEpoch)
			if synced && s.db != nil {
				genAfterWait, resetActive := s.captureRebuildGeneration()
				if resetActive {
					return evolveSeq, false, sourceEpoch, false, nil
				}
				var checkpoint int64
				var found bool
				var projTitle string
				var projCompleted bool
				var projLastSeq int64
				readErr := s.db.ReadTX(confirmCtx, func(tx *sqlite.Conn) error {
					cp, err := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
					if err != nil {
						return err
					}
					checkpoint = cp
					stmt := tx.Prep(`SELECT title, completed, last_seq FROM items WHERE id = ?`)
					defer func() { _ = stmt.Finalize() }()
					stmt.BindText(1, itemID)
					hasRow, err := stmt.Step()
					if err != nil || !hasRow {
						return err
					}
					found = true
					projTitle = stmt.ColumnText(0)
					projCompleted = stmt.ColumnInt64(1) != 0
					projLastSeq = stmt.ColumnInt64(2)
					return nil
				})
				confirmCtxErr := confirmCtx.Err()
				cancelConfirm()
				if readErr != nil {
					if ctx.Err() == nil && errors.Is(confirmCtxErr, context.DeadlineExceeded) {
						return evolveSeq, false, sourceEpoch, false, nil
					}
					return evolveSeq, false, sourceEpoch, false, fmt.Errorf("verify no-op projection for item %q: %w", itemID, readErr)
				}
				if s.streamEpoch.Load() != sourceEpoch || s.rebuildGeneration() != genAfterWait || checkpoint < int64(evolveSeq) {
					return evolveSeq, false, sourceEpoch, false, nil
				}
				if !found {
					return evolveSeq, false, sourceEpoch, false, ErrItemNotFound
				}
				if projLastSeq == int64(evolveSeq) && (projTitle != agg.Title || projCompleted != agg.Completed) {
					return evolveSeq, false, sourceEpoch, false, fmt.Errorf("cannot verify no-op for item %q against projection: %w", itemID, errStreamHistoryIncomplete)
				}
			}
			return evolveSeq, synced, sourceEpoch, false, nil
		}
		if !errors.Is(err, rita.ErrSequenceConflict) {
			// Aggregate-dependent rejections (for example a missing item)
			// are only authoritative against the stream that supplied the
			// aggregate. Verify the source before returning them so a command
			// against a replaced stream reports projector unavailability
			// instead of a misleading 404.
			if errors.Is(err, ErrItemNotFound) || errors.Is(err, ErrItemAlreadyExists) || errors.Is(err, ErrStaleTitle) {
				if s.streamEpoch.Load() != sourceEpoch {
					lastErr = rita.ErrSequenceConflict
					continue
				}
				if verifyErr := s.verifyLiveStreamForCommand(decideCtx); verifyErr != nil {
					return 0, false, sourceEpoch, false, verifyErr
				}
			}
			return evolveSeq, false, sourceEpoch, false, err
		}
		lastErr = err
	}

	if currentEpoch := s.streamEpoch.Load(); expectedEpoch != nil && currentEpoch != *expectedEpoch {
		return 0, false, currentEpoch, false, ErrStaleEpoch
	}
	return 0, false, s.streamEpoch.Load(), false, fmt.Errorf("optimistic concurrency retry exhausted: %w", lastErr)
}

func (s *Service) projectEvent(ctx context.Context, e *rita.Event) error {
	s.projMu.Lock()
	if s.projClosing {
		s.projMu.Unlock()
		return errors.New("board projector is closing")
	}
	s.projWG.Add(1)
	s.projMu.Unlock()
	defer s.projWG.Done()

	if fn := s.beforeProject.Load(); fn != nil && *fn != nil {
		(*fn)(ctx)
	}

	seq := e.Sequence()
	if seq == 0 {
		s.projectorFailed.Store(true)
		return fmt.Errorf("%w: missing stream sequence on %s", rita.ErrUnprocessable, e.Type)
	}

	itemID, ok := ParseEntityID(e.Entity)
	if !ok {
		s.projectorFailed.Store(true)
		return fmt.Errorf("%w: invalid entity %q", rita.ErrUnprocessable, e.Entity)
	}

	occurredAt := e.Time.UTC().Format(time.RFC3339Nano)
	actor := NormalizeActor(e.Meta["actor"])
	corrID := cmp.Or(e.Meta["correlation_id"], e.ID)

	// Rita acks the JetStream message only after this handler returns nil,
	// so returning success strictly after the projection+checkpoint commit
	// keeps the consumer ack at or behind the durable checkpoint. The store
	// runs synchronous=FULL (see internal/db) so that commit itself is
	// durable before the ack can be sent.
	var applied bool
	err := s.db.WriteBatchTX(ctx, func(tx *sqlite.Conn) error {
		checkpoint, err := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
		if err != nil {
			return err
		}
		if int64(seq) <= checkpoint {
			return nil
		}

		summary, err := applyEventProjection(tx, itemID, int64(seq), actor, occurredAt, e)
		if err != nil {
			return err
		}
		if err := markUsedItemIDTx(tx, itemID); err != nil {
			return err
		}

		if err := zz.OnceAppendEventLog(tx, zz.AppendEventLogParams{
			Seq:           int64(seq),
			Entity:        e.Entity,
			EventType:     cmp.Or(e.Type, "unknown"),
			Actor:         actor,
			Summary:       summary,
			CorrelationId: corrID,
			OccurredAt:    occurredAt,
		}); err != nil {
			return err
		}

		if err := zz.OnceTrimEventLog(tx, MaxRecentEvents); err != nil {
			return err
		}

		if err := zz.OnceSaveProjectionCheckpoint(tx, zz.SaveProjectionCheckpointParams{
			ReactorName: ReactorName,
			LastSeq:     int64(seq),
			UpdatedAt:   occurredAt,
		}); err != nil {
			return err
		}
		applied = true
		return nil
	})
	if err != nil {
		if errors.Is(err, rita.ErrUnprocessable) || errors.Is(err, ErrItemNotFound) {
			s.projectorFailed.Store(true)
		}
		return err
	}
	if !applied {
		s.hub.RecordDelivery(seq)
		if target := s.replayTarget.Load(); target > 0 {
			s.finishLateReplayCatchup(ctx, target)
		}
		return nil
	}

	s.hub.PublishScopes(seq, DefaultScope, EntityID(itemID))
	if target := s.replayTarget.Load(); target > 0 && s.hub.ProjectedSeq() >= target {
		s.finishLateReplayCatchup(ctx, target)
	}
	return nil
}

func (s *Service) finishLateReplayCatchup(ctx context.Context, target uint64) {
	s.readyMu.Lock()
	if !s.bound.Load() {
		s.readyMu.Unlock()
		return
	}
	if cur := s.replayTarget.Load(); cur == 0 || cur != target {
		s.readyMu.Unlock()
		return
	}
	gen := s.replayGen.Load()
	completed := s.hub.ProjectedSeq() >= target
	s.readyMu.Unlock()
	if !completed {
		return
	}
	// Clear the durable marker BEFORE publishing readiness: if the clear
	// fails, leave the target in place (not ready) and retry deletion in
	// the background — an idle board may produce no further applied
	// event to retrigger this check. The delete is scoped to this
	// completion's generation so a stale worker cannot erase a newer
	// lifecycle's marker.
	if err := s.clearReplayIncompleteGen(ctx, gen); err != nil {
		s.log.WarnContext(ctx, "clear replay incomplete marker; scheduling retry", slog.Any("error", err))
		s.launchReplayRetry(target, gen)
		return
	}
	// Verify the conditional delete actually removed our marker: a row
	// still carrying gen or an older generation (e.g. advancing/marking
	// the marker to gen failed earlier and left the previous generation
	// behind) is retried by the recovery worker; a row carrying a newer
	// generation belongs to a newer lifecycle that owns completion (do
	// not publish readiness underneath it).
	remaining, exists, err := s.replayMarkerGen(ctx)
	if err != nil {
		s.log.WarnContext(ctx, "verify replay incomplete marker; scheduling retry", slog.Any("error", err))
		s.launchReplayRetry(target, gen)
		return
	}
	if exists {
		if remaining <= gen {
			s.launchReplayRetry(target, gen)
		}
		return
	}
	s.publishReplayComplete(target, gen)
}

// publishReplayComplete publishes readiness for target only if the
// service is still bound to that same outstanding target in the same
// replay generation: a restart that began during marker deletion sets
// bound=false (and may rebind with the same numeric target in a new
// generation), and must not let this completion publish ready
// underneath it.
func (s *Service) publishReplayComplete(target, gen uint64) {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if !s.bound.Load() || s.replayTarget.Load() != target || s.replayGen.Load() != gen {
		return
	}
	s.verifiedComplete.Store(true)
	if s.hub.suppressingBroadcast() {
		s.hub.EndReplay()
	} else {
		s.hub.NotifyAllScopes()
	}
	s.replayTarget.Store(0)
	s.ready.Store(true)
}

// retryFinishLateReplayCatchup retries clearing the incomplete marker
// with bounded backoff until it commits or the target is superseded
// (unbound, or a new target replaced it). Runs detached from any single
// projector delivery; each attempt rechecks the lifecycle state.
// launchReplayRetry starts the retry worker for gen unless one is
// already running for it. A worker for an older generation may still be
// sleeping out its backoff; launching the new generation's worker does
// not wait for it (the older worker exits on its next generation check,
// and generation-scoped deletes keep the overlap safe).
func (s *Service) cancelReplayRetry(disableAdmission bool) {
	s.replayRetryMu.Lock()
	cancel := s.replayRetryCancel
	s.replayRetryCancel = nil
	s.replayRetryActive = false
	s.replayRetryClosed = disableAdmission
	s.replayRetryMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// stopReplayRetryForRestart replaces a completed-but-stalled marker cleanup
// worker before Replay starts a fresh rebuild. The lifecycle lock is held by
// the caller; closing worker admission and joining the WaitGroup prevents an
// old cleanup from racing the new generation's reset/marker transaction.
// A timed-out join is retained on replayRetryJoin; admission stays closed
// until a later lifecycle call crosses that join.
func (s *Service) stopReplayRetryForRestart(ctx context.Context) error {
	s.replayRetryMu.Lock()
	s.replayRetryClosed = true
	if s.replayRetryCancel != nil {
		s.replayRetryCancel()
	}
	done := s.replayRetryJoin
	if done == nil {
		done = make(chan struct{})
		s.replayRetryJoin = done
		go func() {
			s.replayRetryWG.Wait()
			close(done)
		}()
	}
	s.replayRetryMu.Unlock()

	select {
	case <-done:
		s.replayRetryMu.Lock()
		if s.replayRetryJoin == done {
			s.replayRetryJoin = nil
		}
		s.replayRetryActive = false
		s.replayRetryCancel = nil
		s.replayRetryClosed = false
		s.replayRetryMu.Unlock()
		return nil
	case <-ctx.Done():
		// Keep retry admission closed while the canceled worker finishes;
		// a later lifecycle call must wait on replayRetryJoin before
		// reopening admission or registering a worker.
		return ctx.Err()
	}
}

// waitReplayRetryJoin waits for any retained retry-worker join (from a
// timed-out stopReplayRetryForRestart) before a lifecycle operation reopens
// retry admission or registers a worker on the same WaitGroup.
func (s *Service) waitReplayRetryJoin(ctx context.Context) error {
	s.replayRetryMu.Lock()
	done := s.replayRetryJoin
	s.replayRetryMu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		s.replayRetryMu.Lock()
		if s.replayRetryJoin == done {
			s.replayRetryJoin = nil
		}
		s.replayRetryMu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) completeFallbackBind(ctx context.Context, fbTarget uint64) (bool, error) {
	s.readyMu.Lock()
	s.bound.Store(true)
	// Register the target BEFORE sampling ProjectedSeq so no concurrent
	// projection commit can miss the target between the read and store.
	s.replayTarget.Store(fbTarget)
	complete := fbTarget == 0 || s.hub.ProjectedSeq() >= fbTarget
	if complete {
		s.replayTarget.Store(0)
	}
	s.readyMu.Unlock()
	if !complete {
		return false, nil
	}
	if clearErr := s.clearReplayIncomplete(ctx); clearErr != nil {
		s.readyMu.Lock()
		s.replayTarget.Store(fbTarget)
		s.readyMu.Unlock()
		return true, clearErr
	}
	s.verifiedComplete.Store(true)
	if s.hub.suppressingBroadcast() {
		s.hub.EndReplay()
	} else {
		s.hub.NotifyAllScopes()
	}
	s.readyMu.Lock()
	s.replayTarget.Store(0)
	s.ready.Store(true)
	s.readyMu.Unlock()
	return true, nil
}

func (s *Service) reopenRebindRetry(ctx context.Context) error {
	s.rebindRetryMu.Lock()
	done := s.rebindRetryJoin
	if !s.rebindRetryClosed && done == nil {
		s.rebindRetryMu.Unlock()
		return nil
	}
	s.rebindRetryMu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.rebindRetryMu.Lock()
	if s.rebindRetryJoin == done {
		s.rebindRetryClosed = false
		s.rebindRetryJoin = nil
	}
	s.rebindRetryMu.Unlock()
	return nil
}

func (s *Service) tryRebindRetryAttempt(ctx context.Context, failedGen uint64) (bool, error) {
	release, err := s.lockLifecycle(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	s.rebindRetryMu.Lock()
	closed := s.rebindRetryClosed
	s.rebindRetryMu.Unlock()
	if closed || s.rebindLifecycleGen.Load() != failedGen || s.activeReactor.Load() != nil || s.bound.Load() {
		return true, nil
	}
	if err := s.startWithLifecycleLock(ctx, false, false); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Service) unbindIncumbent(ctx context.Context, op string) (bool, error) {
	if s.reactor == nil {
		return false, nil
	}
	s.stoppedDuringReplay.Store(true)
	s.activeReactor.Store(nil)
	unbindCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := s.reactor.Unbind(unbindCtx)
	cancel()
	if err != nil {
		s.launchRebindRetry()
		return true, fmt.Errorf("%s: %w", op, err)
	}
	s.reactor = nil
	return true, nil
}

func (s *Service) launchRebindRetry() {
	failedGen := s.rebindLifecycleGen.Load()
	s.rebindRetryMu.Lock()
	if s.rebindRetryClosed || s.rebindRetryJoin != nil || (s.rebindRetryActive && s.rebindRetryGen == failedGen) {
		s.rebindRetryMu.Unlock()
		return
	}
	prevCancel := s.rebindRetryCancel
	retryCtx, cancel := context.WithCancel(context.Background())
	s.rebindRetryToken++
	token := s.rebindRetryToken
	s.rebindRetryGen = failedGen
	s.rebindRetryActive = true
	s.rebindRetryCancel = cancel
	s.rebindRetryWG.Go(func() {
		defer func() {
			cancel()
			s.rebindRetryMu.Lock()
			if s.rebindRetryToken == token {
				s.rebindRetryActive = false
				s.rebindRetryCancel = nil
			}
			s.rebindRetryMu.Unlock()
		}()
		for attempt := 0; ; attempt++ {
			delay := 100 * time.Millisecond << min(attempt, 4)
			timer := time.NewTimer(delay)
			select {
			case <-retryCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			attemptCtx, attemptCancel := context.WithTimeout(retryCtx, 10*time.Second)
			done, err := s.tryRebindRetryAttempt(attemptCtx, failedGen)
			attemptCancel()
			if done || err == nil || retryCtx.Err() != nil {
				return
			}
		}
	})
	s.rebindRetryMu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}
}

func (s *Service) launchReplayRetry(target, gen uint64) {
	s.replayRetryMu.Lock()
	if s.replayRetryClosed || (s.replayRetryActive && s.replayRetryGen == gen) {
		s.replayRetryMu.Unlock()
		return
	}
	prevCancel := s.replayRetryCancel
	retryCtx, cancel := context.WithCancel(context.Background())
	s.replayRetryToken++
	token := s.replayRetryToken
	s.replayRetryGen = gen
	s.replayRetryActive = true
	s.replayRetryCancel = cancel
	s.replayRetryWG.Go(func() {
		defer func() {
			cancel()
			if hook := s.replayRetryCleanupHook.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			s.replayRetryMu.Lock()
			if s.replayRetryToken == token {
				s.replayRetryActive = false
				s.replayRetryCancel = nil
			}
			s.replayRetryMu.Unlock()
		}()
		s.retryFinishLateReplayCatchup(retryCtx, target, gen)
	})
	s.replayRetryMu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}
}

func (s *Service) retryFinishLateReplayCatchup(ctx context.Context, target, gen uint64) {
	hadMarker := false
	for attempt := 0; ; attempt++ {
		delay := 100 * time.Millisecond << min(attempt, 3)
		var waitCh <-chan time.Time
		var stopTimer func()
		if fn := s.replayRetryAfter.Load(); fn != nil && *fn != nil {
			waitCh, stopTimer = (*fn)(delay)
		} else {
			timer := time.NewTimer(delay)
			waitCh = timer.C
			stopTimer = func() { timer.Stop() }
		}
		select {
		case <-ctx.Done():
			stopTimer()
			return
		case <-waitCh:
		}

		s.readyMu.Lock()
		active := ctx.Err() == nil && s.bound.Load() && s.replayTarget.Load() == target && s.replayGen.Load() == gen
		s.readyMu.Unlock()
		if !active {
			return
		}
		if s.hub.ProjectedSeq() < target {
			continue
		}
		// Adopt a surviving older-generation marker (from a failed
		// earlier advance/mark) up to this generation via CAS, so the
		// equality-scoped delete below can clear it without ever
		// touching a newer lifecycle's marker: if a newer destructive
		// rebuild intervened, its atomic reset either already rewrote
		// the marker (CAS matches nothing, delete no-ops, verify below
		// yields) or commits its own marker afterwards.
		readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
		remaining, exists, readErr := s.replayMarkerGen(readCtx)
		readCancel()
		if readErr != nil {
			if ctx.Err() != nil {
				return
			}
			s.log.WarnContext(ctx, "retry read replay incomplete marker", slog.Any("error", readErr))
			continue
		}
		if exists {
			if remaining > gen {
				return
			}
			hadMarker = true
		}
		if exists && remaining < gen {
			adoptCtx, adoptCancel := context.WithTimeout(ctx, 5*time.Second)
			adopted, adoptErr := s.adoptReplayMarkerGen(adoptCtx, remaining, gen)
			adoptCancel()
			if adoptErr != nil {
				if ctx.Err() != nil {
					return
				}
				s.log.WarnContext(ctx, "retry adopt replay incomplete marker", slog.Any("error", adoptErr))
				continue
			}
			if !adopted {
				continue
			}
		}
		expectedNS := s.streamIdentityNS.Load()
		opTimeout := s.replayOpTimeout()
		opCtx, opCancel := context.WithTimeout(ctx, opTimeout)
		err := s.clearReplayIncompleteGen(opCtx, gen)
		opCancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.log.WarnContext(ctx, "retry clear replay incomplete marker", slog.Any("error", err))
			continue
		}
		// Verify the delete actually removed the marker before
		// publishing: a surviving row at or below gen means the delete
		// raced a rewrite, so retry; a newer generation belongs to a
		// newer lifecycle, which owns completion.
		verifyCtx, verifyCancel := context.WithTimeout(ctx, 5*time.Second)
		remaining, exists, err = s.replayMarkerGen(verifyCtx)
		verifyCancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.log.WarnContext(ctx, "retry verify replay incomplete marker", slog.Any("error", err))
			continue
		}
		if exists {
			if remaining > gen {
				return
			}
			continue
		}
		// History can be pruned or the stream replaced after
		// clearReplayIncompleteGen's pre-delete validation. Recheck both
		// after the committed delete; for a destructive rebuild (hadMarker)
		// conditionally restore this generation's marker if invalid (retrying
		// on transient SQLite errors while this generation still owns it).
		verifyCtx, verifyCancel = context.WithTimeout(ctx, opTimeout)
		var verifyErr error
		streamMismatch := false
		if hadMarker {
			verifyErr = s.verifyReplayHistory(verifyCtx)
			if verifyErr == nil && expectedNS != 0 && s.streamJS != nil {
				liveNS, idErr := s.liveStreamCreatedNS(verifyCtx)
				if idErr != nil {
					verifyErr = fmt.Errorf("verify replay stream %q: %w", s.streamName, idErr)
				} else if liveNS != expectedNS {
					s.bindMu.Lock()
					if s.streamIdentityNS.Load() == expectedNS {
						s.projectorFailed.Store(true)
					}
					s.bindMu.Unlock()
					streamMismatch = true
				}
			}
		} else {
			verifyErr = s.verifyStartupHistory(verifyCtx, false)
		}
		verifyCancel()
		if hadMarker && (errors.Is(verifyErr, errStreamHistoryIncomplete) || streamMismatch) {
			markCtx, markCancel := context.WithTimeout(ctx, 5*time.Second)
			markErr := s.db.WriteTX(markCtx, func(tx *sqlite.Conn) error {
				if err := execRebuildStateDDL(tx); err != nil {
					return err
				}
				stmt := tx.Prep(`INSERT INTO projection_rebuild_state (reactor_name, incomplete)
					SELECT ?, ?
					WHERE NOT EXISTS (SELECT 1 FROM projection_rebuild_state WHERE reactor_name = ?)
					   OR (SELECT incomplete FROM projection_rebuild_state WHERE reactor_name = ?) <= ?
					ON CONFLICT(reactor_name) DO UPDATE SET incomplete = excluded.incomplete
					WHERE projection_rebuild_state.incomplete <= excluded.incomplete`)
				defer stmt.Reset()
				stmt.BindText(1, ReactorName)
				stmt.BindInt64(2, int64(gen))
				stmt.BindText(3, ReactorName)
				stmt.BindText(4, ReactorName)
				stmt.BindInt64(5, int64(gen))
				_, err := stmt.Step()
				return err
			})
			markCancel()
			if markErr != nil {
				if ctx.Err() != nil {
					return
				}
				s.log.WarnContext(ctx, "restore replay incomplete marker after invalid completion; retrying", slog.Any("error", markErr))
				continue
			}
			return
		}
		if verifyErr != nil {
			if ctx.Err() != nil {
				return
			}
			if !hadMarker && errors.Is(verifyErr, errStreamHistoryIncomplete) {
				s.projectorFailed.Store(true)
				s.log.WarnContext(ctx, "retained catch-up history verification failed", slog.Any("error", verifyErr))
				return
			}
			s.log.WarnContext(ctx, "retry verify replay history after marker delete", slog.Any("error", verifyErr))
			continue
		}
		s.publishReplayComplete(target, gen)
		return
	}
}

func applyEventProjection(
	tx *sqlite.Conn,
	itemID string,
	seq int64,
	actor string,
	occurredAt string,
	e *rita.Event,
) (string, error) {
	switch ev := e.Data.(type) {
	case *ItemCreated:
		err := zz.OnceApplyItemCreated(tx, zz.ApplyItemCreatedParams{
			Id:         itemID,
			Title:      ev.Title,
			Actor:      cmp.Or(ev.CreatedBy, actor),
			Seq:        seq,
			OccurredAt: occurredAt,
		})
		return fmt.Sprintf("Created %q", ev.Title), err

	case *ItemToggled:
		if err := requireProjectedItem(tx, itemID, seq, e.Type); err != nil {
			return "", err
		}
		var completed int64
		stateWord := "reopened"
		if ev.Completed {
			completed = 1
			stateWord = "completed"
		}
		err := zz.OnceApplyItemToggled(tx, zz.ApplyItemToggledParams{
			Completed:  completed,
			Actor:      cmp.Or(ev.ToggledBy, actor),
			Seq:        seq,
			OccurredAt: occurredAt,
			Id:         itemID,
		})
		return fmt.Sprintf("Marked item %s", stateWord), err

	case *ItemRenamed:
		if err := requireProjectedItem(tx, itemID, seq, e.Type); err != nil {
			return "", err
		}
		err := zz.OnceApplyItemRenamed(tx, zz.ApplyItemRenamedParams{
			Title:      ev.Title,
			Actor:      cmp.Or(ev.RenamedBy, actor),
			Seq:        seq,
			OccurredAt: occurredAt,
			Id:         itemID,
		})
		return fmt.Sprintf("Renamed to %q", ev.Title), err

	case *ItemDeleted:
		if err := requireProjectedItem(tx, itemID, seq, e.Type); err != nil {
			return "", err
		}
		err := zz.OnceApplyItemDeleted(tx, zz.ApplyItemDeletedParams{
			Id:  itemID,
			Seq: seq,
		})
		return "Deleted item", err

	default:
		return fmt.Sprintf("Observed %s", e.Type), nil
	}
}

// requireProjectedItem rejects mutation events whose item row is absent:
// the create event is not in the retained history being projected, so
// applying the mutation would silently no-op (UPDATE/DELETE matching zero
// rows) and let an incomplete rebuild advance the checkpoint, clear its
// marker, and report ready with items missing. Returning an error rolls
// back the projection transaction, withholds the ack, and keeps the
// rebuild gated. An existing row is left to the SQL last_seq guard, which
// preserves the already-covered duplicate no-op.
func requireProjectedItem(tx *sqlite.Conn, itemID string, seq int64, eventType string) error {
	stmt := tx.Prep(`SELECT 1 FROM items WHERE id = ?`)
	defer stmt.Reset()
	stmt.BindText(1, itemID)
	hasRow, err := stmt.Step()
	if err != nil {
		return fmt.Errorf("read projected item %s: %w", itemID, err)
	}
	if !hasRow {
		return fmt.Errorf("project %s for missing item %s at seq %d: insufficient retained history: %w", eventType, itemID, seq, ErrItemNotFound)
	}
	return nil
}

func (s *Service) readCheckpoint(ctx context.Context) (uint64, error) {
	var seq int64
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		var err error
		seq, err = zz.OnceGetProjectionCheckpoint(tx, ReactorName)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("read board checkpoint: %w", err)
	}
	return uint64(max(0, seq)), nil
}

func reactorConsumerFilterSubjects(info *jetstream.ConsumerInfo) []string {
	if info == nil {
		return nil
	}
	if len(info.Config.FilterSubjects) > 0 {
		return info.Config.FilterSubjects
	}
	if info.Config.FilterSubject != "" {
		return []string{info.Config.FilterSubject}
	}
	return nil
}

func (s *Service) canRetainCheckpoint(ctx context.Context) (bool, error) {
	checkpoint, err := s.readCheckpoint(ctx)
	if err != nil {
		return false, err
	}
	if checkpoint == 0 {
		return false, nil
	}
	incomplete, err := s.replayIncomplete(ctx)
	if err != nil {
		return false, fmt.Errorf("read replay incomplete marker: %w", err)
	}
	if incomplete {
		return false, nil
	}
	savedStreamNS, savedStreamVersion, err := s.readStreamCreatedNS(ctx)
	if err != nil {
		return false, fmt.Errorf("read stream identity: %w", err)
	}
	streamNS, _, err := s.liveStreamState(ctx, false)
	if err != nil {
		return false, fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	if savedStreamVersion < streamIdentityVersion && savedStreamNS != 0 {
		stream, err := s.streamJS.Stream(ctx, s.streamName)
		if err == nil {
			if consumer, err := stream.Consumer(ctx, ReactorName); err == nil {
				if info, err := consumer.Info(ctx); err == nil && info != nil && info.Created.UnixNano() == savedStreamNS {
					return true, nil
				}
			}
		}
	}
	if savedStreamNS == 0 || streamNS != savedStreamNS {
		return false, nil
	}
	return true, nil
}

func (s *Service) unappliedEventsCovered(ctx context.Context) (bool, error) {
	checkpoint, err := s.readCheckpoint(ctx)
	if err != nil {
		return false, err
	}
	return s.unappliedEventsCoveredAt(ctx, checkpoint)
}

func unappliedRangeCoveredByState(state jetstream.StreamState, checkpoint uint64) (covered, decided bool) {
	if state.LastSeq <= checkpoint {
		return true, true
	}
	if state.Msgs == 0 || state.FirstSeq > checkpoint+1 {
		return false, true
	}
	span := state.LastSeq - state.FirstSeq + 1
	if state.Msgs >= span {
		return true, true
	}
	if state.Lost != nil {
		for _, seq := range state.Lost.Msgs {
			if seq > checkpoint && seq <= state.LastSeq {
				return false, true
			}
		}
	}
	expectedMissing := span - state.Msgs
	if len(state.Deleted) > 0 {
		for _, seq := range state.Deleted {
			if seq > checkpoint && seq <= state.LastSeq {
				return false, true
			}
		}
		deleted := slices.Clone(state.Deleted)
		slices.Sort(deleted)
		var accountedBefore uint64
		for _, seq := range slices.Compact(deleted) {
			if seq >= state.FirstSeq && seq <= checkpoint {
				accountedBefore++
			}
		}
		if accountedBefore == expectedMissing {
			return true, true
		}
	}
	return false, false
}

func (s *Service) unappliedEventsCoveredAt(ctx context.Context, checkpoint uint64) (bool, error) {
	if s.streamJS == nil {
		return false, errStreamIdentityUnconfigured
	}
	stream, err := s.streamJS.Stream(ctx, s.streamName)
	if err != nil {
		return false, fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return false, fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	if covered, decided := unappliedRangeCoveredByState(info.State, checkpoint); decided {
		return covered, nil
	}
	scanLast := info.State.LastSeq
	detailed, detailErr := stream.Info(ctx, jetstream.WithDeletedDetails(true))
	if detailErr == nil {
		if covered, decided := unappliedRangeCoveredByState(detailed.State, checkpoint); decided {
			return covered, nil
		}
		scanLast = detailed.State.LastSeq
	} else if ctx.Err() != nil {
		return false, fmt.Errorf("inspect stream %q deleted details: %w", s.streamName, detailErr)
	}
	// Check tail first so a deletion at LastSeq fails in a single RPC.
	if _, err := stream.GetMsg(ctx, scanLast); err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("inspect stream %q seq %d: %w", s.streamName, scanLast, err)
	}
	for seq := checkpoint + 1; seq < scanLast; seq++ {
		if err := ctx.Err(); err != nil {
			return false, fmt.Errorf("inspect stream %q seq %d: %w", s.streamName, seq, err)
		}
		if _, err := stream.GetMsg(ctx, seq); err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				return false, nil
			}
			return false, fmt.Errorf("inspect stream %q seq %d: %w", s.streamName, seq, err)
		}
	}
	return true, nil
}

type checkpointAggregate struct {
	ItemAggregate
	maxSeq  uint64
	lastSeq uint64
}

func (a *checkpointAggregate) Evolve(ctx context.Context, e *rita.Event) error {
	if e.Sequence() > a.maxSeq {
		return nil
	}
	if err := a.ItemAggregate.Evolve(ctx, e); err != nil {
		return err
	}
	if ev, ok := e.Data.(*ItemCreated); ok && ev.CreatedBy == "" {
		a.CreatedBy = NormalizeActor(e.Meta["actor"])
	}
	a.lastSeq = e.Sequence()
	return nil
}

type allItemsCheckpointAggregate struct {
	maxSeq uint64
	items  map[string]*checkpointAggregate
}

func (a *allItemsCheckpointAggregate) Evolve(ctx context.Context, e *rita.Event) error {
	if e.Sequence() > a.maxSeq {
		return nil
	}
	id, ok := ParseEntityID(e.Entity)
	if !ok {
		return nil
	}
	agg := a.items[id]
	if agg == nil {
		agg = &checkpointAggregate{maxSeq: a.maxSeq}
		a.items[id] = agg
	}
	return agg.Evolve(ctx, e)
}

func (s *Service) consumerAckFloor(ctx context.Context, name string) (uint64, error) {
	if s.streamJS == nil || name == "" {
		return 0, nil
	}
	c, err := s.streamJS.Consumer(ctx, s.streamName, name)
	if err != nil {
		return 0, fmt.Errorf("inspect consumer %q: %w", name, err)
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, fmt.Errorf("consumer %q info: %w", name, err)
	}
	if info == nil {
		return 0, nil
	}
	return info.AckFloor.Stream, nil
}

func (s *Service) liveRowsRecoverable(ctx context.Context) (bool, error) {
	checkpoint, err := s.readCheckpoint(ctx)
	if err != nil {
		return false, err
	}
	return s.liveRowsRecoverableAt(ctx, checkpoint)
}

func (s *Service) liveRowsRecoverableAt(ctx context.Context, checkpoint uint64) (bool, error) {
	if s.db == nil || s.es == nil {
		return false, nil
	}
	var items []*zz.ItemModel
	var usedIDs []string
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		seq, err := zz.OnceGetProjectionCheckpoint(tx, ReactorName)
		if err != nil {
			return err
		}
		if uint64(max(0, seq)) != checkpoint {
			return errors.New("projection checkpoint changed during retained-history validation")
		}
		items, err = zz.OnceListItems(tx)
		if err != nil {
			return err
		}
		tblStmt := tx.Prep(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'projection_used_item_ids'`)
		defer func() { _ = tblStmt.Finalize() }()
		hasTbl, err := tblStmt.Step()
		if err != nil || !hasTbl {
			return err
		}
		stmt := tx.Prep(`SELECT item_id FROM projection_used_item_ids`)
		defer func() { _ = stmt.Finalize() }()
		for {
			hasRow, err := stmt.Step()
			if err != nil {
				return err
			}
			if !hasRow {
				break
			}
			usedIDs = append(usedIDs, stmt.ColumnText(0))
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("read live items: %w", err)
	}
	if len(items) == 0 && len(usedIDs) == 0 {
		return true, nil
	}
	all := &allItemsCheckpointAggregate{
		maxSeq: checkpoint,
		items:  make(map[string]*checkpointAggregate, len(items)),
	}
	evolveCtx := ctx
	var cancelEvolve context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		evolveCtx, cancelEvolve = context.WithTimeout(ctx, cmp.Or(s.decideTimeout, defaultDecideTimeout))
		defer cancelEvolve()
	}
	if _, err := s.es.Evolve(evolveCtx, all, rita.WithFilters("item"), rita.WithStopSequence(checkpoint)); err != nil {
		return false, fmt.Errorf("verify command history: %w", err)
	}
	liveIDs := make(map[string]struct{}, len(items))
	for _, item := range items {
		liveIDs[item.Id] = struct{}{}
		model := all.items[item.Id]
		if model == nil || model.Deleted || !model.Exists {
			return false, nil
		}
		if model.Title != item.Title ||
			model.Completed != (item.Completed != 0) ||
			model.CreatedBy != item.CreatedBy ||
			model.lastSeq != uint64(item.LastSeq) {
			return false, nil
		}
	}
	for _, id := range usedIDs {
		if _, live := liveIDs[id]; live {
			continue
		}
		model := all.items[id]
		if model != nil && model.Exists && !model.Deleted {
			return false, nil
		}
	}
	return true, nil
}

var errStreamHistoryIncomplete = errors.New("stream history incomplete")

func (s *Service) verifyStartupHistory(ctx context.Context, forceReplay bool) error {
	needsFullHistory := forceReplay
	if !needsFullHistory {
		retainable, err := s.canRetainCheckpoint(ctx)
		if err != nil {
			return err
		}
		needsFullHistory = !retainable
	}
	if needsFullHistory {
		return s.verifyReplayHistory(ctx)
	}
	histErr := s.verifyReplayHistory(ctx)
	if histErr == nil {
		return nil
	}
	if errors.Is(histErr, errStreamUndecodable) {
		return histErr
	}
	covered, covErr := s.unappliedEventsCovered(ctx)
	if covErr != nil {
		return covErr
	}
	if !covered {
		return histErr
	}
	recoverable, recErr := s.liveRowsRecoverable(ctx)
	if recErr != nil {
		return recErr
	}
	if !recoverable {
		return histErr
	}
	return nil
}

var errStreamUndecodable = errors.New("stream event undecodable")

type decodeCheckEvolver struct {
	lastSeq uint64
	hook    func(context.Context, uint64) error
}

func (e *decodeCheckEvolver) Evolve(ctx context.Context, ev *rita.Event) error {
	seq := ev.Sequence()
	if e.hook != nil {
		if err := e.hook(ctx, seq); err != nil {
			return err
		}
	}
	if seq > e.lastSeq {
		e.lastSeq = seq
	}
	return nil
}

func (s *Service) replayOpTimeout() time.Duration {
	if s.replayRetryOpTimeout > 0 {
		return s.replayRetryOpTimeout
	}
	return max(5*time.Second, cmp.Or(s.replayWaitTimeout, defaultReplayWaitTimeout))
}

func (s *Service) decodeVerifiedSeqFor(streamNS int64) uint64 {
	s.decodeVerifyMu.Lock()
	defer s.decodeVerifyMu.Unlock()
	if streamNS != 0 && s.decodeVerifiedStream == streamNS {
		return s.decodeVerifiedSeq
	}
	return 0
}

func (s *Service) recordDecodeVerified(streamNS int64, seq uint64) {
	if streamNS == 0 || seq == 0 {
		return
	}
	s.decodeVerifyMu.Lock()
	defer s.decodeVerifyMu.Unlock()
	if streamNS < s.decodeVerifiedStream {
		return
	}
	if streamNS > s.decodeVerifiedStream {
		s.decodeVerifiedStream = streamNS
		s.decodeVerifiedSeq = seq
		return
	}
	if seq > s.decodeVerifiedSeq {
		s.decodeVerifiedSeq = seq
	}
}

func (s *Service) clearDecodeVerified(streamNS int64) {
	s.decodeVerifyMu.Lock()
	defer s.decodeVerifyMu.Unlock()
	if streamNS == 0 || s.decodeVerifiedStream == streamNS {
		s.decodeVerifiedSeq = 0
	}
}

func (s *Service) verifyReplayHistory(ctx context.Context) error {
	if s.streamJS == nil {
		return errStreamIdentityUnconfigured
	}
	stream, err := s.streamJS.Stream(ctx, s.streamName)
	if err != nil {
		return fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("inspect stream %q: %w", s.streamName, err)
	}
	streamNS := info.Created.UnixNano()
	if info.Config.Retention != jetstream.LimitsPolicy ||
		info.Config.MaxAge > 0 ||
		(info.Config.MaxMsgs > 0 && info.Config.Discard != jetstream.DiscardNew) ||
		(info.Config.MaxBytes > 0 && info.Config.Discard != jetstream.DiscardNew) ||
		info.Config.MaxMsgsPerSubject > 0 {
		s.clearDecodeVerified(streamNS)
		return fmt.Errorf("cannot replay %q: %w (retention=%s, max_age=%s, max_msgs=%d, max_bytes=%d, max_msgs_per_subject=%d, discard=%s)",
			s.streamName, errStreamHistoryIncomplete,
			info.Config.Retention, info.Config.MaxAge, info.Config.MaxMsgs, info.Config.MaxBytes, info.Config.MaxMsgsPerSubject, info.Config.Discard)
	}
	if !(info.State.Msgs == 0 && info.State.LastSeq == 0) && (info.State.FirstSeq != 1 || info.State.Msgs != info.State.LastSeq) {
		s.clearDecodeVerified(streamNS)
		return fmt.Errorf("cannot replay %q: %w (first_seq=%d, last_seq=%d, msgs=%d)", s.streamName, errStreamHistoryIncomplete, info.State.FirstSeq, info.State.LastSeq, info.State.Msgs)
	}
	// Rita's Reactor terminates undecodable records before calling the handler,
	// so a later valid event can still advance the checkpoint to target. Verify
	// via Evolve (which returns undecodableEvent on any unpack failure) before
	// clearing SQLite or marking a rebuild complete.
	if s.es != nil && info.State.Msgs > 0 {
		checkUpTo := info.State.LastSeq
		verifiedSeq := s.decodeVerifiedSeqFor(streamNS)
		if verifiedSeq > checkUpTo {
			s.clearDecodeVerified(streamNS)
			verifiedSeq = 0
		}
		if checkUpTo <= verifiedSeq {
			return nil
		}
		evolveCtx := ctx
		var cancelEvolve context.CancelFunc
		var probeBudget time.Duration
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
			if rem := time.Until(deadline); rem > 10*time.Millisecond {
				probeBudget = min(2*time.Second, rem/5)
				evolveCtx, cancelEvolve = context.WithTimeout(ctx, rem-probeBudget)
				defer cancelEvolve()
			}
		} else {
			budget := s.replayOpTimeout()
			if budget > 10*time.Millisecond {
				probeBudget = min(2*time.Second, budget/5)
			}
			evolveCtx, cancelEvolve = context.WithTimeout(ctx, budget-probeBudget)
			defer cancelEvolve()
		}
		checker := &decodeCheckEvolver{}
		if fn := s.decodeCheckHook.Load(); fn != nil && *fn != nil {
			checker.hook = *fn
		}
		opts := []rita.EvolveOption{
			rita.WithFilters("item"),
			rita.WithStopSequence(checkUpTo),
		}
		if verifiedSeq > 0 {
			opts = append(opts, rita.WithAfterSequence(verifiedSeq))
		}
		evolvedSeq, err := s.es.Evolve(evolveCtx, checker, opts...)
		if err != nil {
			if evolveCtx.Err() != nil {
				progressSeq := max(evolvedSeq, checker.lastSeq)
				if progressSeq > verifiedSeq && progressSeq <= checkUpTo &&
					errors.Is(evolveCtx.Err(), context.DeadlineExceeded) &&
					ctx.Err() == nil && probeBudget > 0 {
					checkCtx, cancelCheck := context.WithTimeout(ctx, probeBudget)
					liveNS, idErr := s.liveStreamCreatedNS(checkCtx)
					cancelCheck()
					if idErr == nil && liveNS == streamNS {
						s.recordDecodeVerified(streamNS, progressSeq)
					}
				}
				return evolveCtx.Err()
			}
			if _, ok := errors.AsType[*rita.EvolveError](err); ok {
				return fmt.Errorf("cannot replay %q: %w: %w: %w", s.streamName, errStreamHistoryIncomplete, errStreamUndecodable, err)
			}
			return fmt.Errorf("cannot replay %q: %w: %w", s.streamName, errStreamHistoryIncomplete, err)
		}
		s.recordDecodeVerified(streamNS, checkUpTo)
	}
	return nil
}

// liveStreamState reads the JetStream stream creation time and, when
// withFilterTarget is true, the highest retained sequence matching the
// reactor consumer's full filter subjects (0 when no matching message is
// retained).
func (s *Service) liveStreamState(ctx context.Context, withFilterTarget bool) (int64, uint64, error) {
	if s.streamJS == nil {
		return 0, 0, errStreamIdentityUnconfigured
	}
	stream, err := s.streamJS.Stream(ctx, s.streamName)
	if err != nil {
		return 0, 0, err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return 0, 0, err
	}
	var lastSeq uint64
	if withFilterTarget && info.State.Msgs > 0 {
		consumer, err := stream.Consumer(ctx, ReactorName)
		if err != nil {
			return 0, 0, err
		}
		cInfo, err := consumer.Info(ctx)
		if err != nil {
			return 0, 0, err
		}
		for _, subj := range reactorConsumerFilterSubjects(cInfo) {
			if subj == "" {
				continue
			}
			msg, msgErr := stream.GetLastMsgForSubject(ctx, subj)
			if errors.Is(msgErr, jetstream.ErrMsgNotFound) {
				continue
			}
			if msgErr != nil {
				return 0, 0, msgErr
			}
			if msg.Sequence > lastSeq {
				lastSeq = msg.Sequence
			}
		}
	}
	return info.Created.UnixNano(), lastSeq, nil
}

// liveStreamCreatedNS reads the JetStream stream creation time, the source
// identity that survives durable consumer recreation on the same stream.
func (s *Service) liveStreamCreatedNS(ctx context.Context) (int64, error) {
	createdNS, _, err := s.liveStreamState(ctx, false)
	return createdNS, err
}

const (
	streamIdentityVersion  = 2
	streamIdentityTableDDL = `CREATE TABLE IF NOT EXISTS projection_stream_identity (reactor_name TEXT PRIMARY KEY, created_ns INTEGER NOT NULL, identity_version INTEGER NOT NULL DEFAULT 1)`
)

func (s *Service) readStreamCreatedNS(ctx context.Context) (int64, int64, error) {
	var createdNS int64
	var version int64
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		hasVersionCol := false
		pragma, err := tx.Prepare(`PRAGMA table_info(projection_stream_identity)`)
		if err != nil {
			return err
		}
		defer pragma.Reset()
		for {
			row, stepErr := pragma.Step()
			if stepErr != nil {
				return stepErr
			}
			if !row {
				break
			}
			if pragma.ColumnText(1) == "identity_version" {
				hasVersionCol = true
				break
			}
		}
		query := `SELECT created_ns, 1 FROM projection_stream_identity WHERE reactor_name = ?`
		if hasVersionCol {
			query = `SELECT created_ns, identity_version FROM projection_stream_identity WHERE reactor_name = ?`
		}
		stmt, err := tx.Prepare(query)
		if err != nil {
			return err
		}
		defer stmt.Reset()
		stmt.BindText(1, ReactorName)
		hasRow, err := stmt.Step()
		if err != nil {
			return err
		}
		if hasRow {
			createdNS = stmt.ColumnInt64(0)
			version = stmt.ColumnInt64(1)
		}
		return nil
	})
	if err != nil && strings.Contains(err.Error(), "no such table") {
		return 0, 0, nil
	}
	return createdNS, version, err
}

func (s *Service) saveStreamCreatedNS(ctx context.Context, createdNS int64) error {
	err := s.db.WriteTX(ctx, func(tx *sqlite.Conn) error {
		ddl := tx.Prep(streamIdentityTableDDL)
		defer ddl.Reset()
		if _, err := ddl.Step(); err != nil {
			return err
		}
		hasVersionCol := false
		pragma := tx.Prep(`PRAGMA table_info(projection_stream_identity)`)
		defer pragma.Reset()
		for {
			row, stepErr := pragma.Step()
			if stepErr != nil {
				return stepErr
			}
			if !row {
				break
			}
			if pragma.ColumnText(1) == "identity_version" {
				hasVersionCol = true
				break
			}
		}
		if !hasVersionCol {
			alter := tx.Prep(`ALTER TABLE projection_stream_identity ADD COLUMN identity_version INTEGER NOT NULL DEFAULT 1`)
			defer alter.Reset()
			if _, err := alter.Step(); err != nil {
				return err
			}
		}
		var hasPrev bool
		var prevCreatedNS int64
		var prevVersion int64
		prevStmt := tx.Prep(`SELECT created_ns, identity_version FROM projection_stream_identity WHERE reactor_name = ?`)
		defer func() { _ = prevStmt.Finalize() }()
		prevStmt.BindText(1, ReactorName)
		if row, stepErr := prevStmt.Step(); stepErr != nil {
			return stepErr
		} else if row {
			hasPrev = true
			prevCreatedNS = prevStmt.ColumnInt64(0)
			prevVersion = prevStmt.ColumnInt64(1)
		}
		stmt := tx.Prep(`INSERT INTO projection_stream_identity (reactor_name, created_ns, identity_version) VALUES (?, ?, ?)
			ON CONFLICT(reactor_name) DO UPDATE SET created_ns = excluded.created_ns, identity_version = excluded.identity_version`)
		defer stmt.Reset()
		stmt.BindText(1, ReactorName)
		stmt.BindInt64(2, createdNS)
		stmt.BindInt64(3, streamIdentityVersion)
		if _, err := stmt.Step(); err != nil {
			return err
		}
		// When a verified source replacement changes created_ns, clear the
		// predecessor stream's used-ID reservations atomically in the same
		// transaction while preserving reservations across legacy identity
		// migration (prevVersion < streamIdentityVersion) and same-source replay.
		if hasPrev && prevVersion >= streamIdentityVersion && prevCreatedNS != createdNS {
			tblStmt := tx.Prep(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'projection_used_item_ids'`)
			defer func() { _ = tblStmt.Finalize() }()
			if hasTable, stepErr := tblStmt.Step(); stepErr != nil {
				return stepErr
			} else if hasTable {
				delStmt := tx.Prep(`DELETE FROM projection_used_item_ids`)
				defer func() { _ = delStmt.Finalize() }()
				if _, err := delStmt.Step(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err == nil {
		s.bindMu.Lock()
		s.streamIdentityNS.Store(createdNS)
		s.bindMu.Unlock()
	}
	return err
}

const usedItemIDsTableDDL = `CREATE TABLE IF NOT EXISTS projection_used_item_ids (item_id TEXT PRIMARY KEY)`

func execUsedItemIDsDDL(tx *sqlite.Conn) error {
	stmt := tx.Prep(usedItemIDsTableDDL)
	defer func() { _ = stmt.Finalize() }()
	_, err := stmt.Step()
	return err
}

func markUsedItemIDTx(tx *sqlite.Conn, itemID string) error {
	if err := execUsedItemIDsDDL(tx); err != nil {
		return err
	}
	stmt := tx.Prep(`INSERT OR IGNORE INTO projection_used_item_ids (item_id) VALUES (?)`)
	defer func() { _ = stmt.Finalize() }()
	stmt.BindText(1, itemID)
	_, err := stmt.Step()
	return err
}

func (s *Service) recordUsedItemID(ctx context.Context, itemID string) error {
	return s.db.WriteTX(ctx, func(tx *sqlite.Conn) error {
		return markUsedItemIDTx(tx, itemID)
	})
}

func (s *Service) isUsedItemID(ctx context.Context, itemID string) (bool, error) {
	var used bool
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		tblStmt := tx.Prep(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'projection_used_item_ids'`)
		defer func() { _ = tblStmt.Finalize() }()
		hasTbl, err := tblStmt.Step()
		if err != nil || !hasTbl {
			return err
		}
		stmt := tx.Prep(`SELECT 1 FROM projection_used_item_ids WHERE item_id = ?`)
		defer func() { _ = stmt.Finalize() }()
		stmt.BindText(1, itemID)
		hasRow, err := stmt.Step()
		if err != nil {
			return err
		}
		used = hasRow
		return nil
	})
	return used, err
}

const rebuildStateTableDDL = `CREATE TABLE IF NOT EXISTS projection_rebuild_state (reactor_name TEXT PRIMARY KEY, incomplete INTEGER NOT NULL)`

func execRebuildStateDDL(tx *sqlite.Conn) error {
	stmt := tx.Prep(rebuildStateTableDDL)
	defer stmt.Reset()
	_, err := stmt.Step()
	return err
}

// markReplayIncomplete durably records (in a dedicated table, leaving the
// checkpoint row untouched) that a forced rebuild timed out incomplete.
// The next start reads the marker and restarts the rebuild from scratch
// instead of trusting a positive checkpoint. Within this process the
// in-memory replay target still drives late catch-up readiness. The
// marker survives both applied events and process replacement, which
// covers the case where consumer backlog alone cannot prove a prior
// replay completed (for example after retention discarded unacknowledged
// events). It is only set on forced-rebuild timeouts (Replay / forced
// Start); ordinary startup catch-up timeouts keep the checkpoint and
// rely on the preserved in-memory target plus consumer backlog.
func markReplayIncompleteTx(tx *sqlite.Conn, gen int64) error {
	if err := execRebuildStateDDL(tx); err != nil {
		return err
	}
	stmt := tx.Prep(`INSERT INTO projection_rebuild_state (reactor_name, incomplete) VALUES (?, ?)
		ON CONFLICT(reactor_name) DO UPDATE SET incomplete = excluded.incomplete`)
	defer stmt.Reset()
	stmt.BindText(1, ReactorName)
	stmt.BindInt64(2, gen)
	_, err := stmt.Step()
	return err
}

// adoptReplayMarkerGen rewrites the marker from expected to gen with a
// compare-and-swap on the exact observed value, reporting whether it
// adopted the row. A marker survives at an older generation when
// advancing/marking it to the completing generation failed earlier
// (log-only paths); adopting it to gen makes the equality-scoped delete
// below safe to clear it once this generation has caught up, while the
// CAS predicate guarantees a newer lifecycle's marker (rewritten by its
// atomic reset transaction, or any other value) is never adopted,
// deleted, or otherwise disturbed by a stale completion worker.
//
// A newer lifecycle also cannot proceed with an unfinished destructive
// rebuild while the marker still carries this older generation: its
// reset transaction clears the projection and rewrites the marker
// atomically before any rebuild work, and a failed reset transaction
// aborts that lifecycle with the projection untouched (still complete
// as of this generation's catch-up). A newer ordinary lifecycle either
// observes the marker at startup and resets as above, or observes no
// marker only after this completion proved the checkpoint trustworthy.
// So adopting and clearing the older marker can never remove recovery
// state a live lifecycle depends on.
func (s *Service) adoptReplayMarkerGen(ctx context.Context, expected, gen uint64) (bool, error) {
	adopted := false
	err := s.db.WriteTX(ctx, func(tx *sqlite.Conn) error {
		if err := execRebuildStateDDL(tx); err != nil {
			return err
		}
		stmt := tx.Prep(`UPDATE projection_rebuild_state SET incomplete = ? WHERE reactor_name = ? AND incomplete = ?`)
		defer stmt.Reset()
		stmt.BindInt64(1, int64(gen))
		stmt.BindText(2, ReactorName)
		stmt.BindInt64(3, int64(expected))
		if _, err := stmt.Step(); err != nil {
			return err
		}
		adopted = tx.Changes() > 0
		return nil
	})
	return adopted, err
}

// verifyReplayCompletionSource checks that an active rebuild's stream history
// is still intact and still belongs to the validated stream identity recorded
// in streamIdentityNS before clearing the incomplete marker.
func (s *Service) verifyReplayCompletionSource(ctx context.Context) error {
	if s.streamJS == nil {
		return nil
	}
	incomplete, err := s.replayIncomplete(ctx)
	if err != nil {
		return err
	}
	if !incomplete {
		return nil
	}
	if err := s.verifyReplayHistory(ctx); err != nil {
		return err
	}
	if expectedNS := s.streamIdentityNS.Load(); expectedNS != 0 {
		liveNS, err := s.liveStreamCreatedNS(ctx)
		if err != nil {
			return fmt.Errorf("verify replay stream %q: %w", s.streamName, err)
		}
		if liveNS != expectedNS {
			s.bindMu.Lock()
			if s.streamIdentityNS.Load() == expectedNS {
				s.projectorFailed.Store(true)
			}
			s.bindMu.Unlock()
			return fmt.Errorf("cannot complete replay %q: stream replaced during replay", s.streamName)
		}
	}
	return nil
}

// clearReplayIncompleteGen deletes the marker only if it still carries
// gen: a stale completion worker from a previous lifecycle must not
// delete a newer lifecycle's marker. When a rebuild marker is active and
// streamJS is configured, verify stream history is still intact before
// clearing the marker so mid-rebuild retention eviction cannot mark a
// partial rebuild complete.
func (s *Service) clearReplayIncompleteGen(ctx context.Context, gen uint64) error {
	if err := s.verifyReplayCompletionSource(ctx); err != nil {
		return err
	}
	return s.db.WriteTX(ctx, func(tx *sqlite.Conn) error {
		if err := execRebuildStateDDL(tx); err != nil {
			return err
		}
		stmt := tx.Prep(`DELETE FROM projection_rebuild_state WHERE reactor_name = ? AND incomplete = ?`)
		defer stmt.Reset()
		stmt.BindText(1, ReactorName)
		stmt.BindInt64(2, int64(gen))
		_, err := stmt.Step()
		return err
	})
}

func (s *Service) clearReplayIncomplete(ctx context.Context) error {
	incomplete, err := s.replayIncomplete(ctx)
	if err != nil || !incomplete {
		return err
	}
	if err := s.verifyReplayCompletionSource(ctx); err != nil {
		return err
	}
	return s.db.WriteTX(ctx, func(tx *sqlite.Conn) error {
		if err := execRebuildStateDDL(tx); err != nil {
			return err
		}
		stmt := tx.Prep(`DELETE FROM projection_rebuild_state WHERE reactor_name = ?`)
		defer stmt.Reset()
		stmt.BindText(1, ReactorName)
		_, err := stmt.Step()
		return err
	})
}

// replayMarkerGen reads the durable marker's generation and presence.
func (s *Service) replayMarkerGen(ctx context.Context) (gen uint64, exists bool, err error) {
	err = s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		tblStmt := tx.Prep(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'projection_rebuild_state'`)
		defer func() { _ = tblStmt.Finalize() }()
		hasTbl, err := tblStmt.Step()
		if err != nil || !hasTbl {
			return err
		}
		stmt := tx.Prep(`SELECT incomplete FROM projection_rebuild_state WHERE reactor_name = ?`)
		defer stmt.Reset()
		stmt.BindText(1, ReactorName)
		hasRow, err := stmt.Step()
		if err != nil {
			return err
		}
		if hasRow {
			gen = uint64(max(0, stmt.ColumnInt64(0)))
			exists = true
		}
		return nil
	})
	return gen, exists, err
}

func (s *Service) replayIncomplete(ctx context.Context) (bool, error) {
	_, incomplete, err := s.replayMarkerGen(ctx)
	return incomplete, err
}

func (s *Service) resetReactorCursor(ctx context.Context) error {
	resetCh := make(chan struct{})
	s.resetMu.Lock()
	s.resetDone = resetCh
	gen := s.replayGen.Add(1)
	s.resetMu.Unlock()
	defer func() {
		s.resetMu.Lock()
		if s.resetDone == resetCh {
			s.resetDone = nil
		}
		s.resetMu.Unlock()
		close(resetCh)
	}()
	if err := s.db.WriteTX(ctx, func(tx *sqlite.Conn) error {
		if err := zz.OnceClearItems(tx); err != nil {
			return err
		}
		if err := zz.OnceClearEventLog(tx); err != nil {
			return err
		}
		if err := zz.OnceResetProjectionCheckpoint(tx, ReactorName); err != nil {
			return err
		}
		// Persist the incomplete marker in the same transaction as the
		// projection clear, so a crash right after the clear cannot leave
		// a positive checkpoint (written by the next applied event)
		// without the marker that forces a rebuild on the next start.
		// The value is this rebuild's claimed generation (claimed by the
		// caller before the transaction): stale completion workers from
		// the previous lifecycle carry smaller generations and their
		// conditional deletes cannot erase this marker. Row existence
		// (not the value) is what readers treat as incomplete.
		return markReplayIncompleteTx(tx, int64(gen))
	}); err != nil {
		return err
	}
	// The clear committed: begin replay suppression and reset the hub
	// watermark immediately, even if durable deletion below fails, so
	// WaitAtLeast cannot report the pre-clear sequence as projected and
	// scoped waiters stay blocked until EndReplay releases them once at
	// catch-up. (The notifying standalone Reset would release sequence
	// 0 early.) A failed deletion is recoverable by the next reset
	// (clear commits again, deletion retried); if the SQLite clear
	// itself failed above, the old watermark is preserved.
	s.hub.BeginReplay()
	// Delete the durable only after the SQLite clear commits: if the
	// clear fails, both the checkpoint and the consumer identity remain
	// intact, so fallback/startup recovery takes the retained path
	// instead of interpreting a recreated consumer as a source change
	// and clearing the surviving projection a second time.
	if err := s.es.DeleteReactor(ctx, ReactorName); err != nil && !errors.Is(err, rita.ErrReactorNotFound) {
		return fmt.Errorf("reset reactor %q: %w", ReactorName, err)
	}
	return nil
}
