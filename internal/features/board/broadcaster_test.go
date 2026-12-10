package board_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"ritastar/internal/features/board"
)

func TestBroadcasterReplayCoalescing(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(3)
	_, genBefore := b.State()

	wokeEarly := make(chan struct{}, 1)
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelWait()

	finalCh := make(chan struct {
		seq uint64
		gen uint64
		err error
	}, 1)
	go func() {
		seq, gen, err := b.WaitAfterGen(waitCtx, genBefore)
		finalCh <- struct {
			seq uint64
			gen uint64
			err error
		}{seq: seq, gen: gen, err: err}
	}()

	// Give WaitAfterGen a moment to enter select.
	time.Sleep(15 * time.Millisecond)

	b.BeginReplay()
	b.Publish(1)
	b.Publish(2)

	// WaitReplayed must still wake on projected events while SSE broadcasts are muted.
	replayedCtx, cancelReplayed := context.WithTimeout(t.Context(), time.Second)
	defer cancelReplayed()
	if err := b.WaitReplayed(replayedCtx, 2); err != nil {
		t.Fatalf("WaitReplayed: %v", err)
	}

	select {
	case res := <-finalCh:
		wokeEarly <- struct{}{}
		t.Fatalf("WaitAfterGen woke prematurely during replay: %+v", res)
	case <-time.After(30 * time.Millisecond):
	}
	_ = wokeEarly

	b.Publish(3)
	b.EndReplay()

	select {
	case res := <-finalCh:
		if res.err != nil {
			t.Fatalf("WaitAfterGen error after EndReplay: %v", res.err)
		}
		if res.seq != 3 || res.gen != genBefore+1 {
			t.Fatalf("WaitAfterGen = (seq=%d, gen=%d), want (3, %d)", res.seq, res.gen, genBefore+1)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for WaitAfterGen after EndReplay")
	}
}

func TestBroadcasterScopedInvalidation(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0)
	defer b.Close()

	subAlpha := b.Subscribe("item.alpha")
	defer subAlpha.Close()
	subBeta := b.Subscribe("item.beta")
	defer subBeta.Close()

	if got := b.Stats().ActiveScopes; got != 3 {
		t.Fatalf("ActiveScopes = %d, want 3 (default + alpha + beta)", got)
	}

	_, defGen := b.State()
	_, alphaGen := subAlpha.State()
	_, betaGen := subBeta.State()

	type waitRes struct {
		seq uint64
		gen uint64
		err error
	}
	alphaCh := make(chan waitRes, 1)
	defCh := make(chan waitRes, 1)
	betaCh := make(chan waitRes, 1)

	waitCtx, cancelWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelWait()
	go func() {
		seq, gen, err := subAlpha.WaitAfterGen(waitCtx, alphaGen)
		alphaCh <- waitRes{seq: seq, gen: gen, err: err}
	}()
	go func() {
		seq, gen, err := b.WaitAfterGen(waitCtx, defGen)
		defCh <- waitRes{seq: seq, gen: gen, err: err}
	}()

	betaCtx, cancelBeta := context.WithTimeout(t.Context(), 45*time.Millisecond)
	defer cancelBeta()
	go func() {
		seq, gen, err := subBeta.WaitAfterGen(betaCtx, betaGen)
		betaCh <- waitRes{seq: seq, gen: gen, err: err}
	}()

	time.Sleep(10 * time.Millisecond)
	b.PublishScopes(1, board.DefaultScope, "item.alpha", "item.unwatched")

	// Unwatched scopes must not allocate scope tracking state.
	if got := b.Stats().ActiveScopes; got != 3 {
		t.Fatalf("ActiveScopes after unwatched publish = %d, want 3", got)
	}
	if seq, gen := b.ScopeState("item.unwatched"); seq != 0 || gen != 0 {
		t.Fatalf("unwatched scope state = (%d, %d), want (0, 0)", seq, gen)
	}

	if res := <-alphaCh; res.err != nil || res.seq != 1 || res.gen != alphaGen+1 {
		t.Fatalf("alpha waiter = %+v, want seq=1 gen=%d err=nil", res, alphaGen+1)
	}
	if res := <-defCh; res.err != nil || res.seq != 1 || res.gen != defGen+1 {
		t.Fatalf("default waiter = %+v, want seq=1 gen=%d err=nil", res, defGen+1)
	}
	if res := <-betaCh; !errors.Is(res.err, context.DeadlineExceeded) || res.gen != betaGen {
		t.Fatalf("beta waiter = %+v, want DeadlineExceeded with unchanged gen %d", res, betaGen)
	}

	// Closing subscriptions removes dynamic scopes (idempotent Close).
	subAlpha.Close()
	subAlpha.Close()
	subBeta.Close()
	if got := b.Stats().ActiveScopes; got != 1 {
		t.Fatalf("ActiveScopes after Close = %d, want 1 (default only)", got)
	}
}

func TestBroadcasterTrailingEdgeCoalescing(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0, board.WithCoalesceWindow(60*time.Millisecond))
	defer b.Close()

	_, gen0 := b.State()

	// First update after idle must release immediately.
	b.Publish(1)
	if seq, gen := b.State(); seq != 1 || gen != gen0+1 {
		t.Fatalf("after first publish State() = (%d, %d), want (1, %d)", seq, gen, gen0+1)
	}

	// Burst updates inside the coalesce window must still unblock WaitAtLeast immediately
	// while collapsing SSE WaitAfterGen wakeups into a single trailing-edge release.
	b.Publish(2)
	b.Publish(3)
	b.Publish(4)

	syncCtx, cancelSync := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancelSync()
	if err := b.WaitAtLeast(syncCtx, 4); err != nil {
		t.Fatalf("WaitAtLeast should not be delayed by coalesce window: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelWait()
	seq, gen, err := b.WaitAfterGen(waitCtx, gen0+1)
	if err != nil {
		t.Fatalf("WaitAfterGen trailing edge failed: %v", err)
	}
	if seq != 4 || gen != gen0+2 {
		t.Fatalf("trailing WaitAfterGen = (seq=%d, gen=%d), want (4, %d)", seq, gen, gen0+2)
	}

	stats := b.Stats()
	if stats.Publishes != 4 || stats.Releases != 2 || stats.Coalesced != 2 {
		t.Fatalf("Stats() = %+v, want Publishes=4 Releases=2 Coalesced=2", stats)
	}
}

func TestBroadcasterCloseStopsPendingTimers(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0, board.WithCoalesceWindow(30*time.Millisecond))
	b.Publish(1)
	_, genAfterFirst := b.State()

	b.Publish(2) // schedules trailing-edge timer
	b.Close()

	time.Sleep(60 * time.Millisecond)

	if _, gen := b.State(); gen != genAfterFirst {
		t.Fatalf("generation advanced after Close: got %d, want %d", gen, genAfterFirst)
	}
}

func TestBroadcasterRevisionAdvancesDuringCoalescing(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0, board.WithCoalesceWindow(150*time.Millisecond))
	defer b.Close()

	rev0 := b.Revision()
	b.Publish(1)
	_, genAfterFirst := b.State()
	rev1 := b.Revision()
	if rev1 <= rev0 {
		t.Fatalf("Revision after first publish = %d, want > %d", rev1, rev0)
	}

	// Subsequent burst publishes keep DefaultScope.gen unchanged while advancing Revision immediately.
	b.Publish(2)
	b.Publish(3)
	if _, genDuringBurst := b.State(); genDuringBurst != genAfterFirst {
		t.Fatalf("DefaultScope gen changed inside coalesce window: got %d, want %d", genDuringBurst, genAfterFirst)
	}
	revBurst := b.Revision()
	if revBurst != rev1+2 {
		t.Fatalf("Revision during burst = %d, want %d", revBurst, rev1+2)
	}

	b.BeginReplay()
	revReplayStart := b.Revision()
	b.EndReplay()
	revReplayEnd := b.Revision()
	b.Reset()
	revReset := b.Revision()
	if !(revBurst < revReplayStart && revReplayStart < revReplayEnd && revReplayEnd < revReset) {
		t.Fatalf("expected strictly monotonic revisions across replay/reset: %d < %d < %d < %d", revBurst, revReplayStart, revReplayEnd, revReset)
	}
}
