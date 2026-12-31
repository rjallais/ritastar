package board_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"ritastar/internal/features/board"
)

func TestBroadcasterReplayCoalescing(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(3)
		_, genBefore := b.State()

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

		replayedCh := make(chan error, 1)
		replayedCtx, cancelReplayed := context.WithTimeout(t.Context(), time.Second)
		defer cancelReplayed()
		go func() {
			replayedCh <- b.WaitReplayed(replayedCtx, 2)
		}()

		// Ensure both waiters are blocked before publishing replay progress.
		synctest.Wait()

		b.BeginReplay()
		b.Publish(1)
		b.Publish(2)
		synctest.Wait()

		select {
		case err := <-replayedCh:
			if err != nil {
				t.Fatalf("WaitReplayed: %v", err)
			}
		default:
			t.Fatal("WaitReplayed did not complete after replay progress")
		}

		select {
		case res := <-finalCh:
			t.Fatalf("WaitAfterGen woke prematurely during replay: %+v", res)
		default:
		}

		b.Publish(3)
		b.EndReplay()
		synctest.Wait()

		select {
		case res := <-finalCh:
			if res.err != nil {
				t.Fatalf("WaitAfterGen error after EndReplay: %v", res.err)
			}
			if res.seq != 3 || res.gen != genBefore+1 {
				t.Fatalf("WaitAfterGen = (seq=%d, gen=%d), want (3, %d)", res.seq, res.gen, genBefore+1)
			}
		default:
			t.Fatal("WaitAfterGen did not wake after EndReplay")
		}
	})
}

func TestBroadcasterScopedInvalidation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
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

		synctest.Wait()
		b.PublishScopes(1, board.DefaultScope, "item.alpha", "item.unwatched")
		synctest.Wait()

		// Unwatched scopes must not allocate scope tracking state.
		if got := b.Stats().ActiveScopes; got != 3 {
			t.Fatalf("ActiveScopes after unwatched publish = %d, want 3", got)
		}
		if seq, gen := b.ScopeState("item.unwatched"); seq != 0 || gen != 0 {
			t.Fatalf("unwatched scope state = (%d, %d), want (0, 0)", seq, gen)
		}

		select {
		case res := <-alphaCh:
			if res.err != nil || res.seq != 1 || res.gen != alphaGen+1 {
				t.Fatalf("alpha waiter = %+v, want seq=1 gen=%d err=nil", res, alphaGen+1)
			}
		default:
			t.Fatal("alpha waiter did not wake after PublishScopes")
		}
		select {
		case res := <-defCh:
			if res.err != nil || res.seq != 1 || res.gen != defGen+1 {
				t.Fatalf("default waiter = %+v, want seq=1 gen=%d err=nil", res, defGen+1)
			}
		default:
			t.Fatal("default waiter did not wake after PublishScopes")
		}
		select {
		case res := <-betaCh:
			t.Fatalf("beta waiter woke prematurely: %+v", res)
		default:
		}

		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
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
	})
}

func TestBroadcasterTrailingEdgeCoalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0, board.WithCoalesceWindow(60*time.Millisecond))
		defer b.Close()

		_, gen0 := b.State()

		// First update after idle must release immediately.
		b.Publish(1)
		if seq, gen := b.State(); seq != 1 || gen != gen0+1 {
			t.Fatalf("after first publish State() = (%d, %d), want (1, %d)", seq, gen, gen0+1)
		}

		// Block a WaitAtLeast waiter BEFORE the burst, then assert it
		// returns on sequence alone (via synctest.Wait, without advancing
		// the fake clock to the coalesce timer's trailing edge) while
		// SSE WaitAfterGen wakeups still collapse into one release.
		waitErr := make(chan error, 1)
		go func() { waitErr <- b.WaitAtLeast(context.Background(), 4) }()
		synctest.Wait()

		b.Publish(2)
		b.Publish(3)
		b.Publish(4)

		synctest.Wait()
		select {
		case err := <-waitErr:
			if err != nil {
				t.Fatalf("WaitAtLeast should not be delayed by coalesce window: %v", err)
			}
		default:
			t.Fatal("WaitAtLeast waiter did not return before trailing-edge timer")
		}
		if stats := b.Stats(); stats.Releases != 1 {
			t.Fatalf("Releases before trailing edge = %d, want 1", stats.Releases)
		}

		waitCtx, cancelWait := context.WithTimeout(context.Background(), time.Second)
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
	})
}

func TestBroadcasterAdvanceRevisionDoesNotChangeScopeState(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(5)
	defer b.Close()

	revBefore := b.Revision()
	seqBefore, genBefore := b.State()

	b.AdvanceRevision()

	if revAfter := b.Revision(); revAfter != revBefore+1 {
		t.Fatalf("Revision after AdvanceRevision = %d, want %d", revAfter, revBefore+1)
	}
	if seqAfter, genAfter := b.State(); seqAfter != seqBefore || genAfter != genBefore {
		t.Fatalf("State after AdvanceRevision = (%d, %d), want unchanged (%d, %d)", seqAfter, genAfter, seqBefore, genBefore)
	}

	// A closed broadcaster ignores revision advances.
	b.Close()
	revClosed := b.Revision()
	b.AdvanceRevision()
	if got := b.Revision(); got != revClosed {
		t.Fatalf("Revision after AdvanceRevision on closed broadcaster = %d, want unchanged %d", got, revClosed)
	}
}

func TestBroadcasterReopenKeepsPreCloseSubscriptionsClosed(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0)
	sub := b.Subscribe(board.DefaultScope)
	seqBefore, genBefore, closedBefore := sub.StateWithStatus()
	if seqBefore != 0 || genBefore != 0 || closedBefore {
		t.Fatalf("new subscription StateWithStatus = (%d, %d, %v), want (0, 0, false)", seqBefore, genBefore, closedBefore)
	}
	alpha := b.Subscribe("item.alpha")
	if got := b.Stats().ActiveScopes; got != 2 {
		t.Fatalf("ActiveScopes before Close = %d, want 2 (default + alpha)", got)
	}

	b.Close()
	if seq, gen, closed := sub.StateWithStatus(); seq != 0 || gen != 0 || !closed {
		t.Fatalf("subscription StateWithStatus after Close = (%d, %d, %v), want (0, 0, true)", seq, gen, closed)
	}
	closeWaitCtx, cancelCloseWait := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelCloseWait()
	if _, _, err := sub.WaitAfterGen(closeWaitCtx, genBefore); !errors.Is(err, board.ErrBroadcasterClosed) {
		t.Fatalf("WaitAfterGen after Close = %v, want ErrBroadcasterClosed", err)
	}

	b.Reopen()
	defer b.Close()

	// Non-default scopes owned by pre-close subscriptions are removed by
	// the reopen instead of leaking in the map.
	if got := b.Stats().ActiveScopes; got != 1 {
		t.Fatalf("ActiveScopes after Reopen = %d, want 1 (default only)", got)
	}
	alpha.Close()

	// The pre-close subscription stays closed in the new epoch.
	waitCtx, cancelWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelWait()
	if _, _, err := sub.WaitAfterGen(waitCtx, genBefore); !errors.Is(err, board.ErrBroadcasterClosed) {
		t.Fatalf("pre-close subscription WaitAfterGen after Reopen = %v, want ErrBroadcasterClosed", err)
	}
	if seq, gen, closed := sub.StateWithStatus(); seq != 0 || gen != 0 || !closed {
		t.Fatalf("pre-close subscription StateWithStatus after Reopen = (%d, %d, %v), want (0, 0, true)", seq, gen, closed)
	}

	// New subscriptions publish and wake normally after the reopen.
	fresh := b.Subscribe(board.DefaultScope)
	defer fresh.Close()
	_, freshGen := fresh.State()
	b.Publish(7)
	freshWaitCtx, cancelFreshWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelFreshWait()
	seq, gen, err := fresh.WaitAfterGen(freshWaitCtx, freshGen)
	if err != nil {
		t.Fatalf("fresh subscription WaitAfterGen after Reopen: %v", err)
	}
	if seq != 7 || gen != freshGen+1 {
		t.Fatalf("fresh subscription waiter = (seq=%d, gen=%d), want (7, %d)", seq, gen, freshGen+1)
	}
	if seq, gen := sub.State(); seq != 0 || gen != 0 {
		t.Fatalf("pre-close subscription State after fresh Publish(7) = (%d, %d), want (0, 0)", seq, gen)
	}
	sub.Close()

	// After Close, StateWithStatus reports closed=true while WaitAfterGen for
	// an already-released generation still returns that generation.
	b.Close()
	if seq, gen, closed := fresh.StateWithStatus(); seq != 0 || gen != 0 || !closed {
		t.Fatalf("fresh subscription StateWithStatus after Close = (%d, %d, %v), want (0, 0, true)", seq, gen, closed)
	}
	if seq, gen, err := fresh.WaitAfterGen(waitCtx, freshGen); err != nil || seq != 7 || gen != freshGen+1 {
		t.Fatalf("fresh subscription WaitAfterGen for already-released gen after Close = (%d, %d, %v), want (7, %d, nil)", seq, gen, err, freshGen+1)
	}
}

func TestBroadcasterReopenCountsFirstRedeliveryAfterAppliedRange(t *testing.T) {
	t.Parallel()
	b := board.NewBroadcaster(10)
	b.Publish(11)
	before := b.Replayed()
	b.Close()
	b.Reopen()
	b.RecordDelivery(11)
	if got := b.Replayed() - before; got != 1 {
		t.Fatalf("Replayed delta after first redelivery = %d, want 1", got)
	}
	b.RecordDelivery(11)
	if got := b.Replayed() - before; got != 1 {
		t.Fatalf("Replayed delta after duplicate redelivery = %d, want 1", got)
	}
	b.Close()
}

func TestBroadcasterReopenWithoutCloseKeepsBlockedSubscriptionWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0)
		defer b.Close()

		sub := b.Subscribe(board.DefaultScope)
		defer sub.Close()
		_, genBefore := sub.State()

		type waitRes struct {
			seq uint64
			gen uint64
			err error
		}
		waitCtx, cancelWait := context.WithTimeout(t.Context(), time.Second)
		defer cancelWait()
		resCh := make(chan waitRes, 1)
		go func() {
			seq, gen, err := sub.WaitAfterGen(waitCtx, genBefore)
			resCh <- waitRes{seq: seq, gen: gen, err: err}
		}()

		// Wait until the waiter is durably blocked, so the reopen below
		// cannot be masked by the entry epoch check. A reopen while the
		// broadcaster is already open keeps the epoch: the live wait
		// survives the restart and wakes on the next publish.
		synctest.Wait()
		b.Reopen()
		synctest.Wait()
		select {
		case res := <-resCh:
			t.Fatalf("blocked subscription wait ended at open Reopen: %+v", res)
		default:
		}

		b.Publish(1)
		res := <-resCh
		if res.err != nil || res.seq != 1 || res.gen != genBefore+1 {
			t.Fatalf("subscription wait after open Reopen + Publish = (%d, %d, %v), want (1, %d, nil)", res.seq, res.gen, res.err, genBefore+1)
		}
	})
}

func TestBroadcasterReopenWithoutCloseKeepsRawScopeWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0)
		defer b.Close()

		type waitRes struct {
			seq uint64
			gen uint64
			err error
		}
		waitCtx, cancelWait := context.WithTimeout(t.Context(), time.Second)
		defer cancelWait()
		resCh := make(chan waitRes, 1)
		go func() {
			seq, gen, err := b.WaitAfterScopeGen(waitCtx, "item.alpha", 0)
			resCh <- waitRes{seq: seq, gen: gen, err: err}
		}()

		// Wait until the raw wait has registered its scope reference and
		// blocked; a plain sleep could let scheduling reorder the steps.
		synctest.Wait()

		// An open reopen keeps the epoch and scope references, so even a
		// fresh subscribe/release cycle cannot orphan the raw wait: the
		// next publish to the scope still wakes it.
		b.Reopen()
		fresh := b.Subscribe("item.alpha")
		fresh.Close()
		b.PublishScopes(1, "item.alpha")

		res := <-resCh
		if res.err != nil || res.seq != 1 || res.gen != 1 {
			t.Fatalf("raw scope wait after open Reopen = (%d, %d, %v), want (1, 1, nil)", res.seq, res.gen, res.err)
		}
	})
}

func TestBroadcasterRawScopeWaitResumesAfterInterveningPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0)
		defer b.Close()

		type waitRes struct {
			seq uint64
			gen uint64
			err error
		}
		firstCtx, cancelFirst := context.WithTimeout(t.Context(), time.Second)
		defer cancelFirst()
		firstCh := make(chan waitRes, 1)
		go func() {
			seq, gen, err := b.WaitAfterScopeGen(firstCtx, "item.alpha", 0)
			firstCh <- waitRes{seq: seq, gen: gen, err: err}
		}()
		synctest.Wait()
		b.PublishScopes(1, "item.alpha")
		first := <-firstCh
		if first.err != nil || first.seq != 1 || first.gen != 1 {
			t.Fatalf("first raw scope wait = (%d, %d, %v), want (1, 1, nil)", first.seq, first.gen, first.err)
		}

		// Publish while no wait is active, then resume with the generation
		// the first wait returned: the resumed wait must observe the
		// intervening publish instead of blocking on a recreated scope.
		b.PublishScopes(2, "item.alpha")
		secondCtx, cancelSecond := context.WithTimeout(t.Context(), time.Second)
		defer cancelSecond()
		secondCh := make(chan waitRes, 1)
		go func() {
			seq, gen, err := b.WaitAfterScopeGen(secondCtx, "item.alpha", first.gen)
			secondCh <- waitRes{seq: seq, gen: gen, err: err}
		}()
		synctest.Wait()
		second := <-secondCh
		if second.err != nil || second.seq != 2 || second.gen != 2 {
			t.Fatalf("resumed raw scope wait = (%d, %d, %v), want (2, 2, nil)", second.seq, second.gen, second.err)
		}
	})
}

func TestBroadcasterCanceledRawScopeWaitDoesNotRetainScope(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0)
	defer b.Close()

	if got := b.Stats().ActiveScopes; got != 1 {
		t.Fatalf("initial ActiveScopes = %d, want 1 (default scope only)", got)
	}
	for _, scope := range []string{"item.never1", "item.never2", "item.never3"} {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := b.WaitAfterScopeGen(ctx, scope, 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled raw wait on %q err = %v, want context.Canceled", scope, err)
		}
	}
	if got := b.Stats().ActiveScopes; got != 1 {
		t.Fatalf("ActiveScopes after canceled raw waits = %d, want 1 (default scope only)", got)
	}
}

func TestBroadcasterSeedReleasesDefaultScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0)
		defer b.Close()

		sub := b.Subscribe(board.DefaultScope)
		defer sub.Close()
		seqBefore, genBefore := sub.State()
		if seqBefore != 0 || genBefore != 0 {
			t.Fatalf("initial State = (%d, %d), want (0, 0)", seqBefore, genBefore)
		}

		seedWaitCtx, cancelSeedWait := context.WithTimeout(t.Context(), time.Second)
		defer cancelSeedWait()
		type waitRes struct {
			seq uint64
			gen uint64
			err error
		}
		waitResCh := make(chan waitRes, 1)
		go func() {
			seq, gen, err := sub.WaitAfterGen(seedWaitCtx, genBefore)
			waitResCh <- waitRes{seq: seq, gen: gen, err: err}
		}()
		// Ensure the waiter has registered and blocked on the old
		// generation before Seed; otherwise the call could pass from
		// reading State alone without testing the seed notification.
		synctest.Wait()

		b.Seed(5)
		synctest.Wait()
		if seq, gen := sub.State(); seq != 5 || gen != genBefore+1 {
			t.Fatalf("State after Seed(5) = (%d, %d), want (5, %d)", seq, gen, genBefore+1)
		}
		select {
		case got := <-waitResCh:
			if got.err != nil || got.seq != 5 || got.gen != genBefore+1 {
				t.Fatalf("WaitAfterGen after Seed = (%d, %d, %v), want (5, %d, nil)", got.seq, got.gen, got.err, genBefore+1)
			}
		default:
			t.Fatal("Seed did not wake the waiter blocked on the previous generation")
		}

		// Seeding the same sequence again is not a new release.
		b.Seed(5)
		if _, gen := sub.State(); gen != genBefore+1 {
			t.Fatalf("generation after repeated Seed(5) = %d, want unchanged %d", gen, genBefore+1)
		}
	})
}

// Regression: Seed must stop a pending coalesce timer before releasing.
// Otherwise the timer later fires, sees dirty=false, and returns without
// clearing s.timer; the next publish then mistakes the expired timer for a
// scheduled trailing release and the final update never wakes waiters.
func TestBroadcasterSeedStopsPendingCoalesceTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0, board.WithCoalesceWindow(200*time.Millisecond))
		defer b.Close()

		sub := b.Subscribe(board.DefaultScope)
		defer sub.Close()

		b.Publish(1) // immediate release (idle gap), gen 1
		_, genAfterFirst := sub.State()
		b.Publish(2) // coalesced: dirty, timer armed for +200ms

		// Advance bubble time to +100ms (timer still outstanding), then
		// seed-release seq 2 before it fires. The fix stops the timer here.
		time.Sleep(100 * time.Millisecond)
		b.Seed(2)
		_, genSeeded := sub.State()
		if genSeeded != genAfterFirst+1 {
			t.Fatalf("generation after Seed(2) = %d, want %d", genSeeded, genAfterFirst+1)
		}

		// Advance past the original timer deadline (+250ms): it must not
		// strand a stale handle. Publish(3) is still inside the 200ms
		// window since the seed release (+100ms), so it must schedule a
		// fresh trailing timer instead of mistaking the expired one for
		// an armed release.
		time.Sleep(150 * time.Millisecond)
		b.Publish(3)

		type waitRes struct {
			seq uint64
			gen uint64
			err error
		}
		waitCtx, cancelWait := context.WithTimeout(t.Context(), time.Second)
		defer cancelWait()
		resCh := make(chan waitRes, 1)
		go func() {
			seq, gen, err := sub.WaitAfterGen(waitCtx, genSeeded)
			resCh <- waitRes{seq: seq, gen: gen, err: err}
		}()
		// Advancing to the trailing edge releases the waiter.
		synctest.Wait()

		res := <-resCh
		if res.err != nil {
			t.Fatalf("wait after Seed+Publish(3): %v", res.err)
		}
		if res.seq != 3 || res.gen != genSeeded+1 {
			t.Fatalf("trailing release = (seq=%d, gen=%d), want (3, %d)", res.seq, res.gen, genSeeded+1)
		}
	})
}

func TestBroadcasterSeedPreservesNewerPendingSequence(t *testing.T) {
	// Bubble time keeps all three publications and the seed at the same
	// simulated instant, so the 200ms coalesce timer cannot fire between
	// Publish(2) and Publish(3) and change what Seed(2) observes.
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0, board.WithCoalesceWindow(200*time.Millisecond))
		defer b.Close()

		sub := b.Subscribe(board.DefaultScope)
		defer sub.Close()

		b.Publish(1) // immediate release, gen 1, seq 1
		b.Publish(2) // coalesced pending
		b.Publish(3) // coalesced pending=3

		// Seeding an older checkpoint (2) must release the newer pending
		// sequence (3), not regress pendingSeq to the seed value.
		b.Seed(2)
		seq, gen := sub.State()
		if seq != 3 || gen != 2 {
			t.Fatalf("State after Seed(2) with pending 3 = (%d, %d), want (3, 2)", seq, gen)
		}
	})
}

func TestBroadcasterWaitAtLeastReplacementEpochTrumpsSatisfaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0)
		defer b.Close()

		resCh := make(chan error, 1)
		go func() {
			resCh <- b.WaitAtLeast(context.Background(), 5)
		}()
		synctest.Wait()

		// Close and reopen before the waiter runs again, then let the new
		// epoch reach the target. The wait is bound to its starting epoch,
		// so it must still report ErrBroadcasterClosed rather than nil.
		b.Close()
		b.Reopen()
		b.Publish(9)

		// Force the waiter to inspect the broadcaster only now that the
		// replacement epoch has reached the target: synctest.Wait lets
		// it run to completion without advancing to any timer, so a
		// seq-first regression cannot hide behind an early inspection.
		synctest.Wait()
		select {
		case err := <-resCh:
			if !errors.Is(err, board.ErrBroadcasterClosed) {
				t.Fatalf("WaitAtLeast across replacement epoch = %v, want ErrBroadcasterClosed", err)
			}
		default:
			t.Fatal("WaitAtLeast waiter did not return after replacement epoch reached target")
		}
	})
}

func TestBroadcasterWaitAtLeastCloseBeforeSatisfaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0)
		defer b.Close()

		resCh := make(chan error, 1)
		go func() {
			resCh <- b.WaitAtLeast(context.Background(), 5)
		}()
		synctest.Wait()

		b.Close()
		synctest.Wait()

		select {
		case err := <-resCh:
			if !errors.Is(err, board.ErrBroadcasterClosed) {
				t.Fatalf("WaitAtLeast after Close before satisfaction = %v, want ErrBroadcasterClosed", err)
			}
		default:
			t.Fatal("WaitAtLeast waiter did not return after Close")
		}
	})
}

func TestBroadcasterClosePreventsTrailingRelease(t *testing.T) {
	t.Parallel()

	// Fake time: the burst and Close happen before the trailing deadline
	// regardless of scheduler delays.
	synctest.Test(t, func(t *testing.T) {
		b := board.NewBroadcaster(0, board.WithCoalesceWindow(30*time.Millisecond))
		b.Publish(1)
		_, genAfterFirst := b.State()

		b.Publish(2) // schedules trailing-edge timer
		b.Close()

		time.Sleep(60 * time.Millisecond)
		synctest.Wait()

		if _, gen := b.State(); gen != genAfterFirst {
			t.Fatalf("generation advanced after Close: got %d, want %d", gen, genAfterFirst)
		}
	})
}

func TestBroadcasterRevisionAdvancesDuringCoalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {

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
	})
}

func TestBroadcasterSubscribeDuringReplayUsesReleasedBaseline(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(9)
	defer b.Close()

	b.BeginReplay()
	b.Publish(2)

	sub := b.Subscribe("item.alpha")
	defer sub.Close()
	if seq, gen := sub.State(); seq != 0 || gen != 0 {
		t.Fatalf("scope State during replay = (%d, %d), want (0, 0)", seq, gen)
	}

	b.EndReplay()
	if seq, gen := sub.State(); seq != 2 || gen != 1 {
		t.Fatalf("scope State after EndReplay = (%d, %d), want (2, 1)", seq, gen)
	}
}

func TestBroadcasterRecordDeliveryCountsEachEventOncePerEpoch(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0)
	defer b.Close()

	// Seed sets the epoch baseline at the retained checkpoint (10):
	// redeliveries at or below it were committed in earlier epochs and
	// still count toward sampled backlog progress.
	b.Seed(10)
	b.RecordDelivery(5)
	if got := b.Replayed(); got != 1 {
		t.Fatalf("Replayed after earlier-epoch redelivery = %d, want 1", got)
	}

	// Applying seq 11 counts it once; a same-epoch redelivery of it
	// must not count again.
	b.Publish(11)
	b.RecordDelivery(11)
	if got := b.Replayed(); got != 2 {
		t.Fatalf("Replayed after same-epoch redelivery = %d, want 2", got)
	}

	// A destructive rebuild starts a new epoch at baseline 0: applying
	// then redelivering seq 11 counts once in the new epoch.
	b.BeginReplay()
	b.Publish(11)
	b.RecordDelivery(11)
	if got := b.Replayed(); got != 1 {
		t.Fatalf("Replayed in new epoch after redelivery = %d, want 1", got)
	}
}

func TestBroadcasterReopenClearsRecordedDeliveries(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(10)
	defer b.Close()
	b.RecordDelivery(5)
	if got := b.Replayed(); got != 1 {
		t.Fatalf("Replayed before close = %d, want 1", got)
	}
	b.Close()
	b.Reopen()
	b.RecordDelivery(5)
	if got := b.Replayed(); got != 2 {
		t.Fatalf("Replayed after reopen = %d, want 2", got)
	}
}

func TestBroadcasterRecordDeliveryDeduplicatesPerReplayPeriod(t *testing.T) {
	t.Parallel()

	b := board.NewBroadcaster(0)
	defer b.Close()

	b.Seed(10)
	// First delivery of pre-seed seq 5 counts; repeated deliveries in the same
	// replay period must be suppressed.
	b.RecordDelivery(5)
	b.RecordDelivery(5)
	b.RecordDelivery(5)
	if got := b.Replayed(); got != 1 {
		t.Fatalf("Replayed after repeated pre-seed deliveries = %d, want 1", got)
	}

	// Distinct pre-seed sequence still counts once.
	b.RecordDelivery(7)
	b.RecordDelivery(7)
	if got := b.Replayed(); got != 2 {
		t.Fatalf("Replayed after distinct pre-seed delivery = %d, want 2", got)
	}

	// BeginReplay resets the replay count and clears tracked deliveries.
	b.BeginReplay()
	b.Seed(10)
	b.RecordDelivery(5)
	b.RecordDelivery(5)
	if got := b.Replayed(); got != 1 {
		t.Fatalf("Replayed after BeginReplay + Seed = %d, want 1", got)
	}

	// Reset also clears tracked deliveries.
	b.Reset()
	b.Seed(10)
	b.RecordDelivery(5)
	b.RecordDelivery(5)
	if got := b.Replayed(); got != 1 {
		t.Fatalf("Replayed after Reset + Seed = %d, want 1", got)
	}

	// NewBroadcaster(initialSeq) also initializes replayBaseSeq to initialSeq.
	b2 := board.NewBroadcaster(10)
	defer b2.Close()
	b2.RecordDelivery(5)
	b2.Publish(11)
	b2.Seed(11)
	b2.RecordDelivery(11)
	if got := b2.Replayed(); got != 2 {
		t.Fatalf("Replayed on NewBroadcaster(10) after pre-seed + Publish(11) + Seed(11) + RecordDelivery(11) = %d, want 2", got)
	}

	// Seed followed by ordered live Publish + Seed(11) + RecordDelivery(11) also deduplicates.
	b3 := board.NewBroadcaster(0)
	defer b3.Close()
	b3.Seed(10)
	b3.Publish(11)
	b3.Seed(11)
	b3.RecordDelivery(11)
	if got := b3.Replayed(); got != 1 {
		t.Fatalf("Replayed after Seed(10) + Publish(11) + Seed(11) + RecordDelivery(11) = %d, want 1", got)
	}

	// When Seed jumps ahead of live-applied progress, pre-seed redeliveries in the gap still count once.
	b3.Seed(15)
	b3.RecordDelivery(13)
	b3.RecordDelivery(13)
	if got := b3.Replayed(); got != 2 {
		t.Fatalf("Replayed after Seed(15) gap + repeated RecordDelivery(13) = %d, want 2", got)
	}

	// When Seed jumps ahead of live-applied progress, the previously counted
	// live range stays deduplicated while pre-seed redeliveries in the gap
	// still count once.
	b4 := board.NewBroadcaster(0)
	defer b4.Close()
	b4.Publish(11)
	b4.Seed(15)
	b4.RecordDelivery(11)
	if got := b4.Replayed(); got != 1 {
		t.Fatalf("Replayed after Publish(11) + Seed(15) + RecordDelivery(11) = %d, want 1", got)
	}
	b4.RecordDelivery(13)
	b4.RecordDelivery(13)
	if got := b4.Replayed(); got != 2 {
		t.Fatalf("Replayed after gap RecordDelivery(13) x2 = %d, want 2", got)
	}
	b4.Publish(16)
	b4.Publish(17)
	b4.Seed(17)
	b4.RecordDelivery(16)
	if got := b4.Replayed(); got != 4 {
		t.Fatalf("Replayed after Publish(16,17) + Seed(17) + RecordDelivery(16) = %d, want 4", got)
	}

	// A non-adjacent Publish(12) starts a new range (11,12] without marking
	// skipped sequence 11 as counted, so RecordDelivery(11) still counts once
	// after Seed(14) while RecordDelivery(12) remains deduplicated.
	b5 := board.NewBroadcaster(0)
	defer b5.Close()
	b5.Publish(12)
	b5.Seed(14)
	b5.RecordDelivery(12)
	b5.RecordDelivery(11)
	b5.RecordDelivery(11)
	if got := b5.Replayed(); got != 2 {
		t.Fatalf("Replayed after Publish(12) + Seed(14) + RecordDelivery(12,11,11) = %d, want 2", got)
	}

	// Skipped sequence 11 after Publish(12) must also count once if delivered
	// before Seed(14), without being double-counted after Seed(14).
	b6 := board.NewBroadcaster(0)
	defer b6.Close()
	b6.Publish(12)
	b6.RecordDelivery(11)
	if got := b6.Replayed(); got != 2 {
		t.Fatalf("Replayed after Publish(12) + RecordDelivery(11) before Seed(14) = %d, want 2", got)
	}
	b6.Seed(14)
	b6.RecordDelivery(11)
	b6.RecordDelivery(12)
	if got := b6.Replayed(); got != 2 {
		t.Fatalf("Replayed after Seed(14) + RecordDelivery(11,12) = %d, want 2", got)
	}

	// BeginReplay -> Publish -> EndReplay deduplicates replay sequences without counting them twice.
	b3.BeginReplay()
	b3.Publish(1)
	b3.Publish(2)
	b3.EndReplay()
	b3.RecordDelivery(2)
	if got := b3.Replayed(); got != 2 {
		t.Fatalf("Replayed after BeginReplay + Publish(1,2) + EndReplay + RecordDelivery(2) = %d, want 2", got)
	}

	// Many non-adjacent publishes bound priorAppliedRanges while keeping recent
	// applied sequences deduplicated and gaps distinct from applied events.
	b7 := board.NewBroadcaster(0)
	defer b7.Close()
	for i := 1; i <= 300; i++ {
		b7.Publish(uint64(i * 2))
	}
	if got := b7.Replayed(); got != 300 {
		t.Fatalf("Replayed after 300 gapped publishes = %d, want 300", got)
	}
	b7.RecordDelivery(600)
	b7.RecordDelivery(598)
	if got := b7.Replayed(); got != 300 {
		t.Fatalf("Replayed after recent redeliveries (600,598) = %d, want 300", got)
	}
	b7.RecordDelivery(599)
	b7.RecordDelivery(599)
	if got := b7.Replayed(); got != 301 {
		t.Fatalf("Replayed after gap redelivery (599) x2 = %d, want 301", got)
	}
	// Oldest range beyond the 256-range redelivery window was retired outside a replay bracket.
	b7.RecordDelivery(2)
	if got := b7.Replayed(); got != 302 {
		t.Fatalf("Replayed after retired range redelivery (2) = %d, want 302", got)
	}

	// Inside a BeginReplay bracket, all applied ranges remain exact so a
	// redelivery of an early sequence cannot count again toward replayTarget.
	b7.BeginReplay()
	for i := 1; i <= 300; i++ {
		b7.Publish(uint64(i * 2))
	}
	b7.RecordDelivery(2)
	if got := b7.Replayed(); got != 300 {
		t.Fatalf("Replayed inside BeginReplay after 300 gapped publishes + RecordDelivery(2) = %d, want 300", got)
	}
	b7.EndReplay()
}

func TestBroadcasterSeedNeverRegressesPendingUnderCoalescing(t *testing.T) {
	t.Parallel()

	const window = 20 * time.Millisecond

	t.Run("seed_below_released_keeps_pending_trailing_edge", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			b := board.NewBroadcaster(0, board.WithCoalesceWindow(window))
			defer b.Close()

			b.Publish(5)
			if seq, gen := b.State(); seq != 5 || gen != 1 {
				t.Fatalf("initial release State = (%d, %d), want (5, 1)", seq, gen)
			}
			time.Sleep(5 * time.Millisecond)
			b.Publish(10)
			if seq, gen := b.State(); seq != 5 || gen != 1 {
				t.Fatalf("coalesced State = (%d, %d), want (5, 1)", seq, gen)
			}

			b.Seed(4)
			if seq, gen := b.State(); seq != 5 || gen != 1 {
				t.Fatalf("State after Seed(4) = (%d, %d), want (5, 1)", seq, gen)
			}

			time.Sleep(window)
			synctest.Wait()
			if seq, gen := b.State(); seq != 10 || gen != 2 {
				t.Fatalf("trailing-edge State = (%d, %d), want (10, 2)", seq, gen)
			}
		})
	})

	t.Run("seed_between_released_and_pending_releases_pending_and_rearms", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			b := board.NewBroadcaster(0, board.WithCoalesceWindow(window))
			defer b.Close()

			b.Publish(10)
			time.Sleep(5 * time.Millisecond)
			b.Publish(20)
			if seq, gen := b.State(); seq != 10 || gen != 1 {
				t.Fatalf("coalesced State = (%d, %d), want (10, 1)", seq, gen)
			}

			b.Seed(15)
			if seq, gen := b.State(); seq != 20 || gen != 2 {
				t.Fatalf("State after Seed(15) = (%d, %d), want (20, 2) (must not regress pending)", seq, gen)
			}

			// Verify subsequent coalesced publish still delivers on trailing edge.
			time.Sleep(5 * time.Millisecond)
			b.Publish(25)
			if seq, gen := b.State(); seq != 20 || gen != 2 {
				t.Fatalf("second coalesced State = (%d, %d), want (20, 2)", seq, gen)
			}
			time.Sleep(window)
			synctest.Wait()
			if seq, gen := b.State(); seq != 25 || gen != 3 {
				t.Fatalf("rearmed trailing-edge State = (%d, %d), want (25, 3)", seq, gen)
			}
		})
	})

	t.Run("seed_above_pending_releases_seed", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			b := board.NewBroadcaster(0, board.WithCoalesceWindow(window))
			defer b.Close()

			b.Publish(25)
			time.Sleep(5 * time.Millisecond)
			b.Publish(30)
			b.Seed(40)
			if seq, gen := b.State(); seq != 40 || gen != 2 {
				t.Fatalf("State after Seed(40) = (%d, %d), want (40, 2)", seq, gen)
			}
			time.Sleep(window)
			synctest.Wait()
			if seq, gen := b.State(); seq != 40 || gen != 2 {
				t.Fatalf("post-window State = (%d, %d), want unchanged (40, 2)", seq, gen)
			}
		})
	})

	t.Run("replay_bracket_holds_seed_until_end_replay", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			b := board.NewBroadcaster(0, board.WithCoalesceWindow(window))
			defer b.Close()

			_, startGen := b.State()
			done := make(chan struct {
				seq uint64
				gen uint64
				err error
			}, 1)
			go func() {
				seq, gen, err := b.WaitAfterGen(t.Context(), startGen)
				done <- struct {
					seq uint64
					gen uint64
					err error
				}{seq: seq, gen: gen, err: err}
			}()
			synctest.Wait()

			b.BeginReplay()
			b.Publish(5)
			b.Seed(3)
			b.Seed(8)
			synctest.Wait()
			select {
			case res := <-done:
				t.Fatalf("WaitAfterGen woke prematurely during replay: %+v", res)
			default:
			}

			b.EndReplay()
			synctest.Wait()
			select {
			case res := <-done:
				if res.err != nil || res.seq != 8 || res.gen <= startGen {
					t.Fatalf("WaitAfterGen after EndReplay = %+v, want seq=8 gen>%d err=nil", res, startGen)
				}
			default:
				t.Fatal("WaitAfterGen did not wake after EndReplay")
			}
		})
	})
}

func TestBroadcasterModelSequences(t *testing.T) {
	t.Parallel()

	const window = 20 * time.Millisecond
	trackedScopes := []string{board.DefaultScope, "item.alpha", "item.beta"}

	for seed := uint64(1); seed <= 16; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, seed*29+13))
				b := board.NewBroadcaster(0, board.WithCoalesceWindow(window))

				type delivery struct {
					seq uint64
					gen uint64
				}
				type listener struct {
					sub        *board.ScopeSubscription
					mu         sync.Mutex
					deliveries []delivery
					lastErr    error
				}
				listeners := make(map[string]*listener, len(trackedScopes))
				var wg sync.WaitGroup
				for _, scope := range trackedScopes {
					l := &listener{sub: b.Subscribe(scope)}
					listeners[scope] = l
					wg.Go(func() {
						var afterGen uint64
						for {
							seq, gen, err := l.sub.WaitAfterGen(t.Context(), afterGen)
							if err != nil {
								l.mu.Lock()
								l.lastErr = err
								l.mu.Unlock()
								return
							}
							l.mu.Lock()
							l.deliveries = append(l.deliveries, delivery{seq: seq, gen: gen})
							l.mu.Unlock()
							afterGen = gen
						}
					})
				}
				synctest.Wait()

				var modelSeq uint64
				expectedSeq := map[string]uint64{
					board.DefaultScope: 0,
					"item.alpha":       0,
					"item.beta":        0,
				}
				epochBoundaries := map[string][]uint64{
					board.DefaultScope: nil,
					"item.alpha":       nil,
					"item.beta":        nil,
				}
				var inReplay bool
				lastRev := b.Revision()
				checkRevAdvance := func(op string) {
					cur := b.Revision()
					if cur <= lastRev {
						t.Fatalf("seed=%d op=%s Revision did not advance: %d -> %d", seed, op, lastRev, cur)
					}
					lastRev = cur
				}
				checkMonotonicDeliveries := func(phase string) {
					for _, scope := range trackedScopes {
						l := listeners[scope]
						l.mu.Lock()
						ds := append([]delivery(nil), l.deliveries...)
						l.mu.Unlock()
						bounds := epochBoundaries[scope]
						boundIdx := 0
						var prevGen uint64
						var prevSeq uint64
						hasSeq := false
						for _, d := range ds {
							if d.gen <= prevGen {
								t.Fatalf("seed=%d phase=%s scope=%q gen regressed: %d -> %d", seed, phase, scope, prevGen, d.gen)
							}
							prevGen = d.gen
							crossed := false
							for boundIdx < len(bounds) && d.gen >= bounds[boundIdx] {
								boundIdx++
								crossed = true
							}
							if crossed {
								hasSeq = false
							}
							if hasSeq && d.seq < prevSeq {
								t.Fatalf("seed=%d phase=%s scope=%q seq regressed within epoch (boundIdx=%d): %d -> %d at gen=%d",
									seed, phase, scope, boundIdx, prevSeq, d.seq, d.gen)
							}
							prevSeq = d.seq
							hasSeq = true
						}
					}
				}
				quiesceAndVerify := func(step int) {
					time.Sleep(window + 5*time.Millisecond)
					synctest.Wait()
					checkMonotonicDeliveries(fmt.Sprintf("step=%d-quiesce", step))
					if inReplay {
						return
					}
					for _, scope := range trackedScopes {
						l := listeners[scope]
						gotSeq, gotGen := l.sub.State()
						if gotSeq != expectedSeq[scope] {
							t.Fatalf("seed=%d step=%d scope=%q State().seq = %d, want %d", seed, step, scope, gotSeq, expectedSeq[scope])
						}
						l.mu.Lock()
						var last delivery
						hasDelivery := len(l.deliveries) > 0
						if hasDelivery {
							last = l.deliveries[len(l.deliveries)-1]
						}
						l.mu.Unlock()
						if gotGen > 0 && (!hasDelivery || last.seq != gotSeq || last.gen != gotGen) {
							t.Fatalf("seed=%d step=%d scope=%q listener last=(%d,%d,has=%t), want (%d,%d)",
								seed, step, scope, last.seq, last.gen, hasDelivery, gotSeq, gotGen)
						}
					}
				}

				for step := range 60 {
					if inReplay && rng.IntN(3) == 0 {
						b.EndReplay()
						inReplay = false
						checkRevAdvance("EndReplay")
						synctest.Wait()
						for _, scope := range trackedScopes {
							expectedSeq[scope] = modelSeq
							_, gen := listeners[scope].sub.State()
							epochBoundaries[scope] = append(epochBoundaries[scope], gen)
						}
						checkMonotonicDeliveries(fmt.Sprintf("step=%d-EndReplay", step))
						continue
					}

					switch rng.IntN(10) {
					case 0, 1: // Publish / PublishScopes
						modelSeq++
						if rng.IntN(3) == 0 {
							b.Publish(modelSeq)
							if !inReplay && modelSeq > expectedSeq[board.DefaultScope] {
								expectedSeq[board.DefaultScope] = modelSeq
							}
						} else {
							var targets []string
							for _, sc := range trackedScopes {
								if rng.IntN(2) == 0 {
									targets = append(targets, sc)
								}
							}
							if len(targets) == 0 {
								targets = []string{board.DefaultScope}
							}
							if rng.IntN(3) == 0 {
								// Duplicate and unwatched scopes.
								targets = append(targets, targets[0], "item.unwatched")
							}
							b.PublishScopes(modelSeq, targets...)
							if !inReplay {
								for _, sc := range targets {
									if _, tracked := expectedSeq[sc]; tracked && modelSeq > expectedSeq[sc] {
										expectedSeq[sc] = modelSeq
									}
								}
							}
						}
						checkRevAdvance("Publish")
					case 2: // Seed (below released, between released/pending, or above pending)
						defSeq, _ := listeners[board.DefaultScope].sub.State()
						var seedSeq uint64
						switch rng.IntN(3) {
						case 0:
							if defSeq > 0 {
								seedSeq = defSeq - 1
							}
						case 1:
							seedSeq = (defSeq + modelSeq) / 2
						case 2:
							seedSeq = modelSeq + 1 + uint64(rng.IntN(3))
						}
						b.Seed(seedSeq)
						if seedSeq > modelSeq {
							modelSeq = seedSeq
						}
						if !inReplay && seedSeq > expectedSeq[board.DefaultScope] {
							expectedSeq[board.DefaultScope] = seedSeq
						}
						checkRevAdvance("Seed")
					case 3: // AdvanceRevision
						b.AdvanceRevision()
						checkRevAdvance("AdvanceRevision")
					case 4: // NotifyScope / NotifyAllScopes
						if rng.IntN(2) == 0 {
							b.NotifyScope(trackedScopes[rng.IntN(len(trackedScopes))])
						} else {
							b.NotifyAllScopes()
						}
					case 5: // RecordDelivery
						b.RecordDelivery(modelSeq)
					case 6: // BeginReplay
						if !inReplay {
							synctest.Wait()
							checkMonotonicDeliveries(fmt.Sprintf("step=%d-before-BeginReplay", step))
							b.BeginReplay()
							inReplay = true
							modelSeq = 0
							checkRevAdvance("BeginReplay")
						}
					case 7: // Reset
						synctest.Wait()
						checkMonotonicDeliveries(fmt.Sprintf("step=%d-before-Reset", step))
						b.Reset()
						inReplay = false
						modelSeq = 0
						checkRevAdvance("Reset")
						synctest.Wait()
						for _, scope := range trackedScopes {
							expectedSeq[scope] = 0
							_, gen := listeners[scope].sub.State()
							epochBoundaries[scope] = append(epochBoundaries[scope], gen)
						}
					case 8: // Sub-window sleep or full quiesce
						if rng.IntN(2) == 0 {
							time.Sleep(5 * time.Millisecond)
							synctest.Wait()
						} else {
							quiesceAndVerify(step)
						}
					case 9: // Transient subscribe/close churn
						temp := b.Subscribe("item.gamma")
						temp.Close()
					}
				}

				if inReplay {
					b.EndReplay()
					inReplay = false
					checkRevAdvance("EndReplay-final")
					for _, scope := range trackedScopes {
						expectedSeq[scope] = modelSeq
						_, gen := listeners[scope].sub.State()
						epochBoundaries[scope] = append(epochBoundaries[scope], gen)
					}
				}
				quiesceAndVerify(60)

				// Arm coalesce timers across all tracked scopes, then close.
				modelSeq++
				b.PublishScopes(modelSeq, trackedScopes...)
				time.Sleep(5 * time.Millisecond)
				modelSeq++
				b.PublishScopes(modelSeq, trackedScopes...)
				synctest.Wait()

				maxGenAtClose := make(map[string]uint64, len(trackedScopes))
				for _, scope := range trackedScopes {
					_, maxGenAtClose[scope] = listeners[scope].sub.State()
				}
				b.Close()
				releasesAtClose := b.Stats().Releases

				time.Sleep(window + 10*time.Millisecond)
				synctest.Wait()

				b.Publish(modelSeq + 10)
				b.PublishScopes(modelSeq+11, trackedScopes...)
				b.Seed(modelSeq + 12)
				b.NotifyScope(board.DefaultScope)
				b.NotifyAllScopes()
				b.BeginReplay()
				b.EndReplay()
				b.Reset()
				b.AdvanceRevision()
				synctest.Wait()

				wg.Wait()
				if got := b.Stats().Releases; got != releasesAtClose {
					t.Fatalf("seed=%d Releases increased after Close: %d -> %d", seed, releasesAtClose, got)
				}
				if sub, ok := b.TrySubscribe("item.delta"); ok || sub != nil {
					t.Fatalf("seed=%d TrySubscribe after Close = (%v, %t), want (nil, false)", seed, sub, ok)
				}
				for _, scope := range trackedScopes {
					l := listeners[scope]
					l.mu.Lock()
					err := l.lastErr
					for _, d := range l.deliveries {
						if d.gen > maxGenAtClose[scope] {
							l.mu.Unlock()
							t.Fatalf("seed=%d scope=%q delivered post-close gen %d > %d", seed, scope, d.gen, maxGenAtClose[scope])
						}
					}
					l.mu.Unlock()
					if !errors.Is(err, board.ErrBroadcasterClosed) {
						t.Fatalf("seed=%d scope=%q listener exit err = %v, want ErrBroadcasterClosed", seed, scope, err)
					}
				}

				// Reopen advances revision, invalidates old subscriptions, and serves fresh ones.
				revBeforeReopen := b.Revision()
				b.Reopen()
				if b.Revision() <= revBeforeReopen {
					t.Fatalf("seed=%d Revision did not advance on Reopen: %d -> %d", seed, revBeforeReopen, b.Revision())
				}
				for _, scope := range trackedScopes {
					oldSub := listeners[scope].sub
					if _, _, closed := oldSub.StateWithStatus(); !closed {
						t.Fatalf("seed=%d old scope=%q subscription not marked closed after Reopen", seed, scope)
					}
					if _, _, err := oldSub.WaitAfterGen(t.Context(), 0); !errors.Is(err, board.ErrBroadcasterClosed) {
						t.Fatalf("seed=%d old scope=%q WaitAfterGen after Reopen err = %v, want ErrBroadcasterClosed", seed, scope, err)
					}
					oldSub.Close()
				}

				freshSub := b.Subscribe(board.DefaultScope)
				_, freshStartGen := freshSub.State()
				reopenDone := make(chan struct {
					seq uint64
					gen uint64
					err error
				}, 1)
				go func() {
					seq, gen, err := freshSub.WaitAfterGen(t.Context(), freshStartGen)
					reopenDone <- struct {
						seq uint64
						gen uint64
						err error
					}{seq: seq, gen: gen, err: err}
				}()
				synctest.Wait()
				b.Publish(modelSeq + 100)
				synctest.Wait()
				res := <-reopenDone
				if res.err != nil || res.seq != modelSeq+100 || res.gen <= freshStartGen {
					t.Fatalf("seed=%d reopened delivery = %+v, want seq=%d gen>%d err=nil", seed, res, modelSeq+100, freshStartGen)
				}
				freshSub.Close()
				b.Close()
			})
		})
	}
}
