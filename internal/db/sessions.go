package db

import (
	"cmp"
	"context"
	"log/slog"
	"sync"
	"time"

	"ritastar/internal/db/zz"

	"github.com/alexedwards/scs/v2"
	"zombiezen.com/go/sqlite"
)

const sessionOpTimeout = 5 * time.Second

var (
	_ scs.Store         = (*SessionStore)(nil)
	_ scs.CtxStore      = (*SessionStore)(nil)
	_ scs.IterableStore = (*SessionStore)(nil)
)

// SessionStore persists scs HTTP sessions in SQLite and runs periodic expired-row cleanup.
type SessionStore struct {
	db     *Store
	now    func() time.Time
	log    *slog.Logger
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewSessionStore constructs a SQLite-backed scs session store.
// When cleanupInterval > 0, expired sessions are purged on that cadence until ctx ends or Close is called.
func NewSessionStore(ctx context.Context, store *Store, cleanupInterval time.Duration, log *slog.Logger) *SessionStore {
	cleanupCtx, cancel := context.WithCancel(ctx)
	s := &SessionStore{
		db:     store,
		now:    time.Now,
		log:    cmp.Or(log, slog.Default()),
		cancel: cancel,
	}
	if cleanupInterval > 0 {
		s.wg.Go(func() {
			s.cleanupLoop(cleanupCtx, cleanupInterval)
		})
	}
	return s
}

// Close stops the background cleanup goroutine and waits for it to exit.
func (s *SessionStore) Close() {
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()
}

// Find returns the encoded session payload for token when present and unexpired.
func (s *SessionStore) Find(token string) ([]byte, bool, error) {
	return s.FindCtx(context.Background(), token)
}

// FindCtx is Find with a caller-supplied context: the lookup honors ctx
// cancellation/deadline (capped at sessionOpTimeout) instead of always
// running against a fresh background timeout. scs.SessionManager prefers
// this method over Find when the store provides it (see doStoreFind), so
// LoadAndSave and explicit Load calls become cancellable end to end.
// Cancellation bounds connection-pool checkout immediately; a query step
// already executing on a checked-out connection is bounded by SQLite's
// busy_timeout (see db.Open) rather than interrupted mid-step.
func (s *SessionStore) FindCtx(ctx context.Context, token string) ([]byte, bool, error) {
	if token == "" {
		return nil, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, sessionOpTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	var rows [][]byte
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		var err error
		rows, err = zz.OnceFindSession(tx, zz.FindSessionParams{
			Token:       token,
			NowUnixNano: s.now().UnixNano(),
		})
		return err
	})
	if err != nil {
		// Normalize cancellation: a step interrupted by ctx expiry surfaces
		// as a wrapped SQLite interrupt error; callers checking
		// errors.Is(err, context.Canceled/DeadlineExceeded) should see the
		// context error itself when the context is done.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return rows[0], true, nil
}

// Commit stores or updates a session token payload and its expiration timestamp.
func (s *SessionStore) Commit(token string, b []byte, expiry time.Time) error {
	return s.CommitCtx(context.Background(), token, b, expiry)
}

// CommitCtx is Commit with a caller-supplied context (capped at
// sessionOpTimeout), preferred by scs when the store provides it.
// Writes intentionally go through WriteBatchTX to share WAL fsyncs across
// concurrent commits under synchronous=FULL; ctx bounds queue admission and
// pre-execution eligibility in the batch worker, not the post-enqueue wait
// once queued behind an already-running batch transaction.
func (s *SessionStore) CommitCtx(ctx context.Context, token string, b []byte, expiry time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, sessionOpTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}

	err := s.db.WriteBatchTX(ctx, func(tx *sqlite.Conn) error {
		return zz.OnceCommitSession(tx, zz.CommitSessionParams{
			Token:          token,
			Data:           b,
			ExpiryUnixNano: expiry.UnixNano(),
		})
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return err
}

// Delete removes token from the session table.
func (s *SessionStore) Delete(token string) error {
	return s.DeleteCtx(context.Background(), token)
}

// DeleteCtx is Delete with a caller-supplied context (capped at
// sessionOpTimeout), preferred by scs when the store provides it.
// Writes intentionally go through WriteBatchTX to share WAL fsyncs across
// concurrent deletes under synchronous=FULL; ctx bounds queue admission and
// pre-execution eligibility in the batch worker, not the post-enqueue wait
// once queued behind an already-running batch transaction.
func (s *SessionStore) DeleteCtx(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, sessionOpTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}

	err := s.db.WriteBatchTX(ctx, func(tx *sqlite.Conn) error {
		return zz.OnceDeleteSessionByToken(tx, token)
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return err
}

// All returns all active, unexpired sessions keyed by token.
func (s *SessionStore) All() (map[string][]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sessionOpTimeout)
	defer cancel()

	var rows []zz.ListActiveSessionsRes
	err := s.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		var err error
		rows, err = zz.OnceListActiveSessions(tx, s.now().UnixNano())
		return err
	})
	if err != nil {
		return nil, err
	}

	out := make(map[string][]byte, len(rows))
	for _, row := range rows {
		out[row.Token] = row.Data
	}
	return out, nil
}

// DeleteExpired purges all expired sessions from SQLite.
func (s *SessionStore) DeleteExpired(ctx context.Context) error {
	return s.db.WriteBatchTX(ctx, func(tx *sqlite.Conn) error {
		return zz.OnceDeleteExpiredSessions(tx, s.now().UnixNano())
	})
}

func (s *SessionStore) cleanupLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			opCtx, cancel := context.WithTimeout(ctx, sessionOpTimeout)
			err := s.DeleteExpired(opCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				s.log.Warn("cleanup expired sessions", slog.Any("error", err))
			}
		}
	}
}
