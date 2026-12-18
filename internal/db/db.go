package db

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	toolbeltdb "github.com/delaneyj/toolbelt/db"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store wraps the pure-Go Zombiezen SQLite read-model pools and schema migrations.
type Store struct {
	*toolbeltdb.Database
	closeMu sync.RWMutex
	closed  atomic.Bool
	// readerCleanupAcquired, when set, is invoked by the cancellation
	// cleanup goroutine once it acquires the read lock (before
	// releasing it), making cleanup progress observable to tests.
	readerCleanupAcquired func()
}

// Open opens (and migrates) the SQLite read-model database at path.
func Open(ctx context.Context, path string, shouldClear bool) (*Store, error) {
	migrations, err := toolbeltdb.MigrationsFromFS(migrationsFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}

	// synchronous=FULL (not NORMAL): the board projector's checkpoint commit
	// must be durable before Rita acks the corresponding JetStream message
	// (it acks only after the projection handler returns). With NORMAL a
	// power loss could roll back the last WAL commits and leave the durable
	// consumer acked ahead of the checkpoint, losing events that will never
	// be redelivered. FULL trades a per-commit fsync for that guarantee.
	database, err := toolbeltdb.NewDatabase(ctx,
		toolbeltdb.DatabaseWithFilename(path),
		toolbeltdb.DatabaseWithMigrations(migrations),
		toolbeltdb.DatabaseWithShouldClear(shouldClear),
		toolbeltdb.DatabaseWithPragmas(
			"journal_mode = WAL",
			"synchronous = FULL",
			"busy_timeout = 5000",
			"foreign_keys = ON",
		),
	)
	if err != nil {
		return nil, fmt.Errorf("open sqlite database %q: %w", path, err)
	}

	return &Store{Database: database}, nil
}

// Close stops the database write batcher and closes the SQLite pools.
func (s *Store) Close() error {
	if s == nil || s.Database == nil {
		return nil
	}
	s.closed.Store(true)
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	return s.Database.Close()
}

// acquireOpenRLock takes the close guard's read lock, bounding the wait
// by ctx: a plain RLock blocks past the deadline while a Close writer is
// queued ahead of it, before the caller can reach any cancellation-aware
// downstream admission. If the wait is abandoned, a cleanup goroutine
// releases the lock as soon as it is granted so no lock count leaks.
func (s *Store) acquireOpenRLock(ctx context.Context) (func(), error) {
	if s.closed.Load() {
		return nil, toolbeltdb.ErrDatabaseClosed
	}
	if !s.closeMu.TryRLock() {
		acquired := make(chan struct{})
		go func() {
			s.closeMu.RLock()
			close(acquired)
		}()
		select {
		case <-acquired:
		case <-ctx.Done():
			go func() {
				<-acquired
				if hook := s.readerCleanupAcquired; hook != nil {
					hook()
				}
				s.closeMu.RUnlock()
			}()
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		s.closeMu.RUnlock()
		return nil, err
	}
	if s.closed.Load() {
		s.closeMu.RUnlock()
		return nil, toolbeltdb.ErrDatabaseClosed
	}
	return s.closeMu.RUnlock, nil
}

func (s *Store) withOpenRLock(ctx context.Context, fn func() error) error {
	if s == nil || s.Database == nil {
		return errors.New("sqlite store is not initialized")
	}
	release, err := s.acquireOpenRLock(ctx)
	if err != nil {
		return err
	}
	defer release()
	return fn()
}

// ReadTX executes fn in a read-only SQLite transaction, returning ErrDatabaseClosed if closed.
func (s *Store) ReadTX(ctx context.Context, fn toolbeltdb.TxFn) error {
	return s.withOpenRLock(ctx, func() error {
		return s.Database.ReadTX(ctx, fn)
	})
}

// WriteTX executes fn in a write SQLite transaction, returning ErrDatabaseClosed if closed.
func (s *Store) WriteTX(ctx context.Context, fn toolbeltdb.TxFn) error {
	return s.withOpenRLock(ctx, func() error {
		return s.Database.WriteTX(ctx, fn)
	})
}

// WriteBatchTX executes fn in a batched write SQLite transaction, returning ErrDatabaseClosed if closed.
func (s *Store) WriteBatchTX(ctx context.Context, fn toolbeltdb.TxFn) error {
	return s.withOpenRLock(ctx, func() error {
		return s.Database.WriteBatchTX(ctx, fn)
	})
}

// Ping verifies that the SQLite read pool can execute a trivial query.
func (s *Store) Ping(ctx context.Context) error {
	return s.ReadTX(ctx, func(tx *sqlite.Conn) error {
		return sqlitex.ExecuteTransient(tx, "SELECT 1", nil)
	})
}
