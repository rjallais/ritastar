package nats

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// Config controls the embedded NATS JetStream server.
type Config struct {
	Host         string
	Port         int // Use -1 for an ephemeral free port.
	StoreDir     string
	ClearData    bool
	ReadyTimeout time.Duration
	Logger       *slog.Logger
}

// EmbeddedServer manages an embedded NATS server with JetStream enabled.
type EmbeddedServer struct {
	server *server.Server
	conn   *nats.Conn
	logger *slog.Logger
}

// Start boots an embedded NATS JetStream server, connects a client, and returns both handles.
func Start(cfg Config) (*EmbeddedServer, error) {
	log := cmp.Or(cfg.Logger, slog.Default())
	host := cmp.Or(cfg.Host, "127.0.0.1")
	port := cfg.Port
	if port == 0 {
		port = server.RANDOM_PORT
	}
	timeout := cmp.Or(cfg.ReadyTimeout, 10*time.Second)

	if cfg.ClearData && cfg.StoreDir != "" {
		if err := os.RemoveAll(cfg.StoreDir); err != nil {
			return nil, fmt.Errorf("clear NATS store dir %q: %w", cfg.StoreDir, err)
		}
	}
	if cfg.StoreDir != "" {
		storeDir := filepath.Clean(cfg.StoreDir)
		// Collect the components MkdirAll is about to create (deepest
		// first) so each one's parent can be synced afterwards.
		var missing []string
		for d := storeDir; ; d = filepath.Dir(d) {
			if _, err := os.Stat(d); err == nil {
				break
			}
			missing = append(missing, d)
			if parent := filepath.Dir(d); parent == d {
				break
			}
		}
		if err := os.MkdirAll(storeDir, 0o755); err != nil {
			return nil, fmt.Errorf("create NATS store dir %q: %w", cfg.StoreDir, err)
		}
		// Sync every newly created component's parent, shallowest first,
		// so each directory entry is durable before the server accepts
		// writes: NATS syncs parents only for directories it creates
		// itself, and the MkdirAll above pre-creates them here. Without
		// it a power loss could lose part or all of the store directory
		// (acknowledged events included) while the SQLite projection
		// survives.
		for i := len(missing) - 1; i >= 0; i-- {
			parentDir := filepath.Dir(missing[i])
			parent, err := os.Open(parentDir)
			if err != nil {
				return nil, fmt.Errorf("open NATS store dir parent %q: %w", parentDir, err)
			}
			if err := parent.Sync(); err != nil {
				_ = parent.Close()
				return nil, fmt.Errorf("sync NATS store dir parent %q: %w", parentDir, err)
			}
			if err := parent.Close(); err != nil {
				return nil, fmt.Errorf("close NATS store dir parent %q: %w", parentDir, err)
			}
		}
	}

	// SyncAlways makes every JetStream write fsync before it is visible as
	// stored. That matches the SQLite store's synchronous=FULL projection
	// commits: without it a power loss could keep the projected item and
	// checkpoint while losing the underlying event record, and a later
	// replay would silently drop the item. The cost is one fsync per
	// published event, acceptable for this single-node embedded store.
	opts := &server.Options{
		ServerName: "ritastar",
		Host:       host,
		Port:       port,
		JetStream:  true,
		StoreDir:   cfg.StoreDir,
		SyncAlways: true,
		NoLog:      true,
		NoSigs:     true,
	}

	ns, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("create embedded NATS server: %w", err)
	}
	ns.Start()

	if !ns.ReadyForConnections(timeout) {
		ns.Shutdown()
		return nil, fmt.Errorf("embedded NATS server did not become ready within %s", timeout)
	}

	nc, err := nats.Connect(ns.ClientURL(),
		nats.Name("ritastar-app"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100*time.Millisecond),
	)
	if err != nil {
		ns.Shutdown()
		return nil, fmt.Errorf("connect to embedded NATS %s: %w", ns.ClientURL(), err)
	}

	log.Info("embedded NATS JetStream ready",
		slog.String("url", ns.ClientURL()),
		slog.String("store_dir", cfg.StoreDir),
	)

	return &EmbeddedServer{
		server: ns,
		conn:   nc,
		logger: log,
	}, nil
}

// Conn returns the active *nats.Conn connected to the embedded server.
func (s *EmbeddedServer) Conn() *nats.Conn {
	return s.conn
}

// ClientURL returns the embedded NATS server client URL (useful for `nats` CLI inspection).
func (s *EmbeddedServer) ClientURL() string {
	if s == nil || s.server == nil {
		return ""
	}
	return s.server.ClientURL()
}

// Ready verifies that the embedded NATS server is running and the app client is connected.
func (s *EmbeddedServer) Ready() error {
	if s == nil || s.server == nil || !s.server.Running() {
		return errors.New("embedded NATS server is not running")
	}
	if s.conn == nil || !s.conn.IsConnected() {
		return errors.New("NATS client is not connected")
	}
	return nil
}

// Close drains the NATS client connection and shuts down the embedded server.
func (s *EmbeddedServer) Close() error {
	var errs []error
	if s.conn != nil && !s.conn.IsClosed() {
		closed := make(chan struct{})
		prev := s.conn.ClosedHandler()
		s.conn.SetClosedHandler(func(nc *nats.Conn) {
			close(closed)
			if prev != nil {
				prev(nc)
			}
		})
		if err := s.conn.Drain(); err != nil && !errors.Is(err, nats.ErrConnectionClosed) {
			errs = append(errs, fmt.Errorf("drain NATS connection: %w", err))
			s.conn.Close()
		} else if !s.conn.IsClosed() {
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				errs = append(errs, errors.New("drain NATS connection: timed out"))
				s.conn.Close()
			}
		}
	}
	if s.server != nil && s.server.Running() {
		s.server.Shutdown()
		s.server.WaitForShutdown()
	}
	return errors.Join(errs...)
}
