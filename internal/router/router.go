package router

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"ritastar/internal/config"
	"ritastar/internal/datastarstream"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
	"ritastar/internal/features/common"
	"ritastar/internal/middleware"
	"ritastar/internal/static"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
)

// TelemetrySnapshot aggregates hypermedia efficiency, stream, and rate-limit telemetry.
type TelemetrySnapshot struct {
	Static  static.Stats                  `json:"static"`
	Streams datastarstream.TelemetryStats `json:"streams"`
	Board   board.TelemetryStats          `json:"board"`
	Limits  middleware.LimiterStats       `json:"limits"`
}

const defaultShutdownWriteGrace = 500 * time.Millisecond

// ReadyCheck validates a single runtime dependency for GET /readyz.
type ReadyCheck struct {
	Name  string
	Check func(context.Context) error
}

// ReadinessResponse is the JSON payload returned by GET /readyz.
type ReadinessResponse struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

// Options groups the dependencies required to construct the HTTP router.
type Options struct {
	Config         config.Config
	BootID         string
	Board          *board.Service
	Auth           *auth.Service
	Sessions       *scs.SessionManager
	Logger         *slog.Logger
	ShutdownCtx    context.Context
	ReadyChecks    []ReadyCheck
	TrustedOrigins []string
	MaxBodyBytes   int64
	Limits         *middleware.LimitPolicy
}

// New builds the application HTTP handler using Chi and the core middleware stack.
func New(opts Options) (http.Handler, error) {
	log := cmp.Or(opts.Logger, slog.Default())
	if opts.Board == nil {
		return nil, errors.New("router requires Board service")
	}
	if opts.Auth == nil {
		return nil, errors.New("router requires Auth service")
	}
	if opts.Sessions == nil {
		return nil, errors.New("router requires a session manager")
	}

	trustedOrigins := slices.Clone(opts.TrustedOrigins)
	if origin := originFromURL(opts.Config.BaseURL); origin != "" {
		trustedOrigins = append(trustedOrigins, origin)
	}
	csrfMW, err := middleware.CrossOriginProtection(log, trustedOrigins...)
	if err != nil {
		return nil, fmt.Errorf("init cross-origin protection: %w", err)
	}

	limitPolicy := middleware.DefaultLimitPolicy()
	if opts.Limits != nil {
		limitPolicy = *opts.Limits
		if limitPolicy.AuthRate <= 0 || limitPolicy.AuthBurst < 1 {
			defaults := middleware.DefaultLimitPolicy()
			if limitPolicy.AuthRate <= 0 {
				limitPolicy.AuthRate = defaults.AuthRate
			}
			if limitPolicy.AuthBurst < 1 {
				limitPolicy.AuthBurst = defaults.AuthBurst
			}
		}
	} else {
		limitPolicy.TrustForwardedFor = opts.Config.TrustProxy
	}
	limitPolicy.Logger = cmp.Or(limitPolicy.Logger, log)
	limiter := middleware.NewLimiter(limitPolicy)

	maxBody := opts.MaxBodyBytes
	if maxBody == 0 {
		maxBody = middleware.DefaultMaxBodyBytes
	}

	compressMW, err := middleware.Compression()
	if err != nil {
		return nil, fmt.Errorf("init compression middleware: %w", err)
	}

	r := chi.NewRouter()
	r.Use(middleware.Recover(log))
	r.Use(middleware.SecurityHeaders())
	r.Use(middleware.Logging(log))
	r.Use(csrfMW)
	r.Use(limiter.Middleware())
	r.Use(middleware.MaxBodyBytes(maxBody))
	r.Use(chimiddleware.GetHead)

	r.Get("/up", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	// The board readiness check always runs: "board" is reserved, so a
	// caller-supplied check cannot suppress (or impersonate) Board.Ready.
	for _, c := range opts.ReadyChecks {
		if c.Name == "board" {
			return nil, errors.New(`router: ReadyChecks name "board" is reserved for the board service check`)
		}
	}
	readyChecks := slices.Clone(opts.ReadyChecks)
	readyChecks = append(readyChecks, ReadyCheck{Name: "board", Check: opts.Board.Ready})
	isShuttingDown := func() bool {
		return opts.ShutdownCtx != nil && opts.ShutdownCtx.Err() != nil
	}

	r.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")

		if isShuttingDown() {
			writeReadinessJSON(w, r, log, http.StatusServiceUnavailable, ReadinessResponse{
				Status: "not_ready",
				Checks: map[string]string{"shutdown": "shutting_down"},
			})
			return
		}

		results := make(map[string]string, len(readyChecks))
		allOK := true
		for _, c := range readyChecks {
			if c.Name == "" || c.Check == nil {
				continue
			}
			checkCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			err := c.Check(checkCtx)
			cancel()
			if err != nil {
				allOK = false
				results[c.Name] = "failed"
				log.WarnContext(r.Context(), "readiness check failed",
					slog.String("check", c.Name),
					slog.Any("error", err),
				)
			} else {
				results[c.Name] = "ok"
			}
		}

		if isShuttingDown() {
			writeReadinessJSON(w, r, log, http.StatusServiceUnavailable, ReadinessResponse{
				Status: "not_ready",
				Checks: map[string]string{"shutdown": "shutting_down"},
			})
			return
		}

		if allOK {
			writeReadinessJSON(w, r, log, http.StatusOK, ReadinessResponse{
				Status: "ready",
				Checks: results,
			})
			return
		}
		writeReadinessJSON(w, r, log, http.StatusServiceUnavailable, ReadinessResponse{
			Status: "not_ready",
			Checks: results,
		})
	})

	r.Method(http.MethodGet, "/static/*", static.Handler())

	r.Group(func(r chi.Router) {
		r.Use(compressMW)
		r.Use(opts.Sessions.LoadAndSave)
		r.Use(middleware.SessionCommitBeforeFlush())
		r.Use(auth.Middleware(opts.Auth, opts.Sessions, log))

		if opts.Config.IsDev() {
			mountDevReload(r, opts.BootID, opts.ShutdownCtx, log)
		}

		common.RegisterThemeRoutes(r, opts.Sessions, log)
		boardHandlers := board.NewHandlers(opts.Board, opts.Sessions, log, opts.Config.IsDev(), opts.BootID)
		boardHandlers.SetAuthEnabled(true)
		boardHandlers.SetShutdownContext(opts.ShutdownCtx)

		authHandlers := auth.NewHandlers(opts.Auth, opts.Sessions, log, opts.Config.IsDev(), opts.BootID)
		auth.RegisterRoutes(r, authHandlers)
		board.RegisterRoutes(r, boardHandlers, board.RouteOptions{
			RequireAuth:    auth.RequirePolicy(board.CanMutate),
			RequireAdmin:   auth.RequirePolicy(board.CanReplay),
			TrustedOrigins: trustedOrigins,
		})

		if opts.Config.Telemetry {
			telemetryHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				snap := TelemetrySnapshot{
					Static:  static.CurrentStats(),
					Streams: datastarstream.Stats(),
					Board:   boardHandlers.Telemetry(),
					Limits:  limiter.Stats(),
				}
				payload, err := json.Marshal(snap)
				if err != nil {
					log.ErrorContext(r.Context(), "marshal telemetry snapshot", slog.Any("error", err))
					http.Error(w, "failed to encode telemetry", http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			})
			r.With(auth.RequirePolicy(auth.CanViewTelemetry)).Get("/debug/telemetry", telemetryHandler)
		}
	})

	return r, nil
}

// RouteInfo describes a mounted HTTP route and its rate-limit classification.
type RouteInfo struct {
	Method string
	Path   string
	Class  middleware.RequestClass
}

var routeParamRe = regexp.MustCompile(`\{[^/]+\}`)

// InspectRoutes walks a Chi router returned by New and returns sorted route metadata.
func InspectRoutes(h http.Handler) ([]RouteInfo, error) {
	routes, ok := h.(chi.Routes)
	if !ok {
		return nil, errors.New("handler does not expose chi routes")
	}

	var out []RouteInfo
	err := chi.Walk(routes, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		samplePath := routeParamRe.ReplaceAllString(route, "sample")
		req, err := http.NewRequest(method, "http://localhost"+samplePath, nil)
		class := middleware.ClassExempt
		if err == nil {
			class = middleware.ClassifyRoute(req)
		}
		out = append(out, RouteInfo{
			Method: method,
			Path:   route,
			Class:  class,
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk routes: %w", err)
	}

	slices.SortFunc(out, func(a, b RouteInfo) int {
		return cmp.Or(strings.Compare(a.Path, b.Path), strings.Compare(a.Method, b.Method))
	})
	return out, nil
}

func originFromURL(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

func writeReadinessJSON(w http.ResponseWriter, r *http.Request, log *slog.Logger, status int, resp ReadinessResponse) {
	payload, err := json.Marshal(resp)
	if err != nil {
		log.ErrorContext(r.Context(), "marshal readiness response", slog.Any("error", err))
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(payload)
	}
}

func mergeShutdownContext(w http.ResponseWriter, reqCtx, shutdownCtx context.Context, writeGrace time.Duration) (context.Context, context.CancelFunc) {
	if shutdownCtx == nil {
		return reqCtx, func() {}
	}
	ctx, cancel := context.WithCancel(reqCtx)
	done := make(chan struct{})
	stop := context.AfterFunc(shutdownCtx, func() {
		defer close(done)
		cancel()
		if w != nil {
			_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(max(0, writeGrace)))
		}
	})
	return ctx, func() {
		if !stop() {
			<-done
		}
		cancel()
	}
}

func mountDevReload(r chi.Router, bootID string, shutdownCtx context.Context, log *slog.Logger) {
	hub := NewReloadHub()

	r.Post("/reload", func(w http.ResponseWriter, r *http.Request) {
		hub.Trigger()
		w.WriteHeader(http.StatusNoContent)
	})

	r.Get("/hotreload", func(w http.ResponseWriter, r *http.Request) {
		if shutdownCtx != nil && shutdownCtx.Err() != nil {
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}

		streamCtx, cancelStream := mergeShutdownContext(w, r.Context(), shutdownCtx, defaultShutdownWriteGrace)
		defer cancelStream()

		// Capture the reload channel before NewSSE flushes response headers so a
		// Trigger fired during initialization is not missed.
		reloadCh := hub.Subscribe()

		sse, err := datastarstream.NewSSE(w, r)
		if err != nil {
			log.DebugContext(r.Context(), "initialize hot reload SSE", slog.Any("error", err))
			return
		}
		defer func() {
			if err := sse.Close(); err != nil {
				log.DebugContext(r.Context(), "close hot reload SSE", slog.Any("error", err))
			}
		}()

		// If the client connected from an older Go binary process, reload immediately.
		if clientBoot := r.URL.Query().Get("boot"); clientBoot != "" && clientBoot != bootID {
			_ = sse.ExecuteScript("window.location.reload()")
			return
		}

		select {
		case <-streamCtx.Done():
			return
		case <-reloadCh:
		}
		_ = sse.ExecuteScript("window.location.reload()")
	})
}
