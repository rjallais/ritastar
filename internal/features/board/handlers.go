package board

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"ritastar/internal/datastarstream"
	"ritastar/internal/db/zz"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board/pages"
	"ritastar/internal/features/common"
	"ritastar/internal/httpencode"
	"ritastar/internal/static"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	"github.com/klauspost/compress/zstd"
	"github.com/starfederation/datastar-go/datastar"
	"zombiezen.com/go/sqlite"
)

const (
	actorCookieName           = "board_actor"
	sessionActorKey           = "actor"
	defaultSSEKeepalive       = 20 * time.Second
	defaultSSEWriteTimeout    = 5 * time.Second
	defaultShutdownWriteGrace = 500 * time.Millisecond
	// sessionLookupWaitTimeout bounds how long a stream waits for its
	// session revalidation result before failing closed (closing the
	// stream, which reconnects and revalidates). The lookup goroutine
	// itself keeps its semaphore slot until the store read actually
	// returns, even after callers stop waiting.
	sessionLookupWaitTimeout = 2 * time.Second
	// maxConcurrentSessionLookups bounds parallel per-token session
	// revalidation lookups; distinct tokens never serialize behind one
	// another beyond this small concurrency budget.
	maxConcurrentSessionLookups = 4
)

// errUnsupportedCommandBody rejects command bodies that are neither
// Datastar JSON signals nor supported form encodings, instead of silently
// treating them as empty forms (which would turn an absolute toggle into
// a legacy flip, create with an empty title, and similar surprises).
var errUnsupportedCommandBody = errors.New("unsupported command body")

const staleEpochMessage = "The board source changed. Reload the page to see current items."
const staleCreateEpochMessage = "The board source changed since this submission started. Reload the page or start a new submission on the current board."

type epochSignal struct {
	set bool
	val string
}

func (e *epochSignal) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return errUnsupportedCommandBody
	}
	e.set = true
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		e.val = s
		return nil
	}
	var n uint64
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return err
	}
	e.val = strconv.FormatUint(n, 10)
	return nil
}

func parseOptionalEpoch(sig epochSignal) (*uint64, error) {
	if !sig.set {
		return nil, nil
	}
	v, err := strconv.ParseUint(sig.val, 10, 64)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

type commandSignals struct {
	Title         string      `json:"title"`
	Actor         string      `json:"actor"`
	Completed     string      `json:"completed"`
	ClientID      string      `json:"clientId"`
	NewSubmission string      `json:"newSubmission"`
	BaseTitle     string      `json:"baseTitle"`
	Epoch         epochSignal `json:"epoch"`
}

// TelemetryStats reports board render-cache, guest-page cache, broadcaster, and SSE patch/digest-skip metrics.
type TelemetryStats struct {
	RenderCache    RenderCacheStats `json:"render_cache"`
	GuestPageCache RenderCacheStats `json:"guest_page_cache"`
	NotModified304 uint64           `json:"not_modified_304"`
	Broadcaster    BroadcasterStats `json:"broadcaster"`
	PatchesSent    uint64           `json:"patches_sent"`
	DigestSkips    uint64           `json:"digest_skips"`
}

type boardAccess uint8

const (
	boardAccessGuest boardAccess = iota
	boardAccessMember
	boardAccessAdmin
)

type renderCacheKey struct {
	rev    uint64
	access boardAccess
}

type guestPageCacheKey struct {
	rev         uint64
	theme       string
	encoding    string
	cssVersion  string
	authEnabled bool
}

// Handlers exposes HTTP and Datastar SSE endpoints for the board feature.
type Handlers struct {
	service              *Service
	session              *scs.SessionManager
	log                  *slog.Logger
	isDev                bool
	bootID               string
	authEnabled          atomic.Bool
	authEpochMu          sync.Mutex
	authEpochCtx         context.Context
	authEpochCancel      context.CancelFunc
	keepalive            time.Duration
	shutdownCtx          context.Context
	shutdownWriteGrace   time.Duration
	renders              *flightCache[renderCacheKey, renderedBoard]
	guestPages           *flightCache[guestPageCacheKey, renderedGuestPage]
	cachedEncoders       *httpencode.Encoders
	liveEncoders         *httpencode.Encoders
	validationSnapshotFn func(context.Context) (Snapshot, error)
	patchesSent          atomic.Uint64
	digestSkips          atomic.Uint64
	notModified304       atomic.Uint64
	streams              atomic.Int64
	guestStreams         atomic.Int64
	// sessionLookups tracks in-flight background session revalidations
	// keyed by token (see sessionStillAuthenticated): streams sharing a
	// token share one lookup, streams with different tokens run their own
	// up to maxConcurrentSessionLookups in parallel.
	sessionLookupMu   sync.Mutex
	sessionLookups    map[string]*sessionLookup
	lookupSem         chan struct{}
	onStreamWait      atomic.Pointer[func()]
	onStreamIdleCheck atomic.Pointer[func()]
	onStreamKeepalive atomic.Pointer[func()]
	onStreamExit      atomic.Pointer[func(string)]
}

// sessionLookup is one in-flight session revalidation: done is closed
// after valid is set, so waiters may read valid after <-done.
type sessionLookup struct {
	token string
	done  chan struct{}
	valid bool
}

// NewHandlers constructs board Handlers.
func NewHandlers(service *Service, session *scs.SessionManager, log *slog.Logger, isDev bool, bootID string) *Handlers {
	lg := cmp.Or(log, slog.Default())
	cachedEnc, cachedErr := httpencode.NewEncoders(httpencode.EncoderOptions{
		BrotliQuality: 5,
		BrotliWindow:  17,
		ZstdLevel:     zstd.SpeedDefault,
		ZstdWindow:    17,
		GzipLevel:     gzip.DefaultCompression,
	})
	if cachedErr != nil {
		lg.Error("init cached encoders failed; falling back to identity encoding", slog.Any("error", cachedErr))
	}
	liveEnc, liveErr := httpencode.NewEncoders(httpencode.EncoderOptions{
		BrotliQuality: 3,
		BrotliWindow:  17,
		ZstdLevel:     zstd.SpeedFastest,
		ZstdWindow:    17,
		GzipLevel:     gzip.DefaultCompression,
	})
	if liveErr != nil {
		lg.Error("init live encoders failed; falling back to identity encoding", slog.Any("error", liveErr))
	}
	authEpochCtx, authEpochCancel := context.WithCancel(context.Background())
	return &Handlers{
		service:            service,
		session:            session,
		log:                lg,
		authEpochCtx:       authEpochCtx,
		authEpochCancel:    authEpochCancel,
		sessionLookups:     make(map[string]*sessionLookup),
		lookupSem:          make(chan struct{}, maxConcurrentSessionLookups),
		isDev:              isDev,
		bootID:             bootID,
		keepalive:          defaultSSEKeepalive,
		shutdownWriteGrace: defaultShutdownWriteGrace,
		renders:            newFlightCache[renderCacheKey, renderedBoard](),
		guestPages:         newFlightCacheWithCap[guestPageCacheKey, renderedGuestPage](maxCachedGuestPages),
		cachedEncoders:     cachedEnc,
		liveEncoders:       liveEnc,
	}
}

// SetAuthEnabled toggles authenticated UI controls and role-scoped board rendering.
// When the auth mode changes, active board SSE streams are closed so clients
// reconnect and derive access under the new mode.
func (h *Handlers) SetAuthEnabled(enabled bool) {
	h.authEpochMu.Lock()
	if h.authEnabled.Load() != enabled {
		if h.authEpochCancel != nil {
			h.authEpochCancel()
		}
		h.authEnabled.Store(enabled)
		h.authEpochCtx, h.authEpochCancel = context.WithCancel(context.Background())
	}
	h.authEpochMu.Unlock()
}

func (h *Handlers) streamAccessAndAuthCtx(ctx context.Context) (boardAccess, bool, context.Context) {
	h.authEpochMu.Lock()
	if h.authEpochCtx == nil {
		h.authEpochCtx, h.authEpochCancel = context.WithCancel(context.Background())
	}
	authCtx := h.authEpochCtx
	authEnabled := h.authEnabled.Load()
	access := h.accessForContext(ctx)
	h.authEpochMu.Unlock()
	return access, authEnabled, authCtx
}

// SetKeepaliveInterval overrides the SSE comment heartbeat interval (primarily for tests).
func (h *Handlers) SetKeepaliveInterval(d time.Duration) {
	h.keepalive = d
}

// SetShutdownContext attaches a server shutdown context that terminates open SSE streams
// promptly without canceling in-flight non-streaming HTTP requests.
func (h *Handlers) SetShutdownContext(ctx context.Context) {
	h.shutdownCtx = ctx
}

// SetShutdownWriteGrace overrides the grace window before stalled SSE writes are aborted on shutdown.
func (h *Handlers) SetShutdownWriteGrace(d time.Duration) {
	h.shutdownWriteGrace = d
}

// RenderCacheStats returns single-flight board render cache counters.
func (h *Handlers) RenderCacheStats() RenderCacheStats {
	return h.renders.stats()
}

// Telemetry returns a snapshot of board render-cache, broadcaster, and SSE frame counters.
func (h *Handlers) Telemetry() TelemetryStats {
	var broadcaster BroadcasterStats
	if h.service != nil && h.service.Broadcaster() != nil {
		broadcaster = h.service.Broadcaster().Stats()
	}
	return TelemetryStats{
		RenderCache:    h.renders.stats(),
		GuestPageCache: h.guestPages.stats(),
		NotModified304: h.notModified304.Load(),
		Broadcaster:    broadcaster,
		PatchesSent:    h.patchesSent.Load(),
		DigestSkips:    h.digestSkips.Load(),
	}
}

func accessString(access boardAccess) string {
	switch access {
	case boardAccessAdmin:
		return "admin"
	case boardAccessMember:
		return "member"
	default:
		return "guest"
	}
}

func (h *Handlers) accessForContext(ctx context.Context) boardAccess {
	if !h.authEnabled.Load() {
		return boardAccessAdmin
	}
	u := auth.UserFromContext(ctx)
	switch {
	case CanReplay(u):
		return boardAccessAdmin
	case CanMutate(u):
		return boardAccessMember
	default:
		return boardAccessGuest
	}
}

func (h *Handlers) renderBoardForRevision(ctx context.Context, rev uint64, access boardAccess) (renderedBoard, error) {
	rendered, _, err := h.renderBoardForRevisionWithHit(ctx, rev, access)
	return rendered, err
}

func (h *Handlers) renderBoardForRevisionWithHit(ctx context.Context, rev uint64, access boardAccess) (renderedBoard, bool, error) {
	return h.renders.getWithHit(ctx, renderCacheKey{rev: rev, access: access}, func(readCtx context.Context) (renderedBoard, error) {
		gen := h.service.rebuildGeneration()
		src := uint64(h.service.streamIdentityNS.Load())
		snap, err := h.service.Snapshot(readCtx)
		if err != nil {
			return renderedBoard{}, err
		}
		view := toBoardView(snap, access)
		view.StreamEpoch = h.service.streamEpoch.Load()
		rendered, err := renderBoardRegion(readCtx, view, gen, src)
		if err != nil {
			return renderedBoard{}, err
		}
		rendered.Gen = gen
		rendered.Src = src
		return rendered, nil
	})
}

// Index renders the initial SSR board page from the SQLite read model.
func (h *Handlers) Index(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if h.service == nil {
		if r.URL.Query().Get("replay") == "failed" {
			http.Error(w, "Replay failed; board recovery is not confirmed. Investigate the board and retry.", http.StatusServiceUnavailable)
		} else {
			http.Error(w, "failed to load board", http.StatusInternalServerError)
		}
		return
	}
	rebuildGenBefore := h.service.rebuildGeneration()
	if rebuilding, _ := h.service.rebuildState(); rebuilding {
		w.Header().Set("Retry-After", "2")
		if r.URL.Query().Get("replay") == "failed" {
			if h.service != nil && h.service.activeRecovery() {
				http.Error(w, "Replay failed; board recovery is still in progress. Wait and reload this page.", http.StatusServiceUnavailable)
			} else {
				http.Error(w, "Replay failed; board recovery is not confirmed. Investigate the board and retry.", http.StatusServiceUnavailable)
			}
		} else {
			http.Error(w, "board is currently rebuilding", http.StatusServiceUnavailable)
		}
		return
	}
	rev := h.service.Broadcaster().Revision()
	authEnabled := h.authEnabled.Load()
	access := h.accessForContextWithAuth(ctx, authEnabled)
	if authEnabled && access == boardAccessGuest {
		h.serveGuestIndex(w, r, rev, authEnabled, rebuildGenBefore)
		return
	}

	started := time.Now()
	rendered, hit, err := h.renderBoardForRevisionWithHit(ctx, rev, access)
	snap := Snapshot{}
	if err == nil && r.URL.Query().Get("replay") == "failed" {
		snap, err = h.service.Snapshot(ctx)
	}
	dur := time.Since(started)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(ctxErr, context.DeadlineExceeded) {
				h.log.DebugContext(ctx, "load board snapshot timed out", slog.Any("error", err))
				http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
				return
			}
			h.log.DebugContext(ctx, "load board snapshot cancelled", slog.Any("error", err))
			return
		}
		h.log.ErrorContext(ctx, "load board snapshot", slog.Any("error", err))
		if r.URL.Query().Get("replay") == "failed" {
			w.Header().Set("Retry-After", "2")
			if h.service.activeRecovery() {
				http.Error(w, "Replay failed; board recovery is still in progress. Wait and reload this page.", http.StatusServiceUnavailable)
			} else {
				http.Error(w, "Replay failed; board recovery is not confirmed. Investigate the board and retry.", http.StatusServiceUnavailable)
			}
		} else {
			http.Error(w, "failed to load board", http.StatusInternalServerError)
		}
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding || h.service.rebuildGeneration() != rebuildGenBefore {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "board is currently rebuilding", http.StatusServiceUnavailable)
		return
	}

	cacheDesc := "miss"
	if hit {
		cacheDesc = "hit"
	}
	w.Header().Add("Server-Timing", fmt.Sprintf("board-render;dur=%.2f;desc=%q", float64(dur.Microseconds())/1000.0, cacheDesc))

	actor := h.actorForDisplay(r, authEnabled)
	h.renderIndex(w, r, indexRenderOpts{
		rendered:      &rendered,
		snap:          snap,
		hasSnapshot:   err == nil && r.URL.Query().Get("replay") == "failed",
		actor:         actor,
		hasSavedActor: h.savedActor(r) != "",
		status:        http.StatusOK,
		hasAuthSnap:   true,
		authEnabled:   authEnabled,
		access:        access,
		replayFailed:  r.URL.Query().Get("replay") == "failed",
	})
}

func (h *Handlers) serveGuestIndex(w http.ResponseWriter, r *http.Request, rev uint64, authEnabled bool, rebuildGenBefore uint64) {
	ctx := r.Context()
	httpencode.Vary(w.Header(), "Cookie")
	httpencode.VaryAcceptEncoding(w.Header())

	order := httpencode.StaticOrder
	if h.cachedEncoders == nil {
		// No encoders: negotiate against identity alone so cached bytes are
		// never labelled with an unsupported encoding or served when the
		// client explicitly excluded identity.
		order = []string{"identity"}
	}
	coding, ok := httpencode.Negotiate(r.Header.Values("Accept-Encoding"), order)
	if !ok {
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}

	key := guestPageCacheKey{
		rev:         rev,
		theme:       common.ThemeFromSession(ctx, h.session),
		encoding:    coding,
		cssVersion:  static.AssetVersion("css/app.css"),
		authEnabled: authEnabled,
	}

	started := time.Now()
	page, hit, err := h.guestPages.getWithHit(ctx, key, func(readCtx context.Context) (renderedGuestPage, error) {
		rendered, err := h.renderBoardForRevision(readCtx, rev, boardAccessGuest)
		if err != nil {
			return renderedGuestPage{}, err
		}
		props, err := h.buildIndexProps(readCtx, indexRenderOpts{
			rendered:    &rendered,
			actor:       "anonymous",
			status:      http.StatusOK,
			hasAuthSnap: true,
			authEnabled: key.authEnabled,
			access:      boardAccessGuest,
		})
		if err != nil {
			return renderedGuestPage{}, err
		}
		props.Meta.Theme = key.theme

		buf := httpencode.AcquireBuffer()
		defer httpencode.ReleaseBuffer(buf)
		if err := pages.Index(props).Render(readCtx, buf); err != nil {
			return renderedGuestPage{}, err
		}

		body := bytes.Clone(buf.Bytes())
		if coding != "identity" {
			encoded, err := h.cachedEncoders.EncodeHTML(readCtx, coding, body, []byte("</h1>"), 32<<10)
			if err != nil {
				return renderedGuestPage{}, err
			}
			body = encoded
		}
		return renderedGuestPage{
			body: body,
			etag: httpencode.WeakETag(body),
		}, nil
	})
	dur := time.Since(started)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(ctxErr, context.DeadlineExceeded) {
				h.log.DebugContext(ctx, "render guest board page timed out", slog.Any("error", err))
				http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
				return
			}
			h.log.DebugContext(ctx, "render guest board page cancelled", slog.Any("error", err))
			return
		}
		h.log.ErrorContext(ctx, "render guest board page", slog.Any("error", err))
		http.Error(w, "failed to load board", http.StatusInternalServerError)
		return
	}
	if respondIndexDeadline(w, ctx) {
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding || h.service.rebuildGeneration() != rebuildGenBefore {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "board is currently rebuilding", http.StatusServiceUnavailable)
		return
	}

	cacheDesc := "miss"
	if hit {
		cacheDesc = "hit"
	}
	w.Header().Add("Server-Timing", fmt.Sprintf("board-render;dur=%.2f;desc=%q", float64(dur.Microseconds())/1000.0, cacheDesc))
	w.Header().Set("Cache-Control", "private, no-cache")
	w.Header().Set("ETag", page.etag)

	if httpencode.MatchesETag(r.Header.Values("If-None-Match"), page.etag) {
		if respondIndexDeadline(w, ctx) {
			return
		}
		h.notModified304.Add(1)
		w.WriteHeader(http.StatusNotModified)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if respondIndexDeadline(w, ctx) {
		return
	}
	if err := httpencode.WriteEncoded(w, r, http.StatusOK, coding, page.body); err != nil {
		h.log.DebugContext(ctx, "write guest index response", slog.Any("error", err))
	}
}

// CreateItem validates and executes CmdCreateItem through Rita.
func (h *Handlers) CreateItem(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	isDatastar := isDatastarRequest(r)

	sigs, err := h.readCommandInput(w, r, isDatastar)
	if err != nil {
		respondPayloadReadError(w, err)
		return
	}

	if isDatastar && !datastarstream.Acceptable(r) {
		datastarstream.VaryAcceptEncoding(w.Header())
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}
	if isDatastar && !responseWriterSupportsFlush(w) {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	expectedEpoch, parseErr := parseOptionalEpoch(sigs.Epoch)
	if parseErr != nil {
		http.Error(w, "invalid epoch value", http.StatusBadRequest)
		return
	}
	submittedActor := sigs.Actor
	actor, actorChanged := h.resolveActor(r, submittedActor, sigs.ClientID)
	actorExplicit := h.admittedAuthEnabled(ctx) || strings.TrimSpace(submittedActor) != ""
	accountID := ""
	if h.admittedAuthEnabled(ctx) {
		if u := auth.UserFromContext(ctx); u != nil {
			accountID = u.ID
		}
	}
	clientID := sigs.ClientID
	if !isDatastar && sigs.NewSubmission != "" {
		// Explicit no-JS recovery action: use the pre-issued replacement ID
		// rendered into the action so resends stay idempotent, while
		// ordinary submits keep the rejected client ID.
		if !IsValidItemID(sigs.NewSubmission) {
			http.Error(w, ErrInvalidItemID.Error(), http.StatusBadRequest)
			return
		}
		clientID = sigs.NewSubmission
	}
	res, err := h.service.CreateItemWithAccount(ctx, clientID, sigs.Title, actor, accountID, actorExplicit, expectedEpoch)
	if err != nil {
		if errors.Is(err, ErrTitleEmpty) || errors.Is(err, ErrTitleTooLong) {
			h.respondValidationError(w, r, isDatastar, actor, submittedActor, sigs.Title, clientID, res.Epoch, err.Error())
			return
		}
		if errors.Is(err, ErrInvalidItemID) || errors.Is(err, ErrEpochRequired) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if errors.Is(err, ErrStaleEpoch) {
			h.respondCreateStaleEpoch(w, r, isDatastar, expectedEpoch)
			return
		}
		if errors.Is(err, ErrItemAlreadyExists) {
			h.respondCreateConflict(w, r, isDatastar, actor, submittedActor, sigs.Title, clientID, res.Epoch)
			return
		}
		if errors.Is(err, ErrProjectorUnavailable) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if errors.Is(err, context.DeadlineExceeded) {
			h.log.WarnContext(ctx, "create item command timed out", slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
			return
		}
		h.log.ErrorContext(ctx, "create item command failed", slog.Any("error", err))
		http.Error(w, "failed to create item", http.StatusInternalServerError)
		return
	}
	// Only a newly appended item saves the actor preference: an idempotent
	// acknowledgment of an earlier submission must not overwrite a newer
	// preference saved since (e.g. by another tab).
	if actorChanged && res.Appended {
		h.saveActorCookie(w, r, actor)
	}

	if isDatastar {
		sse := h.newOneShotSSE(w, r)
		if sse == nil {
			return
		}
		defer h.closeSSE(ctx, sse)
		patch := map[string]any{
			"title":           "",
			"clientId":        "",
			"_error":          "",
			"_createAcked":    true,
			"_submitConflict": false,
			"_submitStale":    "",
		}
		if rebuilding, _ := h.service.rebuildState(); !res.Synced || rebuilding {
			patch["_boardNotice"] = "Item saved; board update may appear shortly."
		}
		_ = sse.MarshalAndPatchSignals(patch)
		return
	}

	if rebuilding, _ := h.service.rebuildState(); !res.Synced || rebuilding {
		respondFormPending(w, "Item saved, but the board is still updating.")
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

// itemIDParam returns the item ID route parameter decoded exactly once.
// Chi captures the segment from URL.RawPath when it is present (the escaped
// form, which needs one unescape) and from URL.Path otherwise (already
// decoded by net/http, used as-is). Unescaping unconditionally would
// double-decode %2541 into A instead of rejecting the invalid ID %41.
func itemIDParam(r *http.Request) (string, error) {
	id := chi.URLParam(r, "id")
	if r.URL.RawPath != "" {
		decoded, err := url.PathUnescape(id)
		if err != nil {
			return "", ErrInvalidItemID
		}
		id = decoded
	}
	return id, nil
}

// ToggleItem sets completion for an item through Rita. The desired state
// arrives as the form's hidden "completed" field (absolute, so a control
// rendered from a stale view cannot flip the item the wrong way); absent
// or empty values fall back to the legacy flip behaviour.
func (h *Handlers) ToggleItem(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	isDatastar := isDatastarRequest(r)
	id, err := itemIDParam(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	sigs, err := h.readCommandInput(w, r, isDatastar)
	if err != nil {
		respondPayloadReadError(w, err)
		return
	}
	if isDatastar && !datastarstream.Acceptable(r) {
		datastarstream.VaryAcceptEncoding(w.Header())
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}
	if isDatastar && !responseWriterSupportsFlush(w) {
		// A saved toggle can still need an SSE pending notice when the
		// projection lags. Without flush support that notice would be
		// undeliverable, leaving the saved command unconfirmed and a
		// legacy flip retry able to invert it. Reject before appending,
		// matching the Delete preflight.
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	actor, _ := h.resolveActor(r, sigs.Actor, "")

	var desired *bool
	if sigs.Completed != "" {
		v, parseErr := strconv.ParseBool(sigs.Completed)
		if parseErr != nil {
			http.Error(w, "invalid completed value", http.StatusBadRequest)
			return
		}
		desired = &v
	}
	expectedEpoch, parseErr := parseOptionalEpoch(sigs.Epoch)
	if parseErr != nil {
		http.Error(w, "invalid epoch value", http.StatusBadRequest)
		return
	}

	synced, err := h.service.ToggleItem(ctx, id, desired, actor, expectedEpoch)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidItemID):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, ErrStaleEpoch):
			h.respondStaleEpochError(w, r, isDatastar, "", "", nil)
			return
		case errors.Is(err, ErrItemNotFound):
			if isDatastar {
				h.respondStaleItemError(w, r, "", "", nil)
				return
			}
			http.Error(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, ErrProjectorUnavailable):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case errors.Is(err, context.DeadlineExceeded):
			h.log.WarnContext(ctx, "toggle item command timed out", slog.String("id", id), slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
		default:
			h.log.ErrorContext(ctx, "toggle item command failed", slog.String("id", id), slog.Any("error", err))
			http.Error(w, "command failed", http.StatusInternalServerError)
		}
		return
	}

	if isDatastar {
		sse := h.newOneShotSSE(w, r)
		if sse == nil {
			// The update committed but the acknowledgment cannot be sent:
			// respond explicitly instead of an empty success that would
			// leave the client reporting an unconfirmed update.
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		defer h.closeSSE(ctx, sse)
		patch := map[string]any{
			"_toggleAcked": true,
		}
		if rebuilding, _ := h.service.rebuildState(); !synced || rebuilding {
			patch["_boardNotice"] = "Update saved; board update may appear shortly."
		}
		_ = sse.MarshalAndPatchSignals(patch)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); !synced || rebuilding {
		respondFormPending(w, "Update saved, but the board is still updating.")
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

// RenameItem renames an existing item through Rita, treating identical titles as an idempotent no-op.
func (h *Handlers) RenameItem(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	isDatastar := isDatastarRequest(r)
	id, err := itemIDParam(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	sigs, err := h.readCommandInput(w, r, isDatastar)
	if err != nil {
		respondPayloadReadError(w, err)
		return
	}

	if isDatastar && !datastarstream.Acceptable(r) {
		datastarstream.VaryAcceptEncoding(w.Header())
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}
	if isDatastar && !responseWriterSupportsFlush(w) {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	actor, _ := h.resolveActor(r, sigs.Actor, "")
	expectedEpoch, parseErr := parseOptionalEpoch(sigs.Epoch)
	if parseErr != nil {
		http.Error(w, "invalid epoch value", http.StatusBadRequest)
		return
	}
	seq, synced, epoch, err := h.service.RenameItem(ctx, id, sigs.Title, actor, sigs.BaseTitle, expectedEpoch)
	if err != nil {
		switch {
		case errors.Is(err, ErrStaleEpoch):
			h.respondStaleEpochError(w, r, isDatastar, id, "", expectedEpoch)
			return
		case errors.Is(err, ErrStaleTitle):
			h.respondRenameValidationError(w, r, isDatastar, id, actor, sigs.Title, sigs.BaseTitle, "That item was renamed elsewhere. Reload to see the current title.", epoch, true)
		case errors.Is(err, ErrTitleEmpty), errors.Is(err, ErrTitleTooLong):
			h.respondRenameValidationError(w, r, isDatastar, id, actor, sigs.Title, sigs.BaseTitle, err.Error(), epoch, false)
		case errors.Is(err, ErrInvalidItemID):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, ErrItemNotFound):
			if isDatastar {
				h.respondStaleItemError(w, r, id, "", expectedEpoch)
				return
			}
			http.Error(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, ErrProjectorUnavailable):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case errors.Is(err, context.DeadlineExceeded):
			h.log.WarnContext(ctx, "rename item command timed out", slog.String("id", id), slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
		default:
			h.log.ErrorContext(ctx, "rename item command failed", slog.String("id", id), slog.Any("error", err))
			http.Error(w, "failed to rename item", http.StatusInternalServerError)
		}
		return
	}

	if isDatastar {
		sse := h.newOneShotSSE(w, r)
		if sse == nil {
			return
		}
		defer h.closeSSE(ctx, sse)
		normTitle, _ := NormalizeTitle(sigs.Title)
		patch := map[string]any{
			// Editor/error clearing is conditional client-side (only when
			// this item is still the active editor and the displayed row
			// matches the decision epoch); _renameAcked carries the
			// decision epoch so completion handling still knows the source
			// even if the projection catches up and clears _renameSaved
			// before the fetch finish event runs. _renameSaved carries the
			// acknowledged normalized title, sequence, and epoch so
			// reopening before the board patch arrives does not seed from
			// a superseded data-title.
			"_renameAcked": map[string]string{id: strconv.FormatUint(epoch, 10)},
			"_renameSaved": map[string]map[string]any{
				id: {
					"title": normTitle,
					"seq":   seq,
					"epoch": strconv.FormatUint(epoch, 10),
				},
			},
		}
		if rebuilding, _ := h.service.rebuildState(); !synced || rebuilding {
			patch["_boardNotice"] = "Rename saved; board update may appear shortly."
		}
		_ = sse.MarshalAndPatchSignals(patch)
		return
	}

	if rebuilding, _ := h.service.rebuildState(); !synced || rebuilding {
		respondFormPending(w, "Rename saved, but the board is still updating.")
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

// DeleteItem deletes an item through Rita.
func (h *Handlers) DeleteItem(w http.ResponseWriter, r *http.Request) {
	h.mutateItem(w, r, h.service.DeleteItem)
}

// Replay wipes the SQLite projection and rebuilds it from the JetStream EventStore.
func (h *Handlers) Replay(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if err := ctx.Err(); err != nil {
		http.Error(w, http.StatusText(http.StatusRequestTimeout), http.StatusRequestTimeout)
		return
	}
	isDatastar := isDatastarRequest(r)
	if isDatastar && !datastarstream.Acceptable(r) {
		datastarstream.VaryAcceptEncoding(w.Header())
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}
	if isDatastar && !responseWriterSupportsFlush(w) {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	// Keep admission cancelable by disconnect: service.Replay waits on
	// the lifecycle lock with this context and only detaches (within the
	// same budget) once the rebuild is admitted.
	replayCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := h.service.Replay(replayCtx); err != nil {
		if errors.Is(err, ErrReplayPending) {
			if isDatastar {
				sse := h.newOneShotSSE(w, r)
				if sse == nil {
					// No SSE channel to signal the pending state on:
					// respond explicitly so the client's terminal
					// event cannot be mistaken for rebuild completion.
					http.Error(w, "Replay started; board update may appear shortly.", http.StatusServiceUnavailable)
					return
				}
				defer h.closeSSE(ctx, sse)
				_ = sse.MarshalAndPatchSignals(map[string]any{
					"_boardNotice":         "Replay started; board update may appear shortly.",
					"_replayPendingResult": true,
				})
				return
			}
			respondFormPending(w, "Replay started, but the board is still updating.")
			return
		}
		h.log.ErrorContext(ctx, "replay read model failed", slog.Any("error", err))
		if isDatastar {
			http.Error(w, "failed to replay read model", http.StatusInternalServerError)
		} else {
			http.Redirect(w, r, "/?replay=failed", http.StatusSeeOther)
		}
		return
	}

	if isDatastarRequest(r) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

// maxBoardStreams bounds simultaneously admitted SSE streams (each can
// pin a distinct item scope) independently of write permissions, so
// unauthenticated readers cannot claim unbounded long-lived capacity.
const maxBoardStreams = 512

// maxGuestBoardStreams bounds guest streams within the total, reserving
// the remaining capacity for signed-in readers.
const maxGuestBoardStreams = 384

// Stream pushes live SQLite read-model updates over Datastar SSE whenever the Rita reactor commits.
func (h *Handlers) Stream(w http.ResponseWriter, r *http.Request) {
	reqCtx := r.Context()
	if h.shutdownCtx != nil && h.shutdownCtx.Err() != nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	scope := strings.TrimSpace(r.URL.Query().Get("scope"))
	if scope != "" {
		if _, ok := ParseEntityID(scope); !ok {
			http.Error(w, ErrInvalidItemID.Error(), http.StatusBadRequest)
			return
		}
	}

	access, authEnabled, authCtx := h.streamAccessAndAuthCtx(reqCtx)
	if access == boardAccessGuest {
		if h.guestStreams.Add(1) > maxGuestBoardStreams {
			h.guestStreams.Add(-1)
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		defer h.guestStreams.Add(-1)
	}
	if h.streams.Add(1) > maxBoardStreams {
		h.streams.Add(-1)
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	defer h.streams.Add(-1)

	// A stopped, failed, or unverified-after-startup projector with no active
	// rebuild must not admit live streams: report unavailable instead of
	// announcing "live" and sending heartbeats with no board frames.
	// Streams waiting through an active replay are unaffected.
	if (h.service.ProjectorUnavailable() || h.service.stoppedDuringReplay.Load() || (h.service.startAttempted.Load() && !h.service.verifiedComplete.Load())) && !h.service.activeRecovery() {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	if !responseWriterSupportsFlush(w) {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	sub, ok := h.service.Broadcaster().TrySubscribe(scope)
	if !ok {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	defer sub.Close()
	sd := &streamDeadline{w: w}
	streamCtx, cancelStream := mergeStreamContext(sd, reqCtx, h.shutdownWriteGrace, h.shutdownCtx, authCtx)
	defer cancelStream()

	sd.setFrame(defaultSSEWriteTimeout)
	sse := h.newSSE(w, r.WithContext(streamCtx))
	if sse == nil {
		return
	}
	sd.clearFrame()

	var connPatches, connSkips uint64
	exitReason := ""
	defer func() {
		sd.setCancel(h.shutdownWriteGrace)
		h.closeSSE(reqCtx, sse)
		if exitReason == "auth_mode_changed" {
			h.log.DebugContext(reqCtx, "board stream auth mode changed; closing stream")
		}
		if fn := h.onStreamExit.Load(); fn != nil && *fn != nil {
			(*fn)(exitReason)
		}
		st := sse.Stats()
		h.log.DebugContext(reqCtx, "board sse telemetry",
			slog.String("scope", scope),
			slog.String("exit_reason", exitReason),
			slog.String("encoding", st.Encoding),
			slog.Uint64("raw_bytes", st.RawBytes),
			slog.Uint64("wire_bytes", st.WireBytes),
			slog.Float64("savings_ratio", compressionSavingsRatio(st.RawBytes, st.WireBytes)),
			slog.Uint64("patches", connPatches),
			slog.Uint64("digest_skips", connSkips),
			slog.Uint64("keepalives", st.Keepalives),
		)
	}()

	// An authenticated stream must not keep rendering member/admin controls
	// after its session is destroyed elsewhere (e.g. logout in another
	// tab). Remember the session token and revalidate it against the store
	// before each patch; guests and auth-disabled deployments skip this.
	sessionToken := ""
	if authEnabled && access != boardAccessGuest && h.session != nil {
		if cookie, err := r.Cookie(h.session.Cookie.Name); err == nil {
			sessionToken = cookie.Value
		}
	}
	keepalive := h.keepalive
	if keepalive <= 0 {
		keepalive = defaultSSEKeepalive
	}
	primedPending := strings.TrimSpace(r.URL.Query().Get("d")) != ""
	var lastDigest string
	var lastSentSeq uint64
	var lastSentGen uint64
	var lastSentSrc uint64
	var hasSent bool
	var hasSSRBaseline bool
	if sStr, gStr, srcStr := strings.TrimSpace(r.URL.Query().Get("s")), strings.TrimSpace(r.URL.Query().Get("g")), strings.TrimSpace(r.URL.Query().Get("src")); sStr != "" && gStr != "" && srcStr != "" {
		if sVal, errS := strconv.ParseUint(sStr, 10, 64); errS == nil {
			if gVal, errG := strconv.ParseUint(gStr, 10, 64); errG == nil {
				if srcVal, errSrc := strconv.ParseUint(srcStr, 10, 64); errSrc == nil && srcVal != 0 {
					lastSentSeq = sVal
					lastSentGen = gVal
					lastSentSrc = srcVal
					hasSSRBaseline = true
				}
			}
		}
	}

	// The stream URL carries the access tier the page was rendered with.
	// If it no longer matches this connection's tier (e.g. the session was
	// destroyed and this reconnect is a guest), the page shell outside the
	// board region (create form, signed-in banner) is stale: signal the
	// client to reload, then close this stream so its finish handler runs.
	accessMismatch := false
	switch ssrAccess := strings.TrimSpace(r.URL.Query().Get("a")); ssrAccess {
	case "guest", "member", "admin":
		accessMismatch = ssrAccess != accessString(access)
	}
	// SSR auth mode also changes the page shell (actor field vs signed-in
	// banner) even when tier and account ID stay identical (e.g. toggling
	// auth on while an admin session is already present).
	switch ssrAuth := strings.TrimSpace(r.URL.Query().Get("auth")); ssrAuth {
	case "0", "1":
		if (ssrAuth == "1") != authEnabled {
			accessMismatch = true
		}
	}
	// Account identity matters too: a same-tier account switch (logout +
	// login as a different user in another tab) leaves the shell showing
	// the previous account even though the tier matches. The URL carries
	// the non-token account ID the page was rendered for; session tokens
	// never go in URLs.
	if values, ok := r.URL.Query()["u"]; ok && len(values) > 0 {
		currentAccount := ""
		if u := auth.UserFromContext(reqCtx); u != nil {
			currentAccount = u.ID
		}
		if strings.TrimSpace(values[0]) != currentAccount {
			accessMismatch = true
		}
	}

	cancelExitReason := func() string {
		switch {
		case reqCtx.Err() != nil:
			return "client_canceled"
		case h.shutdownCtx != nil && h.shutdownCtx.Err() != nil:
			return "shutdown"
		case authCtx != nil && authCtx.Err() != nil:
			return "auth_mode_changed"
		default:
			return "stream_canceled"
		}
	}
	streamCanceled := func() bool {
		return streamCtx.Err() != nil || (authCtx != nil && authCtx.Err() != nil) || (h.shutdownCtx != nil && h.shutdownCtx.Err() != nil)
	}
	if streamCanceled() {
		exitReason = cancelExitReason()
		return
	}
	if _, _, subClosed := sub.StateWithStatus(); subClosed {
		exitReason = "subscription_closed"
		return
	}
	// Recheck admission now that the connection is set up: the projector
	// may have failed since the initial gate, and announcement of the live
	// stream must not go out in that state. Streams admitted through an
	// active recovery continue.
	if (h.service.ProjectorUnavailable() || h.service.stoppedDuringReplay.Load() || (h.service.startAttempted.Load() && !h.service.verifiedComplete.Load())) && !h.service.activeRecovery() {
		exitReason = "projector_unavailable"
		return
	}
	sd.setFrame(defaultSSEWriteTimeout)
	if err := sse.MarshalAndPatchSignals(map[string]any{
		"_streamState":    "live",
		"_accessMismatch": accessMismatch,
	}); err != nil {
		exitReason = "write_error"
		return
	}
	sd.clearFrame()
	if accessMismatch {
		exitReason = "access_mismatch"
		return
	}

	revRetries := 0
	for {
		if sessionToken != "" && !h.sessionStillAuthenticated(streamCtx, sessionToken) {
			h.log.DebugContext(reqCtx, "board stream session ended; closing stream")
			exitReason = "session_ended"
			return
		}
		_, scopeGenBefore, subClosed := sub.StateWithStatus()
		if subClosed {
			exitReason = "subscription_closed"
			return
		}
		rebuildGenBefore := h.service.rebuildGeneration()
		rebuilding, resetCh := h.service.rebuildState()
		if resetCh != nil {
			resetWaitCtx, cancelResetWait := context.WithTimeout(streamCtx, keepalive)
			select {
			case <-resetCh:
				cancelResetWait()
				continue
			case <-resetWaitCtx.Done():
				waitErr := resetWaitCtx.Err()
				cancelResetWait()
				if streamCtx.Err() != nil || !errors.Is(waitErr, context.DeadlineExceeded) {
					if streamCtx.Err() != nil {
						exitReason = cancelExitReason()
					} else {
						exitReason = "wait_error"
					}
					return
				}
				// The reset barrier is still active: do not render or send
				// board state, but keep the connection alive and recheck
				// session/cancellation before the heartbeat.
				if sessionToken != "" && !h.sessionStillAuthenticated(streamCtx, sessionToken) {
					h.log.DebugContext(reqCtx, "board stream session ended; closing stream")
					exitReason = "session_ended"
					return
				}
				if streamCanceled() {
					exitReason = cancelExitReason()
					return
				}
				if _, _, closed := sub.StateWithStatus(); closed {
					exitReason = "subscription_closed"
					return
				}
				sd.setFrame(defaultSSEWriteTimeout)
				if err := sse.Keepalive(); err != nil {
					exitReason = "write_error"
					return
				}
				sd.clearFrame()
				continue
			}
		}
		if !rebuilding {
			rev := h.service.Broadcaster().Revision()
			srcBefore := uint64(h.service.streamIdentityNS.Load())
			epochBefore := h.service.streamEpoch.Load()
			var rendered renderedBoard
			var err error
			if r.URL.Query().Get("replay") == "failed" {
				snap, snapErr := h.service.Snapshot(streamCtx)
				err = snapErr
				if err == nil && (h.service.rebuildGeneration() != rebuildGenBefore || uint64(h.service.streamIdentityNS.Load()) != srcBefore || h.service.streamEpoch.Load() != epochBefore) {
					continue
				}
				if err == nil {
					view := toBoardView(snap, access)
					view.StreamEpoch = epochBefore
					view.ReplayFailed = true
					rendered, err = renderBoardRegion(streamCtx, view, rebuildGenBefore, srcBefore)
				}
			} else {
				rendered, err = h.renderBoardForRevision(streamCtx, rev, access)
			}
			if err != nil {
				if streamCtx.Err() == nil {
					h.log.ErrorContext(reqCtx, "render board for SSE stream", slog.Any("error", err))
					exitReason = "render_error"
				} else {
					exitReason = cancelExitReason()
				}
				return
			}

			// The first render on a (re)connection always patches: the
			// client DOM can differ from the SSR digest carried in the
			// stream URL (patches received on an earlier connection, then
			// a source replacement), so matching the primed digest must
			// not suppress reconciliation. Later unchanged renders are
			// still suppressed by digest.
			firstRender := primedPending
			primedPending = false
			currentSrc := uint64(h.service.streamIdentityNS.Load())
			if r.URL.Query().Get("replay") == "failed" && (currentSrc != srcBefore || h.service.streamEpoch.Load() != epochBefore || h.service.rebuildGeneration() != rebuildGenBefore) {
				continue
			}
			if (hasSent || hasSSRBaseline) && currentSrc != 0 && currentSrc == lastSentSrc && rebuildGenBefore == lastSentGen && rendered.Seq < lastSentSeq {
				// Older frame within the same rebuild generation (a
				// delayed render racing a newer cached frame): skip it
				// so frames never move backward. The baseline resets
				// when the rebuild generation advances.
				revRetries = 0
				connSkips++
				h.digestSkips.Add(1)
			} else if firstRender || rendered.Digest != lastDigest {
				// Revalidate after the render wait as well: a logout or auth-mode
				// change that completed while this render was waiting on a cache
				// fill must not produce one last member/admin patch.
				if streamCanceled() {
					exitReason = cancelExitReason()
					return
				}
				if sessionToken != "" && !h.sessionStillAuthenticated(streamCtx, sessionToken) {
					h.log.DebugContext(reqCtx, "board stream session ended; closing stream")
					exitReason = "session_ended"
					return
				}
				if streamCanceled() {
					exitReason = cancelExitReason()
					return
				}
				rebuildingAfter, resetChAfter := h.service.rebuildState()
				if resetChAfter != nil || h.service.rebuildGeneration() != rebuildGenBefore {
					continue
				} else if rebuildingAfter {
					// A destructive rebuild started while we were rendering; keep
					// the last complete board until EndReplay releases the scope.
					rebuilding = true
				} else if h.service.Broadcaster().Revision() != rev && revRetries < 3 {
					revRetries++
					continue
				} else {
					revRetries = 0
					if _, _, subClosed := sub.StateWithStatus(); subClosed {
						exitReason = "subscription_closed"
						return
					}
					// Keep a reconnect from applying a cached frame older than the
					// tuple the browser has already displayed in this source/gen.
					if displayed := r.URL.Query(); displayed.Get("src") == strconv.FormatUint(currentSrc, 10) && displayed.Get("g") == strconv.FormatUint(rebuildGenBefore, 10) {
						if displayedSeq, parseErr := strconv.ParseUint(displayed.Get("s"), 10, 64); parseErr == nil && rendered.Seq < displayedSeq {
							continue
						}
					}
					sd.setFrame(defaultSSEWriteTimeout)
					if err := sse.PatchElements(rendered.HTML); err != nil {
						exitReason = "write_error"
						return
					}
					sd.clearFrame()
					lastDigest = rendered.Digest
					lastSentSeq = rendered.Seq
					lastSentGen = rebuildGenBefore
					lastSentSrc = currentSrc
					hasSent = true
					connPatches++
					h.patchesSent.Add(1)
				}
			} else {
				revRetries = 0
				connSkips++
				h.digestSkips.Add(1)
			}
		}

		for {
			if fn := h.onStreamWait.Load(); fn != nil && *fn != nil {
				(*fn)()
			}
			waitCtx, cancel := context.WithTimeout(streamCtx, keepalive)
			_, _, waitErr := sub.WaitAfterGen(waitCtx, scopeGenBefore)
			cancel()
			if waitErr == nil {
				break
			}
			if streamCtx.Err() != nil || !errors.Is(waitErr, context.DeadlineExceeded) {
				if streamCtx.Err() != nil {
					exitReason = cancelExitReason()
				} else {
					exitReason = "subscription_closed"
				}
				return
			}
			// Idle boards must still notice a destroyed session or terminal
			// projector failure instead of heartbeating indefinitely.
			if fn := h.onStreamIdleCheck.Load(); fn != nil && *fn != nil {
				(*fn)()
			}
			if (h.service.ProjectorUnavailable() || h.service.stoppedDuringReplay.Load() || (h.service.startAttempted.Load() && !h.service.verifiedComplete.Load())) && !h.service.activeRecovery() {
				exitReason = "projector_unavailable"
				return
			}
			if rebuilding {
				probeCtx, cancelProbe := context.WithTimeout(streamCtx, defaultSSEWriteTimeout)
				missingErr := h.service.probeActiveConsumer(probeCtx)
				cancelProbe()
				if missingErr != nil {
					exitReason = "projector_unavailable"
					return
				}
				if stillRebuilding, _ := h.service.rebuildState(); !stillRebuilding {
					break
				}
			} else {
				readyCtx, cancelReady := context.WithTimeout(streamCtx, defaultSSEWriteTimeout)
				readyErr := h.service.Ready(readyCtx)
				cancelReady()
				if readyErr != nil {
					if (h.service.ProjectorUnavailable() || h.service.stoppedDuringReplay.Load() || (h.service.startAttempted.Load() && !h.service.verifiedComplete.Load())) && !h.service.activeRecovery() {
						exitReason = "projector_unavailable"
						return
					}
					if stillRebuilding, _ := h.service.rebuildState(); stillRebuilding {
						rebuilding = true
					}
				}
			}
			if sessionToken != "" && !h.sessionStillAuthenticated(streamCtx, sessionToken) {
				h.log.DebugContext(reqCtx, "board stream session ended; closing stream")
				exitReason = "session_ended"
				return
			}
			if streamCanceled() {
				exitReason = cancelExitReason()
				return
			}
			if _, _, closed := sub.StateWithStatus(); closed {
				exitReason = "subscription_closed"
				return
			}
			sd.setFrame(defaultSSEWriteTimeout)
			if err := sse.Keepalive(); err != nil {
				exitReason = "write_error"
				return
			}
			sd.clearFrame()
			if fn := h.onStreamKeepalive.Load(); fn != nil && *fn != nil {
				(*fn)()
			}
		}

		if sse.IsClosed() {
			exitReason = "sse_closed"
			return
		}
	}
}

// sessionStillAuthenticated reports whether token still resolves to a stored
// session carrying an authenticated user. It loads a fresh copy from the
// store because the stream's request context holds the connect-time snapshot,
// which cannot observe a later Destroy or RenewToken from another request.
// Load failures fail closed: no frame is authorized without a successful
// lookup. The stream closes and the client reconnects, revalidating then.
//
// Lookups are coalesced per token: concurrent streams sharing a token
// share one result, while streams with different tokens run their own
// lookups in parallel up to a small concurrency bound — another token's
// result is never accepted as proof for this token. If ctx ends while
// waiting (stream shutdown or disconnect), the caller abandons the wait
// and reports false so no further frame is sent on a stream that is
// going away.
func (h *Handlers) sessionStillAuthenticated(ctx context.Context, token string) bool {
	if ctx.Err() != nil {
		return false
	}
	h.sessionLookupMu.Lock()
	if h.sessionLookups == nil {
		h.sessionLookups = make(map[string]*sessionLookup)
	}
	if h.lookupSem == nil {
		h.lookupSem = make(chan struct{}, maxConcurrentSessionLookups)
	}
	lk := h.sessionLookups[token]
	if lk == nil {
		lk = &sessionLookup{token: token, done: make(chan struct{})}
		h.sessionLookups[token] = lk
		h.sessionLookupMu.Unlock()
		go h.runSessionLookup(ctx, lk)
	} else {
		h.sessionLookupMu.Unlock()
	}
	waitTimer := time.NewTimer(sessionLookupWaitTimeout)
	defer waitTimer.Stop()
	select {
	case <-lk.done:
		// Both cases may have become ready together; never authorize a
		// new frame on a cancelled stream or after the wait budget expired.
		if ctx.Err() != nil {
			return false
		}
		select {
		case <-waitTimer.C:
			return false
		default:
		}
		return lk.valid
	case <-ctx.Done():
		return false
	case <-waitTimer.C:
		return false
	}
}

// runSessionLookup executes one session revalidation for lk and publishes
// the result by closing lk.done. The lookup context is bounded and derived
// from Background, NOT from the caller's ctx: the stream context carries
// connect-time session data, and scs Load returns that snapshot unchanged
// without querying the store when the context already has session data —
// revocation in another request would never be observed. The lookup is
// deliberately NOT cancelled when the launching stream goes away: other
// streams sharing this token are waiting on the result, and the lookup's
// own one-second bound finishes it promptly regardless. (The launching
// stream still stops waiting immediately via its own ctx.Done case.) An
// already-executing SQLite step cannot be interrupted by ctx (toolbelt
// does not wire ctx into sqlite3_interrupt), but it is a point query
// bounded by the store's busy_timeout.
func (h *Handlers) runSessionLookup(ctx context.Context, lk *sessionLookup) {
	loadCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// Bound parallel lookups across distinct tokens. Admission timeout is
	// local capacity exhaustion, NOT a store error: fail closed so a
	// revoked session cannot pass revalidation unchecked — the stream
	// closes, reconnects, and revalidates then.
	valid := true
	select {
	case h.lookupSem <- struct{}{}:
		defer func() { <-h.lookupSem }()
		// Retire lk from the coalescing map BEFORE querying the session
		// store so any revalidation check that starts after this Load
		// begins (e.g. after a concurrent logout) cannot reuse this result.
		h.sessionLookupMu.Lock()
		if h.sessionLookups[lk.token] == lk {
			delete(h.sessionLookups, lk.token)
		}
		h.sessionLookupMu.Unlock()
		freshCtx, err := h.session.Load(loadCtx, lk.token)
		if err != nil {
			h.log.DebugContext(ctx, "revalidate board stream session", slog.Any("error", err))
			// Fail closed on any load failure (deadline or store error):
			// a frame is only authorized by a successful lookup whose
			// session still carries an existing account. The stream closes
			// and reconnects, revalidating then.
			valid = false
		} else if loadCtx.Err() != nil {
			// Load succeeded but only after the deadline expired (the
			// step completed late): the result may predate a revocation
			// or account removal that happened while it was blocked, so
			// do not accept it.
			valid = false
		} else {
			// Revalidate the session's account, not just the presence of
			// the authentication key: if the account was removed the
			// session must no longer authorize board frames. A live
			// session whose account still exists keeps its access.
			valid = h.sessionAccountStillValid(freshCtx)
			if loadCtx.Err() != nil {
				// Account lookup finished after the deadline expired:
				// fail closed rather than publishing a late valid=true.
				valid = false
			}
		}
	case <-loadCtx.Done():
		valid = false
		h.sessionLookupMu.Lock()
		if h.sessionLookups[lk.token] == lk {
			delete(h.sessionLookups, lk.token)
		}
		h.sessionLookupMu.Unlock()
	}

	lk.valid = valid
	close(lk.done)
}

// sessionAccountStillValid reports whether freshCtx's loaded session still
// carries an authenticated user whose account exists. It confirms the
// authentication key is present and then looks the user up in the account
// store: a removed account invalidates the stream, while a live session
// whose account still exists keeps its existing access unchanged. Lookup
// failures fail closed so a revoked account cannot pass revalidation
// unchecked. When no board service (or store) is bound the session key
// alone is authoritative, preserving existing behavior for live sessions.
func (h *Handlers) sessionAccountStillValid(ctx context.Context) bool {
	if !h.session.Exists(ctx, auth.SessionUserIDKey) {
		return false
	}
	userID := strings.TrimSpace(h.session.GetString(ctx, auth.SessionUserIDKey))
	if userID == "" {
		return false
	}
	if h.service == nil || h.service.db == nil {
		return true
	}
	var found bool
	err := h.service.db.ReadTX(ctx, func(tx *sqlite.Conn) error {
		rows, err := zz.OnceGetUserById(tx, userID)
		if err != nil {
			return err
		}
		found = len(rows) > 0
		return nil
	})
	if err != nil {
		h.log.DebugContext(ctx, "revalidate board stream account", slog.String("user_id", userID), slog.Any("error", err))
		return false
	}
	return found
}

type streamDeadline struct {
	mu            sync.Mutex
	w             http.ResponseWriter
	cancelled     bool
	frameDeadline time.Time
	now           func() time.Time
}

func (d *streamDeadline) nowTime() time.Time {
	if d.now != nil {
		return d.now()
	}
	return time.Now()
}

func (d *streamDeadline) setFrame(timeout time.Duration) {
	if d == nil || d.w == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.cancelled {
		deadline := d.nowTime().Add(timeout)
		d.frameDeadline = deadline
		_ = http.NewResponseController(d.w).SetWriteDeadline(deadline)
	}
}

func (d *streamDeadline) clearFrame() {
	if d == nil || d.w == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.cancelled {
		d.frameDeadline = time.Time{}
		_ = http.NewResponseController(d.w).SetWriteDeadline(time.Time{})
	}
}

func (d *streamDeadline) setCancel(grace time.Duration) {
	if d == nil || d.w == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.cancelled {
		d.cancelled = true
		cancelAt := d.nowTime().Add(max(0, grace))
		if !d.frameDeadline.IsZero() && d.frameDeadline.Before(cancelAt) {
			return
		}
		_ = http.NewResponseController(d.w).SetWriteDeadline(cancelAt)
	}
}

func mergeStreamContext(sd *streamDeadline, reqCtx context.Context, writeGrace time.Duration, cancelOn ...context.Context) (context.Context, context.CancelFunc) {
	var stops []func() bool
	var dones []chan struct{}
	var ctx context.Context
	var cancel context.CancelFunc
	for _, parent := range cancelOn {
		if parent == nil {
			continue
		}
		if ctx == nil {
			ctx, cancel = context.WithCancel(reqCtx)
		}
		done := make(chan struct{})
		stop := context.AfterFunc(parent, func() {
			defer close(done)
			cancel()
			sd.setCancel(writeGrace)
		})
		stops = append(stops, stop)
		dones = append(dones, done)
	}
	if ctx == nil {
		return reqCtx, func() {}
	}
	var cleanupOnce sync.Once
	return ctx, func() {
		cleanupOnce.Do(func() {
			for i, stop := range stops {
				if !stop() {
					<-dones[i]
				}
			}
			cancel()
		})
	}
}

func (h *Handlers) mutateItem(
	w http.ResponseWriter,
	r *http.Request,
	fn func(ctx context.Context, id, actor string, expectedEpoch *uint64) (bool, uint64, error),
) {
	ctx := r.Context()
	isDatastar := isDatastarRequest(r)
	id, err := itemIDParam(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	sigs, err := h.readCommandInput(w, r, isDatastar)
	if err != nil {
		respondPayloadReadError(w, err)
		return
	}
	if isDatastar && !datastarstream.Acceptable(r) {
		datastarstream.VaryAcceptEncoding(w.Header())
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}
	if isDatastar && !responseWriterSupportsFlush(w) {
		// The delete ack is delivered over SSE after dispatch: without
		// flush support up the writer chain it could commit with no
		// acknowledgment (empty 200). Reject before changing the board.
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	actor, _ := h.resolveActor(r, sigs.Actor, "")
	expectedEpoch, parseErr := parseOptionalEpoch(sigs.Epoch)
	if parseErr != nil {
		http.Error(w, "invalid epoch value", http.StatusBadRequest)
		return
	}

	synced, epoch, err := fn(ctx, id, actor, expectedEpoch)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidItemID):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, ErrStaleEpoch):
			h.respondStaleEpochError(w, r, isDatastar, "", id, expectedEpoch)
			return
		case errors.Is(err, ErrItemNotFound):
			if isDatastar {
				h.respondStaleItemError(w, r, "", id, expectedEpoch)
				return
			}
			http.Error(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, ErrProjectorUnavailable):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case errors.Is(err, context.DeadlineExceeded):
			h.log.WarnContext(ctx, "item mutation timed out", slog.String("id", id), slog.Any("error", err))
			http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
		default:
			h.log.ErrorContext(ctx, "item mutation failed", slog.String("id", id), slog.Any("error", err))
			http.Error(w, "command failed", http.StatusInternalServerError)
		}
		return
	}

	if isDatastar {
		sse := h.newOneShotSSE(w, r)
		if sse == nil {
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		defer h.closeSSE(ctx, sse)
		patch := map[string]any{
			"_deleteAcked": map[string]string{id: strconv.FormatUint(epoch, 10)},
		}
		if rebuilding, _ := h.service.rebuildState(); !synced || rebuilding {
			patch["_boardNotice"] = "Delete saved; board update may appear shortly."
		}
		_ = sse.MarshalAndPatchSignals(patch)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); !synced || rebuilding {
		respondFormPending(w, "Delete saved, but the board is still updating.")
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func respondFormPending(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusAccepted)
	_, _ = fmt.Fprintf(w, `<!doctype html><html lang="en"><body><p>%s</p><p><a href="/">Open the board</a></p></body></html>`, msg)
}

func (h *Handlers) respondStaleEpochError(w http.ResponseWriter, r *http.Request, isDatastar bool, settledRenameID, staleDeleteID string, expectedEpoch *uint64) {
	if !isDatastar {
		// 409 stays the document; a reload of that response would resend the
		// old epoch. Link a GET of the current board, as respondFormPending does.
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprintf(w, `<!doctype html><html lang="en"><body><p>%s</p><p><a href="/">Open the board</a></p></body></html>`, staleEpochMessage)
		return
	}
	sse := h.newOneShotSSE(w, r)
	if sse == nil {
		http.Error(w, staleEpochMessage, http.StatusConflict)
		return
	}
	defer h.closeSSE(r.Context(), sse)
	patch := map[string]any{
		"_boardError": staleEpochMessage,
	}
	if staleDeleteID != "" {
		if expectedEpoch != nil {
			patch["_deleteStale"] = map[string]string{staleDeleteID: strconv.FormatUint(*expectedEpoch, 10)}
		} else {
			patch["_deleteStale"] = map[string]bool{staleDeleteID: true}
		}
	}
	if settledRenameID != "" {
		epochStr := ""
		if expectedEpoch != nil {
			epochStr = strconv.FormatUint(*expectedEpoch, 10)
		}
		patch["_renameAcked"] = map[string]bool{settledRenameID: true}
		patch["_renameErrors"] = map[string]any{
			settledRenameID: map[string]string{
				"message": staleEpochMessage,
				"epoch":   epochStr,
			},
		}
	}
	_ = sse.MarshalAndPatchSignals(patch)
}

func (h *Handlers) respondStaleItemError(w http.ResponseWriter, r *http.Request, settledRenameID, staleDeleteID string, expectedEpoch *uint64) {
	sse := h.newOneShotSSE(w, r)
	if sse == nil {
		return
	}
	defer h.closeSSE(r.Context(), sse)
	// Stale patches carry only the board error (plus the settled rename
	// ID for rename-originated ones): clearing editor/rename-error state
	// or patching actor here would clobber newer client state belonging
	// to a different row or later edits. The client clears its editor
	// conditionally when the settled ID matches the active editor.
	patch := map[string]any{
		"_boardError": "That item was already deleted or no longer exists.",
	}
	if staleDeleteID != "" {
		if expectedEpoch != nil {
			patch["_deleteStale"] = map[string]string{staleDeleteID: strconv.FormatUint(*expectedEpoch, 10)}
		} else {
			patch["_deleteStale"] = map[string]bool{staleDeleteID: true}
		}
	}
	if settledRenameID != "" {
		epochStr := ""
		if expectedEpoch != nil {
			epochStr = strconv.FormatUint(*expectedEpoch, 10)
		}
		patch["_renameAcked"] = map[string]bool{settledRenameID: true}
		// Settlement alone must not look like a successful save: the
		// per-item error keeps the editor and its draft open for
		// correction (the client only closes/discards on an ack
		// without an error), while settlement still releases the lock.
		patch["_renameErrors"] = map[string]any{
			settledRenameID: map[string]string{
				"message": "That item was already deleted or no longer exists.",
				"epoch":   epochStr,
			},
		}
	}
	_ = sse.MarshalAndPatchSignals(patch)
}

func (h *Handlers) respondCreateStaleEpoch(w http.ResponseWriter, r *http.Request, isDatastar bool, expectedEpoch *uint64) {
	if !isDatastar {
		h.respondStaleEpochError(w, r, false, "", "", nil)
		return
	}
	sse := h.newOneShotSSE(w, r)
	if sse == nil {
		http.Error(w, staleEpochMessage, http.StatusConflict)
		return
	}
	defer h.closeSSE(r.Context(), sse)
	epochStr := ""
	if expectedEpoch != nil {
		epochStr = strconv.FormatUint(*expectedEpoch, 10)
	}
	_ = sse.MarshalAndPatchSignals(map[string]any{
		"_boardError":     staleEpochMessage,
		"_error":          staleCreateEpochMessage,
		"_submitConflict": true,
		"_submitStale":    epochStr,
	})
}

// respondCreateConflict preserves the native Append draft and offers an
// explicit action to start a new submission without silently rotating its ID.
func (h *Handlers) respondCreateConflict(w http.ResponseWriter, r *http.Request, isDatastar bool, actor, submittedActor, title, clientID string, decisionEpoch uint64) {
	if isDatastar {
		if decisionEpoch != h.service.StreamEpoch() {
			h.respondCreateStaleEpoch(w, r, true, &decisionEpoch)
			return
		}
		http.Error(w, ErrItemAlreadyExists.Error(), http.StatusConflict)
		return
	}
	const msg = "This submission ID is already in use. Start a new submission to append this edited draft as a separate item."
	rebuildGenBefore := h.service.rebuildGeneration()
	epochBefore := h.service.streamEpoch.Load()
	if decisionEpoch != epochBefore {
		h.respondStaleEpochError(w, r, false, "", "", nil)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding {
		http.Error(w, msg, http.StatusConflict)
		return
	}
	rev := h.service.Broadcaster().Revision()
	authEnabled := h.authEnabled.Load()
	access := h.accessForContextWithAuth(r.Context(), authEnabled)
	if access == boardAccessGuest {
		http.Error(w, msg, http.StatusConflict)
		return
	}
	rendered, err := h.renderBoardForRevision(r.Context(), rev, access)
	if err != nil {
		http.Error(w, msg, http.StatusConflict)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding || h.service.rebuildGeneration() != rebuildGenBefore {
		http.Error(w, msg, http.StatusConflict)
		return
	}
	if h.service.streamEpoch.Load() != epochBefore || rendered.Epoch != decisionEpoch {
		h.respondStaleEpochError(w, r, false, "", "", nil)
		return
	}
	displayActor := actor
	if authEnabled {
		displayActor = h.actorForDisplay(r, authEnabled)
	}
	preservedID := clientID
	h.renderIndex(w, r, indexRenderOpts{
		rendered:       &rendered,
		hasStreamEpoch: true,
		streamEpoch:    decisionEpoch,
		actor:          displayActor,
		hasSavedActor:  h.savedActor(r) != "",
		formTitle:      strings.ToValidUTF8(title, "\uFFFD"),
		formActor:      &submittedActor,
		titleError:     msg,
		formClientID:   &preservedID,
		formConflict:   true,
		status:         http.StatusConflict,
		hasAuthSnap:    true,
		authEnabled:    authEnabled,
		access:         access,
	})
}

func (h *Handlers) respondValidationError(
	w http.ResponseWriter,
	r *http.Request,
	isDatastar bool,
	actor, submittedActor, title, clientID string,
	decisionEpoch uint64,
	msg string,
) {
	if isDatastar {
		if decisionEpoch != h.service.StreamEpoch() {
			h.respondCreateStaleEpoch(w, r, true, &decisionEpoch)
			return
		}
		sse := h.newOneShotSSE(w, r)
		if sse == nil {
			return
		}
		defer h.closeSSE(r.Context(), sse)
		_ = sse.MarshalAndPatchSignals(map[string]any{
			"_error": msg,
		})
		return
	}

	rebuildGenBefore := h.service.rebuildGeneration()
	epochBefore := h.service.streamEpoch.Load()
	if decisionEpoch != epochBefore {
		h.respondStaleEpochError(w, r, false, "", "", nil)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	rev := h.service.Broadcaster().Revision()
	authEnabled := h.authEnabled.Load()
	access := h.accessForContextWithAuth(r.Context(), authEnabled)
	if access == boardAccessGuest {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	rendered, err := h.renderBoardForRevision(r.Context(), rev, access)
	if err != nil {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding ||
		h.service.rebuildGeneration() != rebuildGenBefore ||
		h.service.streamEpoch.Load() != epochBefore ||
		rendered.Epoch != decisionEpoch {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	displayActor := actor
	if authEnabled {
		displayActor = h.actorForDisplay(r, authEnabled)
	}
	h.renderIndex(w, r, indexRenderOpts{
		rendered:       &rendered,
		hasStreamEpoch: true,
		streamEpoch:    decisionEpoch,
		actor:          displayActor,
		hasSavedActor:  h.savedActor(r) != "",
		formTitle:      strings.ToValidUTF8(title, "\uFFFD"),
		formActor:      &submittedActor,
		formClientID:   &clientID,
		titleError:     msg,
		status:         http.StatusUnprocessableEntity,
		hasAuthSnap:    true,
		authEnabled:    authEnabled,
		access:         access,
	})
}

func (h *Handlers) respondRenameValidationError(
	w http.ResponseWriter,
	r *http.Request,
	isDatastar bool,
	itemID, actor, title, baseTitle, msg string,
	decisionEpoch uint64,
	stale bool,
) {
	if isDatastar {
		sse := h.newOneShotSSE(w, r)
		if sse == nil {
			return
		}
		defer h.closeSSE(r.Context(), sse)
		errEntry := map[string]any{
			"message": msg,
			"epoch":   strconv.FormatUint(decisionEpoch, 10),
		}
		if stale {
			errEntry["stale"] = true
		}
		_ = sse.MarshalAndPatchSignals(map[string]any{
			// Errors are keyed by item: this patch neither switches the
			// active editor nor disturbs another item's stored error.
			"_renameErrors": map[string]any{
				itemID: errEntry,
			},
			"_renameAcked": map[string]string{itemID: strconv.FormatUint(decisionEpoch, 10)},
		})
		return
	}

	rebuildGenBefore := h.service.rebuildGeneration()
	epochBefore := h.service.streamEpoch.Load()
	srcBefore := uint64(h.service.streamIdentityNS.Load())
	if decisionEpoch != epochBefore {
		h.respondStaleEpochError(w, r, false, itemID, "", &decisionEpoch)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	authEnabled := h.authEnabled.Load()
	access := h.accessForContextWithAuth(r.Context(), authEnabled)
	if access == boardAccessGuest {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	snapFn := h.service.Snapshot
	if h.validationSnapshotFn != nil {
		snapFn = h.validationSnapshotFn
	}
	snap, err := snapFn(r.Context())
	if err != nil {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	if rebuilding, _ := h.service.rebuildState(); rebuilding ||
		h.service.rebuildGeneration() != rebuildGenBefore ||
		h.service.streamEpoch.Load() != epochBefore ||
		uint64(h.service.streamIdentityNS.Load()) != srcBefore {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	if !slices.ContainsFunc(snap.Items, func(it *zz.ItemModel) bool { return it.Id == itemID }) {
		http.Error(w, msg, http.StatusUnprocessableEntity)
		return
	}
	displayActor := actor
	if authEnabled {
		displayActor = h.actorForDisplay(r, authEnabled)
	}
	h.renderIndex(w, r, indexRenderOpts{
		snap:            snap,
		hasStreamEpoch:  true,
		streamEpoch:     epochBefore,
		hasBoardGen:     true,
		boardGen:        rebuildGenBefore,
		hasBoardSrc:     true,
		boardSrc:        srcBefore,
		actor:           displayActor,
		hasSavedActor:   h.savedActor(r) != "",
		renameItemID:    itemID,
		renameTitle:     strings.ToValidUTF8(title, "\uFFFD"),
		renameBaseTitle: strings.ToValidUTF8(baseTitle, "\uFFFD"),
		renameError:     msg,
		renameStale:     stale,
		status:          http.StatusUnprocessableEntity,
		hasAuthSnap:     true,
		authEnabled:     authEnabled,
		access:          access,
	})
}

type indexRenderOpts struct {
	snap            Snapshot
	hasSnapshot     bool
	rendered        *renderedBoard
	actor           string
	hasSavedActor   bool
	formTitle       string
	formActor       *string
	titleError      string
	formClientID    *string
	formConflict    bool
	replayFailed    bool
	renameItemID    string
	renameTitle     string
	renameBaseTitle string
	renameError     string
	renameStale     bool
	status          int
	hasAuthSnap     bool
	authEnabled     bool
	access          boardAccess
	hasStreamEpoch  bool
	streamEpoch     uint64
	hasBoardGen     bool
	boardGen        uint64
	hasBoardSrc     bool
	boardSrc        uint64
}

func (h *Handlers) accessForContextWithAuth(ctx context.Context, authEnabled bool) boardAccess {
	if !authEnabled {
		return boardAccessAdmin
	}
	u := auth.UserFromContext(ctx)
	switch {
	case CanReplay(u):
		return boardAccessAdmin
	case CanMutate(u):
		return boardAccessMember
	default:
		return boardAccessGuest
	}
}

func (h *Handlers) buildIndexProps(ctx context.Context, opts indexRenderOpts) (pages.IndexProps, error) {
	authEnabled := h.authEnabled.Load()
	access := h.accessForContextWithAuth(ctx, authEnabled)
	if opts.hasAuthSnap {
		authEnabled = opts.authEnabled
		access = opts.access
	}
	view := toBoardView(opts.snap, access)
	if opts.replayFailed {
		view.ReplayFailed = true
	}
	if opts.hasStreamEpoch {
		view.StreamEpoch = opts.streamEpoch
	} else if opts.rendered != nil {
		view.StreamEpoch = opts.rendered.Epoch
	} else {
		view.StreamEpoch = h.service.streamEpoch.Load()
	}
	view.RenameItemID = opts.renameItemID
	view.RenameTitle = opts.renameTitle
	view.RenameBaseTitle = opts.renameBaseTitle
	view.RenameError = opts.renameError
	view.RenameStale = opts.renameStale

	var boardHTML, boardDigest string
	boardSeq := view.CheckpointSeq
	boardGen := h.service.rebuildGeneration()
	if opts.hasBoardGen {
		boardGen = opts.boardGen
	}
	boardSrc := uint64(h.service.streamIdentityNS.Load())
	if opts.hasBoardSrc {
		boardSrc = opts.boardSrc
	}
	switch {
	case opts.renameItemID != "":
		// Inline rename errors/drafts are per-request; bypass the shared clean board digest.
	case opts.replayFailed:
		if opts.hasSnapshot {
			view.ReplayFailed = true
			rendered, err := renderBoardRegion(ctx, view, boardGen, boardSrc)
			if err != nil {
				return pages.IndexProps{}, fmt.Errorf("render recovery board: %w", err)
			}
			boardHTML = rendered.HTML
			boardDigest = rendered.Digest
			boardSeq = rendered.Seq
			boardGen = rendered.Gen
			boardSrc = rendered.Src
		}
	case opts.rendered != nil:
		boardHTML = opts.rendered.HTML
		boardDigest = opts.rendered.Digest
		boardSeq = opts.rendered.Seq
		boardGen = opts.rendered.Gen
		boardSrc = opts.rendered.Src
	default:
		if rendered, err := renderBoardRegion(ctx, view, boardGen, boardSrc); err == nil {
			boardHTML = rendered.HTML
			boardDigest = rendered.Digest
			boardSeq = rendered.Seq
		}
	}

	formClientID := ""
	formClientIDPreserved := false
	formReplacementID := ""
	if access >= boardAccessMember {
		formClientID = uuid.New().String()
		formReplacementID = uuid.New().String()
	}
	if opts.formClientID != nil && *opts.formClientID != "" {
		formClientID = *opts.formClientID
		formClientIDPreserved = true
	}

	return pages.IndexProps{
		Meta: common.PageMeta{
			Title:       "Board",
			Theme:       common.ThemeFromSession(ctx, h.session),
			BootID:      h.bootID,
			IsDev:       h.isDev,
			AuthEnabled: authEnabled,
			User:        navUserFromContext(ctx),
		},
		Board:                 view,
		BoardHTML:             boardHTML,
		BoardDigest:           boardDigest,
		BoardSeq:              boardSeq,
		BoardGen:              boardGen,
		BoardSrc:              boardSrc,
		AuthEnabled:           authEnabled,
		CanMutate:             access >= boardAccessMember,
		Actor:                 opts.actor,
		HasSavedActor:         opts.hasSavedActor,
		FormTitle:             opts.formTitle,
		FormActor:             opts.formActor,
		FormClientID:          formClientID,
		FormClientIDPreserved: formClientIDPreserved,
		FormReplacementID:     formReplacementID,
		TitleError:            opts.titleError,
		FormConflict:          opts.formConflict,
	}, nil
}

// respondIndexDeadline writes 504 when the server-side render deadline has
// expired and the response is still uncommitted. A client disconnect stays
// silent. It reports whether the request context has already ended.
func respondIndexDeadline(w http.ResponseWriter, ctx context.Context) bool {
	if ctx.Err() == nil {
		return false
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		http.Error(w, http.StatusText(http.StatusGatewayTimeout), http.StatusGatewayTimeout)
	}
	return true
}

func (h *Handlers) renderIndex(w http.ResponseWriter, r *http.Request, opts indexRenderOpts) {
	ctx := r.Context()
	props, err := h.buildIndexProps(ctx, opts)
	if err != nil {
		if respondIndexDeadline(w, ctx) {
			h.log.DebugContext(ctx, "render recovery index cancelled", slog.Any("error", err))
			return
		}
		h.log.ErrorContext(ctx, "render recovery index", slog.Any("error", err))
		http.Error(w, "failed to render board", http.StatusInternalServerError)
		return
	}

	buf := httpencode.AcquireBuffer()
	defer httpencode.ReleaseBuffer(buf)
	if err := pages.Index(props).Render(ctx, buf); err != nil {
		if respondIndexDeadline(w, ctx) {
			h.log.DebugContext(ctx, "render index page cancelled", slog.Any("error", err))
			return
		}
		h.log.ErrorContext(ctx, "render index page", slog.Any("error", err))
		http.Error(w, "failed to render board", http.StatusInternalServerError)
		return
	}
	if respondIndexDeadline(w, ctx) {
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// Signed-in index responses carry account-specific navigation and actor
	// state: never store them in a browser or shared cache, and do not rely
	// on mount-level middleware being installed. The guest path separately
	// uses private, no-cache with ETag revalidation.
	w.Header().Set("Cache-Control", "private, no-store")
	// Negotiate only among encodings this handler can actually serve:
	// without live encoders that is identity alone (406 unless the client
	// accepts it), never a silent identity body under a negotiated label.
	order := httpencode.LiveOrder
	if h.liveEncoders == nil {
		order = []string{"identity"}
	}
	httpencode.VaryAcceptEncoding(w.Header())
	coding, ok := httpencode.Negotiate(r.Header.Values("Accept-Encoding"), order)
	if !ok {
		http.Error(w, http.StatusText(http.StatusNotAcceptable), http.StatusNotAcceptable)
		return
	}
	if coding != "identity" {
		encoded, err := h.liveEncoders.EncodeHTML(ctx, coding, buf.Bytes(), []byte("</h1>"), 32<<10)
		if err == nil {
			if respondIndexDeadline(w, ctx) {
				return
			}
			if writeErr := httpencode.WriteEncoded(w, r, opts.status, coding, encoded); writeErr != nil {
				h.log.DebugContext(ctx, "write encoded index page", slog.Any("error", writeErr))
			}
			return
		}
		if ctx.Err() != nil {
			// Cancelled mid-encode (e.g. waiting on the encoder pool):
			// do not fall back to an identity body the client may not
			// have accepted. Disconnects stay silent; a server-side
			// deadline still gets an explicit timeout status while the
			// response is uncommitted.
			h.log.DebugContext(ctx, "encode index page cancelled", slog.Any("error", err))
			respondIndexDeadline(w, ctx)
			return
		}
		h.log.DebugContext(ctx, "encode index page failed; falling back to identity", slog.Any("error", err))
	}

	if respondIndexDeadline(w, ctx) {
		return
	}
	if err := httpencode.WriteEncoded(w, r, opts.status, "identity", buf.Bytes()); err != nil {
		h.log.DebugContext(ctx, "write index page", slog.Any("error", err))
	}
}

func (h *Handlers) readCommandInput(w http.ResponseWriter, r *http.Request, isDatastar bool) (commandSignals, error) {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	var sigs commandSignals
	var mediaType string
	if ct := strings.TrimSpace(r.Header.Get("Content-Type")); ct != "" {
		var err error
		mediaType, _, err = mime.ParseMediaType(ct)
		if err != nil {
			return sigs, errUnsupportedCommandBody
		}
	}
	if isDatastar && strings.EqualFold(mediaType, "application/json") {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return sigs, err
		}
		if strings.TrimSpace(string(raw)) == "null" {
			// A JSON null is not a signals object: reject it instead of
			// dispatching with zero values (e.g. a legacy toggle flip).
			// An empty object remains valid for the legacy flip.
			return sigs, errUnsupportedCommandBody
		}
		if err := validateJSONCommandFields(raw); err != nil {
			return sigs, err
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		if err := datastar.ReadSignals(r, &sigs); err != nil {
			return sigs, err
		}
		return sigs, nil
	}
	// Buffer the (already length-capped) body so nonempty bodies without
	// a media type can be rejected instead of falling through to ParseForm
	// as an empty form. Multipart is rejected outright: ParseForm does not
	// decode it, and no board form sends multipart.
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return sigs, err
	}
	if len(raw) > 0 && mediaType == "" {
		return sigs, errUnsupportedCommandBody
	}
	if mediaType != "" && mediaType != "application/x-www-form-urlencoded" {
		return sigs, errUnsupportedCommandBody
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if err := r.ParseForm(); err != nil {
		return sigs, err
	}
	if len(r.PostForm["completed"]) > 1 || len(r.PostForm["epoch"]) > 1 || len(r.PostForm["clientId"]) > 1 || len(r.PostForm["newSubmission"]) > 1 {
		return sigs, errUnsupportedCommandBody
	}
	sigs.Title = r.PostFormValue("title")
	sigs.Actor = r.PostFormValue("actor")
	sigs.Completed = r.PostFormValue("completed")
	sigs.ClientID = r.PostFormValue("clientId")
	sigs.NewSubmission = r.PostFormValue("newSubmission")
	sigs.BaseTitle = r.PostFormValue("baseTitle")
	if vals, ok := r.PostForm["epoch"]; ok {
		sigs.Epoch = epochSignal{set: true, val: vals[0]}
	}
	return sigs, nil
}

func (h *Handlers) savedActor(r *http.Request) string {
	if c, err := r.Cookie(actorCookieName); err == nil && c.Value != "" {
		if decoded, err := url.QueryUnescape(c.Value); err == nil && strings.TrimSpace(decoded) != "" {
			return NormalizeActor(decoded)
		}
	}
	if h.session != nil {
		if existing := h.session.GetString(r.Context(), sessionActorKey); existing != "" {
			return existing
		}
	}
	return ""
}

func (h *Handlers) actorForDisplay(r *http.Request, authEnabled bool) string {
	if authEnabled {
		if user := auth.UserFromContext(r.Context()); user != nil {
			return NormalizeActor(user.DisplayName)
		}
		return "anonymous"
	}
	if existing := h.savedActor(r); existing != "" {
		return existing
	}
	return "anonymous"
}

type authModeCtxKey struct{}

func withAdmittedAuthMode(ctx context.Context, authEnabled bool) context.Context {
	return context.WithValue(ctx, authModeCtxKey{}, authEnabled)
}

func (h *Handlers) admittedAuthEnabled(ctx context.Context) bool {
	if v, ok := ctx.Value(authModeCtxKey{}).(bool); ok {
		return v
	}
	return h.authEnabled.Load()
}

// resolveActor resolves the event actor name and reports whether the
// anonymous preference cookie should be updated if the command is accepted.
func (h *Handlers) resolveActor(r *http.Request, requested, clientID string) (string, bool) {
	if h.admittedAuthEnabled(r.Context()) {
		if user := auth.UserFromContext(r.Context()); user != nil {
			return NormalizeActor(user.DisplayName), false
		}
		return "anonymous", false
	}

	trimmed := strings.TrimSpace(requested)
	existing := h.savedActor(r)
	switch {
	case trimmed != "":
		actor := NormalizeActor(trimmed)
		return actor, actor != existing
	case existing != "":
		return existing, false
	case clientID != "" && IsValidItemID(clientID):
		return "dev-" + clientID[:min(6, len(clientID))], true
	default:
		return "dev-" + uuid.New().String()[:6], true
	}
}

func (h *Handlers) saveActorCookie(w http.ResponseWriter, r *http.Request, actor string) {
	http.SetCookie(w, &http.Cookie{
		Name:     actorCookieName,
		Value:    url.QueryEscape(actor),
		Path:     "/",
		MaxAge:   86400 * 30,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   r.TLS != nil,
	})
}

func validateJSONCommandFields(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil
	}
	completedCount := 0
	epochCount := 0
	clientIDCount := 0
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil
		}
		if strings.EqualFold(key, "completed") {
			completedCount++
			if completedCount > 1 || bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
				return errUnsupportedCommandBody
			}
		}
		if strings.EqualFold(key, "epoch") {
			epochCount++
			if epochCount > 1 || bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
				return errUnsupportedCommandBody
			}
		}
		if strings.EqualFold(key, "clientId") {
			clientIDCount++
			if clientIDCount > 1 {
				return errUnsupportedCommandBody
			}
		}
	}
	return nil
}

func isDatastarRequest(r *http.Request) bool {
	return r.Header.Get("Datastar-Request") == "true"
}

func (h *Handlers) newOneShotSSE(w http.ResponseWriter, r *http.Request) *datastarstream.Stream {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(defaultSSEWriteTimeout))
	return h.newSSE(w, r)
}

// responseWriterSupportsFlush reports whether flushing is available
// anywhere up the writer chain, following Unwrap, without flushing.
func responseWriterSupportsFlush(w http.ResponseWriter) bool {
	for w != nil {
		if _, ok := w.(http.Flusher); ok {
			return true
		}
		if _, ok := w.(interface{ FlushError() error }); ok {
			return true
		}
		uw, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return false
		}
		w = uw.Unwrap()
	}
	return false
}

func (h *Handlers) newSSE(w http.ResponseWriter, r *http.Request) *datastarstream.Stream {
	sse, err := datastarstream.NewSSE(w, r)
	if err != nil {
		h.log.DebugContext(r.Context(), "initialize Datastar SSE", slog.Any("error", err))
		return nil
	}
	return sse
}

func (h *Handlers) closeSSE(ctx context.Context, sse *datastarstream.Stream) {
	if err := sse.Close(); err != nil {
		h.log.DebugContext(ctx, "close Datastar SSE", slog.Any("error", err))
	}
}

func navUserFromContext(ctx context.Context) *common.NavUser {
	if user := auth.UserFromContext(ctx); user != nil {
		return user.NavUser()
	}
	return nil
}

func toBoardView(snap Snapshot, access boardAccess) pages.BoardView {
	return pages.BoardView{
		Items:         snap.Items,
		Events:        snap.Events,
		CheckpointSeq: snap.CheckpointSeq,
		ActiveCount:   snap.ActiveCount(),
		CanMutate:     access >= boardAccessMember,
		CanReplay:     access >= boardAccessAdmin,
	}
}

func respondPayloadReadError(w http.ResponseWriter, err error) {
	if errors.Is(err, errUnsupportedCommandBody) {
		http.Error(w, http.StatusText(http.StatusUnsupportedMediaType), http.StatusUnsupportedMediaType)
		return
	}
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "invalid request payload", http.StatusBadRequest)
}

func compressionSavingsRatio(raw, wire uint64) float64 {
	if raw == 0 || wire > raw {
		return 0
	}
	return float64(raw-wire) / float64(raw)
}
