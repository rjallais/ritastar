package middleware

import (
	"cmp"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultStreamRetryAfter = 5 * time.Second
	bucketSweepEvery        = 5 * time.Minute
)

// RequestClass groups routes into independent rate/concurrency protection buckets
// so bursts on one class (such as page reloads) never starve another (such as writes or live SSE).
type RequestClass int

const (
	ClassExempt RequestClass = iota
	ClassPage
	ClassStream
	ClassWrite
	ClassAuth
	ClassAdmin
)

// String returns a human-readable identifier for c.
func (c RequestClass) String() string {
	switch c {
	case ClassExempt:
		return "exempt"
	case ClassPage:
		return "page"
	case ClassStream:
		return "stream"
	case ClassWrite:
		return "write"
	case ClassAuth:
		return "auth"
	case ClassAdmin:
		return "admin"
	default:
		return "unknown"
	}
}

// LimitPolicy configures concurrent SSE stream caps and per-IP token-bucket rate limits.
// Zero values disable the corresponding cap.
type LimitPolicy struct {
	StreamsPerIP     int
	StreamsTotal     int
	StreamRetryAfter time.Duration

	PageRate   float64
	PageBurst  float64
	WriteRate  float64
	WriteBurst float64
	AuthRate   float64
	AuthBurst  float64
	AdminRate  float64
	AdminBurst float64

	// TrustForwardedFor trusts the rightmost valid IP in X-Forwarded-For when running
	// behind a trusted reverse proxy. Keep false when exposed directly so spoofed
	// headers cannot bypass per-IP limits.
	TrustForwardedFor bool

	// Classify maps a request to its protection class. Defaults to ClassifyRoute.
	Classify func(*http.Request) RequestClass

	// Logger receives structured warnings when requests are rejected.
	Logger *slog.Logger
}

// DefaultLimitPolicy returns production-ready defaults that cap SSE fan-out exhaustion
// and replay floods without throttling normal multi-tab interactive usage.
func DefaultLimitPolicy() LimitPolicy {
	return LimitPolicy{
		StreamsPerIP:     16,
		StreamsTotal:     512,
		StreamRetryAfter: defaultStreamRetryAfter,
		PageRate:         10,
		PageBurst:        30,
		WriteRate:        30,
		WriteBurst:       60,
		AuthRate:         0.5,
		AuthBurst:        10,
		AdminRate:        0.5,
		AdminBurst:       3,
	}
}

// LimiterStats reports live SSE concurrency and rejection counters.
type LimiterStats struct {
	ActiveStreams   int    `json:"active_streams"`
	ActiveStreamIPs int    `json:"active_stream_ips"`
	RateLimited     uint64 `json:"rate_limited"`
	StreamsRejected uint64 `json:"streams_rejected"`
}

// Limiter enforces concurrent SSE stream caps and route-classified per-IP rate limits.
type Limiter struct {
	policy   LimitPolicy
	classify func(*http.Request) RequestClass
	log      *slog.Logger
	now      func() time.Duration

	live    liveStreams
	pages   *tokenBuckets
	writes  *tokenBuckets
	auth    *tokenBuckets
	admins  *tokenBuckets

	rateLimited     atomic.Uint64
	streamsRejected atomic.Uint64
}

// NewLimiter constructs a Limiter governed by policy.
func NewLimiter(policy LimitPolicy) *Limiter {
	classify := policy.Classify
	if classify == nil {
		classify = ClassifyRoute
	}
	if policy.StreamRetryAfter <= 0 {
		policy.StreamRetryAfter = defaultStreamRetryAfter
	}

	start := time.Now()
	return &Limiter{
		policy:   policy,
		classify: classify,
		log:      cmp.Or(policy.Logger, slog.Default()),
		now:      func() time.Duration { return time.Since(start) },
		pages:    newTokenBuckets(policy.PageRate, policy.PageBurst),
		writes:   newTokenBuckets(policy.WriteRate, policy.WriteBurst),
		auth:     newTokenBuckets(policy.AuthRate, policy.AuthBurst),
		admins:   newTokenBuckets(policy.AdminRate, policy.AdminBurst),
	}
}

// Stats returns a point-in-time snapshot of open SSE connections and rejections.
func (l *Limiter) Stats() LimiterStats {
	ips, total := l.live.snapshot()
	return LimiterStats{
		ActiveStreams:   total,
		ActiveStreamIPs: ips,
		RateLimited:     l.rateLimited.Load(),
		StreamsRejected: l.streamsRejected.Load(),
	}
}

// Middleware returns HTTP middleware enforcing l's stream concurrency and rate limits.
func (l *Limiter) Middleware() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			class := l.classify(r)
			if class == ClassExempt {
				next.ServeHTTP(w, r)
				return
			}

			ip := l.clientIP(r)
			if class == ClassStream {
				if !l.live.acquire(ip, l.policy.StreamsPerIP, l.policy.StreamsTotal) {
					l.streamsRejected.Add(1)
					retryAfter := retryAfterSeconds(l.policy.StreamRetryAfter)
					l.log.WarnContext(r.Context(), "sse stream limit exceeded",
						slog.String("ip", ip),
						slog.String("path", r.URL.Path),
						slog.String("retry_after", retryAfter),
					)
					writeTooManyRequests(w, retryAfter, "Too many concurrent event streams; please retry shortly.")
					return
				}
				defer l.live.release(ip)
				next.ServeHTTP(w, r)
				return
			}

			var bucket *tokenBuckets
			var msg string
			switch class {
			case ClassPage:
				bucket = l.pages
				msg = "Too many page requests; please retry shortly."
			case ClassWrite:
				bucket = l.writes
				msg = "Too many commands; please slow down and retry."
			case ClassAuth:
				bucket = l.auth
				msg = "Too many authentication attempts; please retry shortly."
			case ClassAdmin:
				bucket = l.admins
				msg = "Too many replay requests; please retry shortly."
			}

			if ok, wait := bucket.allow(ip, l.now()); !ok {
				l.rateLimited.Add(1)
				retryAfter := retryAfterSeconds(wait)
				l.log.WarnContext(r.Context(), "rate limit exceeded",
					slog.String("class", class.String()),
					slog.String("ip", ip),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.String("retry_after", retryAfter),
				)
				writeTooManyRequests(w, retryAfter, msg)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// ClassifyRoute assigns built-in ritastar HTTP routes to independent limit classes.
func ClassifyRoute(r *http.Request) RequestClass {
	p := r.URL.Path
	if len(p) > 1 {
		p = strings.TrimSuffix(p, "/")
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		switch p {
		case "/", "/login", "/register", "/debug/telemetry":
			return ClassPage
		case "/board/stream", "/hotreload":
			return ClassStream
		}
	case http.MethodPost:
		switch p {
		case "/login", "/register":
			return ClassAuth
		case "/board/replay":
			return ClassAdmin
		case "/board/items", "/preferences/theme", "/logout":
			return ClassWrite
		default:
			if isItemMutationPath(p) {
				return ClassWrite
			}
		}
	}
	return ClassExempt
}

func isItemMutationPath(p string) bool {
	rest, ok := strings.CutPrefix(p, "/board/items/")
	if !ok {
		return false
	}
	id, action, ok := strings.Cut(rest, "/")
	if !ok || id == "" {
		return false
	}
	switch action {
	case "toggle", "rename", "delete":
		return true
	default:
		return false
	}
}

func (l *Limiter) clientIP(r *http.Request) string {
	if l.policy.TrustForwardedFor {
		if forwarded := rightmostForwardedIP(r.Header.Values("X-Forwarded-For")); forwarded != "" {
			return normalizeRateLimitKey(forwarded)
		}
	}
	return normalizeRateLimitKey(hostOf(r.RemoteAddr))
}

func normalizeRateLimitKey(raw string) string {
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		return raw
	}
	addr = addr.Unmap()
	if addr.Is6() {
		return netip.PrefixFrom(addr, 64).Masked().String()
	}
	return addr.String()
}

func rightmostForwardedIP(values []string) string {
	for i := len(values) - 1; i >= 0; i-- {
		parts := strings.Split(values[i], ",")
		for j := len(parts) - 1; j >= 0; j-- {
			candidate := strings.TrimSpace(parts[j])
			if candidate == "" {
				continue
			}
			if addr, err := netip.ParseAddr(candidate); err == nil {
				return addr.String()
			}
		}
	}
	return ""
}

func hostOf(remoteAddr string) string {
	trimmed := strings.TrimSpace(remoteAddr)
	if trimmed == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		if addr, addrErr := netip.ParseAddr(host); addrErr == nil {
			return addr.String()
		}
		return host
	}
	if addr, err := netip.ParseAddr(strings.Trim(trimmed, "[]")); err == nil {
		return addr.String()
	}
	return trimmed
}

func retryAfterSeconds(d time.Duration) string {
	secs := int((d + time.Second - 1) / time.Second)
	return strconv.Itoa(max(1, secs))
}

func writeTooManyRequests(w http.ResponseWriter, retryAfter, msg string) {
	w.Header().Set("Retry-After", retryAfter)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(msg + "\n"))
}

type bucketState struct {
	tokens float64
	last   time.Duration
}

type tokenBuckets struct {
	mu        sync.Mutex
	rate      float64
	burst     float64
	lastSweep time.Duration
	at        map[string]*bucketState
}

func newTokenBuckets(rate, burst float64) *tokenBuckets {
	if rate <= 0 || burst < 1 {
		return nil
	}
	return &tokenBuckets{
		rate:  rate,
		burst: burst,
		at:    make(map[string]*bucketState),
	}
}

func (b *tokenBuckets) allow(key string, now time.Duration) (bool, time.Duration) {
	if b == nil {
		return true, 0
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if now-b.lastSweep >= bucketSweepEvery {
		b.sweepLocked(now)
	}

	st, ok := b.at[key]
	if !ok {
		b.at[key] = &bucketState{
			tokens: b.burst - 1,
			last:   now,
		}
		return true, 0
	}

	if elapsed := now - st.last; elapsed > 0 {
		st.tokens = min(b.burst, st.tokens+elapsed.Seconds()*b.rate)
		st.last = now
	}

	if st.tokens >= 1 {
		st.tokens--
		return true, 0
	}

	deficit := 1 - st.tokens
	wait := time.Duration((deficit / b.rate) * float64(time.Second))
	return false, max(time.Second, wait)
}

func (b *tokenBuckets) sweepLocked(now time.Duration) {
	b.lastSweep = now
	maps.DeleteFunc(b.at, func(_ string, st *bucketState) bool {
		elapsed := max(0, now-st.last)
		refilled := min(b.burst, st.tokens+elapsed.Seconds()*b.rate)
		return refilled >= b.burst
	})
}

type liveStreams struct {
	mu    sync.Mutex
	perIP map[string]int
	total int
}

func (l *liveStreams) acquire(ip string, perIPCap, totalCap int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if totalCap > 0 && l.total >= totalCap {
		return false
	}
	if perIPCap > 0 && l.perIP[ip] >= perIPCap {
		return false
	}
	if l.perIP == nil {
		l.perIP = make(map[string]int)
	}
	l.perIP[ip]++
	l.total++
	return true
}

func (l *liveStreams) release(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.total > 0 {
		l.total--
	}
	if n := l.perIP[ip]; n <= 1 {
		delete(l.perIP, ip)
	} else {
		l.perIP[ip] = n - 1
	}
}

func (l *liveStreams) snapshot() (uniqueIPs, total int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.perIP), l.total
}
