package middleware

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenBucketBurstRefillAndSweep(t *testing.T) {
	t.Parallel()

	b := newTokenBuckets(10, 5) // 10/s, burst 5
	var now time.Duration

	for i := range 5 {
		if ok, _ := b.allow("a", now); !ok {
			t.Fatalf("burst request %d refused", i+1)
		}
	}

	ok, wait := b.allow("a", now)
	if ok {
		t.Fatal("6th request inside burst=5 was allowed")
	}
	if wait != time.Second {
		t.Fatalf("wait = %v, want 1s floor", wait)
	}

	now += 100 * time.Millisecond // +1 token
	if ok, _ := b.allow("a", now); !ok {
		t.Fatal("refused after 100ms at 10/s")
	}
	if ok, _ := b.allow("a", now); ok {
		t.Fatal("allowed twice on 1 refilled token")
	}

	// Independent key is unaffected by "a".
	if ok, _ := b.allow("b", now); !ok {
		t.Fatal("independent key b was refused")
	}

	// Long idle refills up to burst and no higher.
	now += time.Hour
	for i := range 5 {
		if ok, _ := b.allow("a", now); !ok {
			t.Fatalf("post-idle request %d refused", i+1)
		}
	}
	if ok, _ := b.allow("a", now); ok {
		t.Fatal("post-idle refilled past burst")
	}

	// Idle-full keys are swept cleanly after bucketSweepEvery.
	for i := range 50 {
		b.allow("ephemeral-"+strconv.Itoa(i), now)
	}
	now += bucketSweepEvery + time.Second
	b.allow("fresh", now)
	if got := len(b.at); got != 1 {
		t.Fatalf("bucket keys after sweep = %d, want 1", got)
	}
}

func TestTokenBucketDisabledAndConcurrent(t *testing.T) {
	t.Parallel()

	// Disabled classes: rate <= 0 (at/below the boundary) and burst < 1
	// (at/below the boundary); the enabled side of both boundaries follows.
	for _, tc := range []struct{ rate, burst float64 }{{0, 10}, {-1, 10}, {10, 0}, {10, 0.5}} {
		if b := newTokenBuckets(tc.rate, tc.burst); b != nil {
			t.Fatalf("class=disabled: newTokenBuckets(%v, %v) != nil", tc.rate, tc.burst)
		}
	}
	if b := newTokenBuckets(1, 1); b == nil {
		t.Fatal("class=enabled-minimum: newTokenBuckets(1, 1) == nil, want enabled at burst=1")
	}
	var nilBucket *tokenBuckets
	if ok, _ := nilBucket.allow("a", 0); !ok {
		t.Fatal("nil bucket refused request")
	}

	b := newTokenBuckets(0.0001, 40)
	var wg sync.WaitGroup
	var allowed atomic.Int64
	for range 160 {
		wg.Go(func() {
			if ok, _ := b.allow("shared", 0); ok {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if got := allowed.Load(); got != 40 {
		t.Fatalf("concurrent allowed = %d, want exactly burst 40", got)
	}
}

func TestLiveStreamsPerIPAndTotal(t *testing.T) {
	t.Parallel()

	var ls liveStreams
	for i := range 3 {
		if !ls.acquire("1.1.1.1", 3, 5) {
			t.Fatalf("acquire %d for 1.1.1.1 refused under cap 3", i+1)
		}
	}
	if ls.acquire("1.1.1.1", 3, 5) {
		t.Fatal("4th stream for 1.1.1.1 acquired under per-IP cap 3")
	}
	if !ls.acquire("2.2.2.2", 3, 5) || !ls.acquire("2.2.2.2", 3, 5) {
		t.Fatal("second IP refused below total cap")
	}
	if ls.acquire("3.3.3.3", 3, 5) {
		t.Fatal("total cap 5 exceeded")
	}

	ls.release("1.1.1.1")
	if !ls.acquire("3.3.3.3", 3, 5) {
		t.Fatal("releasing slot did not free capacity for 3.3.3.3")
	}

	ls.release("1.1.1.1")
	ls.release("1.1.1.1")
	ls.release("2.2.2.2")
	ls.release("2.2.2.2")
	ls.release("3.3.3.3")
	if ips, total := ls.snapshot(); ips != 0 || total != 0 {
		t.Fatalf("snapshot after releasing all = (%d, %d), want (0, 0)", ips, total)
	}
}

func TestClientIPAndHostParsing(t *testing.T) {
	t.Parallel()

	strict := NewLimiter(DefaultLimitPolicy())
	req := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	req.RemoteAddr = "10.0.0.7:51234"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")
	if got := strict.clientIP(req); got != "10.0.0.7" {
		t.Fatalf("untrusted XFF clientIP = %q, want 10.0.0.7", got)
	}

	trustedPolicy := DefaultLimitPolicy()
	trustedPolicy.TrustForwardedFor = true
	trusted := NewLimiter(trustedPolicy)
	req.Header.Set("X-Forwarded-For", "9.9.9.9, 1.2.3.4")
	if got := trusted.clientIP(req); got != "1.2.3.4" {
		t.Fatalf("trusted XFF clientIP = %q, want rightmost 1.2.3.4", got)
	}
	req.Header.Set("X-Forwarded-For", "not-an-ip")
	if got := trusted.clientIP(req); got != "10.0.0.7" {
		t.Fatalf("malformed XFF clientIP = %q, want fallback 10.0.0.7", got)
	}

	// Rate-limit key normalisation classes: IPv6 keys collapse to their
	// /64 (so address rotation inside one subnet shares a bucket), and
	// IPv4-mapped IPv6 unmaps to the plain IPv4 key.
	req6 := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	req6.RemoteAddr = "[2001:db8:1:2:3:4:5:6]:1234"
	if got := strict.clientIP(req6); got != "2001:db8:1:2::/64" {
		t.Fatalf("IPv6 clientIP = %q, want masked 2001:db8:1:2::/64", got)
	}
	reqMapped := httptest.NewRequest(http.MethodPost, "/board/items", nil)
	reqMapped.RemoteAddr = "[::ffff:1.2.3.4]:1234"
	if got := strict.clientIP(reqMapped); got != "1.2.3.4" {
		t.Fatalf("IPv4-mapped clientIP = %q, want unmapped 1.2.3.4", got)
	}

	// hostOf lexical classes: host:port (IPv4, bracketed IPv6, zoned IPv6,
	// hostname), bare addresses (IPv4, IPv6, bracketed IPv6), padded input,
	// and the unparseable/empty fallthrough (returned trimmed, as-is).
	for _, tc := range []struct{ in, want string }{
		{"1.2.3.4:5678", "1.2.3.4"},
		{"[::1]:5678", "::1"},
		{"[fe80::1%eth0]:80", "fe80::1%eth0"},
		{"example.com:8080", "example.com"},
		{"1.2.3.4", "1.2.3.4"},
		{"::1", "::1"},
		{"[::1]", "::1"},
		{" 1.2.3.4:5678 ", "1.2.3.4"},
		{"not-an-addr", "not-an-addr"},
		{"", ""},
	} {
		if got := hostOf(tc.in); got != tc.want {
			t.Errorf("hostOf(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestClassifyRoute(t *testing.T) {
	t.Parallel()

	// Equivalence classes are the RequestClass outcomes, crossed with the
	// lexical classes that must not change them (HEAD≈GET, one trailing
	// slash) and the catch-all exempt class (unknown route, wrong method
	// for a known path, malformed item-mutation path). See docs/TEST_DESIGN.md.
	tests := []struct {
		method, path string
		want         RequestClass
	}{
		{http.MethodGet, "/", ClassPage},
		{http.MethodHead, "/", ClassPage},
		{http.MethodGet, "/login", ClassPage},
		{http.MethodGet, "/login/", ClassPage},
		{http.MethodHead, "/login", ClassPage},
		{http.MethodGet, "/register", ClassPage},
		{http.MethodGet, "/debug/telemetry", ClassPage},
		{http.MethodGet, "/board/stream", ClassStream},
		{http.MethodGet, "/hotreload", ClassStream},
		{http.MethodPost, "/login", ClassAuth},
		{http.MethodPost, "/login/", ClassAuth},
		{http.MethodPost, "/register", ClassAuth},
		{http.MethodPost, "/register/", ClassAuth},
		{http.MethodPost, "/logout", ClassWrite},
		{http.MethodPost, "/board/items", ClassWrite},
		{http.MethodPost, "/board/items/abc-123/toggle", ClassWrite},
		{http.MethodPost, "/board/items/abc-123/rename", ClassWrite},
		{http.MethodPost, "/board/items/abc-123/delete", ClassWrite},
		{http.MethodPost, "/preferences/theme", ClassWrite},
		{http.MethodPost, "/board/replay", ClassAdmin},
		{http.MethodGet, "/up", ClassExempt},
		{http.MethodGet, "/readyz", ClassExempt},
		{http.MethodHead, "/readyz", ClassExempt},
		{http.MethodGet, "/static/css/app.css", ClassExempt},
		{http.MethodPost, "/reload", ClassExempt},
		{http.MethodPost, "/board/items//toggle", ClassExempt},
		{http.MethodPost, "/board/items/abc/toggle/extra", ClassExempt},
		{http.MethodGet, "/board/items", ClassExempt},
		// Boundary/normalisation classes: method must match the route's
		// method set, and a single trailing slash is insignificant.
		{http.MethodPut, "/login", ClassExempt},
		{http.MethodDelete, "/board/items/abc/toggle", ClassExempt},
		{http.MethodGet, "/board/stream/", ClassStream},
		{http.MethodPost, "/board/items/", ClassWrite},
		{http.MethodPost, "/board/items/abc/toggle/", ClassWrite},
	}
	for _, tc := range tests {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if got := ClassifyRoute(req); got != tc.want {
			t.Errorf("ClassifyRoute(%s %s) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}
}

func TestLimiterMiddlewareIsolationAndRetryAfter(t *testing.T) {
	t.Parallel()

	policy := LimitPolicy{
		StreamsPerIP:     2,
		StreamsTotal:     3,
		StreamRetryAfter: 5 * time.Second,
		PageRate:         10,
		PageBurst:        2,
		WriteRate:        30,
		WriteBurst:       3,
		AuthRate:         0.5,
		AuthBurst:        2,
		AdminRate:        0.5,
		AdminBurst:       1,
		Logger:           slogDiscardLogger(),
	}
	l := NewLimiter(policy)
	var now time.Duration
	l.now = func() time.Duration { return now }

	h := l.Middleware()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	doReq := func(method, path, ip string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		r.RemoteAddr = ip + ":40000"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	// Admin burst=1: second /board/replay is refused with Retry-After >= 1, without blocking writes/pages/streams/auth.
	if w := doReq(http.MethodPost, "/board/replay", "1.1.1.1"); w.Code != http.StatusNoContent {
		t.Fatalf("first replay status = %d, want 204", w.Code)
	}
	refusedAdmin := doReq(http.MethodPost, "/board/replay", "1.1.1.1")
	if refusedAdmin.Code != http.StatusTooManyRequests {
		t.Fatalf("second replay status = %d, want 429", refusedAdmin.Code)
	}
	if ra := refusedAdmin.Header().Get("Retry-After"); ra == "" || ra == "0" {
		t.Fatalf("admin Retry-After = %q, want >= 1s", ra)
	}

	// Auth burst=2: 3rd attempt returns 429 + Retry-After, without starving writes/pages.
	for i := range 2 {
		if w := doReq(http.MethodPost, "/login", "1.1.1.1"); w.Code != http.StatusNoContent {
			t.Fatalf("auth request %d status = %d, want 204", i+1, w.Code)
		}
	}
	refusedAuth := doReq(http.MethodPost, "/register", "1.1.1.1")
	if refusedAuth.Code != http.StatusTooManyRequests || refusedAuth.Header().Get("Retry-After") == "" {
		t.Fatalf("auth burst over cap status=%d Retry-After=%q, want 429 with Retry-After", refusedAuth.Code, refusedAuth.Header().Get("Retry-After"))
	}
	if w := doReq(http.MethodPost, "/login", "2.2.2.2"); w.Code != http.StatusNoContent {
		t.Fatalf("second IP auth blocked by first IP flood: %d", w.Code)
	}

	// Write bucket remains intact despite admin refusal; interactive 30/s pace never blocks.
	for i := range 20 {
		now = time.Duration(i) * 35 * time.Millisecond
		if w := doReq(http.MethodPost, "/board/items", "1.1.1.1"); w.Code != http.StatusNoContent {
			t.Fatalf("interactive write %d at ~28/s status = %d, want 204", i+1, w.Code)
		}
	}

	// Write burst exhaustion refuses writes without starving page reloads or streams or another IP.
	for range 3 {
		_ = doReq(http.MethodPost, "/board/items/a/toggle", "1.1.1.1")
	}
	refusedWrite := doReq(http.MethodPost, "/board/items/a/toggle", "1.1.1.1")
	if refusedWrite.Code != http.StatusTooManyRequests || refusedWrite.Header().Get("Retry-After") == "" {
		t.Fatalf("write flood status=%d Retry-After=%q, want 429 with Retry-After", refusedWrite.Code, refusedWrite.Header().Get("Retry-After"))
	}
	if w := doReq(http.MethodGet, "/", "1.1.1.1"); w.Code != http.StatusNoContent {
		t.Fatalf("page load blocked by write flood: %d", w.Code)
	}
	if w := doReq(http.MethodGet, "/board/stream", "1.1.1.1"); w.Code != http.StatusNoContent {
		t.Fatalf("stream blocked by write flood: %d", w.Code)
	}
	if w := doReq(http.MethodPost, "/board/items", "2.2.2.2"); w.Code != http.StatusNoContent {
		t.Fatalf("second IP blocked by first IP's flood: %d", w.Code)
	}
	if w := doReq(http.MethodGet, "/up", "1.1.1.1"); w.Code != http.StatusNoContent {
		t.Fatalf("exempt /up healthcheck blocked: %d", w.Code)
	}
}

func TestLimiterMiddlewareConcurrentStreamCapAndPanicRelease(t *testing.T) {
	t.Parallel()

	l := NewLimiter(LimitPolicy{
		StreamsPerIP:     2,
		StreamsTotal:     3,
		StreamRetryAfter: 7 * time.Second,
		Logger:           slogDiscardLogger(),
	})

	release := make(chan struct{})
	opened := make(chan struct{}, 4)
	mw := l.Middleware()

	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("panic") == "1" {
			panic("boom")
		}
		opened <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
	}))

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			r := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
			r.RemoteAddr = "1.1.1.1:40000"
			h.ServeHTTP(httptest.NewRecorder(), r)
		})
	}
	<-opened
	<-opened

	// 3rd stream from same IP hits StreamsPerIP=2.
	rOverIP := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
	rOverIP.RemoteAddr = "1.1.1.1:40001"
	wOverIP := httptest.NewRecorder()
	h.ServeHTTP(wOverIP, rOverIP)
	if wOverIP.Code != http.StatusTooManyRequests || wOverIP.Header().Get("Retry-After") != "7" {
		t.Fatalf("3rd per-IP stream got status=%d Retry-After=%q, want 429/7", wOverIP.Code, wOverIP.Header().Get("Retry-After"))
	}

	// Second IP can open 1 stream (total=3), then next IP hits StreamsTotal=3.
	wg.Go(func() {
		r := httptest.NewRequest(http.MethodGet, "/board/stream", nil)
		r.RemoteAddr = "2.2.2.2:40000"
		h.ServeHTTP(httptest.NewRecorder(), r)
	})
	<-opened

	rOverTotal := httptest.NewRequest(http.MethodGet, "/hotreload", nil)
	rOverTotal.RemoteAddr = "3.3.3.3:40000"
	wOverTotal := httptest.NewRecorder()
	h.ServeHTTP(wOverTotal, rOverTotal)
	if wOverTotal.Code != http.StatusTooManyRequests {
		t.Fatalf("4th global stream got %d, want 429", wOverTotal.Code)
	}

	if st := l.Stats(); st.ActiveStreams != 3 || st.StreamsRejected != 2 {
		t.Fatalf("Stats while active = %+v, want ActiveStreams=3 StreamsRejected=2", st)
	}

	close(release)
	wg.Wait()

	// Panic inside stream handler must still release the slot cleanly.
	rPanic := httptest.NewRequest(http.MethodGet, "/board/stream?panic=1", nil)
	rPanic.RemoteAddr = "4.4.4.4:40000"
	Recover(slogDiscardLogger())(h).ServeHTTP(httptest.NewRecorder(), rPanic)

	if st := l.Stats(); st.ActiveStreams != 0 || st.ActiveStreamIPs != 0 {
		t.Fatalf("Stats after all streams closed = %+v, want 0 active", st)
	}
}

func slogDiscardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}
