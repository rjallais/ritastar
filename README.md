# ritastar

A custom Go boilerplate for real-time **CQRS & Event-Sourced Hypermedia** applications built by combining ideas from:

- **[northstar](https://github.com/zangster300/northstar)** — vertical feature slices, `templ` SSR, Datastar SSE reactivity, container packaging
- **[starlite](https://github.com/safinn/starlite)** — embedded NATS, pure-Go SQLite (`zombiezen` + `sqlc-gen-zombiezen`), `ff/v4`, `scs/v2`, `tint`, `hashfs`, security headers & compression middleware (with `chi/v5` routing)
- **[air](https://github.com/air-verse/air)** — `.air.toml` multi-rule live reload (`.go`, `.templ`, and zero-restart static CSS/JS reload via `/hotreload`)
- **[rita](https://github.com/synadia-labs/rita)** — NATS JetStream event store, deciders/evolvers with optimistic concurrency, and durable reactors projecting into SQLite

> Named **ritastar** to stay consistent with the Datastar `-star` ecosystem (`datastar`, `northstar`, `nativestar`) without the awkward double-`r` join of `starrita`.

## Architecture

```text
Browser Form / Datastar (@post)
  │
  ▼
Go HTTP Handler (chi/v5 + CSRF + rate/stream limits)
  │  command + actor/correlation metadata
  ▼
Rita Model.Decide ──► NATS JetStream EventStore (ES_ritastar, source of truth)
                            │
                            ▼  durable Rita Reactor (at-least-once, MaxAckPending=1)
                      SQLite Projection (WAL, idempotent via projection_checkpoints)
                            │
                            ▼  post-commit Broadcaster (Revision + scoped/coalesced SSE)
                      Datastar SSE (/board/stream?d=...) ──► DOM patch to all open tabs
```

### Project Layout

- [`cmd/www/main.go`](cmd/www/main.go) — single-binary CLI entrypoint (`serve` default, `routes`, `replay`, `admin create`), SQLite + embedded NATS JetStream startup, Rita wiring, startup/shutdown telemetry summary, graceful `errgroup` teardown
- [`internal/config/`](internal/config/config.go) — `ff/v4` flags, `RITA_*` env vars, optional plain config file (`--trust-proxy`, `--telemetry`, `--clear-read-model`)
- [`internal/db/`](internal/db/db.go) — embedded migrations (`migrations/`), `sqlc` queries (`queries/`), generated `zombiezen` package (`zz/`), SQLite-backed `scs/v2` [`SessionStore`](internal/db/sessions.go)
- [`internal/middleware/`](internal/middleware/chain.go) — panic recovery, Datastar-tuned CSP & security headers, structured request logging (`request_id`), `CrossOriginProtection` CSRF, per-IP token-bucket & SSE concurrency [`LimitPolicy`](internal/middleware/limits.go), `MaxBodyBytes`, HTTP compression (bypassing SSE & Datastar), `scs/v2` sessions + `SessionCommitBeforeFlush`
- [`internal/router/`](internal/router/router.go) — Chi router assembly, `InspectRoutes`, `/up` liveness & `/readyz` readiness endpoints, `ShutdownCtx` SSE drain, dev-only `/reload` & `/hotreload`, opt-in `/debug/telemetry` JSON snapshot
- [`internal/testkit/`](internal/testkit/testkit.go) — isolated in-process HTTP/SSE integration test harness (`testkit.New`, cookie-jar `Client`, `RegisterClient`/`LoginClient`, `OpenSSE`)
- [`.agents/skills/`](.agents/skills/add-feature-slice/SKILL.md) — repo-local agent skills (`add-feature-slice`, `datastar-sse-ui`, `sqlite-projections`)
- [`internal/datastarstream/`](internal/datastarstream/sse.go) — pooled multi-encoding Datastar SSE (`br`, `zstd`, `gzip`, `deflate`, `identity`), RFC 9110 `Accept-Encoding` negotiation (`406`), thread-safe `Keepalive` & stream finalization, per-stream/global byte counters
- [`internal/static/`](internal/static/static.go) — disk-backed assets in `-tags dev`, `hashfs` content-hashed assets with pre-compressed `br`/`gzip` payloads in production (`!dev`), vendored `datastar.js` (v1.0.5) and `opui.css` (Open Props UI v5.4.3)
- [`internal/features/auth/`](internal/features/auth/service.go) — SQLite-backed user accounts (`users`), Argon2id password hashing, `scs/v2` `RenewToken`/`Destroy` sessions, `/login`, `/register`, `POST /logout`, and `member`/`admin` RBAC middleware
- [`internal/features/common/`](internal/features/common/layouts/base.templ) — base layout, header account navigation, session-backed SSR + Datastar theme switcher, SVG icons, Air `/hotreload` hook
- [`internal/features/board/`](internal/features/board/domain.go) — starter CQRS vertical slice (Rita decider/evolver, durable SQLite projector, scoped `Broadcaster` with burst coalescing, single-flight revision render cache, `?d=<sha256>` SSR-to-SSE handover, `Server-Timing`, inline rename morph guard, non-JS fallbacks)
- [`pkg/nats/`](pkg/nats/nats.go), [`pkg/events/`](pkg/events/store.go), [`pkg/logger/`](pkg/logger/logger.go), [`pkg/validate/`](pkg/validate/validate.go) — reusable infrastructure and field-validation helpers

## Quick Start

```sh
# 1. Start live-reloading dev server (runs sqlc + templ + air)
mise run dev

# 2. Run codegen, go vet, and race-enabled tests (prod + dev tags)
mise run check

# 3. Build single static production binary
mise run build
```

Dev environment defaults live in [`mise.toml`](mise.toml) (override locally with `mise.local.toml` or `.env`), and [`Containerfile`](Containerfile) provides a distroless OCI image build. When running in dev mode, `ritastar` prints the embedded NATS client URL so you can inspect streams directly with `nats stream ls`.

## Hypermedia Transport, Limits & Telemetry

- **SSE Compression:** [`internal/datastarstream`](internal/datastarstream/sse.go) negotiates `br`, `zstd`, `gzip`, `deflate`, or `identity` via RFC 9110 `Accept-Encoding` (returning `406 Not Acceptable` if all encodings are excluded), sets `Vary: Accept-Encoding`, flushes events and `: keepalive` heartbeats incrementally inside the compressed stream, and finalizes compressors cleanly on close. Generic HTTP compression middleware bypasses SSE and `Datastar-Request` responses. Verify reverse proxies do not buffer SSE responses before enabling upstream compression.
- **Static Pre-Compression:** Production builds (`!dev`) pre-compress embedded assets with Brotli and Gzip once at load time in [`internal/static/static_prod.go`](internal/static/static_prod.go) and serve them with `hashfs` immutable caching headers (`406` if all encodings are rejected).
- **Limits, Probes & Proxy Trust:** [`internal/middleware/limits.go`](internal/middleware/limits.go) enforces per-IP/global SSE stream caps and route-classified token-bucket rate limits (`exempt`, `page`, `stream`, `write`, `auth`, `admin`). `GET /up` reports process liveness while `GET /readyz` verifies SQLite, embedded NATS, board projector readiness, and shutdown state; `--clear-read-model` replays only disposable projection tables so SQLite `sessions` and `users` stay intact. Enable `--trust-proxy` (`RITA_TRUST_PROXY=true`) only behind a trusted reverse proxy that appends the client IP to `X-Forwarded-For`.
- **Auth & RBAC:** [`internal/features/auth/`](internal/features/auth/service.go) hashes passwords with Argon2id, promotes the first registered user to `admin` (or bootstraps one idempotently when both `RITA_ADMIN_EMAIL` and `RITA_ADMIN_PASSWORD` are set), rotates session tokens via `RenewToken` on sign-in/registration, destroys sessions on `POST /logout`, binds board command `actor` metadata server-side to the signed-in user's `DisplayName`, and restricts `POST /board/replay` and `GET /debug/telemetry` to `admin` accounts.
- **Telemetry:** Dev mode enables `GET /debug/telemetry` by default (`--telemetry` / `RITA_TELEMETRY` overrides in prod) for `admin` sessions, exposing static asset, SSE compression, board render-cache/broadcaster, and rate-limiter counters; `GET /` also emits a `Server-Timing: board-render` header.
