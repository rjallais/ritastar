# ritastar — Agent & Developer Guide

`ritastar` is a CQRS / Event-Sourced Hypermedia boilerplate built with:
- **Go 1.27 (`chi/v5`)** + **`templ`** + **`datastar-go`** (Datastar v1.0.5 vendored locally)
- **`synadia-labs/rita`** over embedded **NATS JetStream** (write-side event store, deciders/evolvers, durable reactors)
- **SQLite** via **`zombiezen.com/go/sqlite`**, **`toolbelt/db`**, and **`sqlc-gen-zombiezen`** (idempotent read-model projections + [`SessionStore`](internal/db/sessions.go) + durable [`auth`](internal/features/auth/service.go) users)
- **`air`** (`.air.toml`) + **`mise`** (`mise.toml`) for zero-Node dev reload and `[env]` defaults (`Containerfile` for OCI builds)
- **Open Props UI (`opui.css`)** + semantic `light-dark()` / `@layer` theme tokens (`app.css`, inlined in `<head>`) + `hashfs` (pre-compressed `br`/`zstd`/`gzip` in `!dev`)

## Commands

- `mise run dev` — generate templates/queries and run Air (`go tool air -c .air.toml`)
- `mise run generate` — regenerate `sqlc` (`internal/db/zz`) and `templ` (`*_templ.go`)
- `mise run check` — generate templates, run `go vet` + `-race` tests across prod and `dev` build tags
- `mise run build` — build production binary `./bin/ritastar` with embedded pre-compressed static files
- `./bin/ritastar <serve|routes|replay|admin create>` — single-binary ops subcommands (`serve` is default)

## Architectural Invariants

1. **CQRS Write vs. Read Separation:**
   - HTTP mutation handlers MUST execute commands against `rita` (`es.Decide`), NEVER mutate SQLite read tables directly.
   - Read tables in SQLite are updated asynchronously and idempotently inside durable `rita` **Reactors** (guarded by `projection_checkpoints.last_seq`), which notify the SSE [`Broadcaster`](internal/features/board/broadcaster.go) (`PublishScopes`) **after** `db.WriteTX` commits.
   - Keep `--clear-read-model` scoped to disposable projection tables (`board.Service.Start`) rather than wiping the SQLite database file, so durable operational tables such as [`SessionStore`](internal/db/sessions.go) (`sessions`) and [`auth.Service`](internal/features/auth/service.go) (`users`) survive read-model replays.
   - Single-flight SSR/SSE render caches MUST key on uncoalesced projection revision (`Broadcaster.Revision()` — partitioned only by static access tier, e.g. guest/member/admin), NEVER on coalesced SSE scope generations (`Broadcaster.State()`).
2. **Rita Naming Rules:**
   - Event `Type` names must be single-token kebab strings (no `.`, `*`, `>`, or whitespace).
   - `Event.Entity` must have exactly two dot-separated tokens: `<type>.<id>` (e.g. `item.0195...`). Never embed dots or wildcards inside `<id>`.
   - Reactor/Evolve `Filters` use up to three dot-separated tokens (`<entity-type>` or `<entity-type>.<id>.<event-type>`); Rita pads fewer than three tokens with `.*`, so filter an entity type with `"item"` or `"item.*.*"` rather than `"item.>"`.
   - Register **events** (not commands) in `types.NewRegistry`.
3. **Datastar SSE, Compression & Sessions:**
   - NEVER wrap SSE routes (`/hotreload`, `/board/stream`, or any `text/event-stream` endpoint) with HTTP compression middleware (`CAFxX/httpcompression`), as response buffering blocks SSE flushes. Use [`internal/datastarstream`](internal/datastarstream/sse.go) instead (pooled `br`/`zstd`/`gzip`/`deflate`/`identity` with synchronized `Keepalive` and `Close`).
   - Pass `router.Options.ShutdownCtx` rather than canceling `http.Server.BaseContext`, so long-lived SSE streams drain promptly on shutdown without aborting in-flight non-streaming HTTP requests, and keep `GET /readyz` verifying live dependencies (SQLite, NATS, board projector, shutdown state).
   - Keep `middleware.SessionCommitBeforeFlush()` mounted after `scs/v2` `LoadAndSave` so SSE handlers calling `ResponseController.Flush()` before `WriteHeader`/`Write` still commit session cookies (`Set-Cookie`) and propagate flush errors via `FlushError() error`.
4. **Security, Auth/RBAC, Rate Limiting & Trusted Proxies:**
   - Preserve `SecurityHeaders` (Datastar-tuned CSP, `no-store` default), `CrossOriginProtection` (with `BaseURL` trusted origins), `MaxBodyBytes`, and route-classified [`LimitPolicy`](internal/middleware/limits.go) (including dedicated `ClassAuth` throttling on `POST /login` and `POST /register`).
   - [`internal/features/auth/`](internal/features/auth/service.go) uses Argon2id (`golang.org/x/crypto/argon2`) hashed outside SQLite transactions, `scs/v2` `RenewToken` on login/register, and `Destroy` on `POST /logout` (plus optional paired `RITA_ADMIN_EMAIL`/`RITA_ADMIN_PASSWORD` bootstrap; NEVER log `RITA_ADMIN_PASSWORD`).
   - Board mutations (`POST /board/items*`) require authentication (`auth.RequireAuth`) and MUST bind Rita `actor` metadata server-side from `User.DisplayName` rather than client-controlled fields; `POST /board/replay` and `GET /debug/telemetry` require `auth.RoleAdmin`.
   - Keep `Config.TrustProxy` (`RITA_TRUST_PROXY`) `false` unless running behind a trusted reverse proxy that appends the real client IP to `X-Forwarded-For`.
5. **Static Assets, CSS Layers & Theme Toggle:**
   - `internal/static` reads from disk under `-tags dev` and embeds pre-compressed `br`/`zstd`/`gzip` assets via `hashfs` in `!dev` builds. Always reference assets through `static.Path(...)` (or `static.InlineCSS(...)` for inlined `css/app.css`).
   - Preserve `<meta name="color-scheme" content="...">` (defaulting to `light dark` when unset and rendered SSR from the `scs` session preference with Datastar updates via `POST /preferences/theme`), semantic landmarks, `:focus-visible` / `:user-invalid` accessibility rules, and `@layer utils` placement in `app.css` for utilities that must override OPUI's `@layer utils` (such as `.skip-link.ui-sr-only:focus-visible`).
6. **Go Style (1.27+):**
   - Prefer `encoding/json/v2`, `uuid` (stdlib), `cmp.Or`, `errors.AsType`, `new(val)` expressions, `wg.Go`, `t.Context()`, and `chi/v5` routing (`r.Get`, `r.Post`, `r.Route`, `chi.URLParam`).
7. **Tooling, Env & Container Naming:**
   - Keep default `RITA_*` dev environment variables in `mise.toml` `[env]` (not `.env.example`); local overrides belong in gitignored `mise.local.toml` or `.env`.
   - Use CNCF-neutral `Containerfile` naming (not `Dockerfile`).

## Repo Skills

Load the relevant skill under `.agents/skills/` before modifying these areas:
- [`add-feature-slice`](.agents/skills/add-feature-slice/SKILL.md) — new CQRS vertical slices, Rita entity/filter rules, RBAC/rate-limit wiring, and `internal/testkit`
- [`datastar-sse-ui`](.agents/skills/datastar-sse-ui/SKILL.md) — `datastarstream` SSE compression, `ShutdownCtx` drain, progressive-enhancement forms, and OPUI CSS layers
- [`sqlite-projections`](.agents/skills/sqlite-projections/SKILL.md) — durable vs. disposable tables, `sqlc-gen-zombiezen` gotchas, and `WriteTX` discipline
