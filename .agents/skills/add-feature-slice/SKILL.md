---
name: add-feature-slice
description: Add a new CQRS / Event-Sourced vertical feature slice to ritastar with Rita deciders/evolvers, durable SQLite reactors, RBAC/rate-limit wiring, and testkit integration tests.
---

# Adding a Feature Slice in `ritastar`

Follow the canonical vertical-slice layout in `internal/features/board/` (CQRS + SSE) and `internal/features/auth/` (auth + RBAC):

```text
internal/features/<slice>/
├── domain.go            # Rita events, commands, Evolve/Decide, RegisterEvents
├── service.go           # EventStore execution, durable SQLite Reactor, Snapshots
├── broadcaster.go       # Optional post-commit SSE wakeup hub (Revision + scopes)
├── render_cache.go      # Optional single-flight flightCache[renderCacheKey, ...]
├── handlers.go          # HTTP + Datastar handlers (never mutate SQLite directly)
├── routes.go            # RegisterRoutes(r, h, opts ...RouteOptions)
├── pages/               # templ templates + generated *_templ.go
└── integration_test.go  # End-to-end tests using internal/testkit
```

## 1. Rita Domain & Naming Invariants (`domain.go`)

- **Event types:** Single-token kebab-case strings only (no `.`, `*`, `>`, or whitespace), e.g. `item-created`.
- **Entities:** Exactly two dot-separated tokens: `<type>.<id>` (e.g. `item.0195...`). Never embed dots or wildcards inside `<id>`.
- **Registry:** Register **events** (not commands) in `types.NewRegistry`.
- **Filters:** Reactor/Evolve `Filters` take up to 3 dot-separated tokens (`<entity-type>` or `<entity-type>.<id>.<event-type>`). Rita pads fewer than 3 tokens with `.*`, so filter an entity type with `"item"` or `"item.*.*"`, **never** `"item.>"`.
- **Actor metadata:** Bind `actor` server-side from `auth.UserFromContext(ctx).DisplayName` (via `NormalizeActor`), ignoring client-supplied `actor` signals/fields when authenticated.

## 2. CQRS Write/Read Separation (`service.go` & `handlers.go`)

- **Writes:** HTTP mutation handlers call `service` methods that execute `es.Decide(...)` against Rita/JetStream. Never mutate SQLite projection tables directly from HTTP handlers.
- **Projections:** Update SQLite read tables asynchronously and idempotently inside durable `rita` Reactors (`MaxAckPending=1`, guarded by `projection_checkpoints.last_seq`).
- **Post-commit wakeup:** Notify the SSE `Broadcaster` (`PublishScopes`) **after** `db.WriteTX` commits, never inside the transaction.
- **Render cache:** Key single-flight SSR/SSE `flightCache` on `(Broadcaster.Revision(), accessLevel)` (static access tier such as guest/member/admin), **never** on coalesced SSE scope generations (`Broadcaster.State()`).

## 3. Auth, Validation, Rate Limiting & Router Wiring

1. Define per-slice authorization predicates in `policy.go` (e.g. `CanMutate`, `CanReplay`) and wrap mutating/admin routes with `auth.RequirePolicy(...)` via `RouteOptions` in `routes.go`.
2. Use `pkg/validate` (`validate.Errors`) for multi-field form/command validation across both `422` HTML forms and Datastar error patches.
3. Mount the new slice in `internal/router/router.go` inside `New(opts)`.
4. Classify every new route in `internal/middleware/limits.go` (`ClassifyRoute`, keeping trailing-slash normalization) under `ClassPage`, `ClassStream`, `ClassWrite`, `ClassAuth`, or `ClassAdmin`.
5. Add `ClassifyRoute` coverage in `internal/middleware/limits_test.go` and verify the mounted table with `go run ./cmd/www routes` (`router.InspectRoutes`).

## 4. Testing with `internal/testkit`

Use `internal/testkit` instead of duplicating SQLite + embedded NATS + Rita + `scs` setup:

```go
app := testkit.New(t, testkit.Options{Telemetry: true})
guest := app.NewClient(t)
admin := app.RegisterClient(t, "admin@example.com", "Admin", "secret-pass-1")
sse := guest.OpenSSE(t.Context(), "/board/stream")
admin.PostDatastar("/board/items", map[string]string{"title": "Hello"}).RequireStatus(http.StatusOK)
sse.WaitContains("Hello", 3*time.Second)
```

## 5. Verification Checklist

- `mise run generate` (after editing `.templ` or `.sql` files)
- `mise run check` (vet + `-race` tests across prod and `dev` tags)
- `go run ./cmd/www routes` (confirm no unintended `exempt` mutations)
