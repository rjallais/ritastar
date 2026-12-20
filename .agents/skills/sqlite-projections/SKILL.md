---
name: sqlite-projections
description: Author SQLite migrations, sqlc-gen-zombiezen queries, durable operational tables, and idempotent read-model projections in ritastar without replay or codegen traps.
---

# SQLite Schema, `sqlc-gen-zombiezen` & Projections in `ritastar`

## 1. Durable Operational Tables vs. Disposable Projections

- **Durable tables** (`sessions` in `003_sessions.sql`, `users` in `004_users.sql`) hold operational state that cannot be reconstructed from JetStream.
- **Disposable projection tables** (`items`, `event_log`, `projection_checkpoints`) are rebuilt from JetStream on `--clear-read-model` or `ritastar replay`.
- Always open SQLite with `db.Open(ctx, path, false)`. Scope `--clear-read-model` and `ritastar replay` strictly to `board.Service.Start(ctx, true)` / `board.Service.Replay(ctx)` so `sessions` and `users` survive replays.
- Always declare `NOT NULL` explicitly on `TEXT PRIMARY KEY` columns (SQLite does not enforce `NOT NULL` on non-`INTEGER` primary keys).

## 2. `sqlc-gen-zombiezen` Rules & Gotchas

Queries live in `internal/db/queries/*.sql`, migrations in `internal/db/migrations/*.sql`, and generated Go code in `internal/db/zz/` (`mise run sqlc`).

1. **`:one` silently returns zero values on 0 rows:** `sqlc-gen-zombiezen` does not return `ErrNoRows` for `:one`. Use `:many` with `LIMIT 1` for single-row lookups (`FindSession`, `GetUserByEmail`, `GetUserByID`) and check `len(rows) == 0`. Reserve `:one` for guaranteed 1-row aggregates (`SELECT COUNT(*) AS total FROM users`).
2. **Generated CRUD collisions (`crud_main_<table>.go`):** `sqlc-gen-zombiezen` auto-generates `Create<Singular>`, `OnceCreate<Singular>`, `Upsert<Singular>`, `ReadAll<Plural>`, `ReadByID<Singular>`, `Count<Plural>`, `Update<Singular>`, `Delete<Singular>`, and `Clear<Plural>`. Never give a custom query in `internal/db/queries/` the exact same name (e.g., `CreateUser`, `CountUsers`, `ClearItems`), or compilation will fail with redeclaration errors.
3. **Avoid generated `OnceReadByID` / `OnceDelete` on `TEXT` PKs:** The auto-generated `ReadByID<Singular>` and `Delete<Singular>` helpers bind `int64` (`BindInt64`), not `string`. Always write an explicit `:many ... LIMIT 1` or `:exec` query for `TEXT` primary keys.
4. **Check generated casing:** Inspect `internal/db/zz/*.go` after `mise run sqlc` (for example, `-- name: GetUserByID` generates `OnceGetUserById`).

## 3. `toolbelt/db` Transaction Discipline

- `WriteTX` and `WriteBatchTX` use `PoolSize: 1` with `sqlitex.ImmediateTransaction` (`BEGIN IMMEDIATE`), serializing writers across goroutines (including first-user `CountUsers` + `CreateUser` admin promotion). Prefer `WriteBatchTX` for request-path and projection writes so concurrent writers coalesce into a single WAL fsync with per-writer `SAVEPOINT` isolation.
- Keep CPU-heavy or blocking work (Argon2id hashing/verification, NATS calls, SSE broadcasts) **outside** `WriteTX` and `ReadTX`.
- Guard all projection mutations with `last_seq < excluded.last_seq` (or `WHERE last_seq < ?`) and `projection_checkpoints` so at-least-once Rita deliveries remain idempotent.
- Wrap errors cleanly: `toolbelt/db` wraps transaction errors with `fmt.Errorf("could not execute ... transaction: %w", err)`, so callers must check `errors.Is(err, sentinel)` rather than `==`.
