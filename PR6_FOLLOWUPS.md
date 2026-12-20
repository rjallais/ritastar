# PR #6 Follow-Ups & Deferred Items

Context: [PR #6 (`feat: add Level 4 package (features/board)`)](https://github.com/rjallais/ritastar/pull/6)
Final clean commit before squash-merge: `a8f00f7` (`feat/level-4-packages`)
CodeRabbit final check: `SUCCESS`, `annotations_count: 0` (2026-12-20T13:18:35Z)

## Untracked Files Preserved from PR Worktree

| Original path (`/var/home/rjallais/ritastar-pr6`) | Saved location (`/var/home/rjallais/ritastar`) | Notes |
| --- | --- | --- |
| `docs/TEST_DESIGN.md` | `docs/TEST_DESIGN.md` | Copied verbatim (235 lines, Test Design doc covering Phases 1–2 implemented and Phase 3 planned). |

> Note: `internal/db/migrations/*.sql` is ignored by global gitignore in worktrees (it exists in the main worktree already). Nothing in `internal/db/migrations` needed copying.

## Deferred Items from CodeRabbit Reviews

### Dependency & Build
- **`go.mod:16` — Bump `github.com/nats-io/nats-server/v2`**: Currently pinned to `v2.15.4-RC.2`; stable `v2.15.4` is available. Deferred to avoid unnecessary dependency churn during PR #6 review stabilization.

### `internal/features/board`
- **Separate saved-but-pending catch-up notices from `_boardError`** (`handlers.go` / `pages/index.templ`): Catch-up notices from create, toggle, rename, delete, and replay currently share `_boardError` with command-failure warnings (`4990558967`).
- **Native (no-JS) Replay submit control** (`pages/index.templ:661`): Provide a visible native submit fallback for administrators when Datastar is unavailable while retaining the enhanced confirmation flow.
- **No-JS delete CSS control** (`4990319509`): Deferred from review `6426866342`.
- **Event timestamp timezone display** (`pages/index_templ.go:143`): `formatEventTime` renders in server local timezone (`t.Local()` with `time.TimeOnly`) with no zone label; `<time datetime>` keeps RFC 3339 for progressive client-side formatting.
- **Datastar retry URL callback** (`4990319495`): Deferred from review `6426866342`.
- **`unappliedEventsCovered` scan** (`4990319507`): Deferred from review `6426866342`.
- **Large-rebuild incomplete marker clearing** (`service.go:2553`): Follow up on ensuring large rebuilds can always clear the incomplete marker without stalling readiness.
- **Cross-stream create retry contract** (`service.go`, HTTP handlers/forms): Verified stream replacement atomically clears predecessor used-ID reservations; carrying a source epoch in the HTTP/service retry contract to distinguish stale cross-stream retries from fresh creates is a breaking API design decision.

### `pkg/nats`
- **Case-insensitive missing-path matching during reset** (`nats.go:459`): On case-insensitive filesystems (Windows, default macOS), `/data/Store` and `/data/store` should compare existing prefixes by filesystem identity and missing suffixes case-insensitively without breaking case-sensitive APFS.
- **Procfs `cwd` and `fd/<fd>` unlinked traversal** (`nats.go:267-281`, `4990558991`, `4990786727`): Preserve kernel-relative traversal through `/proc/self/cwd/../store` and `/proc/self/fd/<fd>/../store` when the working/opened directory has been unlinked.
- **Windows opened-directory file ID snapshots** (`nats.go:521-523`, `4990786730`): Capture directory file IDs from opened handles at observation time on Windows rather than relying on deferred `os.Stat` `SameFile` loads.
- **`storeReserveMu` lock refactoring** (`4990319512`): Deferred from review `6426866342`.
- **Wait-boundary synchronization in `TestRecomputeKeyAfterWaitOnCreation`** (`nats_test.go:348`): Replace the 30 ms sleep before creating the directory with an explicit synchronization point confirming the worker entered the wait boundary in `reserveStore`.

### Upstream Rita Limitations (Not Fixable Locally)
- **Live undecodable broker-side records** (`4990558981`, review `6429451040` architecture note): Rebuild/startup validation now rejects undecodable retained `item` events via `Evolve`, but pinned Rita's live `Reactor` terminates undecodable deliveries before invoking Board's handler.
- **Atomic stream-incarnation fence on `Append`** (`service.go:1750-1751`): Pinned Rita `Append` checks subject sequence, not an atomic stream-incarnation precondition against external stream replacement between `verifyLiveStreamForCommand` and `Append`.
- **`Unbind` drain guarantee after forced connection close** (`service.go:2398`): Documented Rita drain limitation; `Close` joins `projWG`, while `unbindIncumbent` relies on `Unbind`.

## Review Thread Note
- All **39** non-outdated unresolved review threads on PR #6 were resolved before squash-merge.
- The **52** outdated unresolved threads were left as historical records from earlier iterations.
