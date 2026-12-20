---
name: datastar-sse-ui
description: Implement Datastar v1.0.5 SSE streams, templ SSR pages, progressive-enhancement forms, and Open Props UI CSS layers in ritastar without buffering, morphing, or CSP pitfalls.
---

# Datastar SSE, Templ & OPUI Styling in `ritastar`

## 1. SSE Transport & Graceful Shutdown

- **Never wrap SSE routes with HTTP compression middleware:** `CAFxX/httpcompression` buffers responses and blocks SSE flushes. Always use `internal/datastarstream.NewSSE(w, r)` (pooled `br`/`zstd`/`gzip`/`deflate`/`identity` with thread-safe `Keepalive` and `Close`).
- **Session cookies on SSE:** Keep `middleware.SessionCommitBeforeFlush()` mounted after `scs/v2` `LoadAndSave` so `ResponseController.Flush()` commits `Set-Cookie` before headers flush and propagates errors via `FlushError() error`.
- **Shutdown drain:** Propagate `router.Options.ShutdownCtx` via `mergeShutdownContext(w, reqCtx, shutdownCtx, writeGrace)` (calling `ResponseController.SetWriteDeadline`) instead of canceling `http.Server.BaseContext`.
- **SSR-to-SSE handover:** Pass `?d=<sha256>` from the initial SSR `BoardRegion` digest so `Stream` skips redundant initial `PatchElements` frames when the digest matches (and still patches when access tier differs).

## 2. Datastar v1.0.5 + Progressive Enhancement

- **HTML fallbacks:** Every mutating `<form method="post" action="...">` must handle both `Datastar-Request: true` (SSE patch or `204`) and standard form POSTs (`303 See Other` on success, `422 Unprocessable Entity` re-render on validation failure).
- **Auth forms (`internal/features/auth/pages/`):** Use standard `<form method="post">` without Datastar submit interception so browser password managers reliably trigger save/autofill:
  - Email: `type="email"`, `autocomplete="username"`, `spellcheck="false"`, `autocapitalize="none"`, `required`.
  - Passwords: `autocomplete="current-password"` (login) or `autocomplete="new-password"` (register, single password field — no confirm field), `required`.
  - Show/hide toggle: `<button type="button" aria-controls="..." aria-pressed="false" ...>` wired with Datastar `data-signals="{_showPassword: false}"` and `data-on:click`.
  - Never echo submitted passwords on `422` re-renders; clear/preserve safe `next` redirects via `common.SafeRedirectPath` / `auth.SafePostAuthRedirect`.
- **Morph-safe inline editors:** Guard inline `<details>` / `<form>` controls inside morphed SSE regions with `data-preserve-attr="open"` and `data-ignore-morph` (see `internal/features/board/pages/index.templ`).
- **Immediate Intent (never fake Optimistic Updates):**
  - Follow the [Immediate Intent](https://romshark.github.io/ux-immediate-intent/) pattern: in a server-authoritative CQRS system, never pretend a mutation has already succeeded before Rita/JetStream + SQLite projection confirm it via SSE. Instead, acknowledge the user's *intent* instantaneously (`Appending…`, `Saving…`, `Updating…`, `Deleting…`, `Replaying…`, dimmed pending row) and let the server SSE patch render the authoritative result.
  - Track per-item pending state (`$_pendingItems[id]`), pass `{retry: 'never'}` on mutating `@post(...)` calls, and use `aria-busy` + `aria-disabled` (not `disabled`) so keyboard focus is preserved.
  - Guard destructive or heavy actions (Delete, Replay) with a two-step inline confirmation that moves focus via `requestAnimationFrame`, supports `Escape` cancel, and restores focus to the trigger.
  - Put `role="alert"` on inline validation errors and keep a dedicated `role="status" aria-live="polite"` region outside morphed SSE containers (avoid putting `aria-live` on frequently morphed checkpoint summaries).
  - Add `tabindex="0"` and an accessible name to keyboard-scrollable containers (e.g. `.event-feed`).
- **Resetting `:user-invalid`:** Scope `:user-invalid` styling to `form:not([novalidate])` so `novalidate` server-validated forms rely on `[aria-invalid="true"]`. On Datastar form completion, clear signals and call `el.reset()` via `data-on:datastar-fetch`.

## 3. Critical-Path `<head>`, OPUI CSS Layers & Modern CSS

- **Optimal `<head>` order & static assets:** Reference assets with `static.Path(...)` and inline `app.css` via `@static.InlineCSS("css/app.css")`. Keep `<head>` ordered as `charset`/`viewport`/`color-scheme` → `<title>` → synchronous CSS (`opui.css`, inlined `app.css`) → `description`/`favicon`, and load `datastar.js` at the end of `<body>` with `type="module" fetchpriority="low"`.
- **OPUI & Open Props first:** Place component styles in `@layer components.extended` inside `internal/static/files/css/app.css` (and overrides beating OPUI's `@layer utils`, such as `.skip-link.ui-sr-only:focus-visible`, in `@layer utils`). Prefer native OPUI components (e.g. `.ui-icon-button`, `.ui-card`, `.ui-callout`, `.ui-chip`) and Open Props tokens (`--size-*`, `--size-content-*`, `--font-weight-*`, `--layer-*`, `--ease-*`) over custom CSS.
- **Modern CSS conventions:** Use flow-relative properties/units (`100dvb`, `overflow-block`, `*-block`/`*-inline`), two-value `display` (`block flex`, `inline flex`, `block grid`, `inline flow-root`), `@container` range queries, opt-in `@media (prefers-reduced-motion: no-preference)`, and `44px` touch targets under `@media (pointer: coarse)`.
- **Token verification:** Only reference CSS custom properties defined in `internal/static/files/vendor/opui.css` or `app.css` — `TestAppCSSCustomPropertiesDefined` fails on undefined `var(--...)` references.
- **Theme hydration:** Keep `<meta name="color-scheme" content={ meta.ResolvedTheme() } data-attr:content="$_theme"/>` in `internal/features/common/layouts/base.templ` hydrated from the `scs` session via `POST /preferences/theme`.
