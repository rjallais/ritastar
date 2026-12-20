# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

- **Primary:** Go developers cloning `ritastar` as a GitHub template repository (`github.com/rjallais/ritastar`) to bootstrap and build real-time CQRS / Event-Sourced hypermedia web applications.

## Product Purpose

Provide a production-ready, single-binary Go boilerplate and working reference board application that demonstrates end-to-end CQRS / Event Sourcing with server-rendered hypermedia and real-time SSE synchronization—ready to clone, run, and extend into new vertical feature slices.

## Positioning

A zero-Node, single-binary Go stack combining `chi/v5`, `templ`, Datastar v1.0.5 SSE, `synadia-labs/rita` over embedded NATS JetStream (write-side event store + durable reactors), and SQLite via `zombiezen.com/go/sqlite` (idempotent read-model projections + sessions + auth)—with no external broker or frontend build toolchain required.

## Operating Context

- Developers clone the template, run `mise run dev` (Air hot-reload) or `mise run build` (single binary with embedded pre-compressed static assets), and add new vertical slices following the `board` and `auth` patterns.
- The reference board surface (`GET /`) is used to verify live multi-client SSE sync, CQRS command validation, event-stream inspection, and admin read-model replays.

## Capabilities and Constraints

- **CQRS separation:** HTTP mutations execute commands against Rita (`es.Decide`); SQLite read tables update asynchronously and idempotently via durable reactors and broadcast DOM patches over Datastar SSE.
- **Zero-Node toolchain:** No npm, bundler, or Node runtime; static assets (`opui.css`, `app.css`, vendored `datastar.js`) are served via `internal/static` with `hashfs` and pre-compressed `br`/`zstd`/`gzip` in production builds.
- **CSS foundation:** Open Props UI (`opui.css`) as the base layer with semantic `light-dark()` / `@layer` tokens and SSR-backed light/dark/system theme switching.
- **Security & ops defaults:** Datastar-tuned CSP, `CrossOriginProtection`, Argon2id auth + RBAC (`member`/`admin`), route-classified rate limiting, and `/readyz` readiness checks.

## Evidence on Hand

- Working reference application (`cmd/www`, `internal/features/board`, `internal/features/auth`, `internal/features/common`) and integration test suite (`internal/testkit`).
- No external testimonials, benchmarks, or customer case studies; future work must not fabricate them.

## Product Principles

1. **Zero-Node, single-binary simplicity:** Every dependency and workflow runs through Go + `mise` without introducing a JS build pipeline.
2. **Event-sourced truth, disposable read models:** Write-side events in NATS JetStream are authoritative; SQLite projections are idempotent and safely replayable without losing sessions or users.
3. **Hypermedia-first clarity:** Server-rendered `templ` HTML upgraded with Datastar SSE keeps state on the server and makes real-time behavior inspectable.
4. **Accessible by default:** Every surface ships with WCAG 2.1 AA contrast, full keyboard navigation, semantic landmarks, and screen-reader feedback.

## Accessibility & Inclusion

- **Standard:** WCAG 2.1 AA compliance with full keyboard navigation, visible `:focus-visible` indicators, semantic landmarks, live-region status updates, and `prefers-reduced-motion` support.
