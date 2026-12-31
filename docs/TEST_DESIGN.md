# Test Design — ritastar

Status: **Phases 1–3 implemented** (this document + the tests it indexes).

## Principles

1. **Specification-based, risk-driven.** Technique follows the dominant defect
   risk of the component, not a single house method. Equivalence class
   partitioning (ECP) + boundary-value analysis (BVA) is the right tool for
   pure input functions; it is the wrong shape for stateful, concurrent
   components, whose failures live in histories and interleavings.
2. **Oracles come from specs, not from the implementation.** Sources: doc
   comments in the package under test, RFC 9110 (content negotiation),
   and the invariants listed below. Where behaviour was only discoverable
   from code (e.g. `parseQuality` treating over-precise q-values as `q=0`),
   the test pins the RFC-consistent reading and this document records it.
3. **Coverage gates are per-technique**, not line coverage: every partition
   and boundary triple below has at least one test; every decision-table
   rule has at least one row. Existing scenario/concurrency tests are kept
   as regression tests and are *not* replaced by partitions.

## Technique map

| Component | Dominant risk | Technique (phase) | Oracle |
|---|---|---|---|
| `pkg/validate` helpers | Wrong bound/unit (runes vs bytes) | ECP + BVA (1) | Doc comments per helper |
| `auth.NormalizeEmail/DisplayName/ValidatePassword` | Exact-boundary slips | ECP + BVA (1) | Constants `MaxEmailBytes` (254 B), `MaxDisplayNameRunes` (32), `MinPasswordRunes` (8) / `MaxPasswordBytes` (128 B) |
| `board.IsValidItemID`, `ParseEntityID` | Charset range slips | ECP + charset neighbours (1); fuzz vs regexp oracle (2) | Comment: ASCII token `[-_0-9A-Za-z]` |
| `board.NormalizeTitle`, title guard in `Decide` | Rune/byte confusion at 120 | ECP + BVA (1); fuzz invariants (2) | `MaxTitleRunes = 120` runes |
| `board.NormalizeActor` | Truncation/re-trim edges | ECP + BVA (1); fuzz invariants (2) | 32-rune cap, `"anonymous"` fallback |
| `common.ParseTheme`, `NormalizeThemeOrDefault` | Canonicalisation drift | ECP (1); fuzz invariants (2) | Exact values `dark`, `light`, `light dark` |
| `common.SafeRedirectPath` | Open redirect | ECP, adversarial classes (1); fuzz invariants (2) | Same-site absolute paths only |
| `httpencode.Negotiate` (+ `datastarstream` via `StreamOrder`) | q-value precedence/exclusion bugs | Decision-style table (1); structured property test + fuzz (2) | RFC 9110 §12.5.3; qvalue grammar |
| `httpencode.MatchesETag`/`WeakETag` | If-None-Match parsing | ECP (1) | Weak comparison + `*` |
| `middleware.ClassifyRoute` | Route falling into wrong/no bucket | Exhaustive route classes (1) | Route table in `limits.go` |
| `middleware.hostOf`/`clientIP` keys | Bucket evasion via address forms/rotation | ECP + key-normalisation (1) | `/64` masking for IPv6, unmapping for 4-in-6 |
| `middleware.newTokenBuckets` | Limiter silently disabled/enabled | BVA on enable boundary (1) | Enabled iff `rate > 0 && burst >= 1` |
| `config.Parse` | Precedence interactions | **Decision table** (1) | Rule below |
| `board.CanMutate/CanReplay` | Role-partition slips | **Decision table** (1) | Rule below |
| `auth.RequirePolicy` | AuthN-before-authZ ordering | **Decision table** (1) | Rule below |
| `board.ItemAggregate` transitions, session store | Illegal transitions | State-transition table (3) | State × command matrix (title boundary only in 1) |
| Broadcaster, flight cache, board `Service`, SSE | Lost updates, races, cancellation | Model-based stateful tests, `-race` (3) | Invariants (phase 3) |
| Parsers/negotiators under fuzz | Panics, invariant breaks on odd input | Go fuzz targets (2) | Invariants, not golden outputs |

## Phase 1 partitions and boundaries (implemented)

Labels of the form `class=…` (input partitions) and `rule=…` (decision
rules) are used as subtest names so coverage is auditable from test output.

### `pkg/validate` — `TestValidationBoundariesByClass`

- `Required`: empty · whitespace-only · present (after trim).
- `MinRunes`, min=3: below (`éé` = 2 runes / 4 bytes — proves rune counting) ·
  exact · above.
- `MaxRunes`, max=2: below · exact-multibyte (`éé` = 2 runes / 4 bytes) · above.
- `MaxBytes`, max=3: below · exact-multibyte (`éx` = 3 bytes) · above (`éé` = 4 bytes).
- Guards: `Add` with empty field/message ignored; `Check(true)` no-op,
  `Check(false)` records.

### `auth` credential helpers — `TestCredentialValidationBoundariesByClass`

- Email: canonical valid · trim+lowercase normalisation · exact 254-byte max ·
  empty/whitespace · missing `@` · dotless domain · leading/trailing-dot domain ·
  display-name form (`Name <addr>`) · 255 bytes.
- Display name: 1-rune min · exact 32 runes (multibyte) · trim · blank ·
  33 runes · embedded newline/NUL.
- Password: empty · 7 runes (multibyte) · exact 8 runes (multibyte) ·
  exact 128 bytes (multibyte) · 129 bytes. The two bounds use different
  units (runes for the minimum, bytes for the maximum) and are tested
  independently.

### `board` domain helpers

- `TestIsValidItemIDCharsetBoundariesByClass`: each allowed-range endpoint
  (`0 9 A Z a z - _`) valid alone; each neighbour (`/` below `0`, `:` above
  `9`, `@` below `A`, `` ` `` below `a`, `{` above `z`, DEL) invalid.
  (Separator/control/non-ASCII classes were already covered before Phase 1.)
- `TestNormalizeTitleBoundariesByClass` + `TestItemAggregateTitleLengthBoundary`:
  exact 120 runes (ASCII and multibyte) valid; 121 invalid; empty/whitespace
  invalid; trim; newline→space; invalid UTF-8 sanitised to U+FFFD.
- `TestNormalizeActorByClass`: empty/whitespace → `"anonymous"`; exact 32
  runes; 33 truncated; truncation re-trims a trailing space at the cut;
  NUL sanitised.
- `TestParseEntityIDByClass`: valid entities; empty; missing/wrong prefix;
  prefix-only; extra `.token`; invalid ID charset.

### `common` helpers

- `TestParseThemeByClass`: `dark`/`light`/`light dark` exact; trimmed;
  empty · unknown · case-variant (`Dark`) · altered spacing (`light  dark`)
  invalid. `NormalizeThemeOrDefault`: valid passthrough, invalid → `light dark`.
- `TestSafeRedirectPathByClass`: relative path/root/query survive; empty,
  absolute URL, protocol-relative `//host`, backslash forms, and embedded
  newline collapse to `/`.

### Content negotiation (`httpencode`, `datastarstream`)

`negotiateEncoding` delegates to `httpencode.Negotiate` with `StreamOrder`;
both orderings are tested against the same parser classes:

- Presence: header missing · blank value · unsupported encoding only.
- Precedence: server order (Static vs Live vs Stream) · client q overrides
  order · tie broken by server order · minimum positive q beats implicit
  identity.
- q boundaries: `q=0` excluded · `q=1` maximum · `q=1.001` above maximum →
  excluded · `q=0.1234` (more than three fraction digits) → excluded ·
  `br;q=bogus` → excluded. (All non-qvalue forms parse as `q=0`.)
- Exclusion interplay: everything `q=0` → not acceptable; explicit
  `identity;q=1` beats `*;q=0`; explicit encoding beats wildcard; identity
  excluded while compressed available.
- Lexical: case-insensitive names/parameters; whitespace around tokens;
  duplicate encodings keep the best q.

`TestMatchesETagByClass`: weak/strong exact forms match cross-wise; list
membership; `*` matches; commas inside quotes don't split tags; empty
target matches nothing (even `*`); `WeakETag` is deterministic and
body-sensitive.

### `middleware` limits

- `TestClassifyRoute` (classes = `RequestClass` outcomes): page · stream ·
  auth · write · admin · exempt. Lexical classes that must not change the
  outcome: `HEAD`≈`GET`, one trailing slash (incl. on stream/item paths).
  Exempt boundary classes: wrong method for a known path (`PUT /login`,
  `DELETE …/toggle`), unknown paths, malformed item-mutation paths
  (empty id, extra segment — pre-existing rows).
- `hostOf` classes: `host:port` for IPv4 / bracketed IPv6 / zoned IPv6 /
  hostname; bare IPv4 / bare IPv6 / bracketed IPv6; whitespace-padded;
  unparseable passthrough; empty.
- `clientIP` key classes (new): IPv6 collapses to its `/64` masked prefix;
  IPv4-mapped IPv6 (`::ffff:a.b.c.d`) unmaps to the IPv4 key. (Trusted /
  untrusted / malformed `X-Forwarded-For` classes pre-exist.)
- Token-bucket enable boundary: disabled for `rate <= 0` (`0`, `-1`) and
  `burst < 1` (`0`, `0.5`); enabled at the minimum (`rate=1, burst=1`).

## Decision tables (implemented)

### `config.Parse` — `TestParsePrecedenceDecisionTable`

Per-setting precedence: **flag > env (`RITA_*`) > built-in default**, crossed
with dev/prod mode defaults. Rules asserted:

1. No inputs → dev defaults (`:8080`, telemetry on, `debug`/`text`).
2. `RITA_ENV=prod` → prod defaults (telemetry off, `info`/`json`).
3. Env port applies only when no flag port; **flag port beats env port**.
4. **Flag `--env` beats env `RITA_ENV`** (previously untested interaction).
5. Telemetry: explicit flag (`--telemetry` / `--telemetry=false`) beats the
   mode default in both directions; env `RITA_TELEMETRY` is honoured in
   both directions (probed in Phase 1: ff counts env as "set").
6. Explicit `--log-level`/`--log-format` beat mode defaults.
7. Invalid classes: non-numeric env port and invalid env enum value are
   rejected. (No port *range* validation exists in `Parse`; range BVA is
   therefore not applicable — recorded here so nobody "adds" a range oracle
   that the spec doesn't have.)

### Board policies — `TestBoardPolicies`

| User class | `CanMutate` | `CanReplay` |
|---|---|---|
| guest (`nil`) | false | false |
| signed-in, `member` | true | false |
| signed-in, `admin` | true | true |
| signed-in, empty role | true | false |
| signed-in, unknown role | true | false |

(Mutation requires only authentication; replay requires the admin role.)

### `auth.RequirePolicy` — `TestRequirePolicyDecisionTable`

Evaluation order is the spec: **authentication first, authorisation second**.

| Rule | User | Policy | Accept | Outcome |
|---|---|---|---|---|
| guest HTML | none | any | `text/html` | `303` → `/login?next=/reports` |
| guest API | none | any | `application/json` | `401` |
| guest + nil policy | none | `nil` | `text/html` | `303` (authN precedes the nil-policy check) |
| predicate fail | signed-in | domain suffix | any | `403` |
| nil policy | signed-in | `nil` | any | `403` |
| predicate pass | signed-in | domain suffix | any | handler runs (`200`) |

## Phase 2 implemented — fuzz/property

Native Go fuzz targets (no new dependencies). Seed corpus runs as part of
the normal test suite; longer campaigns are opt-in (see "Running").

- **`FuzzNegotiate`** (`httpencode`) and **`FuzzNegotiateEncoding`**
  (`datastarstream`): arbitrary header bytes. Invariants: `ok` holds
  exactly when a result is produced; result ∈ server order
  (`StaticOrder`/`LiveOrder`/`StreamOrder` by seed); deterministic.
- **`TestNegotiateGeneratedHeaders`** (`httpencode`): 3,000 seeded
  structured headers (names × boundary/malformed q-values × case/spacing
  variants × the three orders) checked against an oracle computed from
  the *generated token list* — never by re-parsing the header — per
  RFC 9110 precedence: explicit q > wildcard > implicit identity
  (below every positive q), ties by server order, malformed q = excluded.
- **`FuzzNormalizeTitle`** (`board`): success ⇒ trimmed, valid UTF-8,
  1..120 runes, no NUL/CR/LF; failure ⇒ empty result and
  `ErrTitleEmpty`/`ErrTitleTooLong` only; deterministic.
- **`FuzzIsValidItemID`** (`board`): validity agrees with an independent
  regexp oracle for the documented charset `^[A-Za-z0-9_-]+$`.
- **`FuzzNormalizeActor`** (`board`): never empty, trimmed, valid UTF-8,
  ≤32 runes, sanitised; deterministic.
- **`FuzzParseTheme`** (`common`): accepted ⇔ trimmed input is a
  canonical theme; rejected ⇒ `""` and the auto fallback.
- **`FuzzSafeRedirectPath`** (`common`): result is a single-slash path
  with no scheme/host/user/backslash/control characters, and the
  sanitiser is idempotent.

First campaign at implementation: 6s per target, ~340k executions across
all seven targets, no failures (hence no regression corpus files).

## Phase 3 implemented — stateful transition tables & model-based tests

- **`board.ItemAggregate` state × command matrix** (`TestItemAggregateStateTransitionTable`
  in `internal/features/board/domain_test.go`): crosses `absent`, `active`,
  `completed`, `deleted`, and `deleted-from-completed` with valid/invalid
  `Create`, `Toggle` (flip and desired state), `Rename` (new, same, stale
  baseline, invalid), `Delete`, and unknown commands, plus invalid aggregate ID
  guards. Paired with `TestItemAggregateModelSequences` (16 PCG seeds × 50
  commands against an independent pure reference model).
- **`db.SessionStore` state × operation matrix** (`TestSessionStoreStateTransitionTable`
  in `internal/db/sessions_test.go`): crosses `absent`, `active`,
  `at-boundary` (`expiry == now`), `expired`, and `deleted` with `Find`/`FindCtx`,
  `All`, `Commit` (active/boundary/expired), `Delete`/`DeleteCtx`, and
  `DeleteExpired` (verifying both logical visibility and physical SQLite row
  counts), plus empty-token and canceled-context guards. Paired with
  `TestSessionStoreModelSequences` (8 PCG seeds × 40 operations across 6 tokens
  per seed).
- **`board.Broadcaster` coalescing & lifecycle model** (`TestBroadcasterSeedNeverRegressesPendingUnderCoalescing`
  and `TestBroadcasterModelSequences` in `internal/features/board/broadcaster_test.go`):
  virtual-time `synctest.Test` runs (16 PCG seeds × 60 operations with
  concurrent scope listeners) asserting monotonic revision, strictly increasing
  generation per scope, non-decreasing sequence within non-reset/non-replay
  epochs, trailing-edge delivery of the latest state, `Seed` never regressing a
  newer pending sequence, zero deliveries/releases after `Close` (including
  armed coalesce timers), and clean epoch isolation on `Reopen`.
- **`flightCache` single-flight & eviction model** (`TestFlightCacheModelSequences`
  in `internal/features/board/render_cache_test.go`): 12 PCG seeds × 25
  concurrent waves covering normal, oversized, error, panic, pre-canceled, and
  mid-flight canceled callers, asserting `active[k] <= 1`, capacity bound,
  error/panic/oversized eviction, hit fidelity, miss recomputation, and nil-cache
  passthrough.
- Concurrency tests already in the tree (broadcaster, limiter, SSE,
  render cache, auth hashing) stay as-is and gain the most from being run
  under `-race`, which CI enforces.

## Running

```sh
go test ./...            # full suite (fuzz seed corpora run as unit tests)
go test -race ./...      # recommended CI gate for the concurrency tests

# Opt-in fuzz campaigns (Phase 2), e.g.:
go test -run=NONE -fuzz='^FuzzNegotiate$' -fuzztime=60s ./internal/httpencode/
go test -run=NONE -fuzz='^FuzzNormalizeTitle$' -fuzztime=60s ./internal/features/board/
go test -run=NONE -fuzz='^FuzzSafeRedirectPath$' -fuzztime=60s ./internal/features/common/
```
