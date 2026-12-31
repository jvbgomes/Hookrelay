# HookRelay — Stage 1 Design: Reliable Webhook Delivery

Date: 2026-12-31
Status: approved 2026-12-31 (max attempts 12; README in Portuguese + English)

## 1. Intent

HookRelay is a webhook delivery service: a trusted producer system sends it
events, and HookRelay delivers each event over HTTP to every registered
destination, retrying with backoff, signing every request, and keeping a full
history of attempts. Deliveries that exhaust their retries land in a
dead-letter list for a human to inspect and replay.

It is a **portfolio project for a student**. The code must be something the
author can explain line by line in an interview. That drives most choices
below: explicit SQL over ORM magic, a hand-written PostgreSQL queue over a
job library, few moving parts.

Stage 2 (AI-assisted failure diagnosis with Spring AI) is **out of scope for
this document**. It will get its own design once stage 1 delivers reliably.

## 2. Goals, non-goals, anti-goals

**Goals**
- Register destinations, each with its own HMAC secret.
- Accept events idempotently and fan them out to matching destinations.
- Deliver with retry, exponential backoff with jitter, and a dead-letter state.
- Sign every request with HMAC-SHA256.
- Record every attempt (status code, error, duration, timestamps).
- Use PostgreSQL itself as the queue, safe with multiple workers/instances.
- At-least-once delivery with a stable delivery id so receivers can dedupe.
- Tests with JUnit 5 + Testcontainers, including concurrency and crash cases.
- Docker image, docker-compose, GitHub Actions CI.
- Every important decision recorded in `docs/decisions.md` with its reason.

**Non-goals (stage 1)**
- Multiple tenants/clients (recorded in decisions.md with what would change).
- `LISTEN/NOTIFY` for instant wake-up (recorded as future improvement).
- Ordering guarantees between deliveries.
- Encryption of destination secrets at rest, secret rotation.
- SSRF protection against private network destination URLs (the producer is
  trusted; recorded as future improvement).
- Data retention/cleanup jobs, UI, metrics dashboards.

**Anti-goals** (would make it a failure even if it works)
- A delivery silently lost (e.g. a worker crashes and the row stays stuck).
- The same delivery claimed by two workers at the same time.
- A worker that lost its lease overwriting a newer result.
- Holding a DB transaction open during an outbound HTTP call.
- Secrets (API key, HMAC secrets) in the repository or in logs.
- Code too clever for the author to explain.

## 3. Constraints

- Java 21 (compile with `--release 21`; local JDK is 25, CI uses 21).
- Spring Boot (latest stable at implementation time), Maven with wrapper
  (`mvnw`), matching the author's other projects.
- PostgreSQL (latest stable major), schema managed by Flyway.
- Code, identifiers, comments and docs in English. Explanations to the author
  happen in Portuguese, in conversation.
- Public GitHub repo; `.gitignore` excludes `.env` and other secret files from
  the first commit.

## 4. Approaches considered (for the queue)

| | Approach | Trade-off |
|---|---|---|
| **A (chosen)** | `deliveries` table polled by a scheduled worker using `SELECT … FOR UPDATE SKIP LOCKED`, with a lease | Plain SQL, easy to test and explain, industry-standard pattern. Up to ~1 poll interval of latency. |
| B | A + `LISTEN/NOTIFY` to wake workers | Near-instant, but more code and failure modes; polling still needed as a safety net. Future improvement. |
| C | Job library (db-scheduler, JobRunr) | Less code, but hides exactly the part worth learning and showing. |

The author picked **A**, with the lease refinement described in §6.

## 5. Authentication

- One trusted producer. A single API key is read from the environment variable
  `HOOKRELAY_API_KEY`. The app **fails to start** if it is missing or shorter
  than 32 characters.
- **Every** HTTP endpoint requires `Authorization: Bearer <key>`; comparison is
  constant-time (`MessageDigest.isEqual`). Missing/wrong key → `401`.
- No actuator endpoints are exposed over HTTP (so "every endpoint" stays true).
  Docker health checks target PostgreSQL only.
- Implemented as a servlet filter, not Spring Security (smaller surface, easier
  to explain). Recorded in decisions.md.

## 6. Delivery engine (the core)

### 6.1 States

```
PENDING ──claim──▶ IN_PROGRESS ──2xx──────────────▶ SUCCEEDED
   ▲                   │  │
   │   retryable fail, │  └─non-retryable fail / attempts exhausted──▶ DEAD
   └── attempts left ──┘
   ▲                   │
   └── lease expired (reclaimed by any worker) ─┘
DEAD ──manual retry (API)──▶ PENDING
```

### 6.2 Claim (short transaction #1)

Each poll (fixed delay, default 1 s), a worker runs one short transaction:

1. `SELECT id, status, attempt_count FROM deliveries WHERE (status='PENDING' AND next_attempt_at <= :now)
   OR (status='IN_PROGRESS' AND locked_until < :now)
   ORDER BY next_attempt_at LIMIT :batch FOR UPDATE SKIP LOCKED`
2. For rows that were `IN_PROGRESS` (expired lease), insert an attempt row with
   outcome `LEASE_EXPIRED` — the previous attempt's result is unknown, but the
   history shows it happened.
3. Expired rows whose `attempt_count >= maxAttempts` are marked `DEAD`
   (`last_error='lease expired on final attempt'`) and are **not** sent.
4. `UPDATE` each remaining claimed row: `status='IN_PROGRESS'`,
   `lease_token=<new UUID>`, `locked_until = :now + lease`,
   `attempt_count = attempt_count + 1`.
5. Commit; only the rows from step 4 go on to be sent.

Incrementing `attempt_count` at claim time means an expired lease consumes the
retry budget exactly like a real failure, so a crash loop terminates: a
delivery that keeps crashing workers reaches `DEAD` after `maxAttempts` claims
(step 3).

### 6.3 Send (no transaction)

Outside any transaction, POST the payload to the destination URL. HTTP timeout
(connect 5 s, total 10 s) is **strictly smaller** than the lease (default 60 s);
the app refuses to start if `timeout >= lease`. Redirects are not followed.
Claimed deliveries in a batch are sent in parallel on virtual threads.

### 6.4 Record result (short transaction #2)

1. Insert an attempt row (always — the HTTP call really happened).
2. `UPDATE deliveries SET … WHERE id=:id AND lease_token=:token AND
   status='IN_PROGRESS'`. If **0 rows** are updated, this worker lost its lease
   (another worker reclaimed it): the delivery row is left untouched, the
   attempt row is kept but flagged `stale=true`, and a warning is logged.
3. New state:
   - 2xx → `SUCCEEDED`.
   - Retryable failure (connection error, timeout, `408`, `429`, `5xx`) with
     attempts left → `PENDING`, `next_attempt_at = now + backoff(attempt)`.
     For `429`/`503` with a `Retry-After` header, use the larger of it and
     the computed backoff (capped at 1 h).
   - Non-retryable failure (other `4xx`, `3xx`) or attempts exhausted → `DEAD`.
   - `lease_token` and `locked_until` cleared.

### 6.5 Backoff

`delay = min(cap, base * 2^(attempt-1))`, then "equal jitter":
`delay/2 + random(0, delay/2)`. Defaults: base 10 s, cap 1 h, max attempts **12** (`hookrelay.delivery.max-attempts`).
All configurable. With 12 attempts the nominal retry window is ~3.4 h
(before jitter) and the 1 h cap is actually reached; with 8 it would be only
~21 min and the cap would never apply.

### 6.6 Time and testability

All timestamps come from an injected `java.time.Clock` and are passed to SQL as
parameters (never `now()` in queries), so tests can move time forward to expire
leases and due dates without sleeping.

### 6.7 Delivery guarantee

**At-least-once.** A worker can crash after the receiver accepted the request
but before the result is recorded; the delivery will be sent again. Every
request carries the stable delivery id (`webhook-id`), identical across
retries, so receivers can discard duplicates. Documented in README and
decisions.md.

## 7. Signing

Follows the open Standard Webhooks spec format:
- `webhook-id`: delivery id (UUID, stable across retries)
- `webhook-timestamp`: Unix seconds of this attempt
- `webhook-signature`: `v1,<base64(HMAC-SHA256(secret, id + "." + timestamp + "." + body))>`
- Destination secrets: 32 random bytes, generated server-side, shown as
  `whsec_<base64>` **only once** in the create response. Stored in plaintext in
  the DB because signing needs the raw value (encryption at rest = future
  improvement). Never logged, never returned by GET endpoints.

The README includes a short receiver-side verification snippet.

### 7.1 Request body sent to destinations

At ingestion HookRelay builds a Standard Webhooks-style envelope once and stores
its exact bytes as `text`:

```json
{"type":"order.paid","timestamp":"2026-12-31T12:00:00Z","data":{...producer payload...}}
```

`timestamp` is the event's `created_at`. Every attempt to every destination
sends these same bytes, so the signature input is stable and reproducible. The
producer's original formatting is not preserved byte-for-byte (not needed: the
receiver verifies what HookRelay sent).

## 8. Idempotency of ingestion

- `POST /events` requires an `Idempotency-Key` header (1–255 chars).
- Unique constraint on `events.idempotency_key`; the SHA-256 of the request body
  is stored.
- Same key + same body → `200` with the original event (no new deliveries).
- Same key + different body → `409 Conflict`.
- First time → `202 Accepted` with the event and its delivery ids.
- Race between two identical concurrent requests is resolved by the unique
  constraint (`INSERT … ON CONFLICT DO NOTHING`, then read back).

## 9. Data model (Flyway V1)

- `destinations(id uuid pk, name, url, secret, event_types text[] (empty = all),
  active bool, created_at, updated_at)`
- `events(id uuid pk, idempotency_key unique, request_hash, type, body text
  (the envelope of §7.1), created_at)`
- `deliveries(id uuid pk, event_id fk, destination_id fk, status, attempt_count,
  replay_round int default 0,
  next_attempt_at, lease_token uuid null, locked_until null, last_error,
  created_at, updated_at, unique(event_id, destination_id))`
  - partial index on `(next_attempt_at) WHERE status='PENDING'` and on
    `(locked_until) WHERE status='IN_PROGRESS'`.
- `delivery_attempts(id uuid pk, delivery_id fk, attempt_number, outcome
  (SUCCESS / RETRYABLE_FAILURE / PERMANENT_FAILURE / LEASE_EXPIRED),
  status_code null, error_message null, response_body_snippet null (≤ 1 KB),
  duration_ms, stale bool, replay_round, started_at, finished_at)`
  - `attempt_number` is the delivery's `attempt_count` at claim time (the
    budget slot the attempt used); `replay_round` is copied from the delivery.
    No unique constraint on them (a stale row and a `LEASE_EXPIRED` row can
    share a slot); history is ordered by `started_at`, then `id`.

The URL is taken from the destination at send time; the body is the stored
envelope. Request bodies to `POST /events` are limited to 256 KB.

Persistence uses Spring's `JdbcClient` with explicit SQL — no JPA — so the
queue queries are visible and explainable.

## 10. HTTP API (all require the API key)

| Method & path | Purpose |
|---|---|
| `POST /destinations` | Create `{name, url, eventTypes?}`; returns secret once. URL must be `http`/`https`. |
| `GET /destinations`, `GET /destinations/{id}` | List / get (no secret). |
| `PATCH /destinations/{id}` | Update `name`, `url`, `eventTypes`, `active`. |
| `POST /events` | Ingest `{type, payload}` with `Idempotency-Key`; fans out to active destinations whose `eventTypes` is empty or contains `type`. |
| `GET /events/{id}` | Event with its deliveries. |
| `GET /deliveries?status=DEAD` | List deliveries by status (dead-letter view), paginated. |
| `GET /deliveries/{id}` | Delivery with full attempt history. |
| `POST /deliveries/{id}/retry` | Manual replay of a `DEAD` delivery → `PENDING`, `next_attempt_at=now`, `attempt_count` reset to 0, `replay_round + 1`; history kept. Other states → `409`. |

Errors use RFC 9457 Problem Details (`ProblemDetail`). Inactive destinations
receive no new deliveries; deliveries already queued for them are still sent.

## 11. Testing

JUnit 5, Testcontainers PostgreSQL (one container reused across tests), WireMock
as the fake destination. Key tests:
- **Two workers concurrently** claiming from the same queue: claimed sets are
  disjoint, every delivery reaches the destination exactly once in the
  no-crash case.
- **Worker crashes mid-send**: worker A claims and never records; clock moves
  past the lease; worker B reclaims and delivers; `LEASE_EXPIRED` attempt is
  recorded; A's late result is rejected (delivery unchanged, attempt `stale`).
- Retry/backoff progression, `Retry-After`, non-retryable 4xx → DEAD,
  attempts exhausted → DEAD, manual retry.
- HMAC signature matches a known test vector; same `webhook-id` across retries.
- Idempotency: replay, conflict, concurrent duplicate requests.
- Auth: every endpoint returns 401 without/with wrong key; startup fails
  without key.
- Unit tests for backoff math and retryable classification.

## 12. Packaging & CI

- Multi-stage `Dockerfile` (build with `mvnw`, run on a JRE 21 image, non-root).
- `docker-compose.yml` with PostgreSQL + app, reading `.env`; a committed
  `.env.example` with placeholder values only.
- GitHub Actions: on push/PR, Java 21 (Temurin), `./mvnw verify`
  (Testcontainers runs on the Ubuntu runner's Docker).
- `.gitignore`: `.env`, `*.env` except `.env.example`, keys/certs (`*.pem`,
  `*.key`, `*.p12`, `*.jks`), `target/`, IDE files.
- Before each push: scan tracked files for secrets (e.g. grep for key-like
  patterns, `whsec_`, private key headers) and confirm `.env` is untracked.

## 13. Documentation

- `docs/decisions.md`: one entry per important decision (context, decision,
  why, alternatives). Includes: Postgres-as-queue, lease + fencing token,
  at-least-once, Standard Webhooks signing, filter-based auth, JdbcClient over
  JPA, Clock injection, single tenant (+ what multi-tenant would change: a
  `clients` table, per-client hashed API keys, `client_id` on every table and
  query, per-client quotas/fairness in the claim query), LISTEN/NOTIFY as
  future improvement, plaintext secrets at rest, no SSRF guard.
- `README.md` in **Portuguese** and `README.en.md` in **English**, linking to
  each other at the top: what it is, how to run, API examples with curl,
  receiver verification snippet, diagram of the flow.
- `docs/decisions.md` stays in English.

## 14. Settled after builder review (author's calls, open to correction)

- Expired lease on the final attempt → `DEAD` without sending (§6.2).
- Body = stored envelope `{type, timestamp, data}` as `text` (§7.1).
- Attempt numbering = budget slot + `replay_round` (§9).
- Fan-out happens in the same transaction as the event insert; an event with
  no matching destination is still accepted (`202`, empty delivery list).
- Graceful shutdown: workers stop claiming and finish in-flight sends; anything
  cut off is recovered by the lease.

## 15. Left to the builder

Package layout, exact DTO names, pagination style, log format, configuration
property names (under `hookrelay.*`), exact dependency versions (latest stable
compatible ones at implementation time), WireMock vs. similar fake server.
