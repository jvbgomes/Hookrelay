# Decision Log

Each entry records an important decision: the context, what was decided, why,
and the alternatives considered. Newest entries are appended at the end.
The full stage 1 design is in
[`superpowers/specs/2026-12-31-hookrelay-design.md`](superpowers/specs/2026-12-31-hookrelay-design.md).

---

## D1 — PostgreSQL itself is the queue (polling + `FOR UPDATE SKIP LOCKED`)

- **Context:** deliveries must survive restarts and be processed by several
  workers/instances without being picked twice.
- **Decision:** a `deliveries` table polled by a scheduled worker that claims
  due rows with `SELECT … FOR UPDATE SKIP LOCKED`.
- **Why:** one less piece of infrastructure (no Kafka/RabbitMQ). The event and its
  deliveries are written in the same transaction, so nothing is lost between
  "accepted" and "queued". `SKIP LOCKED` lets concurrent workers skip rows
  another worker is claiming, and it is plain SQL that can be explained and tested.
- **Alternatives:** `LISTEN/NOTIFY` for instant wake-up (see D10); a job library
  such as db-scheduler or JobRunr (it hides the core of the project); a message
  broker (more infrastructure, plus the dual-write problem).

## D2 — Lease with a fencing token; no transaction during HTTP

- **Context:** an outbound HTTP call can take seconds. Holding a row lock and a
  DB connection for that long hurts throughput, and a crashed worker must not
  leave a delivery stuck forever.
- **Decision:** a short transaction claims rows. It sets `status = IN_PROGRESS`,
  a random `lease_token` and `locked_until = now + lease`, then commits. The HTTP
  call happens outside any transaction, with a timeout strictly smaller than the
  lease. The result is written in a second transaction:
  `UPDATE … WHERE id = ? AND lease_token = ? AND status = 'IN_PROGRESS'`.
  Rows whose lease has expired are claimable again.
- **Why:** connections are held only for milliseconds. A crashed worker's rows
  come back on their own once the lease expires. The token works as a fencing
  token: a worker that lost its lease updates 0 rows, so it cannot overwrite a
  newer result. Its attempt is still stored, flagged `stale`.
- **Consequences:** an expired lease records a `LEASE_EXPIRED` attempt and uses
  up a retry slot. On the final slot the delivery goes to `DEAD` without being
  sent again, so crash loops end.

## D3 — At-least-once delivery with a stable delivery id

- **Context:** a worker can crash after the receiver accepted the request but
  before the result is recorded.
- **Decision:** the guarantee is at-least-once. Every request carries
  `webhook-id`, the delivery id, which stays the same across retries.
- **Why:** exactly-once is not achievable over HTTP to third parties. A stable
  id lets receivers discard duplicates cheaply.

## D4 — Retry policy: exponential backoff with jitter, 12 attempts

- **Decision:** `delay = min(1 h, 10 s · 2^(attempt-1))` with "equal jitter"
  (`delay/2 + random(0, delay/2)`). The default maximum is **12 attempts**,
  configurable. These are retried: connection errors, timeouts, `408`, `429`
  and `5xx`. `Retry-After` is honoured when it is larger than the backoff.
  Other `4xx` responses and `3xx` (redirects are not followed) go straight to
  `DEAD`.
- **Why 12:** with 8 attempts the whole window is about 21 minutes and the 1 h
  cap is never reached. With 12 the window is about 3.4 h, so the receiver
  survives a typical outage.
- **Why jitter:** without it, every delivery to a recovering destination retries
  at the same instant (thundering herd).

## D5 — HMAC-SHA256 signing in the Standard Webhooks format

- **Decision:** send the headers `webhook-id`, `webhook-timestamp` and
  `webhook-signature: v1,<base64 HMAC-SHA256(secret, id.timestamp.body)>`.
  Each destination has its own 32-byte random secret, shown only once, at
  creation.
- **Why:** it follows an open specification that receivers may already support.
  The timestamp in the signed content lets receivers reject replays, and
  per-destination secrets limit the damage if one secret leaks.
- **Trade-off:** secrets are stored in plaintext because signing needs the raw
  value. Encryption at rest is a future improvement.

## D6 — Delivered body is a stored envelope

- **Decision:** at ingestion, build `{"type","timestamp","data"}` once and store
  its exact bytes as `text`. Every attempt sends those same bytes.
- **Why:** the signed bytes are stable and reproducible. `jsonb` would normalize
  the JSON (key order, whitespace) between storage and sending.

## D7 — Idempotent ingestion via `Idempotency-Key`

- **Decision:** `POST /events` requires an `Idempotency-Key` header, enforced by
  a unique constraint. The SHA-256 of the body is stored. The same key with the
  same body returns the original event. The same key with a different body
  returns `409`.
- **Why:** producers retry on timeouts. Without this, each retry would fan out
  duplicate deliveries. The unique constraint, not an application check,
  settles concurrent duplicates.

## D8 — Single trusted producer, one API key from the environment

- **Context:** stage 1 serves one trusted system.
- **Decision:** a single key comes from `HOOKRELAY_API_KEY` and is required on
  every endpoint as `Authorization: Bearer`. It is compared in constant time.
  The app refuses to start without it, or if it has fewer than 32 characters. A
  plain servlet filter does the check, not Spring Security. No actuator
  endpoint is exposed over HTTP.
- **Why:** one key needs no user model. A filter is a few lines that are easy to
  explain. Failing fast avoids accidentally running an open instance.
- **What multi-tenant support would change:**
  - a `clients` table, with API keys stored hashed (one or more per client,
    rotatable) instead of one environment variable;
  - a `client_id` column on `destinations`, `events` and `deliveries`, and in
    every query, so one client can never read or replay another's data;
  - idempotency keys unique per client (`unique(client_id, idempotency_key)`);
  - fairness in the claim query, so a noisy client cannot starve the others
    (per-client limits or round-robin claiming), plus per-client rate limits
    and quotas;
  - probably Spring Security, once authentication carries an identity.

## D9 — `JdbcClient` with explicit SQL instead of JPA

- **Why:** the queue relies on precise SQL (`SKIP LOCKED`, conditional updates
  with the fencing token). Explicit SQL keeps that visible and avoids ORM dirty
  checking and lazy loading surprises.

## D10 — Future improvement: `LISTEN/NOTIFY`

- **Idea:** after inserting deliveries, `NOTIFY`, so idle workers wake up at
  once instead of waiting up to one poll interval.
- **Why not now:** polling is still needed as a safety net, because
  notifications are lost when no listener is connected. It also adds connection
  handling and is not needed for correctness.

## D11 — Injected `Clock`; time passed to SQL as parameters

- **Why:** tests can move time forward to expire leases and reach retry times
  without `sleep`, which keeps the crash and concurrency tests fast and
  deterministic.

## D12 — Known limitations accepted in stage 1

- No SSRF protection against destinations on private networks, because the
  producer is trusted.
- No ordering guarantee between deliveries.
- No retention or cleanup job.
