# HookRelay Stage 1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Spring Boot service that registers webhook destinations, ingests events idempotently and delivers them with signed HTTP requests, retries with backoff, a dead-letter state and a full attempt history, using PostgreSQL as the queue.

**Architecture:** Feature packages (`destination`, `event`, `delivery`, `auth`, `signing`, `config`, `web`). Persistence goes through `JdbcClient` with explicit SQL. A scheduled worker claims deliveries with a lease (`FOR UPDATE SKIP LOCKED`, short transaction #1), sends HTTP with no transaction open, then records the result guarded by a fencing token (short transaction #2). All time comes from an injected `Clock`.

**Tech Stack:** Java 21, Spring Boot 4.2.1 (Maven wrapper), PostgreSQL 19, Flyway, Jackson 3 (`tools.jackson.*`), JDK `java.net.http.HttpClient`, JUnit 5, Testcontainers 2.0.5 (managed by Boot), WireMock 3.13.3, Docker, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-31-hookrelay-design.md`. Executors read both documents.

## Global Constraints

- Java 21: `<java.version>21</java.version>` (compiles with `--release 21`; CI runs Temurin 21).
- Base package `io.github.jvbgomes.hookrelay`; groupId `io.github.jvbgomes`, artifactId `hookrelay`.
- Code, identifiers, comments, `docs/decisions.md` and `README.en.md` in English. `README.md` in Portuguese.
- Every endpoint requires `Authorization: Bearer <HOOKRELAY_API_KEY>`. No actuator dependency.
- Configuration lives under `hookrelay.*`. Defaults: `max-attempts=12`, `backoff-base=10s`, `backoff-cap=1h`, `lease=60s`, `connect-timeout=5s`, `request-timeout=10s`, `poll-interval=1s`, `batch-size=10`.
- Never call `now()` in SQL. Every timestamp is a parameter taken from the `Clock` bean.
- Never hold a transaction open during an HTTP call.
- Never log or return an HMAC secret, except in the `POST /destinations` response.
- Errors use `ProblemDetail` (RFC 9457).
- Every important decision gets an entry in `docs/decisions.md` (D1–D12 exist; append D13+ when a new one is made).
- After every task, with its tests passing: run the secret scan (Task 12 Step 8 command), commit with a short, clear conventional-commit message describing only what changed, and push to `origin main` **before starting the next task**. Never rewrite commit dates or authorship.
- Stop at the end of each block (Tasks 1–4, 5–6, 7–10, 11–12), explain the flow to the author in Portuguese, and wait for "continue".

## Review Focus

1. **Destination deactivated or URL changed while deliveries are queued:** queued deliveries still go out, to the *current* URL (the claim reads the URL at claim time). Test lives in Task 7.
2. **Destination returns a huge or non-UTF-8 body:** the attempt stores at most 1024 chars and the worker does not crash or read unbounded memory. Test lives in Task 8.
3. **`POST /events` with a malformed JSON body or missing `type`/`payload`:** `400` ProblemDetail, no event stored. Test lives in Task 6.
4. **`Retry-After` that is garbage, negative or an HTTP-date:** the date form is honoured, garbage is ignored (plain backoff), and nothing throws. Test lives in Task 4.
5. **An exception inside one delivery of a batch (e.g. unexpected runtime error in the sender):** the other deliveries in the batch are still recorded, and the failing one is recovered later by the lease. Test lives in Task 10.

---

## File Structure

```
pom.xml, mvnw, .mvn/                         Task 1 (from start.spring.io)
src/main/resources/application.yml           Task 1
src/main/resources/db/migration/V1__schema.sql   Task 1
src/main/java/io/github/jvbgomes/hookrelay/
  HookRelayApplication.java                  Task 1 (@EnableScheduling, @ConfigurationPropertiesScan)
  config/HookRelayProperties.java            Task 1
  config/ClockConfig.java                    Task 1
  config/HttpClientConfig.java               Task 8
  auth/ApiKeyFilter.java                     Task 2
  signing/WebhookSigner.java                 Task 3
  delivery/RetryPolicy.java                  Task 4
  destination/{Destination, DestinationRepository, DestinationService, DestinationController}.java   Task 5
  event/{Event, EventRepository, EventService, EventController, IngestResult}.java                   Task 6
  delivery/{DeliveryStatus, AttemptOutcome, ClaimedDelivery, DeliveryClaimer}.java                   Task 7
  delivery/{SendResult, DeliverySender}.java                Task 8
  delivery/ResultRecorder.java                              Task 9
  delivery/DeliveryWorker.java                              Task 10
  delivery/{DeliveryRepository, DeliveryController}.java    Task 11
  web/{NotFoundException, ConflictException, ApiExceptionHandler}.java   Task 5 (extended later)
src/test/java/io/github/jvbgomes/hookrelay/
  TestcontainersConfiguration.java, IntegrationTest.java, MutableClock.java   Task 1
Dockerfile, docker-compose.yml, .env.example, .github/workflows/ci.yml   Task 12
README.md, README.en.md                                                   Task 12
```

---

### Task 1: Project skeleton, configuration, schema and test harness

**Files:**
- Create: Maven project (via start.spring.io), `application.yml`, `V1__schema.sql`, `HookRelayProperties.java`, `ClockConfig.java`
- Test: `TestcontainersConfiguration.java`, `IntegrationTest.java`, `MutableClock.java`, `config/HookRelayPropertiesTest.java`, `SchemaIT.java`

**Interfaces:**
- Produces:
  - `record HookRelayProperties(@NotBlank @Size(min = 32) String apiKey, @Valid Delivery delivery, Worker worker)`, prefix `hookrelay`, annotated `@Validated`.
    - `record Delivery(int maxAttempts, Duration backoffBase, Duration backoffCap, Duration lease, Duration connectTimeout, Duration requestTimeout, Duration pollInterval, int batchSize)`. Its compact constructor applies the defaults listed in Global Constraints when a value is null/0, and throws `IllegalArgumentException("request-timeout must be shorter than lease")` if `requestTimeout >= lease`. (Use boxed types or `@DefaultValue` so that null means "use the default".)
    - `record Worker(boolean enabled)` with default `true`.
  - A `Clock` bean (`Clock.systemUTC()`).
  - Test harness: `abstract class IntegrationTest` (`@SpringBootTest`, `@Import(TestcontainersConfiguration.class)`, properties `hookrelay.api-key=test-key-0123456789abcdef0123456789` and `hookrelay.worker.enabled=false`). It has a `protected static final String API_KEY` constant and an `@BeforeEach` that runs `TRUNCATE delivery_attempts, deliveries, events, destinations CASCADE` and resets the clock. `TestcontainersConfiguration` provides `@ServiceConnection PostgreSQLContainer("postgres:19-alpine")` and a `@Primary MutableClock` bean.
  - `class MutableClock extends Clock` with `void setInstant(Instant)` and `void advance(Duration)`. It starts at `2027-01-01T00:00:00Z` (UTC).

- [ ] **Step 1: Generate the skeleton.** Download `https://start.spring.io/starter.zip` with `type=maven-project bootVersion=4.2.1 javaVersion=21 groupId=io.github.jvbgomes artifactId=hookrelay name=hookrelay packageName=io.github.jvbgomes.hookrelay dependencies=web,jdbc,flyway,postgresql,validation,testcontainers`. Unzip it into the repo root without overwriting `.gitignore` or `docs/`. Delete `HELP.md`. Rename the main class to `HookRelayApplication`. Add the test dependency `org.wiremock:wiremock-standalone:3.13.3`.
- [ ] **Step 2: Write `application.yml`.** Set `hookrelay.api-key: ${HOOKRELAY_API_KEY:}`. Set datasource env placeholders `DB_URL`, `DB_USER` and `DB_PASSWORD`, with **no default password**. Set `spring.mvc.problemdetails.enabled: true` and `spring.task.scheduling.shutdown.await-termination: true` with `await-termination-period: 30s`.
- [ ] **Step 3: Write `V1__schema.sql`.** The tables come from spec §9. Exact DDL decisions:
  - `id uuid primary key default gen_random_uuid()`, and `timestamptz` for every time column.
  - `destinations.event_types text[] not null default '{}'` and `active boolean not null default true`.
  - `events.idempotency_key text not null unique`, `request_hash text not null` and `body text not null`.
  - On `deliveries`:
    - `status text not null check (status in ('PENDING','IN_PROGRESS','SUCCEEDED','DEAD'))`;
    - `attempt_count int not null default 0` and `replay_round int not null default 0`;
    - `next_attempt_at timestamptz not null`;
    - `lease_token uuid` and `locked_until timestamptz` (both nullable);
    - `last_error text`;
    - `unique (event_id, destination_id)`;
    - partial indexes `ON deliveries (next_attempt_at) WHERE status = 'PENDING'` and `ON deliveries (locked_until) WHERE status = 'IN_PROGRESS'`, plus an index on `(status, created_at)`.
  - On `delivery_attempts`:
    - `outcome text not null check (outcome in ('SUCCESS','RETRYABLE_FAILURE','PERMANENT_FAILURE','LEASE_EXPIRED'))`;
    - `status_code int`, `error_message text` and `response_body_snippet text` (all nullable);
    - `duration_ms bigint not null default 0`;
    - `stale boolean not null default false`;
    - `attempt_number int not null` and `replay_round int not null`;
    - `started_at timestamptz not null` and `finished_at timestamptz not null`;
    - an index on `(delivery_id, started_at)`.
- [ ] **Step 4: Write the failing tests.**
  - `HookRelayPropertiesTest` uses `ApplicationContextRunner` with `@EnableConfigurationProperties(HookRelayProperties.class)` and `ValidationAutoConfiguration`:
    - `failsWithoutApiKey`: the context `hasFailed()`.
    - `failsWithShortApiKey` (31 chars): `hasFailed()`.
    - `failsWhenTimeoutNotShorterThanLease` (`request-timeout=60s`, `lease=60s`): `hasFailed()`.
    - `appliesDefaults`: with only a valid key, `maxAttempts == 12`, `backoffCap == Duration.ofHours(1)`, `lease == Duration.ofSeconds(60)` and `requestTimeout == Duration.ofSeconds(10)`.
  - `SchemaIT extends IntegrationTest`:
    - `flywayCreatesAllTables`: `information_schema.tables` contains the 4 tables.
- [ ] **Step 5: Run and see them fail.** Run `./mvnw -q test -Dtest='HookRelayPropertiesTest,SchemaIT'`. Expected: compilation fails or the tests fail.
- [ ] **Step 6: Implement** `HookRelayProperties`, `ClockConfig` and the test harness classes.
- [ ] **Step 7: Run `./mvnw verify`.** Expected: BUILD SUCCESS. This needs Docker for Testcontainers.
- [ ] **Step 8: Commit** with `chore: scaffold Spring Boot project, schema and test harness`.

### Task 2: API key filter

**Files:** Create `auth/ApiKeyFilter.java`; Test `auth/ApiKeyFilterIT.java`

**Interfaces:**
- Consumes: `HookRelayProperties.apiKey()`.
- Produces: an `ApiKeyFilter extends OncePerRequestFilter` `@Component` that applies to every path.

- [ ] **Step 1: Failing tests.** `ApiKeyFilterIT extends IntegrationTest`, using `MockMvc` via `@AutoConfigureMockMvc`:
  - `rejectsMissingKey`: `GET /destinations` with no header → `401`, `Content-Type: application/problem+json`, header `WWW-Authenticate: Bearer`.
  - `rejectsWrongKey`: `Bearer wrong` → `401`.
  - `rejectsNonBearerScheme`: `Basic <API_KEY>` → `401`.
  - `rejectsUnknownPathWithoutKey`: `GET /actuator/health` → `401`. Every path is guarded, even ones that do not exist.
  - `acceptsCorrectKey`: `GET /some-unknown-path` with the correct key → `404`. The filter passed the request through.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=ApiKeyFilterIT`. Expected: FAIL (the 404s are not 401s).
- [ ] **Step 3: Implement `doFilterInternal`.** Compare with `MessageDigest.isEqual` on the UTF-8 bytes of the key. On failure, write a `ProblemDetail` (status 401, title `"Unauthorized"`) as JSON through the injected Jackson `JsonMapper`. Never log the key that was presented.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(auth): require bearer API key on every endpoint`.

### Task 3: HMAC signer

**Files:** Create `signing/WebhookSigner.java`; Test `signing/WebhookSignerTest.java`

**Interfaces:**
- Produces, as a final class with static methods:
  - `static String sign(String secret, String msgId, long timestampSeconds, String body)`. `secret` has the form `whsec_<base64>`. It returns `"v1," + base64(HMAC-SHA256(base64Decode(secret without "whsec_"), msgId + "." + ts + "." + body))`, with the body taken as UTF-8.
  - `static String generateSecret()` returns `"whsec_" + base64(32 bytes from SecureRandom)`.

- [ ] **Step 1: Failing tests.**
  - `matchesStandardWebhooksTestVector`: `sign("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, "{\"test\": 2432232314}")` equals `"v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="`. This vector was verified independently.
  - `generatedSecretsAreUniqueAnd32Bytes`: the value starts with `whsec_`, its decoded length is 32, and two calls differ.
  - `rejectsSecretWithoutPrefix`: throws `IllegalArgumentException`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=WebhookSignerTest`. Expected: FAIL.
- [ ] **Step 3: Implement** with `javax.crypto.Mac` (`HmacSHA256`) and `java.util.Base64`.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(signing): HMAC-SHA256 signatures in Standard Webhooks format`.

### Task 4: Retry policy (classification + backoff)

**Files:** Create `delivery/RetryPolicy.java`; Test `delivery/RetryPolicyTest.java`

**Interfaces:**
- Consumes: `HookRelayProperties.Delivery`.
- Produces: a `@Component class RetryPolicy`.
  - Constructor: `RetryPolicy(HookRelayProperties props, RandomGenerator random)`. The Spring constructor uses `RandomGenerator.getDefault()`.
  - `enum Verdict { SUCCESS, RETRYABLE, PERMANENT }`, nested.
  - `Verdict classify(Integer statusCode)`. `null` (a connection error or timeout) → RETRYABLE. `2xx` → SUCCESS. `408`, `429` and `5xx` → RETRYABLE. Anything else (`1xx`, `3xx`, other `4xx`) → PERMANENT.
  - `Duration backoff(int attemptNumber, Duration retryAfter)` (`retryAfter` is nullable). First `d = min(cap, base * 2^(attemptNumber-1))`. Guard the overflow by capping before shifting once the exponent is ≥ 31. Then `jittered = d/2 + random.nextLong(0, d/2 + 1)`, in milliseconds. If `retryAfter` is not null, return `max(jittered, min(retryAfter, cap))`.
  - `static Duration parseRetryAfter(String header, Instant now)`. It accepts integer seconds `>= 0` or an RFC 1123 HTTP-date (a past date → `Duration.ZERO`). It returns `null` for null, blank, negative or unparseable input. It never throws.

- [ ] **Step 1: Failing tests.** Use a fake `RandomGenerator` that returns the lower or the upper bound, and the default props.
  - `classifies`: a parameterized test over `200→SUCCESS, 204→SUCCESS, 301→PERMANENT, 400→PERMANENT, 404→PERMANENT, 408→RETRYABLE, 429→RETRYABLE, 500→RETRYABLE, 503→RETRYABLE, null→RETRYABLE`.
  - `backoffDoublesWithEqualJitter`: attempt 1 → between 5 s (low) and 10 s (high). Attempt 2 → between 10 s and 20 s. Attempt 9 → between 1280 s and 2560 s.
  - `backoffIsCapped`: attempt 10 → between 1800 s and 3600 s. Attempt 100 → at most 3600 s, with no exception.
  - `retryAfterWinsWhenLarger`: `backoff(1, 120 s)` = 120 s. `backoff(1, 2 s)` = the jittered value. `backoff(1, 5 h)` = 3600 s.
  - `parsesRetryAfter`: `"120"` → 120 s, and an HTTP-date 30 s in the future → 30 s. `"-5"`, `"soon"`, `""` and `null` → null. A past date → `ZERO`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=RetryPolicyTest`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(delivery): retry classification and exponential backoff with jitter`.

### Task 5: Destinations API

**Files:** Create `destination/*` and `web/{NotFoundException, ConflictException, ApiExceptionHandler}.java`; Test `destination/DestinationApiIT.java`

**Interfaces:**
- Consumes: `WebhookSigner.generateSecret()`.
- Produces:
  - `record Destination(UUID id, String name, String url, String secret, List<String> eventTypes, boolean active, Instant createdAt, Instant updatedAt)`.
  - `DestinationRepository` (`JdbcClient`): `Destination insert(String name, String url, String secret, List<String> eventTypes, Instant now)`, `Optional<Destination> findById(UUID)`, `List<Destination> findAll()` (ordered by `created_at`), and `Destination update(UUID id, String name, String url, List<String> eventTypes, Boolean active, Instant now)`, where null fields are left unchanged (`COALESCE`). Map `text[]` with `java.sql.Array`.
  - `DestinationService`: `create`, `get` (throws `NotFoundException`), `list` and `update`. It validates the URL: an absolute `URI` with scheme `http`/`https` and a non-null host, otherwise `IllegalArgumentException("url must be an absolute http(s) URL")`.
  - REST:
    - `POST /destinations` takes `{name (NotBlank, ≤200), url (NotBlank), eventTypes (optional)}` and returns `201` with `{id, name, url, eventTypes, active, createdAt, secret}`.
    - `GET /destinations` and `GET /destinations/{id}` return the same shape **without** `secret`.
    - `PATCH /destinations/{id}` takes `{name?, url?, eventTypes?, active?}` and returns `200`.
  - `ApiExceptionHandler` (`@RestControllerAdvice`) maps: `NotFoundException` → 404, `ConflictException` → 409, `IllegalArgumentException` and `MethodArgumentNotValidException` → 400. Each produces a `ProblemDetail` whose `detail` is the message.

- [ ] **Step 1: Failing tests.** `DestinationApiIT` uses MockMvc and sends the key on every request.
  - `createReturnsSecretOnce`: `201`, `secret` starts with `whsec_`, then `GET /destinations/{id}` has no `secret` field.
  - `listAndGet`: two destinations are created and the list has 2.
  - `rejectsInvalidUrl`: `ftp://x`, `not a url` and `/relative` → `400`.
  - `patchUpdatesOnlyGivenFields`: a PATCH `{active:false}` keeps the name and URL and sets `active=false`.
  - `unknownIdIs404`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=DestinationApiIT`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(destination): register, list and update destinations`.

### Task 6: Event ingestion with idempotency and fan-out

**Files:** Create `event/*`; Test `event/EventIngestionIT.java`

**Interfaces:**
- Consumes: `Clock` and Jackson 3 `JsonMapper`.
- Produces:
  - `record Event(UUID id, String idempotencyKey, String type, String body, Instant createdAt)`.
  - `record IngestResult(Event event, List<UUID> deliveryIds, boolean created)`.
  - `EventService.ingest(String idempotencyKey, String rawBody): IngestResult` is `@Transactional`. In order:
    1. Parse `rawBody` into a `JsonNode`. It must be an object with a non-blank string `type` and a present `payload`, otherwise `IllegalArgumentException`.
    2. `requestHash = hex(SHA-256(rawBody UTF-8))`.
    3. `createdAt = clock.instant().truncatedTo(MILLIS)`.
    4. `body = mapper.writeValueAsString({"type": type, "timestamp": createdAt.toString(), "data": payload})`, keeping exactly that key order (use a record or a `LinkedHashMap`).
    5. `INSERT … ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`.
    6. If a row came back, fan out with a single `INSERT INTO deliveries (event_id, destination_id, status, next_attempt_at, created_at, updated_at) SELECT … FROM destinations d WHERE d.active AND (cardinality(d.event_types) = 0 OR :type = ANY(d.event_types)) RETURNING id`, which gives `created = true`.
    7. Otherwise load the existing event. If its hash matches, return it with its existing delivery ids and `created = false`. If not, throw `ConflictException("Idempotency-Key was already used with a different request body")`.
  - `EventRepository.findById(UUID)` and `List<UUID> deliveryIdsFor(UUID eventId)` (for reuse in Task 11).
  - REST: `POST /events` takes header `Idempotency-Key` (required, 1–255 chars, else `400`) and the body as a raw `String`. If the UTF-8 size is over 262144 bytes it returns `413`. Otherwise it returns `202` with `{eventId, deliveryIds}` when created, or `200` with the same shape when it is a replay.

- [ ] **Step 1: Failing tests.**
  - `fansOutToMatchingActiveDestinations`: given destinations A (`eventTypes=[]`), B (`["order.paid"]`), C (`["user.created"]`) and D (inactive, `[]`), posting `type=order.paid` → `202` and 2 deliveries (A and B), all `PENDING` with `next_attempt_at` = the clock instant.
  - `storesEnvelopeBody`: the stored `events.body` equals `{"type":"order.paid","timestamp":"2027-01-01T00:00:00Z","data":{"amount":10}}` exactly.
  - `replaySameKeySameBodyReturns200`: the second POST → `200`, the same `eventId` and deliveryIds, and still exactly one event row.
  - `sameKeyDifferentBodyIs409`.
  - `concurrentDuplicatesCreateOneEvent`: two threads start together on a `CountDownLatch` and post the same key and body. The statuses are `{202, 200}`, there is 1 event row, and the delivery count equals the number of matching destinations.
  - `missingIdempotencyKeyIs400`, `malformedJsonIs400` (body `{"type":`), `missingTypeIs400` and `missingPayloadIs400`. In every one of these, no row is inserted into `events` (Review Focus 3).
  - `oversizedBodyIs413`: a payload of 300 KB.
  - `noMatchingDestinationsStillAccepted`: `202` with an empty `deliveryIds`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=EventIngestionIT`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(event): idempotent ingestion with fan-out to destinations`.

### Task 7: Claimer (short transaction #1)

**Files:** Create `delivery/{DeliveryStatus, AttemptOutcome, ClaimedDelivery, DeliveryClaimer}.java`; Test `delivery/DeliveryClaimerIT.java`

**Interfaces:**
- Produces:
  - `enum DeliveryStatus { PENDING, IN_PROGRESS, SUCCEEDED, DEAD }` and `enum AttemptOutcome { SUCCESS, RETRYABLE_FAILURE, PERMANENT_FAILURE, LEASE_EXPIRED }`.
  - `record ClaimedDelivery(UUID deliveryId, UUID leaseToken, int attemptNumber, int replayRound, String url, String secret, String body)`.
  - `DeliveryClaimer.claim(int batchSize): List<ClaimedDelivery>` is `@Transactional`. It uses `now = clock.instant()` and follows spec §6.2 exactly:
    1. Run the `FOR UPDATE SKIP LOCKED` select with `ORDER BY next_attempt_at`.
    2. For each `IN_PROGRESS` row, insert a `LEASE_EXPIRED` attempt (`attempt_number = attempt_count`, `started_at = finished_at = now`, `error_message = 'lease expired before result was recorded'`).
    3. Mark expired rows with `attempt_count >= maxAttempts` as `DEAD` (`last_error = 'lease expired on final attempt'`, lease cleared).
    4. Update the rest: `IN_PROGRESS`, a new random `lease_token`, `locked_until = now + lease`, `attempt_count + 1` and `updated_at = now`.
    5. Return them joined with the destination (**current** URL and secret) and the event body. `attemptNumber` is the new `attempt_count`.

- [ ] **Step 1: Failing tests.** Set up rows through `EventService` and `DestinationService`, and inspect with `JdbcClient`.
  - `claimsOnlyDuePending`: a delivery with `next_attempt_at` in the future is not claimed. After `clock.advance` it is.
  - `claimSetsLease`: status `IN_PROGRESS`, `locked_until` = now + 60 s, `attempt_count` = 1, and a non-null token equal to `ClaimedDelivery.leaseToken`.
  - `claimedRowIsNotClaimedAgainBeforeLeaseExpires`: a second `claim` returns empty.
  - `expiredLeaseIsReclaimedWithLeaseExpiredAttempt`: claim, advance 61 s, claim again. The result has 1 row, a new token, `attemptNumber` 2, and one `LEASE_EXPIRED` attempt row.
  - `expiredLeaseOnFinalAttemptGoesDead`: set `attempt_count = 12` and `IN_PROGRESS` with an expired `locked_until` through SQL. The claim returns empty, the status is `DEAD` and there is one `LEASE_EXPIRED` attempt.
  - `twoConcurrentClaimersGetDisjointSets`: create 50 deliveries, then run `claim(30)` on two threads started together on a latch. The two id sets do not overlap and their union has 50.
  - `claimUsesCurrentDestinationUrl` (Review Focus 1): ingest, PATCH the destination to a new URL and `active=false`, then claim. The returned URL is the new one and the delivery is still claimed.
  - `batchSizeIsRespected`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=DeliveryClaimerIT`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(delivery): lease-based claim with FOR UPDATE SKIP LOCKED`.

### Task 8: HTTP sender

**Files:** Create `delivery/{SendResult, DeliverySender}.java` and `config/HttpClientConfig.java`; Test `delivery/DeliverySenderTest.java`, with no Spring (WireMock `WireMockExtension`, dynamic port).

**Interfaces:**
- Consumes: `ClaimedDelivery`, `WebhookSigner.sign`, `RetryPolicy.parseRetryAfter`.
- Produces:
  - `record SendResult(Integer statusCode, String errorMessage, String responseSnippet, Duration retryAfter, Instant startedAt, Instant finishedAt)`, where `statusCode` is null when there was no HTTP response.
  - `HttpClientConfig`: an `HttpClient` bean with `connectTimeout`, `followRedirects(NEVER)` and `executor(Executors.newVirtualThreadPerTaskExecutor())`.
  - `DeliverySender(HttpClient client, Clock clock, HookRelayProperties props)` with `SendResult send(ClaimedDelivery d)`. It never throws for I/O problems, and maps `IOException` and `HttpTimeoutException` to `statusCode = null` with `errorMessage = exception class simple name + ": " + message`. It sends a POST with:
    - `Content-Type: application/json` and `User-Agent: HookRelay/1.0`;
    - `webhook-id` (the delivery id), `webhook-timestamp` (`clock.instant().getEpochSecond()`) and `webhook-signature`;
    - a per-request timeout of `requestTimeout`.
  - The response is read as an `InputStream`. At most 1024 bytes are read and decoded as UTF-8 with replacement (`CodingErrorAction.REPLACE`), then the stream is closed.

- [ ] **Step 1: Failing tests.**
  - `sendsSignedRequest`: WireMock returns 200. The test asserts the exact body bytes, the headers, and that `WebhookSigner.sign(secret, id, ts, body)` equals the received `webhook-signature`.
  - `sameDeliveryIdAcrossRetries`: the same `ClaimedDelivery` is sent twice, and both requests carry the same `webhook-id`.
  - `doesNotFollowRedirects`: a 302 with `Location` pointing at another stub → `statusCode == 302`, and the other stub gets 0 requests.
  - `timeoutReturnsNullStatus`: props have `requestTimeout = 300ms` and WireMock has `fixedDelay(1000)` → `statusCode == null`, and `errorMessage` contains `HttpTimeoutException`.
  - `connectionRefusedReturnsNullStatus`: the URL is `http://localhost:1` → null status.
  - `capturesRetryAfter`: a 429 with `Retry-After: 120` → `retryAfter == 120s`.
  - `largeOrBinaryBodyIsTruncated` (Review Focus 2): a 5 MB body of random bytes → the snippet length is ≤ 1024 and nothing is thrown.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=DeliverySenderTest`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(delivery): signed HTTP sender with timeouts and no redirects`.

### Task 9: Result recorder (short transaction #2 with fencing)

**Files:** Create `delivery/ResultRecorder.java`; Test `delivery/ResultRecorderIT.java`

**Interfaces:**
- Consumes: `ClaimedDelivery`, `SendResult`, `RetryPolicy`.
- Produces: `ResultRecorder.record(ClaimedDelivery d, SendResult r): boolean`, which is `@Transactional` and returns `false` when the result is stale. It works out the new state:
  - `SUCCESS` → `SUCCEEDED`.
  - `RETRYABLE` with `d.attemptNumber() < maxAttempts` → `PENDING`, with `next_attempt_at = r.finishedAt() + backoff(attemptNumber, retryAfter)`.
  - Otherwise → `DEAD`.

  The attempt outcome is `SUCCESS`, `RETRYABLE_FAILURE` or `PERMANENT_FAILURE`, following the verdict even when the attempts are exhausted. `last_error` is `"HTTP <code>"` or `errorMessage`, and is null on success. The update is `UPDATE … SET status, next_attempt_at, last_error, lease_token = NULL, locked_until = NULL, updated_at WHERE id = :id AND lease_token = :token AND status = 'IN_PROGRESS'`. Then an attempt row is inserted with `stale = (updated == 0)`. When the result is stale, it logs a WARN with the delivery id (never the secret).

- [ ] **Step 1: Failing tests.** Claim through `DeliveryClaimer` and build `SendResult`s by hand.
  - `successMarksSucceeded`: status, a `SUCCESS` attempt with code 200 and `duration_ms` = finished − started, and the lease cleared.
  - `retryableSchedulesNextAttempt`: a 500 on attempt 1 → `PENDING`, with `next_attempt_at` in [now + 5 s, now + 10 s] and `last_error = "HTTP 500"`.
  - `permanentGoesDead`: 404 → `DEAD` with a `PERMANENT_FAILURE` attempt.
  - `retryableOnLastAttemptGoesDead`: `attemptNumber = 12` → `DEAD`, outcome `RETRYABLE_FAILURE`.
  - `staleResultDoesNotOverwrite`: claim (A), advance 61 s, claim (B), record B as success, then record A as a 500. The call returns `false`, the status stays `SUCCEEDED`, and A's attempt row has `stale = true`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=ResultRecorderIT`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(delivery): fenced result recording with retry scheduling`.

### Task 10: Worker + end-to-end crash and concurrency tests

**Files:** Create `delivery/DeliveryWorker.java`; Test `delivery/DeliveryWorkerIT.java` (WireMock as the destination)

**Interfaces:**
- Consumes: `DeliveryClaimer`, `DeliverySender`, `ResultRecorder` and `HookRelayProperties`.
- Produces: `DeliveryWorker` as a `@Component` with `int runOnce()`. It claims `batchSize` deliveries and sends and records each one on a `newVirtualThreadPerTaskExecutor` (try-with-resources, so it waits for all of them). An exception for one delivery is caught and logged at ERROR, and the others continue. It returns the number claimed. `@Scheduled(fixedDelayString = "${hookrelay.delivery.poll-interval:1s}") void poll()` calls `runOnce()` only when `props.worker().enabled()`.

- [ ] **Step 1: Failing tests.**
  - `deliversEndToEnd`: ingest, then `runOnce()`. WireMock got 1 signed request and the delivery is `SUCCEEDED`.
  - `retriesUntilSuccess`: WireMock returns 500, 500 and then 200 (a scenario). Loop `runOnce()` and `clock.advance(1h)` three times. The result is `SUCCEEDED`, with attempts `RETRYABLE_FAILURE`, `RETRYABLE_FAILURE`, `SUCCESS` and the same `webhook-id` on all three requests.
  - `exhaustsToDead`: WireMock always returns 503. After 12 cycles the status is `DEAD`, with 12 attempts and 12 requests.
  - `twoWorkersDeliverEachExactlyOnce`: create 40 deliveries. Two threads run `runOnce()` in a loop until nothing is pending. WireMock gets exactly 40 requests with 40 distinct `webhook-id`s, and all deliveries are `SUCCEEDED`.
  - `workerCrashMidSendIsRecovered`:
    1. Worker A calls `claimer.claim()` and stops there, simulating a crash after the claim.
    2. Advance 61 s and run `runOnce()` (worker B). WireMock gets 1 request, the status is `SUCCEEDED`, and the attempts are `[LEASE_EXPIRED, SUCCESS]`.
    3. Then `recorder.record(claimA, fake 500)` returns `false`, the status is still `SUCCEEDED`, and the last attempt has `stale = true`.
  - `oneFailingDeliveryDoesNotBreakBatch` (Review Focus 5): use a spy or wrapper `DeliverySender` (a `@MockitoSpyBean`) that throws `RuntimeException` for one specific delivery id. The other 2 deliveries in the batch are `SUCCEEDED`. The failing one stays `IN_PROGRESS` until it is advanced 61 s and run again with the real behaviour, and then it is `SUCCEEDED`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=DeliveryWorkerIT`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `./mvnw verify`. Expected: everything passes.
- [ ] **Step 5: Commit** with `feat(delivery): scheduled worker with crash and concurrency tests`.

### Task 11: Query and replay API (events, deliveries, dead-letter)

**Files:** Create `delivery/{DeliveryRepository, DeliveryController}.java` and modify `event/EventController.java`; Test `delivery/DeliveryApiIT.java`

**Interfaces:**
- Produces:
  - `GET /events/{id}` → `{id, type, idempotencyKey, createdAt, deliveries:[{id, destinationId, status, attemptCount}]}`.
  - `GET /deliveries?status=DEAD&page=0&size=50` → `{items:[…], page, size}`. The status is optional and validated against `DeliveryStatus` (a bad value → `400`). `size` is between 1 and 200 (otherwise `400`). The order is `created_at DESC, id`.
  - `GET /deliveries/{id}` → `{id, eventId, destinationId, status, attemptCount, replayRound, nextAttemptAt, lastError, attempts:[{attemptNumber, replayRound, outcome, statusCode, errorMessage, responseBodySnippet, durationMs, stale, startedAt, finishedAt}]}`, with the attempts ordered by `started_at, id`. There is no secret and no URL secret.
  - `POST /deliveries/{id}/retry` → `202` with the delivery. It runs `UPDATE … SET status = 'PENDING', attempt_count = 0, replay_round = replay_round + 1, next_attempt_at = :now, last_error = NULL, updated_at = :now WHERE id = :id AND status = 'DEAD'`. If 0 rows change it returns `404` when the delivery does not exist and `409` otherwise.

- [ ] **Step 1: Failing tests.**
  - `getEventShowsDeliveries`.
  - `listsDeadLetter`: make two deliveries DEAD (WireMock 404 → `runOnce`) and leave one PENDING. `?status=DEAD` returns 2.
  - `deliveryDetailHasAttemptHistory`.
  - `manualRetryRequeuesDead`: retry → `202`. `runOnce` with WireMock now returning 200 → `SUCCEEDED`. The attempts show round 0 (the old failure) and round 1 (the success).
  - `retryNonDeadIs409` and `retryUnknownIs404`.
  - `invalidStatusFilterIs400`.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=DeliveryApiIT`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** with `feat(api): event and delivery history, dead-letter list and manual replay`.

### Task 12: Docker, CI, READMEs, decision log, secret scan, push

**Files:** Create `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `.env.example`, `.github/workflows/ci.yml`, `README.md` and `README.en.md`; modify `docs/decisions.md`

- [ ] **Step 1: Write the `Dockerfile`.** Build stage: `eclipse-temurin:21-jdk` running `./mvnw -B -DskipTests package`. Run stage: `eclipse-temurin:21-jre-alpine` with a non-root user, running `java -jar app.jar`. The `.dockerignore` excludes `target`, `.git` and `.env`.
- [ ] **Step 2: Write `docker-compose.yml` and `.env.example`.**
  - `docker-compose.yml` runs `postgres:19-alpine` with a `pg_isready` healthcheck and a volume. The `app` service `depends_on` the database being healthy, takes `HOOKRELAY_API_KEY`, `DB_*` and `POSTGRES_PASSWORD` from `.env`, and publishes `8080`.
  - `.env.example` has only placeholders (`HOOKRELAY_API_KEY=change-me-to-at-least-32-random-characters`, `POSTGRES_PASSWORD=change-me`).
- [ ] **Step 3: Verify:** `cp .env.example .env`, put a 32+ character key in it, run `docker compose up -d --build`, then `curl -s -o /dev/null -w '%{http_code}' localhost:8080/destinations` should print `401`, and the same call with the key should print `200`. Then run `docker compose down -v` and `rm .env`.
- [ ] **Step 4: Write `ci.yml`.** It runs on push and pull_request, on `ubuntu-latest`, with `actions/setup-java` (temurin, 21, cache maven) and then `./mvnw -B verify`.
- [ ] **Step 5: Write the READMEs.** `README.md` (pt-BR) and `README.en.md` (en) have the same content and a language link at the top of each (`[English](README.en.md)` / `[Português](README.md)`). They cover:
  - what the service does;
  - a mermaid diagram of the flow (ingest → deliveries → claim → send → record → retry/DEAD);
  - how to run it (compose, and `./mvnw verify`);
  - curl examples for every endpoint;
  - the at-least-once guarantee and deduplication by `webhook-id`;
  - a receiver verification snippet in Java;
  - a link to `docs/decisions.md`.
- [ ] **Step 6: Update `decisions.md`.** Append D13+ for any decision made during implementation, such as the JDK HttpClient over RestClient, virtual threads per batch, and the 1 KB response snippet.
- [ ] **Step 7: Final verification:** `./mvnw verify` passes.
- [ ] **Step 8: Secret scan before pushing:**
  - `git ls-files | grep -E '(^|/)\.env$'` prints nothing.
  - `git grep -nIiE '(password|passwd|api[_-]?key|secret)\s*[:=]\s*["'\'']?[A-Za-z0-9+/_-]{12,}|whsec_[A-Za-z0-9+/=]{20,}|-----BEGIN [A-Z ]*PRIVATE KEY|gh[pousr]_[A-Za-z0-9]{20,}|sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}'`.
  - Review every hit by hand. The expected hits are the test key in `IntegrationTest`, the Standard Webhooks test vector in `WebhookSignerTest`, and the placeholders in `.env.example`. These are public test values. Anything else blocks the push.
- [ ] **Step 9: Commit and push:** `git commit -m "chore: docker, CI and documentation"` and then `git push`. Check that the Actions run is green with `gh run watch`.
