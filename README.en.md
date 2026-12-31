**English** · [Português](README.md)

# HookRelay

A reliable webhook delivery service in Java 21, Spring Boot and PostgreSQL. A producer system sends events
to HookRelay, which delivers them over HTTP to every registered destination. Deliveries are signed with
HMAC, temporary failures are retried with exponential backoff, and every attempt is recorded. Deliveries
that exhaust their retries land in a dead-letter list, from which a person can replay them.

PostgreSQL itself is the queue: there is no Kafka or RabbitMQ. The reasons behind each decision are in
[`docs/decisions.md`](docs/decisions.md).

## How it works

```mermaid
flowchart LR
    P[Producer] -- "POST /events<br/>Idempotency-Key" --> I[Ingestion]
    I -- "same transaction" --> DB[(events +<br/>PENDING deliveries)]
    W[Worker, every 1 s] -- "1. claim<br/>FOR UPDATE SKIP LOCKED" --> DB
    W -- "2. signed POST<br/>(no open transaction)" --> D[Destination]
    W -- "3. record the result<br/>if it still holds the lease" --> DB
    DB -- "2xx" --> S[SUCCEEDED]
    DB -- "5xx / 429 / timeout" --> R[PENDING + backoff]
    DB -- "4xx or 12 attempts" --> X[DEAD]
    X -- "POST /deliveries/{id}/retry<br/>(human decision)" --> R
```

1. **Ingestion:** the event and one delivery per interested destination are written together. Repeating
   the same `Idempotency-Key` with the same body returns the original event and creates no new deliveries.
2. **Claim:** a short transaction picks due deliveries with `SKIP LOCKED`, so several workers never take the
   same one. Each gets a `lease_token` and a deadline (`locked_until`, 60 s).
3. **Send:** the signed POST goes out outside any transaction, with a total time shorter than the lease.
4. **Record:** another short transaction stores the result, but only if the `lease_token` is still this
   worker's. If a worker crashes, its lease expires and another one takes over. If the first worker comes
   back later, its result overwrites nothing.

**Guarantee: at least once.** An event can arrive more than once, for example if a worker crashes after the
destination replied. The `webhook-id` header is the same on every attempt, so the destination can discard
duplicates.

## Running it

Requirements: Docker. Java 21 too, to run the tests.

```bash
cp .env.example .env           # then replace both values (e.g. openssl rand -hex 32)
docker compose up --build      # API on http://localhost:8080
./mvnw verify                  # all tests (Testcontainers, needs Docker)
```

Settings (prefix `hookrelay.`): `delivery.max-attempts` (12), `delivery.backoff-base` (10s),
`delivery.backoff-cap` (1h), `delivery.lease` (60s), `delivery.request-timeout` (10s),
`delivery.poll-interval` (1s) and `delivery.batch-size` (10). The application refuses to start without
`HOOKRELAY_API_KEY` (at least 32 characters), or if the timeout is not shorter than the lease.

## API

Every route requires `Authorization: Bearer $HOOKRELAY_API_KEY`. Errors follow RFC 9457
(`application/problem+json`).

```bash
H="Authorization: Bearer $HOOKRELAY_API_KEY"

# Register a destination. The "secret" appears only in this response: store it at the destination.
curl -s -H "$H" -H 'Content-Type: application/json' \
  -d '{"name":"billing","url":"https://example.com/webhooks","eventTypes":["order.paid"]}' \
  localhost:8080/destinations

curl -s -H "$H" localhost:8080/destinations                 # list (no secrets)
curl -s -H "$H" localhost:8080/destinations/{id}            # get one
curl -s -X PATCH -H "$H" -H 'Content-Type: application/json' \
  -d '{"active":false}' localhost:8080/destinations/{id}    # change only the fields sent

# Send an event: 202 the first time, 200 on a replay, 409 if the key comes with a different body
curl -s -H "$H" -H 'Idempotency-Key: order-42-paid' -H 'Content-Type: application/json' \
  -d '{"type":"order.paid","payload":{"orderId":42}}' localhost:8080/events

curl -s -H "$H" localhost:8080/events/{id}                  # event and its deliveries
curl -s -H "$H" 'localhost:8080/deliveries?status=DEAD'     # dead-letter list (page, size up to 200)
curl -s -H "$H" localhost:8080/deliveries/{id}              # delivery with its attempt history
curl -s -X POST -H "$H" localhost:8080/deliveries/{id}/retry # replay a DEAD delivery
```

An empty or omitted `eventTypes` receives every event type.

## What the destination receives

```http
POST /webhooks HTTP/1.1
Content-Type: application/json
webhook-id: 0b9c…            (delivery id, the same on every attempt)
webhook-timestamp: 1798761600
webhook-signature: v1,K5o…=

{"type":"order.paid","timestamp":"2027-01-01T00:00:00Z","data":{"orderId":42}}
```

Verifying on the destination ([Standard Webhooks](https://www.standardwebhooks.com) format):

```java
boolean isValid(String secret, String id, String timestamp, String body, String signatureHeader)
        throws GeneralSecurityException {
    byte[] key = Base64.getDecoder().decode(secret.substring("whsec_".length()));
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    byte[] digest = mac.doFinal((id + "." + timestamp + "." + body).getBytes(StandardCharsets.UTF_8));
    String expected = "v1," + Base64.getEncoder().encodeToString(digest);
    // Also: reject if |now - timestamp| > 5 min, and discard webhook-ids already processed.
    return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                                 signatureHeader.getBytes(StandardCharsets.UTF_8));
}
```

## Tests

JUnit 5 with a real PostgreSQL through Testcontainers, and WireMock as the destination. Highlights:

- `DeliveryClaimerIT.twoConcurrentClaimersGetDisjointSets`: two simultaneous claims never take the same
  delivery.
- `DeliveryWorkerIT.workerCrashMidSendIsRecovered`: a worker crashes, another takes over once the lease
  expires, and the first worker's late result is discarded.
- `ResultRecorderIT.staleResultWhileNewOwnerStillSendingIsIgnored`: the `lease_token` stops an old worker
  from overwriting the current one.
- `DeliverySenderTest.slowBodyIsCutOffAtTimeout`: a slow destination cannot hold the worker past its lease.

A controllable clock (`MutableClock`) moves time forward in tests, with no `sleep`.

## Out of scope (for now)

Multiple tenants, `LISTEN/NOTIFY`, SSRF protection, encrypting secrets at rest and cleaning up old data.
Details in [`docs/decisions.md`](docs/decisions.md) (D8, D10 and D12).
