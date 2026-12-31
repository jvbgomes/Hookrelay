package io.github.jvbgomes.hookrelay.event;

import java.time.Instant;
import java.util.UUID;

/** An accepted event. {@code body} is the exact JSON envelope sent (and signed) to every destination. */
public record Event(UUID id, String idempotencyKey, String type, String body, Instant createdAt) {}
