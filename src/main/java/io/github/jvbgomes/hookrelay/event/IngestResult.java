package io.github.jvbgomes.hookrelay.event;

import java.util.List;
import java.util.UUID;

/** {@code created} is false when the request was a replay of an earlier one with the same Idempotency-Key. */
public record IngestResult(Event event, List<UUID> deliveryIds, boolean created) {}
