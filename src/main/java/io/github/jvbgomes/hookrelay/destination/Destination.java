package io.github.jvbgomes.hookrelay.destination;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** A registered webhook receiver. {@code eventTypes} empty means "every event type". */
public record Destination(
        UUID id,
        String name,
        String url,
        String secret,
        List<String> eventTypes,
        boolean active,
        Instant createdAt,
        Instant updatedAt) {

    /** Keeps the secret out of logs and debugger views. */
    @Override
    public String toString() {
        return "Destination[id=%s, name=%s, url=%s, active=%s]".formatted(id, name, url, active);
    }
}
