package io.github.jvbgomes.hookrelay.event;

import io.github.jvbgomes.hookrelay.web.ConflictException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
public class EventService {

    private final EventRepository repository;
    private final JsonMapper jsonMapper;
    private final Clock clock;

    public EventService(EventRepository repository, JsonMapper jsonMapper, Clock clock) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
        this.clock = clock;
    }

    /**
     * Accepts an event exactly once per idempotency key. The event and its deliveries are written in the
     * same transaction: if it commits, every delivery is queued; if it fails, nothing is.
     */
    @Transactional
    public IngestResult ingest(String idempotencyKey, String rawBody) {
        JsonNode request = parse(rawBody);
        String type = request.get("type").asString();
        JsonNode payload = request.get("payload");

        String requestHash = sha256Hex(rawBody);
        Instant createdAt = clock.instant().truncatedTo(ChronoUnit.MILLIS);
        String body = envelope(type, createdAt, payload);

        Optional<UUID> inserted = repository.insertIfAbsent(idempotencyKey, requestHash, type, body, createdAt);
        if (inserted.isPresent()) {
            UUID eventId = inserted.get();
            List<UUID> deliveryIds = repository.fanOut(eventId, type, createdAt);
            return new IngestResult(new Event(eventId, idempotencyKey, type, body, createdAt), deliveryIds, true);
        }

        EventRepository.StoredKey existing = repository.findByIdempotencyKey(idempotencyKey).orElseThrow();
        if (!existing.requestHash().equals(requestHash)) {
            throw new ConflictException("Idempotency-Key was already used with a different request body");
        }
        Event event = repository.findById(existing.eventId()).orElseThrow();
        return new IngestResult(event, repository.deliveryIdsFor(event.id()), false);
    }

    private JsonNode parse(String rawBody) {
        JsonNode node;
        try {
            node = jsonMapper.readTree(rawBody);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("request body must be valid JSON");
        }
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("request body must be a JSON object");
        }
        JsonNode type = node.get("type");
        if (type == null || !type.isString() || type.asString().isBlank()) {
            throw new IllegalArgumentException("type must be a non-blank string");
        }
        JsonNode payload = node.get("payload");
        if (payload == null || payload.isNull()) {
            throw new IllegalArgumentException("payload is required");
        }
        return node;
    }

    /** Builds {"type", "timestamp", "data"} in this exact key order; these bytes are what gets signed. */
    private String envelope(String type, Instant createdAt, JsonNode payload) {
        ObjectNode envelope = jsonMapper.createObjectNode();
        envelope.put("type", type);
        envelope.put("timestamp", createdAt.toString());
        envelope.set("data", payload);
        return jsonMapper.writeValueAsString(envelope);
    }

    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
