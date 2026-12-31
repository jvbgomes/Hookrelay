package io.github.jvbgomes.hookrelay.event;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class EventRepository {

    private final JdbcClient jdbc;

    public EventRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Inserts the event unless the idempotency key already exists. Returns the new id, or empty when the
     * key was taken. If another transaction is inserting the same key at the same moment, PostgreSQL makes
     * this statement wait for it, so exactly one of them wins.
     */
    public Optional<UUID> insertIfAbsent(
            String idempotencyKey, String requestHash, String type, String body, Instant createdAt) {
        return jdbc.sql("""
                        INSERT INTO events (idempotency_key, request_hash, type, body, created_at)
                        VALUES (:key, :hash, :type, :body, :createdAt)
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING id
                        """)
                .param("key", idempotencyKey)
                .param("hash", requestHash)
                .param("type", type)
                .param("body", body)
                .param("createdAt", Timestamp.from(createdAt))
                .query(UUID.class)
                .optional();
    }

    /** Creates one PENDING delivery per active destination subscribed to this event type. */
    public List<UUID> fanOut(UUID eventId, String type, Instant now) {
        return jdbc.sql("""
                        INSERT INTO deliveries (event_id, destination_id, status, next_attempt_at, created_at, updated_at)
                        SELECT :eventId, d.id, 'PENDING', :now, :now, :now
                        FROM destinations d
                        WHERE d.active
                          AND (cardinality(d.event_types) = 0 OR :type = ANY (d.event_types))
                        RETURNING id
                        """)
                .param("eventId", eventId)
                .param("type", type)
                .param("now", Timestamp.from(now))
                .query(UUID.class)
                .list();
    }

    public Optional<Event> findById(UUID id) {
        return jdbc.sql("SELECT * FROM events WHERE id = :id")
                .param("id", id)
                .query(EventRepository::map)
                .optional();
    }

    /** The stored request hash for this key, used to tell a replay from a key reused with other content. */
    public Optional<StoredKey> findByIdempotencyKey(String idempotencyKey) {
        return jdbc.sql("SELECT id, request_hash FROM events WHERE idempotency_key = :key")
                .param("key", idempotencyKey)
                .query((rs, row) -> new StoredKey(rs.getObject("id", UUID.class), rs.getString("request_hash")))
                .optional();
    }

    public List<UUID> deliveryIdsFor(UUID eventId) {
        return jdbc.sql("SELECT id FROM deliveries WHERE event_id = :eventId ORDER BY created_at, id")
                .param("eventId", eventId)
                .query(UUID.class)
                .list();
    }

    public record StoredKey(UUID eventId, String requestHash) {}

    private static Event map(ResultSet rs, int row) throws SQLException {
        return new Event(
                rs.getObject("id", UUID.class),
                rs.getString("idempotency_key"),
                rs.getString("type"),
                rs.getString("body"),
                rs.getTimestamp("created_at").toInstant());
    }
}
