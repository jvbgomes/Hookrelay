package io.github.jvbgomes.hookrelay.delivery;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Read side of deliveries (history, dead-letter list) and the manual replay. */
@Repository
public class DeliveryRepository {

    public record DeliverySummary(
            UUID id, UUID eventId, UUID destinationId, DeliveryStatus status, int attemptCount, int replayRound,
            Instant nextAttemptAt, String lastError, Instant createdAt) {}

    public record Attempt(
            int attemptNumber, int replayRound, AttemptOutcome outcome, Integer statusCode, String errorMessage,
            String responseBodySnippet, long durationMs, boolean stale, Instant startedAt, Instant finishedAt) {}

    private static final String SUMMARY_COLUMNS = """
            id, event_id, destination_id, status, attempt_count, replay_round, next_attempt_at, last_error, created_at
            """;

    private final JdbcClient jdbc;

    public DeliveryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Newest first. {@code status} null means every status. */
    public List<DeliverySummary> list(DeliveryStatus status, int page, int size) {
        return jdbc.sql("""
                        SELECT %s FROM deliveries
                        WHERE CAST(:status AS text) IS NULL OR status = :status
                        ORDER BY created_at DESC, id
                        LIMIT :size OFFSET :offset
                        """.formatted(SUMMARY_COLUMNS))
                .param("status", status == null ? null : status.name())
                .param("size", size)
                .param("offset", (long) page * size)
                .query(DeliveryRepository::mapSummary)
                .list();
    }

    public Optional<DeliverySummary> findById(UUID id) {
        return jdbc.sql("SELECT %s FROM deliveries WHERE id = :id".formatted(SUMMARY_COLUMNS))
                .param("id", id)
                .query(DeliveryRepository::mapSummary)
                .optional();
    }

    public List<DeliverySummary> findByEvent(UUID eventId) {
        return jdbc.sql("SELECT %s FROM deliveries WHERE event_id = :eventId ORDER BY created_at, id"
                        .formatted(SUMMARY_COLUMNS))
                .param("eventId", eventId)
                .query(DeliveryRepository::mapSummary)
                .list();
    }

    /** Full history in the order it happened; seq breaks ties between attempts recorded in the same instant. */
    public List<Attempt> attempts(UUID deliveryId) {
        return jdbc.sql("""
                        SELECT attempt_number, replay_round, outcome, status_code, error_message, response_body_snippet,
                               duration_ms, stale, started_at, finished_at
                        FROM delivery_attempts WHERE delivery_id = :id
                        ORDER BY started_at, seq
                        """)
                .param("id", deliveryId)
                .query((rs, row) -> new Attempt(
                        rs.getInt("attempt_number"),
                        rs.getInt("replay_round"),
                        AttemptOutcome.valueOf(rs.getString("outcome")),
                        rs.getObject("status_code", Integer.class),
                        rs.getString("error_message"),
                        rs.getString("response_body_snippet"),
                        rs.getLong("duration_ms"),
                        rs.getBoolean("stale"),
                        rs.getTimestamp("started_at").toInstant(),
                        rs.getTimestamp("finished_at").toInstant()))
                .list();
    }

    /**
     * Puts a DEAD delivery back in the queue with a fresh retry budget. The old attempts stay in the history;
     * replay_round tells them apart. Returns false when the delivery is missing or not DEAD.
     */
    public boolean requeueDead(UUID id, Instant now) {
        return jdbc.sql("""
                        UPDATE deliveries
                        SET status = 'PENDING', attempt_count = 0, replay_round = replay_round + 1,
                            next_attempt_at = :now, last_error = NULL, updated_at = :now
                        WHERE id = :id AND status = 'DEAD'
                        """)
                .param("id", id)
                .param("now", Timestamp.from(now))
                .update() == 1;
    }

    private static DeliverySummary mapSummary(ResultSet rs, int row) throws SQLException {
        return new DeliverySummary(
                rs.getObject("id", UUID.class),
                rs.getObject("event_id", UUID.class),
                rs.getObject("destination_id", UUID.class),
                DeliveryStatus.valueOf(rs.getString("status")),
                rs.getInt("attempt_count"),
                rs.getInt("replay_round"),
                rs.getTimestamp("next_attempt_at").toInstant(),
                rs.getString("last_error"),
                rs.getTimestamp("created_at").toInstant());
    }
}
