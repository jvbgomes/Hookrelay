package io.github.jvbgomes.hookrelay.delivery;

import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Short transaction #1: takes a lease on due deliveries and commits immediately.
 * No HTTP happens here, so row locks and the DB connection are held only for milliseconds.
 */
@Component
public class DeliveryClaimer {

    private final JdbcClient jdbc;
    private final Clock clock;
    private final HookRelayProperties.Delivery config;

    public DeliveryClaimer(JdbcClient jdbc, Clock clock, HookRelayProperties properties) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.config = properties.delivery();
    }

    private record Candidate(UUID id, String status, int attemptCount, int replayRound) {}

    @Transactional
    public List<ClaimedDelivery> claim(int batchSize) {
        Instant now = clock.instant();
        Timestamp nowTs = Timestamp.from(now);

        // FOR UPDATE locks the rows we pick; SKIP LOCKED makes concurrent workers skip them instead of
        // waiting, so each worker gets a different set. Expired leases (crashed workers) are due again.
        List<Candidate> candidates = jdbc.sql("""
                        SELECT id, status, attempt_count, replay_round
                        FROM deliveries
                        WHERE (status = 'PENDING' AND next_attempt_at <= :now)
                           OR (status = 'IN_PROGRESS' AND locked_until < :now)
                        ORDER BY next_attempt_at
                        LIMIT :batch
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("now", nowTs)
                .param("batch", batchSize)
                .query((rs, row) -> new Candidate(
                        rs.getObject("id", UUID.class),
                        rs.getString("status"),
                        rs.getInt("attempt_count"),
                        rs.getInt("replay_round")))
                .list();

        List<String> leasedIds = new ArrayList<>();
        for (Candidate c : candidates) {
            if (DeliveryStatus.IN_PROGRESS.name().equals(c.status())) {
                // The previous worker never reported back; its outcome is unknown, but it used an attempt.
                recordLeaseExpired(c, nowTs);
                if (c.attemptCount() >= config.maxAttempts()) {
                    markDead(c.id(), nowTs);
                    continue;
                }
            }
            takeLease(c.id(), now);
            leasedIds.add(c.id().toString());
        }
        if (leasedIds.isEmpty()) {
            return List.of();
        }

        // Read URL and secret now, not at ingestion: a destination edited while deliveries wait uses its new URL.
        return jdbc.sql("""
                        SELECT d.id, d.lease_token, d.attempt_count, d.replay_round, dest.url, dest.secret, e.body
                        FROM deliveries d
                        JOIN destinations dest ON dest.id = d.destination_id
                        JOIN events e ON e.id = d.event_id
                        WHERE d.id = ANY (CAST(:ids AS uuid[]))
                        ORDER BY d.next_attempt_at
                        """)
                .param("ids", leasedIds.toArray(String[]::new))
                .query((rs, row) -> new ClaimedDelivery(
                        rs.getObject("id", UUID.class),
                        rs.getObject("lease_token", UUID.class),
                        rs.getInt("attempt_count"),
                        rs.getInt("replay_round"),
                        rs.getString("url"),
                        rs.getString("secret"),
                        rs.getString("body")))
                .list();
    }

    private void recordLeaseExpired(Candidate c, Timestamp now) {
        jdbc.sql("""
                        INSERT INTO delivery_attempts
                            (delivery_id, attempt_number, replay_round, outcome, error_message, started_at, finished_at)
                        VALUES (:id, :attempt, :round, 'LEASE_EXPIRED', 'lease expired before result was recorded', :now, :now)
                        """)
                .param("id", c.id())
                .param("attempt", c.attemptCount())
                .param("round", c.replayRound())
                .param("now", now)
                .update();
    }

    private void markDead(UUID id, Timestamp now) {
        jdbc.sql("""
                        UPDATE deliveries
                        SET status = 'DEAD', last_error = 'lease expired on final attempt',
                            lease_token = NULL, locked_until = NULL, updated_at = :now
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("now", now)
                .update();
    }

    private void takeLease(UUID id, Instant now) {
        jdbc.sql("""
                        UPDATE deliveries
                        SET status = 'IN_PROGRESS', lease_token = :token, locked_until = :lockedUntil,
                            attempt_count = attempt_count + 1, updated_at = :now
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("token", UUID.randomUUID())
                .param("lockedUntil", Timestamp.from(now.plus(config.lease())))
                .param("now", Timestamp.from(now))
                .update();
    }
}
