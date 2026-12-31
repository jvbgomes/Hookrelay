package io.github.jvbgomes.hookrelay.delivery;

import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import io.github.jvbgomes.hookrelay.delivery.RetryPolicy.Verdict;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Short transaction #2: stores the outcome of one send. The update only applies while this worker still
 * holds the lease (same lease_token); if another worker took over, the old result cannot overwrite the new one.
 */
@Component
public class ResultRecorder {

    private static final Logger log = LoggerFactory.getLogger(ResultRecorder.class);

    private final JdbcClient jdbc;
    private final RetryPolicy retryPolicy;
    private final HookRelayProperties.Delivery config;

    public ResultRecorder(JdbcClient jdbc, RetryPolicy retryPolicy, HookRelayProperties properties) {
        this.jdbc = jdbc;
        this.retryPolicy = retryPolicy;
        this.config = properties.delivery();
    }

    /** Returns false when the result was stale (the lease had been lost), true otherwise. */
    @Transactional
    public boolean record(ClaimedDelivery delivery, SendResult result) {
        Verdict verdict = retryPolicy.classify(result.statusCode());
        Instant finishedAt = result.finishedAt();

        DeliveryStatus newStatus;
        Instant nextAttemptAt = finishedAt;
        if (verdict == Verdict.SUCCESS) {
            newStatus = DeliveryStatus.SUCCEEDED;
        } else if (verdict == Verdict.RETRYABLE && delivery.attemptNumber() < config.maxAttempts()) {
            newStatus = DeliveryStatus.PENDING;
            nextAttemptAt = finishedAt.plus(retryPolicy.backoff(delivery.attemptNumber(), result.retryAfter()));
        } else {
            newStatus = DeliveryStatus.DEAD;
        }
        String lastError = verdict == Verdict.SUCCESS ? null
                : result.statusCode() != null ? "HTTP " + result.statusCode()
                : result.errorMessage();

        // The fencing check: "WHERE lease_token = :token AND status = 'IN_PROGRESS'".
        int updated = jdbc.sql("""
                        UPDATE deliveries
                        SET status = :status, next_attempt_at = :next, last_error = :lastError,
                            lease_token = NULL, locked_until = NULL, updated_at = :now
                        WHERE id = :id AND lease_token = :token AND status = 'IN_PROGRESS'
                        """)
                .param("status", newStatus.name())
                .param("next", Timestamp.from(nextAttemptAt))
                .param("lastError", storable(lastError))
                .param("now", Timestamp.from(finishedAt))
                .param("id", delivery.deliveryId())
                .param("token", delivery.leaseToken())
                .update();
        boolean stale = updated == 0;

        // The HTTP call really happened, so it is always kept in the history, flagged if stale.
        jdbc.sql("""
                        INSERT INTO delivery_attempts
                            (delivery_id, attempt_number, replay_round, outcome, status_code, error_message,
                             response_body_snippet, duration_ms, stale, started_at, finished_at)
                        VALUES (:id, :attempt, :round, :outcome, :statusCode, :error, :snippet, :durationMs, :stale,
                                :startedAt, :finishedAt)
                        """)
                .param("id", delivery.deliveryId())
                .param("attempt", delivery.attemptNumber())
                .param("round", delivery.replayRound())
                .param("outcome", outcome(verdict).name())
                .param("statusCode", result.statusCode())
                .param("error", storable(result.errorMessage()))
                .param("snippet", storable(result.responseSnippet()))
                .param("durationMs", Duration.between(result.startedAt(), finishedAt).toMillis())
                .param("stale", stale)
                .param("startedAt", Timestamp.from(result.startedAt()))
                .param("finishedAt", Timestamp.from(finishedAt))
                .update();

        if (stale) {
            log.warn("Discarded stale result for delivery {}: its lease had expired and was taken over",
                    delivery.deliveryId());
        }
        return !stale;
    }

    /**
     * Text from outside (response bodies, exception messages) may contain U+0000, which a PostgreSQL text
     * column rejects. Replacing it keeps one odd byte from failing the whole transaction, which would leave
     * the delivery stuck until its lease expired and get it sent again.
     */
    static String storable(String text) {
        return text == null ? null : text.replace((char) 0, '�');
    }

    private static AttemptOutcome outcome(Verdict verdict) {
        return switch (verdict) {
            case SUCCESS -> AttemptOutcome.SUCCESS;
            case RETRYABLE -> AttemptOutcome.RETRYABLE_FAILURE;
            case PERMANENT -> AttemptOutcome.PERMANENT_FAILURE;
        };
    }
}
