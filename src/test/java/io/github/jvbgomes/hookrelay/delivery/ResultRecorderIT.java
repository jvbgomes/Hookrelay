package io.github.jvbgomes.hookrelay.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.jvbgomes.hookrelay.IntegrationTest;
import io.github.jvbgomes.hookrelay.destination.DestinationService;
import io.github.jvbgomes.hookrelay.event.EventService;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ResultRecorderIT extends IntegrationTest {

    @Autowired private ResultRecorder recorder;
    @Autowired private DeliveryClaimer claimer;
    @Autowired private DestinationService destinations;
    @Autowired private EventService events;

    private UUID deliveryId;

    @BeforeEach
    void oneDelivery() {
        destinations.create("a", "https://a.example.com", List.of());
        deliveryId = events.ingest("key-1", "{\"type\":\"t\",\"payload\":{}}").deliveryIds().getFirst();
    }

    private SendResult http(int status, Instant started, Duration took) {
        return new SendResult(status, null, "body", null, started, started.plus(took));
    }

    private Map<String, Object> delivery() {
        return jdbc.sql("SELECT * FROM deliveries WHERE id = :id").param("id", deliveryId).query().singleRow();
    }

    private List<Map<String, Object>> attempts() {
        return jdbc.sql("SELECT * FROM delivery_attempts WHERE delivery_id = :id ORDER BY started_at, seq")
                .param("id", deliveryId).query().listOfRows();
    }

    @Test
    void successMarksSucceeded() {
        ClaimedDelivery claimed = claimer.claim(10).getFirst();

        boolean recorded = recorder.record(claimed, http(200, clock.instant(), Duration.ofMillis(150)));

        assertThat(recorded).isTrue();
        Map<String, Object> d = delivery();
        assertThat(d.get("status")).isEqualTo("SUCCEEDED");
        assertThat(d.get("lease_token")).isNull();
        assertThat(d.get("locked_until")).isNull();
        assertThat(d.get("last_error")).isNull();
        Map<String, Object> attempt = attempts().getFirst();
        assertThat(attempt.get("outcome")).isEqualTo("SUCCESS");
        assertThat(attempt.get("status_code")).isEqualTo(200);
        assertThat(attempt.get("duration_ms")).isEqualTo(150L);
        assertThat(attempt.get("attempt_number")).isEqualTo(1);
        assertThat(attempt.get("response_body_snippet")).isEqualTo("body");
        assertThat(attempt.get("stale")).isEqualTo(false);
    }

    @Test
    void retryableSchedulesNextAttempt() {
        ClaimedDelivery claimed = claimer.claim(10).getFirst();
        Instant finished = clock.instant();

        recorder.record(claimed, http(500, finished, Duration.ZERO));

        Map<String, Object> d = delivery();
        assertThat(d.get("status")).isEqualTo("PENDING");
        assertThat(d.get("last_error")).isEqualTo("HTTP 500");
        assertThat(((Timestamp) d.get("next_attempt_at")).toInstant())
                .isBetween(finished.plusSeconds(5), finished.plusSeconds(10));
        assertThat(attempts().getFirst().get("outcome")).isEqualTo("RETRYABLE_FAILURE");
    }

    @Test
    void networkErrorIsRetryableWithMessage() {
        ClaimedDelivery claimed = claimer.claim(10).getFirst();

        recorder.record(claimed, new SendResult(null, "ConnectException: refused", null, null,
                clock.instant(), clock.instant()));

        assertThat(delivery().get("status")).isEqualTo("PENDING");
        assertThat(delivery().get("last_error")).isEqualTo("ConnectException: refused");
        assertThat(attempts().getFirst().get("status_code")).isNull();
    }

    @Test
    void permanentGoesDead() {
        ClaimedDelivery claimed = claimer.claim(10).getFirst();

        recorder.record(claimed, http(404, clock.instant(), Duration.ZERO));

        assertThat(delivery().get("status")).isEqualTo("DEAD");
        assertThat(attempts().getFirst().get("outcome")).isEqualTo("PERMANENT_FAILURE");
    }

    @Test
    void retryableOnLastAttemptGoesDead() {
        jdbc.sql("UPDATE deliveries SET attempt_count = 11").update();
        ClaimedDelivery claimed = claimer.claim(10).getFirst();
        assertThat(claimed.attemptNumber()).isEqualTo(12);

        recorder.record(claimed, http(503, clock.instant(), Duration.ZERO));

        assertThat(delivery().get("status")).isEqualTo("DEAD");
        assertThat(attempts().getFirst().get("outcome")).isEqualTo("RETRYABLE_FAILURE");
    }

    @Test
    void staleResultDoesNotOverwrite() {
        Instant workerAStarted = clock.instant();
        ClaimedDelivery workerA = claimer.claim(10).getFirst();
        clock.advance(Duration.ofSeconds(61));               // worker A is stuck; its lease expires
        ClaimedDelivery workerB = claimer.claim(10).getFirst();
        clock.advance(Duration.ofSeconds(1));
        assertThat(recorder.record(workerB, http(200, clock.instant(), Duration.ZERO))).isTrue();

        // Worker A finally comes back with a late result.
        boolean recorded = recorder.record(workerA, http(500, workerAStarted, Duration.ofSeconds(62)));

        assertThat(recorded).isFalse();
        assertThat(delivery().get("status")).isEqualTo("SUCCEEDED");
        assertThat(attempts()).extracting(a -> a.get("outcome") + "/" + a.get("stale"))
                .containsExactly("RETRYABLE_FAILURE/true", "LEASE_EXPIRED/false", "SUCCESS/false");
    }

    @Test
    void staleResultWhileNewOwnerStillSendingIsIgnored() {
        ClaimedDelivery workerA = claimer.claim(10).getFirst();
        clock.advance(Duration.ofSeconds(61));
        ClaimedDelivery workerB = claimer.claim(10).getFirst(); // B now owns the lease and is still sending

        boolean recorded = recorder.record(workerA, http(200, clock.instant(), Duration.ZERO));

        assertThat(recorded).isFalse();
        Map<String, Object> d = delivery();
        assertThat(d.get("status")).isEqualTo("IN_PROGRESS");
        assertThat(d.get("lease_token")).isEqualTo(workerB.leaseToken());
    }
}
