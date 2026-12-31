package io.github.jvbgomes.hookrelay.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.jvbgomes.hookrelay.IntegrationTest;
import io.github.jvbgomes.hookrelay.destination.Destination;
import io.github.jvbgomes.hookrelay.destination.DestinationService;
import io.github.jvbgomes.hookrelay.event.EventService;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class DeliveryClaimerIT extends IntegrationTest {

    @Autowired private DeliveryClaimer claimer;
    @Autowired private DestinationService destinations;
    @Autowired private EventService events;

    private int eventCounter;

    /** Ingests one event; returns its single delivery id (one destination must exist). */
    private UUID newDelivery() {
        return events.ingest("key-" + (eventCounter++), "{\"type\":\"t\",\"payload\":{}}").deliveryIds().getFirst();
    }

    private String status(UUID deliveryId) {
        return jdbc.sql("SELECT status FROM deliveries WHERE id = :id").param("id", deliveryId)
                .query(String.class).single();
    }

    private List<String> outcomes(UUID deliveryId) {
        return jdbc.sql("SELECT outcome FROM delivery_attempts WHERE delivery_id = :id ORDER BY started_at, seq")
                .param("id", deliveryId).query(String.class).list();
    }

    @Test
    void claimsOnlyDuePending() {
        destinations.create("a", "https://a.example.com", List.of());
        UUID id = newDelivery();
        jdbc.sql("UPDATE deliveries SET next_attempt_at = :t").param("t", Timestamp.from(clock.instant().plusSeconds(30)))
                .update();

        assertThat(claimer.claim(10)).isEmpty();

        clock.advance(Duration.ofSeconds(30));
        assertThat(claimer.claim(10)).extracting(ClaimedDelivery::deliveryId).containsExactly(id);
    }

    @Test
    void claimSetsLease() {
        Destination dest = destinations.create("a", "https://a.example.com/hook", List.of());
        UUID id = newDelivery();

        ClaimedDelivery claimed = claimer.claim(10).getFirst();

        assertThat(claimed.deliveryId()).isEqualTo(id);
        assertThat(claimed.attemptNumber()).isEqualTo(1);
        assertThat(claimed.replayRound()).isZero();
        assertThat(claimed.url()).isEqualTo("https://a.example.com/hook");
        assertThat(claimed.secret()).isEqualTo(dest.secret());
        assertThat(claimed.body()).startsWith("{\"type\":\"t\"");
        var row = jdbc.sql("SELECT status, lease_token, locked_until, attempt_count FROM deliveries WHERE id = :id")
                .param("id", id).query().singleRow();
        assertThat(row.get("status")).isEqualTo("IN_PROGRESS");
        assertThat(row.get("lease_token")).isEqualTo(claimed.leaseToken());
        assertThat(((Timestamp) row.get("locked_until")).toInstant()).isEqualTo(clock.instant().plusSeconds(60));
        assertThat(row.get("attempt_count")).isEqualTo(1);
    }

    @Test
    void claimedRowIsNotClaimedAgainBeforeLeaseExpires() {
        destinations.create("a", "https://a.example.com", List.of());
        newDelivery();
        claimer.claim(10);

        clock.advance(Duration.ofSeconds(59));
        assertThat(claimer.claim(10)).isEmpty();
    }

    @Test
    void expiredLeaseIsReclaimedWithLeaseExpiredAttempt() {
        destinations.create("a", "https://a.example.com", List.of());
        UUID id = newDelivery();
        ClaimedDelivery first = claimer.claim(10).getFirst();

        clock.advance(Duration.ofSeconds(61));
        List<ClaimedDelivery> second = claimer.claim(10);

        assertThat(second).hasSize(1);
        assertThat(second.getFirst().leaseToken()).isNotEqualTo(first.leaseToken());
        assertThat(second.getFirst().attemptNumber()).isEqualTo(2);
        assertThat(outcomes(id)).containsExactly("LEASE_EXPIRED");
        assertThat(jdbc.sql("SELECT attempt_number FROM delivery_attempts").query(Integer.class).single()).isEqualTo(1);
    }

    @Test
    void expiredLeaseOnFinalAttemptGoesDead() {
        destinations.create("a", "https://a.example.com", List.of());
        UUID id = newDelivery();
        jdbc.sql("""
                UPDATE deliveries SET status = 'IN_PROGRESS', attempt_count = 12,
                    lease_token = gen_random_uuid(), locked_until = :t
                """).param("t", Timestamp.from(clock.instant().minusSeconds(1))).update();

        assertThat(claimer.claim(10)).isEmpty();

        assertThat(status(id)).isEqualTo("DEAD");
        assertThat(outcomes(id)).containsExactly("LEASE_EXPIRED");
        assertThat(jdbc.sql("SELECT lease_token FROM deliveries").query(UUID.class).optional()).isEmpty();
        assertThat(jdbc.sql("SELECT last_error FROM deliveries").query(String.class).single())
                .isEqualTo("lease expired on final attempt");
    }

    @Test
    void twoConcurrentClaimersGetDisjointSets() throws Exception {
        for (int i = 0; i < 5; i++) {
            destinations.create("d" + i, "https://d" + i + ".example.com", List.of());
        }
        for (int i = 0; i < 10; i++) {
            events.ingest("key-" + i, "{\"type\":\"t\",\"payload\":{}}");
        }
        CountDownLatch start = new CountDownLatch(1);
        Set<UUID> a;
        Set<UUID> b;
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<List<ClaimedDelivery>> fa = pool.submit(() -> { start.await(); return claimer.claim(30); });
            Future<List<ClaimedDelivery>> fb = pool.submit(() -> { start.await(); return claimer.claim(30); });
            start.countDown();
            a = ids(fa.get());
            b = ids(fb.get());
        }

        assertThat(a).doesNotContainAnyElementsOf(b);
        Set<UUID> union = new HashSet<>(a);
        union.addAll(b);
        assertThat(union).hasSize(50);
    }

    @Test
    void claimUsesCurrentDestinationUrl() {
        Destination dest = destinations.create("a", "https://old.example.com", List.of());
        UUID id = newDelivery();
        destinations.update(dest.id(), null, "https://new.example.com", null, false);

        List<ClaimedDelivery> claimed = claimer.claim(10);

        assertThat(claimed).extracting(ClaimedDelivery::deliveryId).containsExactly(id);
        assertThat(claimed.getFirst().url()).isEqualTo("https://new.example.com");
    }

    @Test
    void batchSizeIsRespected() {
        destinations.create("a", "https://a.example.com", List.of());
        for (int i = 0; i < 5; i++) {
            newDelivery();
        }

        assertThat(claimer.claim(3)).hasSize(3);
        assertThat(claimer.claim(3)).hasSize(2);
    }

    private static Set<UUID> ids(List<ClaimedDelivery> claimed) {
        Set<UUID> ids = new HashSet<>();
        claimed.forEach(c -> ids.add(c.deliveryId()));
        return ids;
    }
}
