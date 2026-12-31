package io.github.jvbgomes.hookrelay.delivery;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.github.jvbgomes.hookrelay.IntegrationTest;
import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import io.github.jvbgomes.hookrelay.destination.DestinationService;
import io.github.jvbgomes.hookrelay.event.EventService;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;

class DeliveryWorkerIT extends IntegrationTest {

    @RegisterExtension
    static WireMockExtension receiver = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    @Autowired private DeliveryWorker worker;
    @Autowired private DeliveryClaimer claimer;
    @Autowired private DeliverySender sender;
    @Autowired private ResultRecorder recorder;
    @Autowired private HookRelayProperties properties;
    @Autowired private DestinationService destinations;
    @Autowired private EventService events;

    private int eventCounter;

    private UUID ingest() {
        return events.ingest("key-" + (eventCounter++), "{\"type\":\"t\",\"payload\":{}}").deliveryIds().getFirst();
    }

    private String status(UUID id) {
        return jdbc.sql("SELECT status FROM deliveries WHERE id = :id").param("id", id).query(String.class).single();
    }

    private List<String> outcomes(UUID id) {
        return jdbc.sql("SELECT outcome FROM delivery_attempts WHERE delivery_id = :id ORDER BY started_at, seq")
                .param("id", id).query(String.class).list();
    }

    private List<LoggedRequest> received() {
        return receiver.findAll(postRequestedFor(urlEqualTo("/hook")));
    }

    @Test
    void deliversEndToEnd() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(204)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest();

        assertThat(worker.runOnce()).isEqualTo(1);

        assertThat(status(id)).isEqualTo("SUCCEEDED");
        assertThat(received()).hasSize(1);
        assertThat(received().getFirst().getHeader("webhook-id")).isEqualTo(id.toString());
        assertThat(received().getFirst().getHeader("webhook-signature")).startsWith("v1,");
    }

    @Test
    void retriesUntilSuccess() {
        receiver.stubFor(post("/hook").inScenario("flaky").whenScenarioStateIs(STARTED)
                .willReturn(aResponse().withStatus(500)).willSetStateTo("second"));
        receiver.stubFor(post("/hook").inScenario("flaky").whenScenarioStateIs("second")
                .willReturn(aResponse().withStatus(500)).willSetStateTo("third"));
        receiver.stubFor(post("/hook").inScenario("flaky").whenScenarioStateIs("third")
                .willReturn(aResponse().withStatus(200)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest();

        for (int i = 0; i < 3; i++) {
            worker.runOnce();
            clock.advance(Duration.ofHours(1));
        }

        assertThat(status(id)).isEqualTo("SUCCEEDED");
        assertThat(outcomes(id)).containsExactly("RETRYABLE_FAILURE", "RETRYABLE_FAILURE", "SUCCESS");
        assertThat(received()).extracting(r -> r.getHeader("webhook-id")).containsOnly(id.toString()).hasSize(3);
    }

    @Test
    void notDueYetIsNotRetriedEarly() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(500)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        ingest();

        worker.runOnce();
        clock.advance(Duration.ofSeconds(4)); // first backoff is at least 5 s

        assertThat(worker.runOnce()).isZero();
        assertThat(received()).hasSize(1);
    }

    @Test
    void exhaustsToDead() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(503)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest();

        for (int i = 0; i < 15; i++) {
            worker.runOnce();
            clock.advance(Duration.ofHours(1));
        }

        assertThat(status(id)).isEqualTo("DEAD");
        assertThat(outcomes(id)).hasSize(12).containsOnly("RETRYABLE_FAILURE");
        assertThat(received()).hasSize(12);
    }

    @Test
    void twoWorkersDeliverEachExactlyOnce() throws Exception {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(200)));
        for (int i = 0; i < 4; i++) {
            destinations.create("d" + i, receiver.baseUrl() + "/hook", List.of());
        }
        for (int i = 0; i < 10; i++) {
            ingest();
        }
        CountDownLatch start = new CountDownLatch(1);
        Runnable drain = () -> {
            try {
                start.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            // Bounded, so a delivery parked in PENDING (frozen clock) fails the test instead of hanging it.
            for (int i = 0; i < 200
                    && jdbc.sql("SELECT count(*) FROM deliveries WHERE status <> 'SUCCEEDED'").query(Long.class).single() > 0;
                    i++) {
                worker.runOnce();
            }
        };

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> a = pool.submit(drain);
            Future<?> b = pool.submit(drain);
            start.countDown();
            a.get();
            b.get();
        }

        assertThat(received()).hasSize(40);
        assertThat(received()).extracting(r -> r.getHeader("webhook-id")).doesNotHaveDuplicates();
        assertThat(jdbc.sql("SELECT count(*) FROM delivery_attempts").query(Long.class).single()).isEqualTo(40);
    }

    @Test
    void workerCrashMidSendIsRecovered() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(200)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest();

        // Worker A claims the delivery and then "crashes": it never sends or records anything.
        ClaimedDelivery claimedByA = claimer.claim(10).getFirst();
        assertThat(worker.runOnce()).as("still leased to A").isZero();

        // After the 60 s lease, worker B takes over and delivers.
        clock.advance(Duration.ofSeconds(61));
        assertThat(worker.runOnce()).isEqualTo(1);
        assertThat(status(id)).isEqualTo("SUCCEEDED");
        assertThat(received()).hasSize(1);
        assertThat(outcomes(id)).containsExactly("LEASE_EXPIRED", "SUCCESS");

        // A comes back from the dead with a result: it is rejected and kept only as history.
        clock.advance(Duration.ofSeconds(1));
        SendResult lateResult = new SendResult(500, null, null, null, clock.instant(), clock.instant());
        assertThat(recorder.record(claimedByA, lateResult)).isFalse();
        assertThat(status(id)).isEqualTo("SUCCEEDED");
        assertThat(jdbc.sql("""
                        SELECT stale FROM delivery_attempts WHERE delivery_id = :id ORDER BY started_at DESC, seq DESC LIMIT 1
                        """).param("id", id).query(Boolean.class).single()).isTrue();
    }

    @Test
    void oneFailingDeliveryDoesNotBreakBatch() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(200)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID broken = ingest();
        UUID ok1 = ingest();
        UUID ok2 = ingest();
        DeliverySender failsForOne = new DeliverySender(null, clock, properties) {
            @Override
            public SendResult send(ClaimedDelivery delivery) {
                if (delivery.deliveryId().equals(broken)) {
                    throw new IllegalStateException("unexpected bug");
                }
                return sender.send(delivery);
            }
        };
        DeliveryWorker faultyWorker = new DeliveryWorker(claimer, failsForOne, recorder, properties);

        assertThat(faultyWorker.runOnce()).isEqualTo(3);

        assertThat(status(ok1)).isEqualTo("SUCCEEDED");
        assertThat(status(ok2)).isEqualTo("SUCCEEDED");
        assertThat(status(broken)).isEqualTo("IN_PROGRESS");

        clock.advance(Duration.ofSeconds(61));
        worker.runOnce();
        assertThat(status(broken)).isEqualTo("SUCCEEDED");
        assertThat(outcomes(broken)).containsExactly("LEASE_EXPIRED", "SUCCESS");
    }

    @Test
    void responseBodyWithNulByteIsRecorded() {
        // PostgreSQL text cannot store U+0000; a binary 2xx body must not break recording.
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(200)
                .withBody(new byte[] {'o', 'k', 0x00, (byte) 0xFF, 'x'})));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest();

        worker.runOnce();

        assertThat(status(id)).isEqualTo("SUCCEEDED");
        assertThat(outcomes(id)).containsExactly("SUCCESS");
        assertThat(received()).hasSize(1);
        assertThat(jdbc.sql("SELECT response_body_snippet FROM delivery_attempts").query(String.class).single())
                .startsWith("ok").doesNotContain("\u0000");
    }
}
