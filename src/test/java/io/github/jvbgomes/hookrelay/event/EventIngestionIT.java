package io.github.jvbgomes.hookrelay.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.jayway.jsonpath.JsonPath;
import io.github.jvbgomes.hookrelay.IntegrationTest;
import io.github.jvbgomes.hookrelay.destination.Destination;
import io.github.jvbgomes.hookrelay.destination.DestinationService;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.ResultActions;

class EventIngestionIT extends IntegrationTest {

    private static final String ORDER_PAID = "{\"type\":\"order.paid\",\"payload\":{\"amount\":10}}";

    @Autowired
    private DestinationService destinations;

    private ResultActions postEvent(String key, String body) throws Exception {
        var request = post("/events")
                .header(HttpHeaders.AUTHORIZATION, bearer())
                .contentType(MediaType.APPLICATION_JSON)
                .content(body);
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        return mvc.perform(request);
    }

    private long eventCount() {
        return jdbc.sql("SELECT count(*) FROM events").query(Long.class).single();
    }

    @Test
    void fansOutToMatchingActiveDestinations() throws Exception {
        Destination a = destinations.create("a", "https://a.example.com", List.of());
        Destination b = destinations.create("b", "https://b.example.com", List.of("order.paid"));
        destinations.create("c", "https://c.example.com", List.of("user.created"));
        Destination d = destinations.create("d", "https://d.example.com", List.of());
        destinations.update(d.id(), null, null, null, false);

        postEvent("key-1", ORDER_PAID)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").isNotEmpty())
                .andExpect(jsonPath("$.deliveryIds", hasSize(2)));

        List<UUID> targets = jdbc.sql("SELECT destination_id FROM deliveries").query(UUID.class).list();
        assertThat(targets).containsExactlyInAnyOrder(a.id(), b.id());
        assertThat(jdbc.sql("SELECT DISTINCT status FROM deliveries").query(String.class).list())
                .containsExactly("PENDING");
        assertThat(jdbc.sql("SELECT DISTINCT next_attempt_at FROM deliveries").query(Timestamp.class).single()
                        .toInstant())
                .isEqualTo(clock.instant());
    }

    @Test
    void storesEnvelopeBody() throws Exception {
        postEvent("key-1", ORDER_PAID).andExpect(status().isAccepted());

        assertThat(jdbc.sql("SELECT body FROM events").query(String.class).single())
                .isEqualTo("{\"type\":\"order.paid\",\"timestamp\":\"2027-01-01T00:00:00Z\",\"data\":{\"amount\":10}}");
    }

    @Test
    void replaySameKeySameBodyReturns200() throws Exception {
        destinations.create("a", "https://a.example.com", List.of());
        String first = postEvent("key-1", ORDER_PAID).andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        String second = postEvent("key-1", ORDER_PAID).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat((String) JsonPath.read(second, "$.eventId")).isEqualTo(JsonPath.read(first, "$.eventId"));
        assertThat((List<String>) JsonPath.read(second, "$.deliveryIds"))
                .isEqualTo(JsonPath.read(first, "$.deliveryIds"));
        assertThat(eventCount()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT count(*) FROM deliveries").query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void sameKeyDifferentBodyIs409() throws Exception {
        postEvent("key-1", ORDER_PAID).andExpect(status().isAccepted());

        postEvent("key-1", "{\"type\":\"order.paid\",\"payload\":{\"amount\":99}}")
                .andExpect(status().isConflict());
        assertThat(eventCount()).isEqualTo(1);
    }

    @Test
    void concurrentDuplicatesCreateOneEvent() throws Exception {
        destinations.create("a", "https://a.example.com", List.of());
        destinations.create("b", "https://b.example.com", List.of());
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> results = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 2; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    MockHttpServletResponse response = postEvent("same-key", ORDER_PAID).andReturn().getResponse();
                    return response.getStatus();
                }));
            }
            start.countDown();
            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> f : results) {
                statuses.add(f.get());
            }
            assertThat(statuses).containsExactlyInAnyOrder(202, 200);
        }
        assertThat(eventCount()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT count(*) FROM deliveries").query(Long.class).single()).isEqualTo(2);
    }

    @Test
    void missingIdempotencyKeyIs400() throws Exception {
        postEvent(null, ORDER_PAID).andExpect(status().isBadRequest());
        assertThat(eventCount()).isZero();
    }

    @Test
    void tooLongIdempotencyKeyIs400() throws Exception {
        postEvent("k".repeat(256), ORDER_PAID).andExpect(status().isBadRequest());
        assertThat(eventCount()).isZero();
    }

    @Test
    void malformedJsonIs400() throws Exception {
        postEvent("key-1", "{\"type\":").andExpect(status().isBadRequest());
        assertThat(eventCount()).isZero();
    }

    @Test
    void missingTypeIs400() throws Exception {
        postEvent("key-1", "{\"payload\":{}}").andExpect(status().isBadRequest());
        postEvent("key-2", "{\"type\":\"  \",\"payload\":{}}").andExpect(status().isBadRequest());
        assertThat(eventCount()).isZero();
    }

    @Test
    void missingPayloadIs400() throws Exception {
        postEvent("key-1", "{\"type\":\"order.paid\"}").andExpect(status().isBadRequest());
        assertThat(eventCount()).isZero();
    }

    @Test
    void oversizedBodyIs413() throws Exception {
        String big = "{\"type\":\"big\",\"payload\":\"" + "x".repeat(300 * 1024) + "\"}";
        postEvent("key-1", big).andExpect(status().isPayloadTooLarge());
        assertThat(eventCount()).isZero();
    }

    @Test
    void noMatchingDestinationsStillAccepted() throws Exception {
        postEvent("key-1", ORDER_PAID)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.deliveryIds", hasSize(0)));
    }
}
