package io.github.jvbgomes.hookrelay.delivery;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.github.jvbgomes.hookrelay.IntegrationTest;
import io.github.jvbgomes.hookrelay.destination.Destination;
import io.github.jvbgomes.hookrelay.destination.DestinationService;
import io.github.jvbgomes.hookrelay.event.EventService;
import io.github.jvbgomes.hookrelay.event.IngestResult;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;

class DeliveryApiIT extends IntegrationTest {

    @RegisterExtension
    static WireMockExtension receiver = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    @Autowired private DeliveryWorker worker;
    @Autowired private DestinationService destinations;
    @Autowired private EventService events;

    private int counter;

    private IngestResult ingest() {
        return events.ingest("key-" + (counter++), "{\"type\":\"t\",\"payload\":{\"n\":1}}");
    }

    private ResultActions getJson(String path) throws Exception {
        return mvc.perform(get(path).header(HttpHeaders.AUTHORIZATION, bearer()));
    }

    private ResultActions retry(UUID id) throws Exception {
        return mvc.perform(MockMvcRequestBuilders.post("/deliveries/" + id + "/retry")
                .header(HttpHeaders.AUTHORIZATION, bearer()));
    }

    @Test
    void getEventShowsDeliveries() throws Exception {
        Destination dest = destinations.create("a", "https://a.example.com", List.of());
        IngestResult result = ingest();

        getJson("/events/" + result.event().id())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(result.event().id().toString()))
                .andExpect(jsonPath("$.type").value("t"))
                .andExpect(jsonPath("$.idempotencyKey").value("key-0"))
                .andExpect(jsonPath("$.deliveries", hasSize(1)))
                .andExpect(jsonPath("$.deliveries[0].destinationId").value(dest.id().toString()))
                .andExpect(jsonPath("$.deliveries[0].status").value("PENDING"))
                .andExpect(jsonPath("$.deliveries[0].attemptCount").value(0));
    }

    @Test
    void unknownEventIs404() throws Exception {
        getJson("/events/" + UUID.randomUUID()).andExpect(status().isNotFound());
    }

    @Test
    void listsDeadLetter() throws Exception {
        receiver.stubFor(post("/gone").willReturn(aResponse().withStatus(404)));
        destinations.create("dead", receiver.baseUrl() + "/gone", List.of());
        ingest();
        ingest();
        worker.runOnce();
        destinations.create("later", "https://later.example.com", List.of());
        ingest(); // goes to both destinations; both deliveries stay PENDING (not sent yet)

        getJson("/deliveries?status=DEAD")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items", hasSize(2)))
                .andExpect(jsonPath("$.items[0].status").value("DEAD"))
                .andExpect(jsonPath("$.items[0].lastError").value("HTTP 404"))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(50));
        getJson("/deliveries").andExpect(jsonPath("$.items", hasSize(4)));
        getJson("/deliveries?size=1&page=1").andExpect(jsonPath("$.items", hasSize(1)));
    }

    @Test
    void invalidListParametersAre400() throws Exception {
        getJson("/deliveries?status=BROKEN").andExpect(status().isBadRequest());
        getJson("/deliveries?size=0").andExpect(status().isBadRequest());
        getJson("/deliveries?size=201").andExpect(status().isBadRequest());
        getJson("/deliveries?page=-1").andExpect(status().isBadRequest());
    }

    @Test
    void deliveryDetailHasAttemptHistory() throws Exception {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(500).withBody("boom")));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest().deliveryIds().getFirst();
        worker.runOnce();

        getJson("/deliveries/" + id)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id.toString()))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.attemptCount").value(1))
                .andExpect(jsonPath("$.replayRound").value(0))
                .andExpect(jsonPath("$.lastError").value("HTTP 500"))
                .andExpect(jsonPath("$.nextAttemptAt").isNotEmpty())
                .andExpect(jsonPath("$.attempts", hasSize(1)))
                .andExpect(jsonPath("$.attempts[0].attemptNumber").value(1))
                .andExpect(jsonPath("$.attempts[0].outcome").value("RETRYABLE_FAILURE"))
                .andExpect(jsonPath("$.attempts[0].statusCode").value(500))
                .andExpect(jsonPath("$.attempts[0].responseBodySnippet").value("boom"))
                .andExpect(jsonPath("$.attempts[0].stale").value(false))
                .andExpect(jsonPath("$.secret").doesNotExist())
                .andExpect(jsonPath("$.url").doesNotExist());
    }

    @Test
    void unknownDeliveryIs404() throws Exception {
        getJson("/deliveries/" + UUID.randomUUID()).andExpect(status().isNotFound());
    }

    @Test
    void manualRetryRequeuesDead() throws Exception {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(410)));
        destinations.create("a", receiver.baseUrl() + "/hook", List.of());
        UUID id = ingest().deliveryIds().getFirst();
        worker.runOnce();
        getJson("/deliveries/" + id).andExpect(jsonPath("$.status").value("DEAD"));

        clock.advance(Duration.ofMinutes(5));
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(200)));
        retry(id)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.attemptCount").value(0))
                .andExpect(jsonPath("$.replayRound").value(1));
        worker.runOnce();

        getJson("/deliveries/" + id)
                .andExpect(jsonPath("$.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.attempts", hasSize(2)))
                .andExpect(jsonPath("$.attempts[0].replayRound").value(0))
                .andExpect(jsonPath("$.attempts[0].outcome").value("PERMANENT_FAILURE"))
                .andExpect(jsonPath("$.attempts[1].replayRound").value(1))
                .andExpect(jsonPath("$.attempts[1].attemptNumber").value(1))
                .andExpect(jsonPath("$.attempts[1].outcome").value("SUCCESS"));
    }

    @Test
    void retryNonDeadIs409() throws Exception {
        destinations.create("a", "https://a.example.com", List.of());
        UUID id = ingest().deliveryIds().getFirst();

        retry(id).andExpect(status().isConflict());
    }

    @Test
    void retryUnknownIs404() throws Exception {
        retry(UUID.randomUUID()).andExpect(status().isNotFound());
    }
}
