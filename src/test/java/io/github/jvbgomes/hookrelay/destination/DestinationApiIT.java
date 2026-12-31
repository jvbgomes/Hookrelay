package io.github.jvbgomes.hookrelay.destination;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.jayway.jsonpath.JsonPath;
import io.github.jvbgomes.hookrelay.IntegrationTest;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

class DestinationApiIT extends IntegrationTest {

    private String create(String name, String url) throws Exception {
        String json = mvc.perform(post("/destinations")
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"%s\",\"url\":\"%s\"}".formatted(name, url)))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return JsonPath.read(json, "$.id");
    }

    @Test
    void createReturnsSecretOnce() throws Exception {
        mvc.perform(post("/destinations")
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"billing\",\"url\":\"https://example.com/hook\",\"eventTypes\":[\"order.paid\"]}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.secret").value(startsWith("whsec_")))
                .andExpect(jsonPath("$.name").value("billing"))
                .andExpect(jsonPath("$.eventTypes[0]").value("order.paid"))
                .andExpect(jsonPath("$.active").value(true));

        String id = jdbc.sql("SELECT id::text FROM destinations").query(String.class).single();
        mvc.perform(get("/destinations/" + id).header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.url").value("https://example.com/hook"))
                .andExpect(jsonPath("$.secret").doesNotExist());
    }

    @Test
    void listAndGet() throws Exception {
        create("a", "https://a.example.com");
        clock.advance(Duration.ofSeconds(1)); // the list is ordered by creation time
        create("b", "http://localhost:9000/hook");

        mvc.perform(get("/destinations").header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].name").value("a"))
                .andExpect(jsonPath("$[0].secret").doesNotExist());
    }

    @ParameterizedTest
    @ValueSource(strings = {"ftp://x", "not a url", "/relative"})
    void rejectsInvalidUrl(String url) throws Exception {
        mvc.perform(post("/destinations")
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"x\",\"url\":\"%s\"}".formatted(url)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("url must be an absolute http(s) URL"));
    }

    @Test
    void rejectsMissingName() throws Exception {
        mvc.perform(post("/destinations")
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://example.com\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void patchUpdatesOnlyGivenFields() throws Exception {
        String id = create("orders", "https://example.com/orders");

        mvc.perform(patch("/destinations/" + id)
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"active\":false}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("orders"))
                .andExpect(jsonPath("$.url").value("https://example.com/orders"))
                .andExpect(jsonPath("$.active").value(false));
    }

    @Test
    void patchValidatesUrl() throws Exception {
        String id = create("orders", "https://example.com/orders");

        mvc.perform(patch("/destinations/" + id)
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"ftp://x\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void unknownIdIs404() throws Exception {
        mvc.perform(get("/destinations/00000000-0000-0000-0000-000000000000")
                        .header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isNotFound());
        mvc.perform(patch("/destinations/00000000-0000-0000-0000-000000000000")
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"active\":false}"))
                .andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @ValueSource(strings = {"[null]", "[\"order.paid\", null]", "[\"  \"]"})
    void rejectsNullOrBlankEventTypes(String eventTypes) throws Exception {
        mvc.perform(post("/destinations")
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"x\",\"url\":\"https://x.example.com\",\"eventTypes\":%s}".formatted(eventTypes)))
                .andExpect(status().isBadRequest());
        String id = create("ok", "https://ok.example.com");
        mvc.perform(patch("/destinations/" + id)
                        .header(HttpHeaders.AUTHORIZATION, bearer())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventTypes\":%s}".formatted(eventTypes)))
                .andExpect(status().isBadRequest());

        mvc.perform(get("/destinations").header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)));
    }
}
