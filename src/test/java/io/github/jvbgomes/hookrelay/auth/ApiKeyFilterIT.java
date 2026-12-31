package io.github.jvbgomes.hookrelay.auth;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.jvbgomes.hookrelay.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

class ApiKeyFilterIT extends IntegrationTest {

    @Test
    void rejectsMissingKey() throws Exception {
        mvc.perform(get("/destinations"))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"));
    }

    @Test
    void rejectsWrongKey() throws Exception {
        mvc.perform(get("/destinations").header(HttpHeaders.AUTHORIZATION, "Bearer wrong"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void rejectsNonBearerScheme() throws Exception {
        mvc.perform(get("/destinations").header(HttpHeaders.AUTHORIZATION, "Basic " + API_KEY))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void rejectsUnknownPathWithoutKey() throws Exception {
        mvc.perform(get("/actuator/health")).andExpect(status().isUnauthorized());
    }

    @Test
    void acceptsCorrectKey() throws Exception {
        mvc.perform(get("/some-unknown-path").header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isNotFound());
    }
}
