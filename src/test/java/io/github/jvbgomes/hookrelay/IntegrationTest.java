package io.github.jvbgomes.hookrelay;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Base class for tests that need the full application and a real PostgreSQL.
 * All subclasses share one Spring context, and therefore one database container.
 */
@SpringBootTest(properties = {
    "hookrelay.api-key=" + IntegrationTest.API_KEY,
    "hookrelay.worker.enabled=false"
})
@Import(TestcontainersConfiguration.class)
@AutoConfigureMockMvc
public abstract class IntegrationTest {

    /** Public test-only value, never used outside tests. */
    protected static final String API_KEY = "test-key-0123456789abcdef0123456789";

    @Autowired
    protected JdbcClient jdbc;

    @Autowired
    protected MutableClock clock;

    @Autowired
    protected MockMvc mvc;

    /** Value for the Authorization header that the API accepts in tests. */
    protected static String bearer() {
        return "Bearer " + API_KEY;
    }

    @BeforeEach
    void resetDatabaseAndClock() {
        jdbc.sql("TRUNCATE delivery_attempts, deliveries, events, destinations CASCADE").update();
        clock.setInstant(MutableClock.START);
    }
}
