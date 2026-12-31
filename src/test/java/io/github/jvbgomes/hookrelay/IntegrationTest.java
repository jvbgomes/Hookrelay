package io.github.jvbgomes.hookrelay;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Base class for tests that need the full application and a real PostgreSQL.
 * All subclasses share one Spring context, and therefore one database container.
 */
@SpringBootTest(properties = {
    "hookrelay.api-key=" + IntegrationTest.API_KEY,
    "hookrelay.worker.enabled=false"
})
@Import(TestcontainersConfiguration.class)
public abstract class IntegrationTest {

    /** Public test-only value, never used outside tests. */
    protected static final String API_KEY = "test-key-0123456789abcdef0123456789";

    @Autowired
    protected JdbcClient jdbc;

    @Autowired
    protected MutableClock clock;

    @BeforeEach
    void resetDatabaseAndClock() {
        jdbc.sql("TRUNCATE delivery_attempts, deliveries, events, destinations CASCADE").update();
        clock.setInstant(MutableClock.START);
    }
}
