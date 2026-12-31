package io.github.jvbgomes.hookrelay.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.jvbgomes.hookrelay.TestProperties;
import io.github.jvbgomes.hookrelay.delivery.RetryPolicy.Verdict;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.random.RandomGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    /** Always picks the smallest jitter. */
    private static final RandomGenerator LOW = new RandomGenerator() {
        @Override public long nextLong() { return 0; }
        @Override public long nextLong(long origin, long bound) { return origin; }
    };

    /** Always picks the largest jitter. */
    private static final RandomGenerator HIGH = new RandomGenerator() {
        @Override public long nextLong() { return 0; }
        @Override public long nextLong(long origin, long bound) { return bound - 1; }
    };

    private final RetryPolicy low = new RetryPolicy(TestProperties.defaults(), LOW);
    private final RetryPolicy high = new RetryPolicy(TestProperties.defaults(), HIGH);

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
        "200, SUCCESS", "204, SUCCESS",
        "301, PERMANENT", "400, PERMANENT", "404, PERMANENT",
        "408, RETRYABLE", "429, RETRYABLE", "500, RETRYABLE", "503, RETRYABLE",
        "null, RETRYABLE"
    })
    void classifies(Integer statusCode, Verdict expected) {
        assertThat(low.classify(statusCode)).isEqualTo(expected);
    }

    @Test
    void backoffDoublesWithEqualJitter() {
        assertThat(low.backoff(1, null)).isEqualTo(Duration.ofSeconds(5));
        assertThat(high.backoff(1, null)).isEqualTo(Duration.ofSeconds(10));
        assertThat(low.backoff(2, null)).isEqualTo(Duration.ofSeconds(10));
        assertThat(high.backoff(2, null)).isEqualTo(Duration.ofSeconds(20));
        assertThat(low.backoff(9, null)).isEqualTo(Duration.ofSeconds(1280));
        assertThat(high.backoff(9, null)).isEqualTo(Duration.ofSeconds(2560));
    }

    @Test
    void backoffIsCapped() {
        assertThat(low.backoff(10, null)).isEqualTo(Duration.ofSeconds(1800));
        assertThat(high.backoff(10, null)).isEqualTo(Duration.ofSeconds(3600));
        assertThat(high.backoff(100, null)).isLessThanOrEqualTo(Duration.ofHours(1));
    }

    @Test
    void retryAfterWinsWhenLarger() {
        assertThat(low.backoff(1, Duration.ofSeconds(120))).isEqualTo(Duration.ofSeconds(120));
        assertThat(low.backoff(1, Duration.ofSeconds(2))).isEqualTo(Duration.ofSeconds(5));
        assertThat(low.backoff(1, Duration.ofHours(5))).isEqualTo(Duration.ofHours(1));
    }

    @Test
    void parsesRetryAfter() {
        Instant now = Instant.parse("2027-01-01T00:00:00Z");
        String in30s = DateTimeFormatter.RFC_1123_DATE_TIME.format(now.plusSeconds(30).atZone(ZoneOffset.UTC));
        String past = DateTimeFormatter.RFC_1123_DATE_TIME.format(now.minusSeconds(30).atZone(ZoneOffset.UTC));

        assertThat(RetryPolicy.parseRetryAfter("120", now)).isEqualTo(Duration.ofSeconds(120));
        assertThat(RetryPolicy.parseRetryAfter(in30s, now)).isEqualTo(Duration.ofSeconds(30));
        assertThat(RetryPolicy.parseRetryAfter(past, now)).isEqualTo(Duration.ZERO);
        assertThat(RetryPolicy.parseRetryAfter("-5", now)).isNull();
        assertThat(RetryPolicy.parseRetryAfter("soon", now)).isNull();
        assertThat(RetryPolicy.parseRetryAfter("", now)).isNull();
        assertThat(RetryPolicy.parseRetryAfter(null, now)).isNull();
    }

    @Test
    void productionRandomComesFromJavaBase() throws Exception {
        // Slim JRE images (e.g. eclipse-temurin:21-jre-alpine) ship without the jdk.random module,
        // so the default generator must not depend on it or the application fails to start.
        RetryPolicy production = new RetryPolicy(TestProperties.defaults());
        var field = RetryPolicy.class.getDeclaredField("random");
        field.setAccessible(true);

        assertThat(field.get(production).getClass().getModule().getName()).isEqualTo("java.base");
    }
}
