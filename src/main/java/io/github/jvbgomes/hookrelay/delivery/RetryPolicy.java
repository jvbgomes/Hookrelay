package io.github.jvbgomes.hookrelay.delivery;

import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Random;
import java.util.random.RandomGenerator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** Decides whether a failed attempt is retried, and how long to wait before the next one. */
@Component
public class RetryPolicy {

    public enum Verdict { SUCCESS, RETRYABLE, PERMANENT }

    private final HookRelayProperties.Delivery config;
    private final RandomGenerator random;

    @Autowired
    public RetryPolicy(HookRelayProperties properties) {
        // java.util.Random is thread-safe and lives in java.base. RandomGenerator.getDefault() would need the
        // jdk.random module on Java 21, which slim JRE images (like the one in our Dockerfile) leave out.
        this(properties, new Random());
    }

    RetryPolicy(HookRelayProperties properties, RandomGenerator random) {
        this.config = properties.delivery();
        this.random = random;
    }

    /**
     * {@code null} means no HTTP response arrived (connection error or timeout): the receiver may be
     * briefly down, so retry. 408/429/5xx are temporary by definition. Any other status (other 4xx,
     * 3xx since redirects are not followed) will not fix itself by retrying.
     */
    public Verdict classify(Integer statusCode) {
        if (statusCode == null) {
            return Verdict.RETRYABLE;
        }
        if (statusCode >= 200 && statusCode < 300) {
            return Verdict.SUCCESS;
        }
        if (statusCode == 408 || statusCode == 429 || statusCode >= 500) {
            return Verdict.RETRYABLE;
        }
        return Verdict.PERMANENT;
    }

    /**
     * Exponential backoff with "equal jitter": the delay doubles per attempt up to the cap, then a random
     * value between half and all of it is chosen, so many failed deliveries do not retry at the same instant.
     * A {@code Retry-After} from the receiver wins when it asks for a longer wait (still capped).
     */
    public Duration backoff(int attemptNumber, Duration retryAfter) {
        long baseMs = config.backoffBase().toMillis();
        long capMs = config.backoffCap().toMillis();
        int exponent = Math.max(0, attemptNumber - 1);
        // Guard against overflow: once the exponent is large the result is the cap anyway.
        long delayMs = exponent >= 31 ? capMs : Math.min(capMs, baseMs * (1L << exponent));

        long half = delayMs / 2;
        long jitteredMs = half + random.nextLong(0, delayMs - half + 1);
        Duration jittered = Duration.ofMillis(jitteredMs);

        if (retryAfter == null) {
            return jittered;
        }
        Duration requested = retryAfter.compareTo(config.backoffCap()) > 0 ? config.backoffCap() : retryAfter;
        return requested.compareTo(jittered) > 0 ? requested : jittered;
    }

    /**
     * Parses a {@code Retry-After} header: either a number of seconds or an HTTP-date.
     * Returns {@code null} for anything unusable; never throws, because a bad header from the
     * receiver must not break delivery.
     */
    public static Duration parseRetryAfter(String header, Instant now) {
        if (header == null || header.isBlank()) {
            return null;
        }
        String value = header.trim();
        try {
            long seconds = Long.parseLong(value);
            return seconds >= 0 ? Duration.ofSeconds(seconds) : null;
        } catch (NumberFormatException notSeconds) {
            // fall through to the HTTP-date form
        }
        try {
            Instant at = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            Duration wait = Duration.between(now, at);
            return wait.isNegative() ? Duration.ZERO : wait;
        } catch (DateTimeParseException notADate) {
            return null;
        }
    }
}
