package io.github.jvbgomes.hookrelay.delivery;

import java.time.Duration;
import java.time.Instant;

/**
 * What happened when one request was sent. {@code statusCode} is null when no HTTP response arrived
 * (connection refused, DNS failure, timeout); {@code errorMessage} then says why.
 */
public record SendResult(
        Integer statusCode,
        String errorMessage,
        String responseSnippet,
        Duration retryAfter,
        Instant startedAt,
        Instant finishedAt) {}
