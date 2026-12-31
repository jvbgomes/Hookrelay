package io.github.jvbgomes.hookrelay.delivery;

import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import io.github.jvbgomes.hookrelay.signing.WebhookSigner;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.springframework.stereotype.Component;

/**
 * Sends one signed HTTP request. Runs outside any database transaction and never throws for network
 * problems: every outcome becomes a {@link SendResult} that the recorder can store.
 */
@Component
public class DeliverySender {

    static final int MAX_SNIPPET_BYTES = 1024;

    private final HttpClient client;
    private final Clock clock;
    private final Duration requestTimeout;

    public DeliverySender(HttpClient client, Clock clock, HookRelayProperties properties) {
        this.client = client;
        this.clock = clock;
        this.requestTimeout = properties.delivery().requestTimeout();
    }

    public SendResult send(ClaimedDelivery delivery) {
        Instant startedAt = clock.instant();
        long startNanos = System.nanoTime();
        String msgId = delivery.deliveryId().toString();
        long timestamp = startedAt.getEpochSecond();

        HttpRequest request;
        try {
            request = HttpRequest.newBuilder(URI.create(delivery.url()))
                    .timeout(requestTimeout)
                    .header("Content-Type", "application/json")
                    .header("User-Agent", "HookRelay/1.0")
                    .header("webhook-id", msgId)
                    .header("webhook-timestamp", String.valueOf(timestamp))
                    .header("webhook-signature", WebhookSigner.sign(delivery.secret(), msgId, timestamp, delivery.body()))
                    .POST(HttpRequest.BodyPublishers.ofString(delivery.body(), StandardCharsets.UTF_8))
                    .build();
        } catch (IllegalArgumentException e) {
            return failure("Invalid request: " + e.getMessage(), startedAt);
        }

        try {
            // request.timeout() covers the wait for the response headers...
            HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            // ...and the remaining time bounds reading the body, so the whole call stays shorter than the lease.
            Duration timeLeft = requestTimeout.minusNanos(System.nanoTime() - startNanos);
            String snippet = readSnippet(response.body(), timeLeft);
            Duration retryAfter = RetryPolicy.parseRetryAfter(
                    response.headers().firstValue("Retry-After").orElse(null), clock.instant());
            return new SendResult(response.statusCode(), null, snippet, retryAfter, startedAt, clock.instant());
        } catch (IOException e) {
            return failure(describe(e), startedAt);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return failure("Interrupted while sending", startedAt);
        }
    }

    /** "ConnectException", or "HttpTimeoutException: request timed out" when there is a message. */
    private static String describe(IOException e) {
        String name = e.getClass().getSimpleName();
        return e.getMessage() == null ? name : name + ": " + e.getMessage();
    }

    private SendResult failure(String message, Instant startedAt) {
        return new SendResult(null, message, null, null, startedAt, clock.instant());
    }

    /**
     * Reads at most 1 KB of the response, for the attempt history. A watchdog closes the stream when time
     * runs out, so a receiver that sends its body very slowly cannot hold the worker past the lease.
     */
    private static String readSnippet(InputStream body, Duration timeLeft) {
        Thread watchdog = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(timeLeft.isNegative() ? Duration.ZERO : timeLeft);
                body.close();
            } catch (InterruptedException | IOException ignored) {
                // finished in time, or already closed
            }
        });
        try (body) {
            return decode(body.readNBytes(MAX_SNIPPET_BYTES));
        } catch (IOException e) {
            return null; // cut off by the watchdog or a broken connection; the status code is what matters
        } finally {
            watchdog.interrupt();
        }
    }

    /** Decodes as UTF-8, replacing invalid bytes, so binary responses never break recording. */
    private static String decode(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            return null; // unreachable with REPLACE
        }
    }
}
