package io.github.jvbgomes.hookrelay.delivery;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.github.jvbgomes.hookrelay.TestProperties;
import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import io.github.jvbgomes.hookrelay.config.HttpClientConfig;
import io.github.jvbgomes.hookrelay.signing.WebhookSigner;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class DeliverySenderTest {

    @RegisterExtension
    static WireMockExtension receiver = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    private static final Instant NOW = Instant.parse("2027-01-01T00:00:00Z");
    private static final String BODY = "{\"type\":\"order.paid\",\"timestamp\":\"2027-01-01T00:00:00Z\",\"data\":{\"ç\":1}}";

    private final String secret = WebhookSigner.generateSecret();

    private DeliverySender sender(HookRelayProperties props) {
        return new DeliverySender(HttpClientConfig.create(props), Clock.fixed(NOW, ZoneOffset.UTC), props);
    }

    private DeliverySender sender() {
        return sender(TestProperties.defaults());
    }

    private ClaimedDelivery delivery(String path) {
        return new ClaimedDelivery(UUID.randomUUID(), UUID.randomUUID(), 1, 0, receiver.baseUrl() + path, secret, BODY);
    }

    @Test
    void sendsSignedRequest() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(200).withBody("ok")));
        ClaimedDelivery d = delivery("/hook");

        SendResult result = sender().send(d);

        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(result.responseSnippet()).isEqualTo("ok");
        assertThat(result.errorMessage()).isNull();
        assertThat(result.startedAt()).isEqualTo(NOW);
        LoggedRequest request = receiver.findAll(postRequestedFor(urlEqualTo("/hook"))).getFirst();
        assertThat(request.getBody()).isEqualTo(BODY.getBytes(StandardCharsets.UTF_8));
        assertThat(request.getHeader("Content-Type")).startsWith("application/json");
        assertThat(request.getHeader("User-Agent")).isEqualTo("HookRelay/1.0");
        assertThat(request.getHeader("webhook-id")).isEqualTo(d.deliveryId().toString());
        assertThat(request.getHeader("webhook-timestamp")).isEqualTo(String.valueOf(NOW.getEpochSecond()));
        assertThat(request.getHeader("webhook-signature"))
                .isEqualTo(WebhookSigner.sign(secret, d.deliveryId().toString(), NOW.getEpochSecond(), BODY));
    }

    @Test
    void sameDeliveryIdAcrossRetries() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(500)));
        ClaimedDelivery d = delivery("/hook");

        sender().send(d);
        sender().send(d);

        List<LoggedRequest> requests = receiver.findAll(postRequestedFor(urlEqualTo("/hook")));
        assertThat(requests).hasSize(2);
        assertThat(requests).extracting(r -> r.getHeader("webhook-id"))
                .containsOnly(d.deliveryId().toString());
    }

    @Test
    void doesNotFollowRedirects() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(302).withHeader("Location", "/other")));
        receiver.stubFor(post("/other").willReturn(aResponse().withStatus(200)));

        SendResult result = sender().send(delivery("/hook"));

        assertThat(result.statusCode()).isEqualTo(302);
        receiver.verify(0, postRequestedFor(urlEqualTo("/other")));
    }

    @Test
    void timeoutReturnsNullStatus() {
        receiver.stubFor(post("/slow").willReturn(aResponse().withStatus(200).withFixedDelay(1000)));

        SendResult result = sender(TestProperties.withRequestTimeout(Duration.ofMillis(300))).send(delivery("/slow"));

        assertThat(result.statusCode()).isNull();
        assertThat(result.errorMessage()).contains("HttpTimeoutException");
    }

    @Test
    void slowBodyIsCutOffAtTimeout() {
        // Headers arrive at once, but the 1 KB we read trickles in over 5 seconds.
        receiver.stubFor(post("/dribble").willReturn(aResponse().withStatus(200).withBody("x".repeat(1024))
                .withChunkedDribbleDelay(10, 5000)));

        long start = System.nanoTime();
        SendResult result = sender(TestProperties.withRequestTimeout(Duration.ofMillis(1500))).send(delivery("/dribble"));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(elapsed).isLessThan(Duration.ofSeconds(3));
    }

    @Test
    void connectionRefusedReturnsNullStatus() {
        ClaimedDelivery d = new ClaimedDelivery(UUID.randomUUID(), UUID.randomUUID(), 1, 0, "http://localhost:1/hook", secret, BODY);

        SendResult result = sender().send(d);

        assertThat(result.statusCode()).isNull();
        assertThat(result.errorMessage()).startsWith("ConnectException").doesNotContain("null");
    }

    @Test
    void capturesRetryAfter() {
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(429).withHeader("Retry-After", "120")));

        SendResult result = sender().send(delivery("/hook"));

        assertThat(result.statusCode()).isEqualTo(429);
        assertThat(result.retryAfter()).isEqualTo(Duration.ofSeconds(120));
    }

    @Test
    void largeOrBinaryBodyIsTruncated() {
        byte[] garbage = new byte[5 * 1024 * 1024];
        new Random(42).nextBytes(garbage);
        receiver.stubFor(post("/hook").willReturn(aResponse().withStatus(500).withBody(garbage)));

        SendResult result = sender().send(delivery("/hook"));

        assertThat(result.statusCode()).isEqualTo(500);
        assertThat(result.responseSnippet().length()).isLessThanOrEqualTo(1024);
    }
}
