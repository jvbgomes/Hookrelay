package io.github.jvbgomes.hookrelay;

import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import java.time.Duration;

/** Builds {@link HookRelayProperties} for plain unit tests that do not start Spring. */
public final class TestProperties {

    private TestProperties() {}

    public static HookRelayProperties defaults() {
        return withRequestTimeout(Duration.ofSeconds(10));
    }

    public static HookRelayProperties withRequestTimeout(Duration requestTimeout) {
        return new HookRelayProperties(
                IntegrationTest.API_KEY,
                new HookRelayProperties.Delivery(
                        12,
                        Duration.ofSeconds(10),
                        Duration.ofHours(1),
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
                        requestTimeout,
                        Duration.ofSeconds(1),
                        10),
                new HookRelayProperties.Worker(false));
    }
}
