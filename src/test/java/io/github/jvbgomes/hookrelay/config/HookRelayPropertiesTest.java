package io.github.jvbgomes.hookrelay.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.validation.autoconfigure.ValidationAutoConfiguration;
import org.springframework.context.annotation.Configuration;

class HookRelayPropertiesTest {

    private static final String VALID_KEY = "0123456789abcdef0123456789abcdef";

    @Configuration
    @EnableConfigurationProperties(HookRelayProperties.class)
    static class Config {}

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ValidationAutoConfiguration.class))
            .withUserConfiguration(Config.class);

    @Test
    void failsWithoutApiKey() {
        runner.run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("apiKey");
        });
    }

    @Test
    void failsWithShortApiKey() {
        runner.withPropertyValues("hookrelay.api-key=" + VALID_KEY.substring(1)).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("must be at least 32 characters");
        });
    }

    @Test
    void failsWhenTimeoutNotShorterThanLease() {
        runner.withPropertyValues(
                        "hookrelay.api-key=" + VALID_KEY,
                        "hookrelay.delivery.request-timeout=60s",
                        "hookrelay.delivery.lease=60s")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("request-timeout must be shorter than lease");
                });
    }

    @Test
    void appliesDefaults() {
        runner.withPropertyValues("hookrelay.api-key=" + VALID_KEY).run(context -> {
            HookRelayProperties.Delivery delivery =
                    context.getBean(HookRelayProperties.class).delivery();
            assertThat(delivery.maxAttempts()).isEqualTo(12);
            assertThat(delivery.backoffBase()).isEqualTo(Duration.ofSeconds(10));
            assertThat(delivery.backoffCap()).isEqualTo(Duration.ofHours(1));
            assertThat(delivery.lease()).isEqualTo(Duration.ofSeconds(60));
            assertThat(delivery.requestTimeout()).isEqualTo(Duration.ofSeconds(10));
            assertThat(delivery.batchSize()).isEqualTo(10);
            assertThat(context.getBean(HookRelayProperties.class).worker().enabled()).isTrue();
        });
    }
}
