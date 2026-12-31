package io.github.jvbgomes.hookrelay.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * All HookRelay settings, bound from {@code hookrelay.*}.
 * The application refuses to start if they are invalid (fail fast).
 */
@Validated
@ConfigurationProperties("hookrelay")
public record HookRelayProperties(
        @NotBlank @Size(min = 32, message = "must be at least 32 characters") String apiKey,
        @Valid @DefaultValue Delivery delivery,
        @DefaultValue Worker worker) {

    public record Delivery(
            @DefaultValue("12") @Min(1) int maxAttempts,
            @DefaultValue("10s") Duration backoffBase,
            @DefaultValue("1h") Duration backoffCap,
            @DefaultValue("60s") Duration lease,
            @DefaultValue("5s") Duration connectTimeout,
            @DefaultValue("10s") Duration requestTimeout,
            @DefaultValue("1s") Duration pollInterval,
            @DefaultValue("10") @Min(1) int batchSize) {

        public Delivery {
            // The HTTP call must always finish before the lease expires; otherwise another
            // worker could reclaim a delivery that is still being sent.
            if (requestTimeout.compareTo(lease) >= 0) {
                throw new IllegalArgumentException("request-timeout must be shorter than lease");
            }
        }
    }

    public record Worker(@DefaultValue("true") boolean enabled) {}
}
