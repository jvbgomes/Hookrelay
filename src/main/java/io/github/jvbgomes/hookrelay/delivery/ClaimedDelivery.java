package io.github.jvbgomes.hookrelay.delivery;

import java.util.UUID;

/**
 * A delivery this worker holds a lease on, with everything needed to send it.
 * {@code leaseToken} proves ownership when the result is recorded (fencing token).
 */
public record ClaimedDelivery(
        UUID deliveryId,
        UUID leaseToken,
        int attemptNumber,
        int replayRound,
        String url,
        String secret,
        String body) {

    /** Keeps the secret out of logs. */
    @Override
    public String toString() {
        return "ClaimedDelivery[id=%s, attempt=%d, url=%s]".formatted(deliveryId, attemptNumber, url);
    }
}
