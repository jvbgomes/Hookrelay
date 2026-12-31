package io.github.jvbgomes.hookrelay.delivery;

import io.github.jvbgomes.hookrelay.config.HookRelayProperties;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The delivery loop: claim (transaction #1) → send (no transaction) → record (transaction #2).
 * Several instances of the application can run this at the same time; SKIP LOCKED keeps them apart.
 */
@Component
public class DeliveryWorker {

    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);

    private final DeliveryClaimer claimer;
    private final DeliverySender sender;
    private final ResultRecorder recorder;
    private final HookRelayProperties properties;

    public DeliveryWorker(
            DeliveryClaimer claimer, DeliverySender sender, ResultRecorder recorder, HookRelayProperties properties) {
        this.claimer = claimer;
        this.sender = sender;
        this.recorder = recorder;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${hookrelay.delivery.poll-interval:1s}")
    void poll() {
        if (properties.worker().enabled()) {
            runOnce();
        }
    }

    /** Processes one batch and returns how many deliveries were claimed. */
    public int runOnce() {
        List<ClaimedDelivery> claimed = claimer.claim(properties.delivery().batchSize());
        // One virtual thread per delivery: a slow destination does not delay the others in the batch.
        // Closing the executor waits until every delivery of the batch has been recorded.
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (ClaimedDelivery delivery : claimed) {
                executor.submit(() -> process(delivery));
            }
        }
        return claimed.size();
    }

    private void process(ClaimedDelivery delivery) {
        try {
            recorder.record(delivery, sender.send(delivery));
        } catch (RuntimeException e) {
            // Nothing is lost: the lease expires and another poll retries this delivery.
            log.error("Unexpected error processing delivery {}; it will be retried after its lease expires",
                    delivery.deliveryId(), e);
        }
    }
}
