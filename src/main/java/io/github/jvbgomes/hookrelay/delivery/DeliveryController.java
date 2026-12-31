package io.github.jvbgomes.hookrelay.delivery;

import io.github.jvbgomes.hookrelay.delivery.DeliveryRepository.Attempt;
import io.github.jvbgomes.hookrelay.delivery.DeliveryRepository.DeliverySummary;
import io.github.jvbgomes.hookrelay.web.ConflictException;
import io.github.jvbgomes.hookrelay.web.NotFoundException;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/deliveries")
class DeliveryController {

    record Page(List<DeliverySummary> items, int page, int size) {}

    /** A delivery with its full history. URL and secret are deliberately not included. */
    record DeliveryDetail(
            UUID id, UUID eventId, UUID destinationId, DeliveryStatus status, int attemptCount, int replayRound,
            Instant nextAttemptAt, String lastError, List<Attempt> attempts) {

        static DeliveryDetail of(DeliverySummary d, List<Attempt> attempts) {
            return new DeliveryDetail(d.id(), d.eventId(), d.destinationId(), d.status(), d.attemptCount(),
                    d.replayRound(), d.nextAttemptAt(), d.lastError(), attempts);
        }
    }

    private final DeliveryRepository repository;
    private final Clock clock;

    DeliveryController(DeliveryRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    /** {@code GET /deliveries?status=DEAD} is the dead-letter view. */
    @GetMapping
    Page list(
            @RequestParam(required = false) DeliveryStatus status,
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "50") @Min(1) @Max(200) int size) {
        return new Page(repository.list(status, page, size), page, size);
    }

    @GetMapping("/{id}")
    DeliveryDetail get(@PathVariable UUID id) {
        DeliverySummary delivery = repository.findById(id).orElseThrow(() -> notFound(id));
        return DeliveryDetail.of(delivery, repository.attempts(id));
    }

    /**
     * Manual replay, decided by a person. HookRelay itself never resends a DEAD delivery on its own.
     */
    @PostMapping("/{id}/retry")
    @ResponseStatus(HttpStatus.ACCEPTED)
    DeliveryDetail retry(@PathVariable UUID id) {
        if (!repository.requeueDead(id, clock.instant())) {
            DeliverySummary existing = repository.findById(id).orElseThrow(() -> notFound(id));
            throw new ConflictException("only DEAD deliveries can be retried; this one is " + existing.status());
        }
        return get(id);
    }

    private static NotFoundException notFound(UUID id) {
        return new NotFoundException("delivery " + id + " not found");
    }
}
