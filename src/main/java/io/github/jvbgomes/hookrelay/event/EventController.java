package io.github.jvbgomes.hookrelay.event;

import io.github.jvbgomes.hookrelay.delivery.DeliveryRepository;
import io.github.jvbgomes.hookrelay.web.NotFoundException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/events")
class EventController {

    static final int MAX_BODY_BYTES = 256 * 1024;
    static final int MAX_KEY_LENGTH = 255;

    record IngestView(UUID eventId, List<UUID> deliveryIds) {}

    record DeliveryView(UUID id, UUID destinationId, String status, int attemptCount) {}

    record EventView(UUID id, String type, String idempotencyKey, Instant createdAt, List<DeliveryView> deliveries) {}

    private final EventService service;
    private final EventRepository events;
    private final DeliveryRepository deliveries;

    EventController(EventService service, EventRepository events, DeliveryRepository deliveries) {
        this.service = service;
        this.events = events;
        this.deliveries = deliveries;
    }

    @GetMapping("/{id}")
    EventView get(@PathVariable UUID id) {
        Event event = events.findById(id).orElseThrow(() -> new NotFoundException("event " + id + " not found"));
        List<DeliveryView> views = deliveries.findByEvent(id).stream()
                .map(d -> new DeliveryView(d.id(), d.destinationId(), d.status().name(), d.attemptCount()))
                .toList();
        return new EventView(event.id(), event.type(), event.idempotencyKey(), event.createdAt(), views);
    }

    /**
     * The body is taken as a raw string so its hash is computed over exactly what the producer sent.
     * 202 = accepted for delivery; 200 = replay of an earlier request, nothing new was queued.
     */
    @PostMapping
    ResponseEntity<?> ingest(@RequestHeader("Idempotency-Key") String idempotencyKey, @RequestBody String body) {
        if (idempotencyKey.isBlank() || idempotencyKey.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException("Idempotency-Key must have 1 to 255 characters");
        }
        if (body.getBytes(StandardCharsets.UTF_8).length > MAX_BODY_BYTES) {
            return ResponseEntity.status(HttpStatus.CONTENT_TOO_LARGE).body(ProblemDetail.forStatusAndDetail(
                    HttpStatus.CONTENT_TOO_LARGE, "request body must not exceed 256 KB"));
        }
        IngestResult result = service.ingest(idempotencyKey, body);
        return ResponseEntity.status(result.created() ? HttpStatus.ACCEPTED : HttpStatus.OK)
                .body(new IngestView(result.event().id(), result.deliveryIds()));
    }
}
