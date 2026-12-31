package io.github.jvbgomes.hookrelay.destination;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/destinations")
class DestinationController {

    record CreateRequest(@NotBlank @Size(max = 200) String name, @NotBlank String url, List<String> eventTypes) {}

    record UpdateRequest(@Size(max = 200) String name, String url, List<String> eventTypes, Boolean active) {}

    /** Public view of a destination: never includes the secret. */
    record DestinationView(
            UUID id, String name, String url, List<String> eventTypes, boolean active, Instant createdAt) {
        static DestinationView of(Destination d) {
            return new DestinationView(d.id(), d.name(), d.url(), d.eventTypes(), d.active(), d.createdAt());
        }
    }

    /** Returned only once, on creation: the only time the secret leaves HookRelay. */
    record CreatedView(
            UUID id, String name, String url, List<String> eventTypes, boolean active, Instant createdAt,
            String secret) {}

    private final DestinationService service;

    DestinationController(DestinationService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    CreatedView create(@Valid @RequestBody CreateRequest request) {
        Destination d = service.create(request.name(), request.url(), request.eventTypes());
        return new CreatedView(d.id(), d.name(), d.url(), d.eventTypes(), d.active(), d.createdAt(), d.secret());
    }

    @GetMapping
    List<DestinationView> list() {
        return service.list().stream().map(DestinationView::of).toList();
    }

    @GetMapping("/{id}")
    DestinationView get(@PathVariable UUID id) {
        return DestinationView.of(service.get(id));
    }

    @PatchMapping("/{id}")
    DestinationView update(@PathVariable UUID id, @Valid @RequestBody UpdateRequest request) {
        return DestinationView.of(
                service.update(id, request.name(), request.url(), request.eventTypes(), request.active()));
    }
}
