package io.github.jvbgomes.hookrelay.destination;

import io.github.jvbgomes.hookrelay.signing.WebhookSigner;
import io.github.jvbgomes.hookrelay.web.NotFoundException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class DestinationService {

    private final DestinationRepository repository;
    private final Clock clock;

    public DestinationService(DestinationRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    /** Creates a destination with a fresh random HMAC secret. */
    public Destination create(String name, String url, List<String> eventTypes) {
        validateUrl(url);
        return repository.insert(
                name, url, WebhookSigner.generateSecret(), eventTypes == null ? List.of() : eventTypes, clock.instant());
    }

    public Destination get(UUID id) {
        return repository.findById(id).orElseThrow(() -> notFound(id));
    }

    public List<Destination> list() {
        return repository.findAll();
    }

    public Destination update(UUID id, String name, String url, List<String> eventTypes, Boolean active) {
        if (name != null && name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        if (url != null) {
            validateUrl(url);
        }
        return repository.update(id, name, url, eventTypes, active, clock.instant())
                .orElseThrow(() -> notFound(id));
    }

    private static void validateUrl(String url) {
        try {
            URI uri = new URI(url);
            String scheme = uri.getScheme();
            if (uri.isAbsolute() && uri.getHost() != null
                    && ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))) {
                return;
            }
        } catch (URISyntaxException ignored) {
            // reported below
        }
        throw new IllegalArgumentException("url must be an absolute http(s) URL");
    }

    private static NotFoundException notFound(UUID id) {
        return new NotFoundException("destination " + id + " not found");
    }
}
