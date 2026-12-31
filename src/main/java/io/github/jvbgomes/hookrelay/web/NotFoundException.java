package io.github.jvbgomes.hookrelay.web;

/** The requested resource does not exist; mapped to 404. */
public class NotFoundException extends RuntimeException {
    public NotFoundException(String message) {
        super(message);
    }
}
