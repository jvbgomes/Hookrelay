package io.github.jvbgomes.hookrelay.web;

/** The request conflicts with the current state of a resource; mapped to 409. */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) {
        super(message);
    }
}
