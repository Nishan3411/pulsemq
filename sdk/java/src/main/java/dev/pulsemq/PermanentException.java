package dev.pulsemq;

/** Throw from a handler to dead-letter the message without more attempts. */
public class PermanentException extends Exception {
    public PermanentException(String message) {
        super(message);
    }
}
