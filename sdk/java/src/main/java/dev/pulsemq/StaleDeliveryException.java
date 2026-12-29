package dev.pulsemq;

/** A settled delivery had timed out or been revoked; it will be repeated. */
public class StaleDeliveryException extends Exception {
    public StaleDeliveryException(String message) {
        super(message);
    }
}
