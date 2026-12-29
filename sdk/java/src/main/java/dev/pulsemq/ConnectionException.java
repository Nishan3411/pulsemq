package dev.pulsemq;

/** The connection failed, so the outcome of the request is unknown. */
public class ConnectionException extends RuntimeException {
    public ConnectionException(String message, Throwable cause) {
        super(message, cause);
    }
}
