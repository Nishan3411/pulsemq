package dev.pulsemq;

/** An error reported by a broker. The codes are listed in docs/PROTOCOL.md. */
public class PulseMQException extends RuntimeException {
    public static final int NOT_LEADER = 2;
    public static final int UNKNOWN_TOPIC = 3;
    public static final int UNKNOWN_MEMBER = 4;
    public static final int UNAUTHORIZED = 5;
    public static final int TOPIC_EXISTS = 7;
    public static final int TIMEOUT = 9;
    public static final int NOT_READY = 10;

    private final int code;

    public PulseMQException(int code, String message) {
        super(message);
        this.code = code;
    }

    public int code() {
        return code;
    }

    boolean retriable() {
        return code == NOT_LEADER || code == TIMEOUT || code == NOT_READY;
    }
}
