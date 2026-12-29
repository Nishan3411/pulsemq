package dev.pulsemq;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/** A delivered message. {@code attempt} is 1 on the first delivery, 0 when read with fetch. */
public record Message(
        String topic, int partition, long offset, int attempt,
        byte[] key, byte[] value, Map<String, byte[]> headers, long timestamp,
        long tag, String member) {

    public String text() {
        return new String(value, StandardCharsets.UTF_8);
    }

    public String keyText() {
        return key == null ? null : new String(key, StandardCharsets.UTF_8);
    }
}
