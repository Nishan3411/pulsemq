package dev.pulsemq;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/** A record to send. A null key means "no key"; timestamp 0 means now. */
public record NewRecord(byte[] key, byte[] value, Map<String, byte[]> headers, long timestamp) {
    public static NewRecord of(String key, String value) {
        return of(key, value, Map.of());
    }

    public static NewRecord of(String key, String value, Map<String, byte[]> headers) {
        return new NewRecord(
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value.getBytes(StandardCharsets.UTF_8), headers, 0);
    }
}
