package dev.pulsemq;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/** Binary encoding described in docs/PROTOCOL.md. */
final class Wire {
    private Wire() {}

    static final class Writer {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final DataOutputStream out = new DataOutputStream(bytes);

        private interface Action {
            void run() throws IOException;
        }

        private Writer write(Action a) {
            try {
                a.run();
            } catch (IOException e) {
                throw new UncheckedIOException(e); // memory streams do not fail
            }
            return this;
        }

        Writer u8(int v) { return write(() -> out.writeByte(v)); }
        Writer u16(int v) { return write(() -> out.writeShort(v)); }
        Writer i32(int v) { return write(() -> out.writeInt(v)); }
        Writer i64(long v) { return write(() -> out.writeLong(v)); }

        Writer string(String s) {
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            if (b.length > 0xFFFF) throw new IllegalArgumentException("string is longer than 65535 bytes");
            return write(() -> { out.writeShort(b.length); out.write(b); });
        }

        Writer blob(byte[] b) {
            if (b == null) return i32(-1);
            return write(() -> { out.writeInt(b.length); out.write(b); });
        }

        Writer record(NewRecord r) {
            i64(r.timestamp() == 0 ? System.currentTimeMillis() : r.timestamp()).blob(r.key()).blob(r.value());
            u16(r.headers().size());
            r.headers().forEach((name, value) -> string(name).blob(value));
            return this;
        }

        byte[] finish() { return bytes.toByteArray(); }
    }

    static final class Reader {
        private final ByteBuffer in;

        Reader(byte[] data) { in = ByteBuffer.wrap(data); }

        int u8() { return in.get() & 0xFF; }
        int u16() { return in.getShort() & 0xFFFF; }
        int i32() { return in.getInt(); }
        long i64() { return in.getLong(); }
        String string() { return new String(take(u16()), StandardCharsets.UTF_8); }

        byte[] blob() {
            int n = i32();
            return n == -1 ? null : take(n);
        }

        private byte[] take(int n) {
            if (n < 0 || n > in.remaining()) throw new BufferUnderflowException();
            byte[] b = new byte[n];
            in.get(b);
            return b;
        }

        Message message(String topic, int partition, long offset, long tag, int attempt, String member) {
            long timestamp = i64();
            byte[] key = blob();
            byte[] value = blob();
            Map<String, byte[]> headers = new LinkedHashMap<>();
            for (int n = u16(); n > 0; n--) {
                String name = string();
                byte[] v = blob();
                headers.put(name, v == null ? new byte[0] : v);
            }
            return new Message(topic, partition, offset, attempt, key, value == null ? new byte[0] : value,
                    headers, timestamp, tag, member);
        }
    }
}
