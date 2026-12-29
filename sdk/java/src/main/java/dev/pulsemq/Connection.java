package dev.pulsemq;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/** One socket shared by many threads. A reader thread matches replies to requests. */
final class Connection implements AutoCloseable {
    private static final int MAX_FRAME = 64 << 20;

    private final Socket socket = new Socket();
    private final Map<Integer, CompletableFuture<byte[]>> pending = new ConcurrentHashMap<>();
    private final AtomicInteger next = new AtomicInteger();
    private volatile boolean closed;

    Connection(String address, String clientId, String token) {
        int colon = address.lastIndexOf(':');
        try {
            socket.setTcpNoDelay(true);
            socket.connect(new InetSocketAddress(
                    address.substring(0, colon).replaceAll("^\\[|]$", ""), Integer.parseInt(address.substring(colon + 1))), 3000);
        } catch (IOException e) {
            close();
            throw new ConnectionException(address + ": " + e.getMessage(), e);
        }
        Thread.ofPlatform().daemon().name("pulsemq-reader").start(this::readLoop);
        try {
            call(Client.HELLO, new Wire.Writer().u16(1).string(clientId).string(token).i32(0).finish(), 5000);
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    boolean isClosed() {
        return closed;
    }

    byte[] call(int api, byte[] payload, long timeoutMs) {
        int correlation = next.incrementAndGet();
        CompletableFuture<byte[]> reply = new CompletableFuture<>();
        pending.put(correlation, reply);
        try {
            if (closed) throw new ConnectionException("connection is closed", null);
            byte[] frame = ByteBuffer.allocate(10 + payload.length)
                    .putInt(6 + payload.length).put((byte) api).put((byte) 0).putInt(correlation).put(payload).array();
            synchronized (socket) {
                socket.getOutputStream().write(frame);
            }
            return reply.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (IOException e) {
            close();
            throw new ConnectionException("connection lost: " + e.getMessage(), e);
        } catch (TimeoutException e) {
            throw new ConnectionException("no reply from the broker", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof PulseMQException p) throw new PulseMQException(p.code(), p.getMessage());
            throw new ConnectionException("connection lost", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectionException("interrupted", e);
        } finally {
            pending.remove(correlation);
        }
    }

    private void readLoop() {
        try {
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 1 << 16));
            while (true) {
                int length = in.readInt();
                if (length < 6 || length > MAX_FRAME) throw new IOException("invalid frame");
                int correlation = in.readInt();
                int code = in.readUnsignedShort();
                byte[] body = in.readNBytes(length - 6);
                if (body.length != length - 6) throw new IOException("connection closed");
                CompletableFuture<byte[]> reply = pending.remove(correlation);
                if (reply == null) continue;
                if (code == 0) reply.complete(body);
                else reply.completeExceptionally(new PulseMQException(code, new String(body, StandardCharsets.UTF_8)));
            }
        } catch (IOException e) {
            close();
        }
    }

    @Override
    public void close() {
        closed = true;
        try {
            socket.close();
        } catch (IOException ignored) {
            // nothing left to release
        }
        pending.values().forEach(f -> f.completeExceptionally(new IOException("connection lost")));
    }
}
