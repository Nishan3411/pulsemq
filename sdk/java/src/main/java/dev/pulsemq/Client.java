package dev.pulsemq;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * A connection to a cluster, safe to share between threads. Any broker serves any
 * request, so one address is enough; several let the client move on when a broker is down.
 */
public final class Client implements AutoCloseable {
    static final int HELLO = 1, CREATE_TOPIC = 3, DELETE_TOPIC = 4, PRODUCE = 5, FETCH = 6;
    static final int JOIN = 7, HEARTBEAT = 8, LEAVE = 9, POLL = 10, SETTLE = 11, ADMIN = 12;

    static final long REQUEST_TIMEOUT_MS = 30_000;

    /** Topic settings. Zero selects the broker's default, -1 unlimited retention. */
    public record TopicOptions(int partitions, int replicationFactor, long retentionMs, long retentionBytes, long segmentBytes) {
        public static TopicOptions partitions(int n) {
            return new TopicOptions(n, 0, 0, 0, 0);
        }
    }

    /** The result of a read without a group. Continue at {@code next}. */
    public record Fetched(List<Message> messages, long start, long end, long next) {}

    private final List<String> brokers;
    private final String token;
    private final String clientId;
    private int index;
    private Connection connection;
    private volatile boolean closed;

    public Client(String... brokers) {
        this(List.of(brokers), "", "java-client");
    }

    public Client(List<String> brokers, String token, String clientId) {
        if (brokers.isEmpty()) throw new IllegalArgumentException("at least one broker address is required");
        this.brokers = List.copyOf(brokers);
        this.token = token;
        this.clientId = clientId;
        this.index = ThreadLocalRandom.current().nextInt(brokers.size());
    }

    String clientId() {
        return clientId;
    }

    private synchronized Connection connect() {
        if (closed) throw new IllegalStateException("client is closed");
        if (connection != null && !connection.isClosed()) return connection;
        ConnectionException last = null;
        for (int i = 0; i < brokers.size(); i++) {
            String address = brokers.get(index++ % brokers.size());
            try {
                connection = new Connection(address, clientId, token);
                return connection;
            } catch (ConnectionException e) {
                last = e;
            }
        }
        throw new ConnectionException("no broker is reachable: " + last.getMessage(), last);
    }

    /** One attempt, without retries. */
    byte[] callOnce(int api, byte[] payload, long timeoutMs) {
        return connect().call(api, payload, timeoutMs);
    }

    byte[] call(int api, byte[] payload, long timeoutMs) {
        return call(api, payload, timeoutMs, new int[1]);
    }

    /** Retries transient failures until the timeout and counts the attempts. */
    private byte[] call(int api, byte[] payload, long timeoutMs, int[] attempts) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000;
        for (long wait = 20; ; wait = Math.min(wait * 2, 500)) {
            attempts[0]++;
            long left = (deadline - System.nanoTime()) / 1_000_000;
            try {
                return callOnce(api, payload, Math.max(10, left));
            } catch (PulseMQException e) {
                if (!e.retriable() || left <= wait) throw e;
            } catch (ConnectionException e) {
                if (left <= wait || Thread.currentThread().isInterrupted()) throw e;
            }
            pause(wait + ThreadLocalRandom.current().nextLong(wait));
        }
    }

    static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void createTopic(String name, TopicOptions o) {
        byte[] request = new Wire.Writer().string(name).i32(o.partitions()).i32(o.replicationFactor())
                .i64(o.retentionMs()).i64(o.retentionBytes()).i64(o.segmentBytes()).finish();
        int[] attempts = new int[1];
        try {
            call(CREATE_TOPIC, request, REQUEST_TIMEOUT_MS, attempts);
        } catch (PulseMQException e) {
            // A repeated attempt finds the topic its predecessor created.
            if (e.code() != PulseMQException.TOPIC_EXISTS || attempts[0] == 1) throw e;
        }
    }

    /** Creates the topic unless it exists. */
    public void ensureTopic(String name, TopicOptions o) {
        try {
            createTopic(name, o);
        } catch (PulseMQException e) {
            if (e.code() != PulseMQException.TOPIC_EXISTS) throw e;
        }
    }

    public void deleteTopic(String name) {
        call(DELETE_TOPIC, new Wire.Writer().string(name).finish(), REQUEST_TIMEOUT_MS);
    }

    /** Reads committed records without a group. */
    public Fetched fetch(String topic, int partition, long offset, int maxBytes, int waitMs) {
        byte[] q = new Wire.Writer().string(topic).i32(partition).i64(offset).i32(maxBytes).i32(waitMs).finish();
        Wire.Reader r = new Wire.Reader(call(FETCH, q, REQUEST_TIMEOUT_MS + waitMs));
        long start = r.i64(), end = r.i64(), next = r.i64();
        List<Message> messages = new ArrayList<>();
        for (int n = r.i32(); n > 0; n--) messages.add(r.message(topic, partition, r.i64(), 0, 0, ""));
        return new Fetched(messages, start, end, next);
    }

    /** Runs a management operation such as "cluster"; request and reply are JSON text. */
    public String admin(String operation, String json) {
        byte[] body = new Wire.Writer().string(operation).blob(json.getBytes(StandardCharsets.UTF_8)).finish();
        return new String(call(ADMIN, body, REQUEST_TIMEOUT_MS), StandardCharsets.UTF_8);
    }

    /** A producer that waits until a majority of the replicas has each record. */
    public Producer producer() {
        return new Producer(this, true);
    }

    /** A producer that waits only for the partition leader. */
    public Producer leaderAckProducer() {
        return new Producer(this, false);
    }

    /** Joins a consumer group. */
    public Consumer consumer(Consumer.Options options) {
        return new Consumer(this, options);
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (connection != null) connection.close();
    }
}
