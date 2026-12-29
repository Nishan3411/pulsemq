package dev.pulsemq;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** A member of a consumer group. Heartbeats run in a background thread. */
public final class Consumer implements AutoCloseable {
    /** Processes one message; see {@link #run}. */
    @FunctionalInterface
    public interface Handler {
        void handle(Message message) throws Exception;
    }

    /**
     * Group membership. Settings left out keep the group's current policy (defaults in
     * parentheses): mode (ordered), start (earliest), maxAttempts (5, -1 for no limit),
     * ackTimeout (30 s), backoff (0.5 s, doubling up to 60 s).
     */
    public static final class Options {
        private final String group;
        private final List<String> topics;
        private String mode = "", start = "";
        private int maxAttempts;
        private Duration ackTimeout = Duration.ZERO, backoffInitial = Duration.ZERO, backoffMax = Duration.ZERO;
        private double backoffFactor;
        private Duration sessionTimeout = Duration.ofSeconds(10);

        public Options(String group, String... topics) {
            this.group = group;
            this.topics = List.of(topics);
        }

        /** Work-queue delivery: members share partitions and order is not kept. */
        public Options shared() { mode = "shared"; return this; }
        /** Keep the order of each partition, one member per partition. */
        public Options ordered() { mode = "ordered"; return this; }
        /** A new group starts with messages sent from now on. */
        public Options startLatest() { start = "latest"; return this; }
        public Options maxAttempts(int n) { maxAttempts = n; return this; }
        public Options ackTimeout(Duration d) { ackTimeout = d; return this; }
        public Options sessionTimeout(Duration d) { sessionTimeout = d; return this; }

        public Options backoff(Duration initial, Duration max, double factor) {
            backoffInitial = initial;
            backoffMax = max;
            backoffFactor = factor;
            return this;
        }
    }

    private static final int ACK = 1, NACK = 2, REJECT = 3, EXTEND = 4;

    private final Client client;
    private final String group;
    private final boolean shared;
    private final byte[] joinRequest;
    private final ScheduledExecutorService heartbeats =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("pulsemq-heartbeat").factory());
    private final Object lock = new Object();
    private String member = "";
    private List<TopicPartition> assigned = List.of();
    private volatile boolean closed;

    Consumer(Client client, Options o) {
        this.client = client;
        this.group = o.group;
        this.shared = o.mode.equals("shared");
        Wire.Writer w = new Wire.Writer().string(o.group).string(client.clientId()).i32(o.topics.size());
        o.topics.forEach(w::string);
        joinRequest = w.i32((int) o.sessionTimeout.toMillis()).string(o.mode).string(o.start).i32(o.maxAttempts)
                .i64(o.ackTimeout.toMillis()).i64(o.backoffInitial.toMillis()).i64(o.backoffMax.toMillis())
                .i32((int) Math.round(o.backoffFactor * 1000)).finish();
        try {
            long interval = join() / 3;
            heartbeats.scheduleWithFixedDelay(() -> heartbeat(interval), interval, interval, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            heartbeats.shutdownNow();
            throw e;
        }
    }

    public List<TopicPartition> assigned() {
        synchronized (lock) {
            return assigned;
        }
    }

    private String member() {
        synchronized (lock) {
            return member;
        }
    }

    private long membership(byte[] raw, String expected) {
        Wire.Reader r = new Wire.Reader(raw);
        String id = r.string();
        r.i32();
        long session = r.i32();
        List<TopicPartition> parts = new ArrayList<>();
        for (int n = r.i32(); n > 0; n--) parts.add(new TopicPartition(r.string(), r.i32()));
        synchronized (lock) {
            if (expected == null || member.equals(expected)) {
                member = id;
                assigned = List.copyOf(parts);
            }
        }
        return session;
    }

    private long join() {
        return membership(client.call(Client.JOIN, joinRequest, Client.REQUEST_TIMEOUT_MS), null);
    }

    private byte[] ref(String id) {
        return new Wire.Writer().string(group).string(id).finish();
    }

    private void forget(String id) {
        synchronized (lock) {
            if (!member.equals(id)) return;
            member = "";
            assigned = List.of();
        }
    }

    private void heartbeat(long timeoutMs) {
        String id = member();
        if (id.isEmpty()) return;
        try {
            membership(client.call(Client.HEARTBEAT, ref(id), timeoutMs), id);
        } catch (RuntimeException e) {
            // poll notices an expired membership and joins again
        }
    }

    /** Waits up to {@code wait} for at most {@code max} deliveries. */
    public List<Message> poll(int max, Duration wait) {
        int waitMs = (int) wait.toMillis();
        while (!closed && !Thread.currentThread().isInterrupted()) {
            String id = member();
            if (id.isEmpty()) {
                join();
                continue;
            }
            byte[] q = new Wire.Writer().string(group).string(id).i32(max).i32(4 << 20).i32(waitMs).finish();
            try {
                Wire.Reader r = new Wire.Reader(client.callOnce(Client.POLL, q, waitMs + 10_000L));
                r.i32();
                List<Message> out = new ArrayList<>();
                for (int n = r.i32(); n > 0; n--) {
                    out.add(r.message(r.string(), r.i32(), r.i64(), r.i64(), r.i32(), id));
                }
                return out;
            } catch (PulseMQException e) {
                if (e.code() == PulseMQException.UNKNOWN_MEMBER) {
                    forget(id);
                    continue;
                }
                if (!e.retriable()) throw e;
                if (e.code() == PulseMQException.TIMEOUT) abandon(id);
            } catch (ConnectionException e) {
                if (closed) break;
                abandon(id);
            }
            Client.pause(100);
        }
        return List.of();
    }

    // The lost reply may have carried deliveries. Leaving returns them to the group
    // at once instead of after the acknowledgement timeout.
    private void abandon(String id) {
        try {
            client.call(Client.LEAVE, ref(id), 2000);
        } catch (RuntimeException e) {
            // the session timeout does the same, later
        }
        forget(id);
    }

    private void settle(List<Message> messages, int action, long delayMs, String reason) throws StaleDeliveryException {
        if (messages.isEmpty()) return;
        String why = reason == null ? "" : reason.substring(0, Math.min(1000, reason.length()));
        Wire.Writer w = new Wire.Writer().string(group).string(messages.get(0).member()).i32(messages.size());
        for (Message m : messages) {
            w.string(m.topic()).i32(m.partition()).i64(m.offset()).i64(m.tag()).u8(action).i64(delayMs).string(why);
        }
        Wire.Reader r = new Wire.Reader(client.call(Client.SETTLE, w.finish(), Client.REQUEST_TIMEOUT_MS));
        int stale = 0;
        for (int n = r.i32(); n > 0; n--) if (r.u8() == 0) stale++;
        if (stale > 0) {
            throw new StaleDeliveryException(stale + " of " + messages.size() + " deliveries were no longer valid and will be repeated");
        }
    }

    /** Marks messages as processed. On return this is committed in the cluster. */
    public void ack(List<Message> messages) throws StaleDeliveryException { settle(messages, ACK, 0, ""); }

    public void ack(Message message) throws StaleDeliveryException { ack(List.of(message)); }

    /** Reports a failure; the message is retried after the group's backoff. */
    public void nack(Message message, String reason) throws StaleDeliveryException { settle(List.of(message), NACK, -1, reason); }

    /** Reports a failure; the message is retried after {@code delay}. */
    public void nack(Message message, String reason, Duration delay) throws StaleDeliveryException {
        settle(List.of(message), NACK, delay.toMillis(), reason);
    }

    /** Moves a message to the dead-letter queue without further attempts. */
    public void reject(Message message, String reason) throws StaleDeliveryException { settle(List.of(message), REJECT, 0, reason); }

    /** Allows more time before the delivery times out. */
    public void extend(Message message, Duration more) throws StaleDeliveryException {
        settle(List.of(message), EXTEND, more.toMillis(), "");
    }

    private void ackIfValid(List<Message> done) {
        try {
            ack(done);
        } catch (StaleDeliveryException e) {
            // delivered again, which handlers must tolerate anyway
        }
        done.clear();
    }

    /**
     * Processes messages one by one until the consumer is closed or the thread interrupted.
     * Returning acknowledges, throwing retries, and throwing {@link PermanentException}
     * dead-letters the message. Handlers must tolerate repeats.
     */
    public void run(Handler handler) {
        while (!closed && !Thread.currentThread().isInterrupted()) {
            Set<TopicPartition> failed = new HashSet<>();
            List<Message> done = new ArrayList<>();
            for (Message m : poll(100, Duration.ofSeconds(1))) {
                if (closed) break;
                TopicPartition lane = new TopicPartition(m.topic(), m.partition());
                if (failed.contains(lane)) continue; // revoked together with the failed message
                try {
                    handler.handle(m);
                    done.add(m);
                } catch (Exception e) {
                    ackIfValid(done);
                    String reason = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    try {
                        if (e instanceof PermanentException) reject(m, reason);
                        else nack(m, reason);
                    } catch (StaleDeliveryException stale) {
                        // already on its way to another delivery
                    }
                    if (!shared) failed.add(lane);
                }
            }
            ackIfValid(done);
        }
    }

    /** Leaves the group. Unsettled deliveries go to other members at once. */
    @Override
    public void close() {
        if (closed) return;
        closed = true;
        heartbeats.shutdownNow();
        String id = member();
        if (id.isEmpty()) return;
        try {
            client.call(Client.LEAVE, ref(id), 3000);
        } catch (RuntimeException e) {
            // the session timeout does the same, later
        }
    }
}
