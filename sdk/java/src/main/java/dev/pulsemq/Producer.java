package dev.pulsemq;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;

/**
 * Sends records. A batch is retried under one sequence number, so a retry after a lost
 * reply does not store it twice. Records sent by one producer keep their order within a
 * partition. Safe to share between threads.
 */
public final class Producer {
    public static final int ANY_PARTITION = -1;

    private final Client client;
    private final int acks;
    private final long id = new SecureRandom().nextLong() | 1;
    private long sequence;

    Producer(Client client, boolean quorum) {
        this.client = client;
        this.acks = quorum ? 2 : 1;
    }

    /** Sends one record and waits until it is acknowledged. */
    public Placement send(String topic, NewRecord record) {
        return sendBatch(topic, List.of(record), ANY_PARTITION).get(0);
    }

    /** Sends many records in one request, which is far faster than one by one. */
    public synchronized List<Placement> sendBatch(String topic, List<NewRecord> records, int partition) {
        if (records.isEmpty()) return List.of();
        Wire.Writer w = new Wire.Writer().string(topic).i32(partition).u8(acks).i64(id).i64(++sequence).i32(records.size());
        records.forEach(w::record);
        Wire.Reader r = new Wire.Reader(client.call(Client.PRODUCE, w.finish(), Client.REQUEST_TIMEOUT_MS));
        List<Placement> placed = new ArrayList<>(records.size());
        for (int n = r.i32(); n > 0; n--) placed.add(new Placement(r.i32(), r.i64()));
        return placed;
    }
}
