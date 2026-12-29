package dev.pulsemq;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** Tests against real broker processes, without a test framework. Run sdk/java/test.sh. */
public final class ClientTest {
    interface Case {
        void run() throws Exception;
    }

    static final Set<Integer> reserved = new HashSet<>();
    static Cluster cluster;
    static Client client;

    public static void main(String[] args) throws Exception {
        Map<String, Case> cases = new java.util.LinkedHashMap<>();
        cases.put("messages keep key, headers, order and position", ClientTest::roundTrip);
        cases.put("failures are retried, dead-lettered and redriven", ClientTest::deadLetters);
        cases.put("a late acknowledgement is refused and the message repeated", ClientTest::staleAck);
        cases.put("nothing acknowledged is lost when a broker is killed", ClientTest::brokerKill);
        cases.put("a wrong token is refused", ClientTest::wrongToken);
        int failures = 0;
        cluster = new Cluster(3, "");
        client = new Client(cluster.addresses, "", "java-test");
        try {
            for (var c : cases.entrySet()) {
                try {
                    c.getValue().run();
                    System.out.println("ok    " + c.getKey());
                } catch (Exception | AssertionError e) {
                    failures++;
                    System.out.println("FAIL  " + c.getKey());
                    e.printStackTrace(System.out);
                }
            }
        } finally {
            client.close();
            cluster.close();
        }
        System.out.println(cases.size() - failures + " passed, " + failures + " failed");
        System.exit(failures == 0 ? 0 : 1);
    }

    static void equal(Object want, Object got) {
        if (!Objects.equals(want, got)) throw new AssertionError("want " + want + "\n got " + got);
    }

    static void roundTrip() throws Exception {
        client.createTopic("basic", Client.TopicOptions.partitions(2));
        try {
            client.createTopic("basic", Client.TopicOptions.partitions(2));
            throw new AssertionError("a second create succeeded");
        } catch (PulseMQException e) {
            equal(PulseMQException.TOPIC_EXISTS, e.code());
        }
        client.ensureTopic("basic", Client.TopicOptions.partitions(2));
        Producer p = client.producer();
        List<Placement> places = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            places.add(p.send("basic", NewRecord.of("k", "héllo " + i, Map.of("h", new byte[] {0, -1}))));
        }
        try (Consumer c = client.consumer(new Consumer.Options("g", "basic"))) {
            List<Message> got = new ArrayList<>();
            while (got.size() < 20) {
                List<Message> batch = c.poll(100, Duration.ofSeconds(5));
                c.ack(batch);
                got.addAll(batch);
            }
            equal(IntStream.range(0, 20).mapToObj(i -> "héllo " + i).toList(), got.stream().map(Message::text).toList());
            equal(places, got.stream().map(m -> new Placement(m.partition(), m.offset())).toList());
            equal("k", got.get(0).keyText());
            equal(true, Arrays.equals(new byte[] {0, -1}, got.get(0).headers().get("h")));
            equal(2, c.assigned().size());
        }
        Client.Fetched f = client.fetch("basic", places.get(0).partition(), 0, 1 << 20, 0);
        equal(20, f.messages().size());
        equal(f.end(), f.next());
    }

    static void deadLetters() throws Exception {
        client.createTopic("work", Client.TopicOptions.partitions(1));
        client.producer().sendBatch("work", List.of(
                NewRecord.of(null, "good"), NewRecord.of(null, "bad"), NewRecord.of(null, "hopeless")), Producer.ANY_PARTITION);
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        Consumer c = client.consumer(new Consumer.Options("w", "work").maxAttempts(2)
                .backoff(Duration.ofMillis(50), Duration.ofSeconds(1), 2));
        CompletableFuture<Void> running = CompletableFuture.runAsync(() -> c.run(m -> {
            seen.add(m.text() + " " + m.attempt());
            if (m.text().equals("bad")) throw new IOException("cannot parse");
            if (m.text().equals("hopeless")) throw new PermanentException("never works");
        }));
        String letters = "";
        for (int i = 0; i < 150 && !letters.contains("never works"); i++) {
            Thread.sleep(100);
            try {
                letters = client.admin("dlq.list", "{\"topic\":\"work.w.dlq\"}");
            } catch (PulseMQException e) {
                equal(PulseMQException.UNKNOWN_TOPIC, e.code());
            }
        }
        c.close();
        running.get();
        equal(List.of("good 1", "bad 1", "bad 2", "hopeless 1"), seen);
        equal(true, letters.contains("cannot parse") && letters.contains("never works"));
        equal(true, client.admin("dlq.redrive", "{\"topic\":\"work.w.dlq\",\"all\":true}").contains("\"resolved\":2"));
        try (Consumer again = client.consumer(new Consumer.Options("w", "work"))) {
            equal(List.of("bad", "hopeless"), again.poll(10, Duration.ofSeconds(5)).stream().map(Message::text).toList());
        }
    }

    static void staleAck() throws Exception {
        client.createTopic("late", Client.TopicOptions.partitions(1));
        client.producer().send("late", NewRecord.of(null, "x"));
        try (Consumer c = client.consumer(new Consumer.Options("g", "late").ackTimeout(Duration.ofMillis(200))
                .backoff(Duration.ofMillis(50), Duration.ofSeconds(1), 2))) {
            Message first = c.poll(1, Duration.ofSeconds(5)).get(0);
            Thread.sleep(600);
            try {
                c.ack(first);
                throw new AssertionError("a late acknowledgement was accepted");
            } catch (StaleDeliveryException expected) {
                // as intended
            }
            Message again = c.poll(1, Duration.ofSeconds(5)).get(0);
            equal(first.offset(), again.offset());
            equal(2, again.attempt());
            c.ack(again);
        }
    }

    static void brokerKill() throws Exception {
        client.createTopic("kill", Client.TopicOptions.partitions(3));
        int total = 1500;
        CompletableFuture<Void> producing = CompletableFuture.runAsync(() -> {
            Producer p = client.producer();
            for (int i = 0; i < total; i += 10) {
                int base = i;
                p.sendBatch("kill", IntStream.range(0, 10).mapToObj(k -> NewRecord.of("" + k, "" + (base + k))).toList(),
                        Producer.ANY_PARTITION);
            }
        });
        Set<Integer> got = new TreeSet<>();
        boolean killed = false;
        try (Consumer c = client.consumer(new Consumer.Options("g", "kill"))) {
            long deadline = System.nanoTime() + 60_000_000_000L;
            while ((got.size() < total || !producing.isDone()) && System.nanoTime() < deadline) {
                List<Message> batch = c.poll(200, Duration.ofSeconds(1));
                try {
                    c.ack(batch);
                } catch (StaleDeliveryException e) {
                    // repeated later; the set ignores it
                }
                batch.forEach(m -> got.add(Integer.parseInt(m.text())));
                if (!killed && got.size() > 200) {
                    killed = true;
                    cluster.kill(0);
                }
            }
        }
        producing.get();
        cluster.start(0);
        equal(true, killed);
        equal(IntStream.range(0, total).boxed().collect(Collectors.toCollection(TreeSet::new)), got);
    }

    static void wrongToken() throws Exception {
        try (Cluster guarded = new Cluster(1, "secret");
                Client ok = new Client(guarded.addresses, "secret", "t");
                Client wrong = new Client(guarded.addresses, "wrong", "t")) {
            equal(true, ok.admin("cluster", "{}").contains("\"brokers\""));
            try {
                wrong.admin("cluster", "{}");
                throw new AssertionError("a wrong token was accepted");
            } catch (PulseMQException e) {
                equal(PulseMQException.UNAUTHORIZED, e.code());
            }
        }
    }

    /** Broker processes on ports from PULSEMQ_TEST_PORT (default 7150, up to 20 ports). */
    static final class Cluster implements AutoCloseable {
        final Path dir = Files.createTempDirectory("pulsemq-java-");
        final List<String> addresses;
        final Process[] procs;
        final String token;

        Cluster(int n, String token) throws IOException {
            this.token = token;
            addresses = freePorts(n).stream().map(p -> "127.0.0.1:" + p).toList();
            procs = new Process[n];
            for (int i = 0; i < n; i++) start(i);
        }

        static List<Integer> freePorts(int n) {
            int first = Integer.parseInt(System.getenv().getOrDefault("PULSEMQ_TEST_PORT", "7150"));
            List<Integer> ports = new ArrayList<>();
            for (int port = first; port < first + 20 && ports.size() < n; port++) {
                if (reserved.contains(port)) continue; // may belong to a broker that is restarting
                try (ServerSocket s = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
                    ports.add(s.getLocalPort());
                } catch (IOException e) {
                    // in use
                }
            }
            if (ports.size() < n) throw new IllegalStateException("not enough free ports from " + first);
            reserved.addAll(ports);
            return ports;
        }

        void start(int i) throws IOException {
            String peers = IntStream.range(0, addresses.size()).mapToObj(k -> (k + 1) + "=" + addresses.get(k))
                    .collect(Collectors.joining(","));
            ProcessBuilder b = new ProcessBuilder(System.getenv().getOrDefault("PULSEMQ_BIN", "bin/pulsemq"), "broker",
                    "-id", "" + (i + 1), "-listen", addresses.get(i), "-http", "off", "-peers", peers,
                    "-data", dir.resolve("" + i).toString(), "-election-timeout", "500ms", "-log-level", "error");
            if (!token.isEmpty()) b.environment().put("PULSEMQ_ADMIN_TOKEN", token);
            procs[i] = b.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        }

        void kill(int i) throws InterruptedException {
            procs[i].destroyForcibly().waitFor(); // SIGKILL
        }

        @Override
        public void close() throws Exception {
            for (int i = 0; i < procs.length; i++) kill(i);
            try (Stream<Path> files = Files.walk(dir)) {
                for (Path p : files.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
            }
        }
    }
}
