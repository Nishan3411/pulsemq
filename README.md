# PulseMQ

A distributed message queue written from scratch in Go: a replicated log like Kafka's, with per-message retries and
dead-letter queues like SQS's.

![The dashboard with the shop example and a paused consumer in the playground](docs/images/overview.png)

## What it does, and why it is interesting

A log such as Kafka's keeps order and can be replayed, but leaves retries, delays and dead letters to each consumer. A
queue such as SQS or RabbitMQ handles those, but forgets a message once it is processed. PulseMQ puts the second on top of the
first. Messages stay in an ordered, replicated log, and a coordinator tracks each delivery: who has it, when it times
out, how often it failed, and when to give up.

Nothing here wraps an existing broker. The storage engine, the replication protocol, consumer groups, the wire protocol and
the four client libraries are all in this repository, and the Go code uses only the standard library.

```mermaid
flowchart LR
    P["Producers"] -->|"any broker"| B1
    subgraph Cluster
        B1["Broker 1<br/>leads partition 0"] <-->|"replication"| B2["Broker 2<br/>leads partition 1"]
        B2 <--> B3["Broker 3<br/>leads partition 2"]
        B1 <--> B3
    end
    B1 --> G1["Group: payment"]
    B2 --> G2["Group: shipping"]
    G2 -.->|"gave up after n attempts"| D["Dead letters<br/>inspect, send back, discard"]
    D -.-> G2
```

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) explains the engine layer by layer.

## Features

- **Storage:** append-only segments, sparse offset index, CRC32C on every batch, recovery of torn writes, retention by
  age and size, three fsync policies.
- **Replication:** each partition is a Raft-style group with automatic failover, catch-up and truncation of diverged
  logs. Producers choose `acks=leader` or `acks=quorum`. No ZooKeeper or other external service.
- **Consumer groups:** committed positions, heartbeats, and rebalancing that waits for work in progress.
- **Delivery:** acknowledge, refuse, reject or extend each message; acknowledgement timeout; exponential backoff; dead-letter
  queues that can be inspected and sent back to only the group that failed.
- **Two modes:** *ordered* keeps the order within a partition; *shared* is a work queue for any number of consumers.
- **Clients:** Go, Python, Node.js and Java over a [documented binary protocol](docs/PROTOCOL.md), plus an HTTP/JSON API.
- **Operations:** dashboard with a playground, command line, Prometheus metrics, a Grafana dashboard, a benchmark, access tokens with two roles.

## Quick start

Needs Go 1.25 or newer. The dashboard is already built into the source.

```sh
examples/ecommerce/run.sh
```

This builds PulseMQ, starts three brokers, and plays a small shop: an order service publishes, and payment, inventory,
notification and shipping consume independently, each in its own process. The orders are made up.

```
1. Four services subscribe to the topic "orders"
  1.31s  200 orders published, each processed by all four services

2. The notification service crashes (SIGKILL) while orders keep coming
  2.14s  300 more orders: payment, inventory and shipping are done, notification is 300 behind

3. It comes back
  5.03s  notification caught up in 2.9 s

4. An order without a postcode arrives, which shipping cannot handle
  6.32s  shipping tried 3 times, then set it aside: "order order-000501 has no postcode"
  6.32s  the 50 orders behind it were shipped; the other services handled all 51

5. A fixed shipping service is deployed and the message is sent back
  6.73s  order-000501 was shipped; only shipping received it again

Check: orders handled by each service, from its own ledger
         payment       551 of 551, none twice
         inventory     551 of 551, none twice
         notification  551 of 551, none twice
         shipping      551 of 551, none twice
```

Most of the 2.9 s in step 3 is the group waiting out the dead consumer's 3-second session. The cluster then keeps running:
open <http://127.0.0.1:7160>. For an empty cluster, run `go build -o bin/pulsemq ./cmd/pulsemq` and `bin/pulsemq cluster`.

## Using it

**Command line**

```
$ pulsemq topic create payments -partitions 3
created topic payments
$ pulsemq produce payments -m '{"order":17,"cents":4200}' -key customer-9
stored in partition 1 at offset 1
$ pulsemq consume payments -group ledger -n 1
payments/1@1	customer-9	{"order":17,"cents":4200}
1 messages consumed
$ pulsemq topic describe payments
PARTITION  LEADER  EPOCH  START  COMMITTED  END  SEGMENTS  REPLICAS (broker:lag)
0          3       1      0      1          1    1         3:0 1:0 2:0
1          1       1      0      2          2    1         1:0 2:0 3:0
2          2       1      0      1          1    1         2:0 3:0 1:0
```

Offset 0 of each partition is a control record written when its leader was elected.

**Python** ([sdk/python](sdk/python), standard library only)

```python
from pulsemq import Client

with Client("127.0.0.1:7150") as client:
    client.producer().send("payments", "hello from python", key="customer-9")
    with client.consumer("reports", "payments") as consumer:
        for m in consumer.poll(max_messages=10):
            print(m.partition, m.offset, m.key, m.value)
            consumer.ack(m)
```

**Node.js** ([sdk/node](sdk/node), no dependencies, typed)

```js
import { Client } from 'pulsemq';

const client = new Client({ brokers: '127.0.0.1:7150' });
const consumer = await client.consumer({ group: 'mailer', topics: 'payments', maxAttempts: 5 });
await consumer.run(async (m) => {
  await sendMail(m.value.toString()); // returning acknowledges, throwing retries
});
```

**Java** ([sdk/java](sdk/java), Java 21, no dependencies; `sdk/java/build.sh` makes the jar)

```java
try (Client client = new Client("127.0.0.1:7150");
     Consumer consumer = client.consumer(new Consumer.Options("ledger", "payments").maxAttempts(5))) {
    client.producer().send("payments", NewRecord.of("customer-9", "hello from java"));
    consumer.run(message -> System.out.println(message.text()));
}
```

**Go** ([client](client))

```go
c, err := client.New(client.Config{Brokers: []string{"127.0.0.1:7150"}})
// ...
consumer, err := c.NewConsumer(ctx, client.ConsumerConfig{Group: "ledger", Topics: []string{"payments"}})
// ...
err = consumer.Run(ctx, func(ctx context.Context, m *client.Message) error {
    return book(m.Value) // client.Permanent(err) skips the remaining attempts
})
```

`Run` in Go handles partitions concurrently; in the other languages it handles one message at a time.

**HTTP**

```
$ curl -X POST localhost:7160/api/topics/payments/messages -H 'Content-Type: application/json' \
       -d '{"messages":[{"key":"customer-9","value":"hello"}]}'
{"stored":[{"partition":1,"offset":2}]}
```

## Dashboard

| | |
|---|---|
| ![The playground: a paused consumer, and a queue that grows](docs/images/playground.png) | ![Dead letters with the reason for each](docs/images/dead-letters.png) |
| ![A topic with its partitions and the place of each group](docs/images/topic.png) | ![Lag of each group, with an outlook](docs/images/lag.png) |

Each partition is drawn as a belt, and lag as a distance on it. The thirteen pages show how far each group is behind and when it will be
done, every message a group has in hand, who has handled a stored message, dead letters, replication, response times and settings. One can
create topics, publish, move positions and send dead letters back.

The **playground** publishes to a real topic and consumes from it. Pause a consumer, crash it, or send a message that always fails,
and watch what the brokers do. It removes its topic afterwards. [docs/DESIGN.md](docs/DESIGN.md) explains the design.

## Website

`site/` is a separate static website: one message on its way through the cluster in 3D, a simulator, and recordings of what publishers
noticed when a real broker was killed, frozen or stopped. It has not been deployed.

```sh
(cd web && npm ci) && cd site && npm ci && npm run build && npm run check
```

## What is guaranteed

- A message acknowledged with `acks=quorum` is on a majority of its replicas and survives the loss of any minority of brokers.
- Delivery is **at least once**. A consumer that crashes, or is slower than the acknowledgement timeout, causes a repeat, so
  handlers must tolerate repeats. The shop example shows how.
- Order is kept per partition in ordered mode. Messages with the same key share a partition.
- A producer's automatic retries are not stored twice, within limits described in the architecture document.
- **Exactly-once processing is not provided.**

With the default fsync policy, a power cut that hits a majority of brokers at the same moment can lose about the last 100 ms of
acknowledged messages. `PULSEMQ_FSYNC=always` closes that gap at a high price, shown below.

## Design decisions

| Decision | Gained | Given up |
|---|---|---|
| One consensus group per partition, no external coordinator | one kind of failover to understand, a single binary | overhead per partition; thousands of them were not tried |
| Followers pull | catching up and normal replication are the same code | up to one extra round trip per commit |
| Any broker forwards any request | small client libraries | one extra hop for most requests |
| Delivery state on the broker | retries and dead letters behave the same in every language | more broker work than Kafka's plain offsets |
| In ordered mode a failing message blocks its partition | order survives failures | delay until the retries are used up |
| Fixed set of brokers | no membership changes to get wrong | a cluster cannot grow |

## Measured results

`pulsemq cluster -fsync POLICY`, then `pulsemq bench -records N`, on an Apple M5 (10 cores, 16 GB, macOS). Three broker processes,
six partitions, three replicas, `acks=quorum`, 100-byte values, 4 producers with batches of 1,000, 3 consumers. Median of three runs,
range in brackets.

| | `interval` (default), 1,000,000 records | `always`, 200,000 records |
|---|---:|---:|
| Produce, records/s | 2,603,567 (2,565,696 to 2,616,968) | 44,292 (42,038 to 44,570) |
| Consume and acknowledge, records/s | 3,339,611 (3,334,276 to 3,447,006) | 287,934 (281,127 to 292,003) |
| Publish to acknowledgement at 2,000/s, p50 / p99 | 0.21 ms / 5.2 ms | 66.4 ms / 97.8 ms |
| Publish to delivery at 2,000/s, p50 / p99 | 0.19 ms / 5.9 ms | 78.1 ms / 120.4 ms |

How to read this:

- Brokers and clients shared one laptop, on battery, with nothing else heavy running. With other work at a load average of
  12 to 17, the same benchmark produced 802,809 to 1,254,109 records/s with `interval`.
- Everything went over loopback, so no network is included. The runs are short: about 0.4 s for a million records.
- `always` is slow because three brokers share one SSD and each acknowledgement waits for a full flush of its cache on a majority.
- The table was measured on commit `a94c65d`. The present version was compared with it in alternation, four runs each with `interval`,
  and published as fast: a median of 2.59 against 2.53 million records/s.
- This is not a comparison with Kafka or any other broker. None was measured.

## Tests

The end-to-end tests start separate broker processes and kill them. Their last run on this laptop:

| Test | Result |
|---|---|
| One broker, 12 times SIGKILL while publishing | 1,036,354 acknowledged records, all present once and in order |
| Three brokers, 8 times SIGKILL while publishing and consuming | 34,551 acknowledged records, all consumed; 3 repeated deliveries |
| A follower returns after missing 64,550 records | caught up 409 ms after its start; the logs of all three brokers are byte-identical (9,083,536 bytes) |
| A frozen leader wakes up with 5 records only it had | they are cut off, the logs agree again |
| A leader is frozen while another broker passes a message on to it | acknowledged by the new leader after 1.29 s, with an election timeout of 0.6 s |
| SIGKILL of a consumer holding 5 messages | redelivery began after 1.04 s, with a session timeout of 1 s |
| Stop and start of a cluster; rolling restart under load | state intact; no failed send |

The same suite passes with brokers built with Go's race detector, which reported nothing. A test in `internal/broker` deletes topics
and creates them again under the same name while groups read them; it found a bug that is now fixed (see the architecture document).

```sh
make test        # vet, unit, simulation and in-process cluster tests, with the race detector
make e2e         # real broker processes, killed and frozen
make sdk-test    # Python, Node.js and Java against real brokers (PYTHON=python3.12 if python3 is older than 3.10)
make web         # type-check, test and build the dashboard
(cd web && npm run check)   # the dashboard in a browser, needs the running shop example
```

The tests and the example use ports 7150 to 7199, so stop a running cluster first. The workflow in `.github/workflows/ci.yml` runs
the same commands.

## Deployment

[docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) covers settings, containers, TLS, backup and restore, replacing a disk, upgrades, and what is
still missing for real use. The compose file was run on linux/arm64: with one of
the three brokers killed, the others kept accepting messages, and every acknowledged message was consumed. linux/amd64 has not been tried.

## Project layout

```
cmd/pulsemq         the program
client              Go client
internal/storage    segments, index, recovery, retention
internal/replication  elections, commit, catch-up, truncation
internal/delivery   the in-flight window: retries, backoff, order
internal/broker     server, coordinator, dead letters, HTTP API, metrics
internal/webui      embedded dashboard build
web                 source of the dashboard
site                public website
sdk                 Python, Node.js and Java clients
examples/ecommerce  the shop
test/e2e            tests that kill real processes
deploy              Prometheus and Grafana files
```

## Limitations

- This is a portfolio project. It has not run in production, and nobody has audited its security.
- All brokers ran on one machine so far. Failures between separate hosts were only simulated.
- Brokers cannot be added or removed, replicas cannot be moved, and the number of partitions of a topic is fixed.
- After a restart, leaders move back only when told to (`pulsemq leaders balance`). If a majority of a partition's replicas is lost for
  good, there is no tool to recover it.
- No TLS: the HTTP side needs a reverse proxy, the binary protocol a private network or tunnel.
- Access control has two roles for the whole cluster, not per topic.
- No compression, transactions, log compaction or delayed publishing.
- The charts of the dashboard cover five minutes from the brokers' memory. A stopped broker takes its share of them along. Use Prometheus for
  history.
- The clients are not published to any package registry.

## Roadmap

1. Tests on separate machines with real network and power failures.
2. TLS for the binary protocol.
3. Adding brokers and moving replicas while running.
4. Batch compression.

## Licence

[MIT](LICENSE), Nishant Panchal
