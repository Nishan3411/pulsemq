# How PulseMQ works

This document explains the engine from the disk upwards: what each layer promises, how, and what was
given up for it. File names point at the code.

```mermaid
flowchart TB
    subgraph Clients
        SDK["Go, Python, Node.js, Java clients"]
        WEB["Dashboard, CLI, HTTP API"]
    end
    subgraph Broker["One broker process"]
        SRV["server.go, http.go<br/>any broker accepts any request"]
        COORD["coordinator.go<br/>groups, sessions, retries, dead letters"]
        WIN["delivery/window.go<br/>what is in flight, done, failed"]
        FSM["fsm.go, meta.go, groupstate.go<br/>replicated state machines"]
        REP["replication/<br/>one Raft-style group per partition"]
        LOG["storage/<br/>segments, sparse index, checksums"]
    end
    SDK --> SRV
    WEB --> SRV
    SRV --> COORD --> WIN
    COORD --> FSM
    SRV --> REP
    FSM --> REP --> LOG
    REP <-->|"fetch, vote, heartbeat"| OTHER["Other brokers"]
    SRV -->|"forward, one hop"| OTHER
```

## 1. The log (`internal/storage`)

A partition is a directory of segment files. Each file is named after its first offset and only ever
appended to:

```
00000000000000000000.log     00000000000000000000.index
00000000000000184223.log     00000000000000184223.index
epochs.json   vote.json
```

**Batches.** The unit on disk, on the network between brokers and for checksums is the batch, not the record:

```
crc32c u32 | length u32 | base offset i64 | epoch u32 | flags u8 | producer u64 | sequence u64 | timestamp i64 | count u32 | records
```

A follower stores the leader's bytes unchanged, so replicas are byte-for-byte identical, which a test checks.

**Finding an offset.** Every 4 KB of log adds one 8-byte entry (relative offset, file position) to the index.
A lookup is a binary search over the segments, one over the index, and a scan of at most about 4 KB. The index is
a cache: if it is missing or damaged, it is rebuilt from the log.

**After a crash.** Closing a segment syncs it, so only the last one can be damaged. On start, its batches are
checked one by one. The first one that is incomplete or fails its CRC marks the torn tail. It is cut off and kept
in a `.torn` file. A checksum failure anywhere else is not a torn write but damage; the replica reports it
instead of quietly dropping data.

**Durability.** An append is a `write(2)`, which survives the death of the process. `fsync` decides what survives a power
cut. With `always`, appends waiting at the same moment share one sync (group commit). On macOS, `fsync` does not
reach the platter, so `always` uses `F_FULLFSYNC`. The background sync of `interval` deliberately does not: it held up
concurrent writers and cost most of the throughput.

**Retention** deletes whole closed segments by age or size, never the active one.

## 2. Replication (`internal/replication`)

Every partition is its own consensus group following Raft, with the data flow turned around like in Kafka's
KRaft: followers pull.

- **Terms and votes.** Each leader has an epoch, stamped into every batch. A broker votes once per epoch and writes
  the vote to disk before answering. It votes only for candidates whose log is at least as complete as its own.
- **Pre-vote.** Before raising the epoch, a candidate asks whether it could win. A broker that was cut off therefore
  does not disrupt a healthy leader when it returns.
- **Commit.** A follower's fetch request names the offset it wants next, which confirms everything before. The offset
  that a majority has reached is the high watermark. Consumers see only what is below it, and `acks=quorum` waits
  for it.
- **The epoch-start record.** A new leader writes an empty control record first and commits earlier entries only
  through it (Raft §5.4.2). Until it is committed, the leader does not answer reads, because it does not yet know how far the
  previous one had committed. Control records take an offset, so message offsets can have gaps.
- **Divergence.** A follower sends the epoch of its last record. If the leader's history shows that this epoch ended
  earlier, it says where, and the follower cuts its log back to that point. What disappears was never held by a
  majority, so it was never acknowledged with `quorum`. It may have been with `acks=leader`; that is the price of
  that setting.
- **Losing the majority.** A leader that hears from no majority steps down, so it cannot keep accepting writes that
  are doomed.

**What is automatic:** electing a new leader, following it, truncating a diverged log, catching up after any
length of absence, and handing over leadership on SIGTERM.

**What is manual:** moving leaders back to their preferred broker (`pulsemq leaders balance`), replacing a dead machine,
and everything after a majority is lost for good. The set of brokers and the assignment of replicas are fixed; there is
no unsafe "elect anyway" switch.

## 3. Cluster state (`fsm.go`, `meta.go`, `groupstate.go`)

There is no ZooKeeper. Topics and group positions live in internal topics that use the same log and
replication. Each is a state machine: commands are appended, committed, then applied in order on every replica, with
a snapshot every 5,000 commands so that the log can be trimmed.

- `__meta` holds the topics. The leader of its only partition is the **controller**.
- `__groups` holds positions, retry counts and group settings in 4 partitions. A group's name hashes to one of them, and
  that partition's leader is the group's **coordinator**. When it dies, the next leader has the state already.

## 4. Requests (`server.go`, `peers.go`)

Clients need not know who leads what: a broker that receives a request for another passes it on, one hop at most. This
costs a loopback or LAN round trip, and it keeps the client libraries small. During an election a request waits up
to two seconds for the new leader before failing.

**A leader that hangs.** A killed broker closes its connections, a frozen one does not. The broker that passed a request on
therefore checks every 250 ms whether its target still leads. When another leader was seen twice in a row, it gives up with
*timeout*, and the client tries again there.

**Names and IDs.** A topic that is deleted and created again keeps its name but gets another ID. Brokers learn about both
within milliseconds, but not at the same instant. When they pass on a read, a publish or the question who leads, they therefore
name the ID. A broker that knows another topic of that name answers *not ready* instead of using the wrong one. Creating a topic
returns once every reachable broker knows it.

Errors say what is known. *Not leader* and *not ready* mean that nothing was written. *Timeout* means that nobody
knows. All three can be retried, and that is safe because of **producer sequences**: each producer has a random
64-bit ID and numbers its batches. The leader remembers the last 64 numbers of each producer per partition and answers a
repeat with the original offsets. The table is rebuilt from the log, where the numbers are part of each batch, so it
survives failover. It covers the two newest segments, so a retry that arrives later than that would be stored again.

## 5. Delivery (`coordinator.go`, `internal/delivery`)

Kafka leaves retries, delays and dead letters to its consumers. SQS and RabbitMQ track each message, but do not keep a log to
replay. PulseMQ tracks individual deliveries on top of a log.

For each group and partition, the coordinator keeps a sliding window over the log: a committed position, and
above it for each record whether it is waiting, in flight, done, or failed until some time. Only the position, the finished
ranges above it and the failure counts are replicated. What is in flight is not: after a failover it is delivered again.

**Ordered mode** (default). A partition belongs to one consumer. If a message fails, the ones behind it are taken back
and wait, because processing them first would break the order. Only the oldest delivery is on the
acknowledgement clock, since the others cannot be worked on yet.

**Shared mode.** All consumers take messages from all partitions, like a work queue. A failing message does not hold up
others. Order is not kept.

**Tags.** Each delivery has a tag that must come back with the acknowledgement. If it timed out in the meantime, the tag has
changed and the late acknowledgement is refused. The client learns that somebody else has the message now.

**An acknowledgement is answered after the new position is committed by a majority**, so it cannot be undone by a failover.

**Rebalancing.** Partitions are spread evenly with as few moves as possible. A partition changes hands only
when its owner has finished what it holds or its session ends, so a planned rebalance causes no repeats.

**Crashes and attempts.** When a consumer dies, its deliveries go back. They count as attempts, so a message that kills its
consumers ends in the dead-letter queue as well. In ordered mode only the oldest one counts, because the others were
not being processed.

**Dead letters.** After the last attempt the record is written to the group's dead-letter topic with quorum, and only then
does the position move past it. A crash in between can leave two copies, never none. Sending a message back writes it to the source topic with a
header that names the group, and all other groups skip it.

## 6. What is guaranteed

| | |
|---|---|
| Acknowledged with `quorum` | on a majority of replicas; survives the loss of any minority |
| Delivery | **at least once**; handlers must tolerate repeats |
| Order | per partition, for one producer, in ordered mode |
| Producer retries | not stored twice, within the limits in section 4 |
| Exactly once | **not provided** |

A repeat happens when a consumer finishes its work but dies before its acknowledgement arrives, when it is
slower than the acknowledgement timeout, or when the coordinator fails over with messages in flight.

## 7. How it is tested

| Level | What it does |
|---|---|
| Storage | cuts the last batch at every seventh byte, flips bits, compares random operations with a model, fuzzes the parser |
| Replication | whole clusters in one process on a simulated network that loses and delays messages, with brokers isolated and restarted; acknowledged records must never be lost or moved, and no epoch may have two leaders |
| Delivery | 200 random schedules of the window against its invariants |
| Broker | real sockets in one process: retries, rebalancing, failover, restarts, authentication, topics created again under an old name |
| End to end | separate processes, killed with SIGKILL and frozen with SIGSTOP; also with race-detecting brokers |
| Clients | each language against a real three-broker cluster, including a broker kill |

Bugs these tests found, all fixed: a leader that heard of a higher epoch and then took itself for a second
leader; a new leader that answered reads before it knew what was committed; a restarted broker that called a topic
unknown before it had read its own metadata; a dead letter copied twice when the last consumer left at the wrong moment;
publishers that waited for a frozen broker long after another one had taken over; and a group that read messages of a deleted topic
after it was created again under the same name, and then skipped as many new ones. The last one turned up
while a failed browser check of the dashboard was being traced; `TestRecreatedTopicIsANewTopic` now provokes it.

## 8. What the dashboard reads

All of it is available over HTTP with the client token; `internal/broker/http.go` lists every route.

| Request | Answer |
|---|---|
| `GET /api/cluster` | topics, replicas, groups, five minutes of history; at most a second old |
| `GET /api/brokers` | settings, response times, counters and recent producers of every broker |
| `GET /api/topics/{topic}/partitions/{partition}` | each copy with its segments and epochs |
| `GET /api/groups/{group}/window?topic=&partition=` | what the group has in hand: state, attempts, deadline, last reason |
| `GET /api/topics/{topic}/messages?partition=&time=` | messages stored from a point in time on |

Producers are not registered anywhere. Each broker remembers in memory who published through it, and forgets it on a restart.

## 9. Known weak spots

- One goroutine set, one log and one election timer per partition replica. Thousands of partitions per broker were
  not tried.
- Batches are not compressed, and records are copied several times between socket and disk; there is no `sendfile`.
- Fetches for consumers pass through the coordinator, which may not be the partition's leader. That is one extra
  hop for each batch.
- The window holds at most 2,000 records per group and partition. In shared mode, one message that takes very long
  eventually stops the partition from moving on.
- Leader election relies on timeouts. A machine that pauses for longer than a second loses its leaderships, correctly but with a
  short interruption.
