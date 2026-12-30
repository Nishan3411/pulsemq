# PulseMQ wire protocol, version 1

This document is the contract between brokers and clients. The Go, Python, Node.js
and Java clients implement it independently.

## Conventions

All integers are big-endian. Types used below:

| Type | Encoding |
|---|---|
| `u8 u16 u32 u64 i32 i64` | fixed width |
| `bool` | `u8`, 0 or 1 |
| `string` | `u16` byte length, then UTF-8 |
| `bytes` | `i32` byte length, then data; length -1 is null |
| `[T]` | `u32` count, then that many `T` |

## Frames

A client opens a TCP connection and sends requests. It may send many requests
without waiting; replies carry the request's correlation ID and can arrive in any order.

```
request:   u32 length | u8 api | u8 flags | u32 correlation | payload
response:  u32 length | u32 correlation | u16 code | payload
```

`length` counts the bytes after the length field. `flags` is 0 for clients (bit 0
marks requests relayed between brokers). If `code` is not 0, the payload is a UTF-8
error message without a length prefix. The largest request a client may send is 32 MiB.

The first request must be `hello`.

## Error codes

| Code | Name | Meaning for a client |
|---:|---|---|
| 1 | internal | unexpected failure |
| 2 | not leader | **retry**: nothing was written |
| 3 | unknown topic | final |
| 4 | unknown member | join the group again |
| 5 | unauthorized | final |
| 6 | bad request | final |
| 7 | topic exists | final |
| 8 | too large | final |
| 9 | timeout | **retry**: the outcome is unknown, the write may have happened |
| 10 | not ready | **retry**: no leader at the moment; nothing was written |
| 11 | offset out of range | final |
| 12 | corrupt | a stored batch failed its checksum |
| 13 | forbidden | the token's role does not allow this |
| 14 | conflict | the group is active, or runs in another mode |

A lost connection is like code 9 for every request in flight.

## Records

```
record:  i64 timestamp (unix ms, 0 = now) | bytes key | bytes value | u16 count | count * (string name, bytes value)
```

A null key means "no key"; it differs from an empty key. Header names that start
with `pulse-` are reserved.

## Requests

### 1 hello
`u16 version (1) | string clientId | string token | i32 peer (0)`
→ `i32 brokerId | string role`

### 2 metadata
`[string] topics` (empty: all)
→ `i32 controller | [i32 id, string address] | [string name, u64 id, [i32 leader, [i32] replicas]]`

### 3 create topic
`string name | i32 partitions | i32 replicationFactor | i64 retentionMs | i64 retentionBytes | i64 segmentBytes`
→ empty. Zero selects the broker's default, -1 unlimited retention.

### 4 delete topic
`string name` → empty

### 5 produce
`string topic | i32 partition | u8 acks | u64 producerId | u64 sequence | [record]`
→ `[i32 partition, i64 offset]`, one per record

- `partition` -1 lets the broker choose: records with a key go to `hash(key) mod partitions`,
  records without one share a partition per batch.
- `acks` 1 answers when the partition leader has written the records, 2 when a majority
  of the replicas has.
- **Retries.** Pick a random non-zero `producerId` per producer. Give each batch the next
  `sequence`. When a request must be retried (codes 2, 9, 10, or a lost connection), send the
  identical batch with the *same* sequence: a broker that already stored it returns the original
  offsets instead of storing it again. Partitions remember the last 64 sequences of a producer.
- To keep order, a producer must not send batch *n+1* of a topic before batch *n* is resolved.
- **Topic ID.** A `u64` with the ID of the topic (see metadata) may end the request; `fetch` takes it
  too. Then the request is only carried out on that topic, not on another one that was created
  later under the same name; until the brokers agree it fails with a code that can be retried. Brokers always
  send it to each other. Clients may leave it out.

### 6 fetch
`string topic | i32 partition | i64 offset | i32 maxBytes | u32 waitMs`
→ `i64 logStart | i64 end | i64 next | [i64 offset, record] | [i64] controlOffsets`

Reads committed records without a group. Continue at `next`. Offsets of control records
(written at each leader change) carry no message and are listed separately, so offsets of
consecutive messages may have gaps. If `offset` is below `logStart`, no records are returned
and `next` is `logStart`.

### 7 join group
`string group | string clientId | [string] topics | u32 sessionTimeoutMs | string mode | string start | i32 maxAttempts | i64 ackTimeoutMs | i64 backoffInitialMs | i64 backoffMaxMs | u32 backoffFactor*1000`
→ membership: `string memberId | u32 generation | u32 sessionTimeoutMs | [string topic, i32 partition]`

`mode` is `ordered` or `shared`, `start` is `earliest` or `latest`. Policy fields that are zero or
empty keep the group's current value. `maxAttempts` -1 retries forever.

### 8 heartbeat
`string group | string memberId` → membership. Send one every third of the session timeout.

### 9 leave group
`string group | string memberId` → empty. Unsettled deliveries pass to other members at once.

### 10 poll
`string group | string memberId | i32 max | i32 maxBytes | u32 waitMs`
→ `u32 generation | [string topic, i32 partition, i64 offset, u64 tag, u32 attempt, record]`

If the reply to a poll is lost, the deliveries in it stay assigned to the member until their
acknowledgement timeout. Clients should leave and join again to have them redelivered at once.

### 11 settle
`string group | string memberId | [string topic, i32 partition, i64 offset, u64 tag, u8 action, i64 delayMs, string reason]`
→ `[bool]`, one per item

Actions: 1 acknowledge, 2 fail (retry after `delayMs`, or after the group's backoff if -1),
3 reject (dead-letter now), 4 extend the acknowledgement timeout by `delayMs`.
`false` means the delivery was no longer valid (timed out, revoked or settled before); the
record has been or will be delivered again. The reply is sent after the new state is
replicated to a majority.

### 12 admin
`string operation | bytes json` → JSON

| Operation | Body | Role |
|---|---|---|
| `cluster` | `{}` | client |
| `group.reset` | `{"group","topic","partition"?,"to":"earliest\|latest\|offset\|time","value"?}` | admin |
| `group.delete` | `{"group"}` | admin |
| `dlq.list` | `{"topic","from"?,"limit"?}` | client |
| `dlq.redrive`, `dlq.discard` | `{"topic","all":true}` or `{"topic","offsets":[...]}` | admin |
| `leaders.balance` | `{}` | admin |

Requests 40 and above are used between brokers and need the cluster token.
