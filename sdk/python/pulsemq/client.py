from __future__ import annotations

import json
import random
import secrets
import socket
import struct
import threading
import time
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeout
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Sequence

from .wire import Reader, Writer

HELLO, METADATA, CREATE_TOPIC, DELETE_TOPIC, PRODUCE, FETCH = 1, 2, 3, 4, 5, 6
JOIN, HEARTBEAT, LEAVE, POLL, SETTLE, ADMIN = 7, 8, 9, 10, 11, 12

NOT_LEADER, UNKNOWN_TOPIC, UNKNOWN_MEMBER, TOPIC_EXISTS, TIMEOUT, NOT_READY = 2, 3, 4, 7, 9, 10
_RETRIABLE = {NOT_LEADER, TIMEOUT, NOT_READY}

ANY_PARTITION = -1


class PulseMQError(Exception):
    """An error reported by a broker. ``code`` is listed in docs/PROTOCOL.md."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code


class StaleDelivery(Exception):
    """A settled delivery had timed out or been revoked; it will be repeated."""


class Permanent(Exception):
    """Raise from a handler to dead-letter the message without more attempts."""


@dataclass
class Record:
    value: bytes
    key: bytes | None = None
    headers: dict[str, bytes] = field(default_factory=dict)
    timestamp: int = 0  # unix milliseconds; 0 means now


@dataclass(frozen=True)
class Placement:
    partition: int
    offset: int


@dataclass
class Message:
    topic: str
    partition: int
    offset: int
    attempt: int
    key: bytes | None
    value: bytes
    headers: dict[str, bytes]
    timestamp: int
    tag: int = field(repr=False, default=0)
    member: str = field(repr=False, default="")


def _write_record(w: Writer, r: Record) -> None:
    w.i64(r.timestamp or int(time.time() * 1000)).blob(r.key).blob(r.value).u16(len(r.headers))
    for k, v in r.headers.items():
        w.string(k).blob(v)


def _read_record(r: Reader) -> Record:
    ts, key, value = r.i64(), r.blob(), r.blob()
    headers = {}
    for _ in range(r.u16()):
        name = r.string()
        headers[name] = r.blob() or b""
    return Record(value or b"", key, headers, ts)


class _Connection:
    """One socket shared by many threads. A reader thread matches replies."""

    def __init__(self, address: str, client_id: str, token: str) -> None:
        host, _, port = address.rpartition(":")
        self._sock = socket.create_connection((host.strip("[]"), int(port)), timeout=3)
        self._sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock.settimeout(None)
        self._send_lock = threading.Lock()
        self._lock = threading.Lock()
        self._pending: dict[int, Future] = {}
        self._next = 0
        self.closed = False
        threading.Thread(target=self._read_loop, name="pulsemq-reader", daemon=True).start()
        try:
            self.call(HELLO, Writer().u16(1).string(client_id).string(token).i32(0).bytes(), 5)
        except BaseException:
            self.close()
            raise

    def call(self, api: int, payload: bytes, timeout: float) -> bytes:
        fut: Future = Future()
        with self._lock:
            if self.closed:
                raise ConnectionError("connection is closed")
            self._next = (self._next + 1) & 0xFFFFFFFF
            corr = self._next
            self._pending[corr] = fut
        try:
            with self._send_lock:
                self._sock.sendall(struct.pack(">IBBI", 6 + len(payload), api, 0, corr) + payload)
            return fut.result(timeout)
        except FutureTimeout:
            raise TimeoutError("no reply from the broker") from None
        except OSError:
            self.close()
            raise
        finally:
            with self._lock:
                self._pending.pop(corr, None)

    def _recv(self, n: int) -> bytes:
        buf = bytearray(n)
        view = memoryview(buf)
        while view:
            got = self._sock.recv_into(view)
            if got == 0:
                raise ConnectionError("the broker closed the connection")
            view = view[got:]
        return bytes(buf)

    def _read_loop(self) -> None:
        try:
            while True:
                (length,) = struct.unpack(">I", self._recv(4))
                if not 6 <= length <= 64 << 20:
                    raise ConnectionError("invalid frame")
                frame = self._recv(length)
                corr, code = struct.unpack(">IH", frame[:6])
                with self._lock:
                    fut = self._pending.pop(corr, None)
                if fut is None:
                    continue
                if code:
                    fut.set_exception(PulseMQError(code, frame[6:].decode("utf-8", "replace")))
                else:
                    fut.set_result(frame[6:])
        except (OSError, struct.error):
            self.close()

    def close(self) -> None:
        with self._lock:
            if self.closed:
                return
            self.closed = True
            pending, self._pending = self._pending, {}
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._sock.close()
        for fut in pending.values():
            fut.set_exception(ConnectionError("connection lost"))


def _retriable(e: BaseException) -> bool:
    if isinstance(e, PulseMQError):
        return e.code in _RETRIABLE
    return isinstance(e, (OSError, TimeoutError))


class Client:
    """A connection to a cluster. Safe to share between threads.

    Any broker serves any request, so one address is enough; giving several lets
    the client move on when a broker is down.
    """

    def __init__(
        self,
        brokers: str | Sequence[str] = "127.0.0.1:7150",
        *,
        token: str = "",
        client_id: str = "python-client",
        request_timeout: float = 30.0,
    ) -> None:
        self._brokers = [brokers] if isinstance(brokers, str) else list(brokers)
        if not self._brokers:
            raise ValueError("at least one broker address is required")
        self._token, self.client_id, self.request_timeout = token, client_id, request_timeout
        self._lock = threading.Lock()
        self._conn: _Connection | None = None
        self._index = random.randrange(len(self._brokers))
        self._closed = False

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._conn:
                self._conn.close()

    def _connect(self) -> _Connection:
        with self._lock:
            if self._closed:
                raise RuntimeError("client is closed")
            if self._conn and not self._conn.closed:
                return self._conn
            last: Exception | None = None
            for _ in self._brokers:
                address = self._brokers[self._index % len(self._brokers)]
                self._index += 1
                try:
                    self._conn = _Connection(address, self.client_id, self._token)
                    return self._conn
                except (OSError, TimeoutError) as e:
                    last = e
            raise ConnectionError(f"no broker is reachable: {last}")

    def _call(self, api: int, payload: bytes, timeout: float | None = None) -> tuple[bytes, int]:
        """Send a request, retrying transient failures. Returns (reply, attempts)."""
        deadline = time.monotonic() + (timeout or self.request_timeout)
        wait, attempts = 0.02, 0
        while True:
            attempts += 1
            try:
                return self._connect().call(api, payload, max(0.01, deadline - time.monotonic())), attempts
            except Exception as e:
                if isinstance(e, PulseMQError):
                    e.attempts = attempts  # type: ignore[attr-defined]
                if not _retriable(e) or time.monotonic() + wait > deadline:
                    raise
            time.sleep(wait * random.uniform(1, 2))
            wait = min(wait * 2, 0.5)

    def create_topic(
        self,
        name: str,
        *,
        partitions: int = 0,
        replication_factor: int = 0,
        retention_ms: int = 0,
        retention_bytes: int = 0,
        segment_bytes: int = 0,
        exist_ok: bool = False,
    ) -> None:
        """Create a topic. Zero selects the broker's default, -1 unlimited retention."""
        w = Writer().string(name).i32(partitions).i32(replication_factor)
        w.i64(retention_ms).i64(retention_bytes).i64(segment_bytes)
        try:
            self._call(CREATE_TOPIC, w.bytes())
        except PulseMQError as e:
            # A repeated attempt finds the topic its predecessor created.
            if e.code != TOPIC_EXISTS or not (exist_ok or getattr(e, "attempts", 1) > 1):
                raise

    def delete_topic(self, name: str) -> None:
        self._call(DELETE_TOPIC, Writer().string(name).bytes())

    def fetch(
        self, topic: str, partition: int, offset: int, *, max_bytes: int = 1 << 20, wait: float = 0
    ) -> tuple[list[Message], int]:
        """Read committed records without a group. Returns (messages, next offset)."""
        q = Writer().string(topic).i32(partition).i64(offset).i32(max_bytes).u32(int(wait * 1000))
        r = Reader(self._call(FETCH, q.bytes(), self.request_timeout + wait)[0])
        r.i64(), r.i64()
        next_offset = r.i64()
        out = []
        for _ in range(r.u32()):
            off = r.i64()
            rec = _read_record(r)
            out.append(Message(topic, partition, off, 0, rec.key, rec.value, rec.headers, rec.timestamp))
        return out, next_offset

    def admin(self, operation: str, body: Any = None) -> Any:
        """Run a management operation, for example ``admin("cluster")``."""
        raw, _ = self._call(ADMIN, Writer().string(operation).blob(json.dumps(body or {}).encode()).bytes())
        return json.loads(raw) if raw else None

    def producer(self, *, acks: str = "quorum") -> "Producer":
        return Producer(self, acks)

    def consumer(self, group: str, topics: str | Iterable[str], **options: Any) -> "Consumer":
        """Join a consumer group; see Consumer for the options."""
        return Consumer(self, group, [topics] if isinstance(topics, str) else list(topics), **options)


class Producer:
    """Sends records. A batch is retried under one sequence number, so a retry
    after a lost reply does not store it twice. Records sent by one producer keep
    their order within a partition."""

    def __init__(self, client: Client, acks: str = "quorum") -> None:
        if acks not in ("quorum", "leader"):
            raise ValueError("acks must be 'quorum' or 'leader'")
        self._client, self._acks = client, 2 if acks == "quorum" else 1
        self._id, self._seq = secrets.randbits(64) | 1, 0
        self._lock = threading.Lock()

    def send(
        self,
        topic: str,
        value: bytes | str,
        *,
        key: bytes | str | None = None,
        headers: dict[str, bytes] | None = None,
        partition: int = ANY_PARTITION,
    ) -> Placement:
        """Send one record and wait until it is acknowledged."""
        value = value.encode() if isinstance(value, str) else value
        key = key.encode() if isinstance(key, str) else key
        return self.send_batch(topic, [Record(value, key, headers or {})], partition=partition)[0]

    def send_batch(self, topic: str, records: Sequence[Record], *, partition: int = ANY_PARTITION) -> list[Placement]:
        """Send many records in one request, which is far faster than one by one."""
        if not records:
            return []
        with self._lock:  # one batch at a time keeps the order
            self._seq += 1
            w = Writer().string(topic).i32(partition).u8(self._acks).u64(self._id).u64(self._seq).u32(len(records))
            for rec in records:
                _write_record(w, rec)
            r = Reader(self._client._call(PRODUCE, w.bytes())[0])
        return [Placement(r.i32(), r.i64()) for _ in range(r.u32())]


class Consumer:
    """A member of a consumer group. Heartbeats run in a background thread.

    Options left out keep the group's current policy (defaults in parentheses):
    mode "ordered" or "shared" ("ordered"), start "earliest" or "latest"
    ("earliest"), max_attempts (5; -1 for no limit), ack_timeout (30), and
    backoff_initial (0.5), backoff_max (60), backoff_factor (2). Times are seconds.
    """

    def __init__(
        self,
        client: Client,
        group: str,
        topics: list[str],
        *,
        mode: str = "",
        start: str = "",
        max_attempts: int = 0,
        ack_timeout: float = 0,
        backoff_initial: float = 0,
        backoff_max: float = 0,
        backoff_factor: float = 0,
        session_timeout: float = 10,
    ) -> None:
        self._client, self.group, self._mode = client, group, mode
        w = Writer().string(group).string(client.client_id).u32(len(topics))
        for t in topics:
            w.string(t)
        w.u32(int(session_timeout * 1000)).string(mode).string(start).i32(max_attempts).i64(int(ack_timeout * 1000))
        w.i64(int(backoff_initial * 1000)).i64(int(backoff_max * 1000)).u32(int(backoff_factor * 1000))
        self._join_request = w.bytes()
        self._lock = threading.Lock()
        self.member = ""
        self.assigned: list[tuple[str, int]] = []
        self._stop = threading.Event()
        interval = self._join() / 3
        self._thread = threading.Thread(target=self._heartbeats, args=(interval,), name="pulsemq-heartbeat", daemon=True)
        self._thread.start()

    def __enter__(self) -> "Consumer":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _membership(self, raw: bytes, expect: str | None = None) -> float:
        r = Reader(raw)
        member, _, session = r.string(), r.u32(), r.u32()
        assigned = [(r.string(), r.i32()) for _ in range(r.u32())]
        with self._lock:
            if expect is None or self.member == expect:
                self.member, self.assigned = member, assigned
        return session / 1000

    def _join(self) -> float:
        return self._membership(self._client._call(JOIN, self._join_request)[0])

    def _ref(self, member: str) -> bytes:
        return Writer().string(self.group).string(member).bytes()

    def _forget(self, member: str) -> None:
        with self._lock:
            if self.member == member:
                self.member, self.assigned = "", []

    def _heartbeats(self, interval: float) -> None:
        while not self._stop.wait(interval):
            member = self.member
            if not member:
                continue
            try:
                self._membership(self._client._call(HEARTBEAT, self._ref(member), interval)[0], member)
            except Exception:
                pass  # poll notices an expired membership and joins again

    def poll(self, max_messages: int = 100, wait: float = 5.0) -> list[Message]:
        """Wait up to ``wait`` seconds for deliveries."""
        while not self._stop.is_set():
            member = self.member
            if not member:
                self._join()
                continue
            q = Writer().string(self.group).string(member).i32(max_messages).i32(4 << 20).u32(int(wait * 1000))
            try:
                r = Reader(self._client._connect().call(POLL, q.bytes(), wait + 10))
            except PulseMQError as e:
                if e.code == UNKNOWN_MEMBER:
                    self._forget(member)
                    continue
                if e.code == TIMEOUT:
                    self._abandon(member)
                elif e.code not in _RETRIABLE:
                    raise
            except (OSError, TimeoutError):
                self._abandon(member)
            else:
                r.u32()
                out = []
                for _ in range(r.u32()):
                    topic, partition, offset, tag, attempt = r.string(), r.i32(), r.i64(), r.u64(), r.u32()
                    rec = _read_record(r)
                    out.append(Message(topic, partition, offset, attempt, rec.key, rec.value, rec.headers, rec.timestamp, tag, member))
                return out
            self._stop.wait(0.1)
        return []

    def _abandon(self, member: str) -> None:
        # The lost reply may have carried deliveries. Leaving returns them to the
        # group at once instead of after the acknowledgement timeout.
        try:
            self._client._call(LEAVE, self._ref(member), 2)
        except Exception:
            pass
        self._forget(member)

    def _settle(self, messages: Sequence[Message], action: int, delay_ms: int, reason: str) -> None:
        if not messages:
            return
        w = Writer().string(self.group).string(messages[0].member).u32(len(messages))
        for m in messages:
            w.string(m.topic).i32(m.partition).i64(m.offset).u64(m.tag).u8(action).i64(delay_ms).string(reason[:1000])
        r = Reader(self._client._call(SETTLE, w.bytes())[0])
        stale = sum(1 for _ in range(r.u32()) if r.u8() == 0)
        if stale:
            raise StaleDelivery(f"{stale} of {len(messages)} deliveries were no longer valid and will be repeated")

    def ack(self, *messages: Message) -> None:
        """Mark messages as processed. On return this is committed in the cluster."""
        self._settle(messages, 1, 0, "")

    def nack(self, message: Message, reason: str = "", *, delay: float | None = None) -> None:
        """Report a failure; retried after ``delay`` seconds or the group's backoff."""
        self._settle([message], 2, -1 if delay is None else int(delay * 1000), reason)

    def reject(self, message: Message, reason: str = "") -> None:
        """Move a message to the dead-letter queue without further attempts."""
        self._settle([message], 3, 0, reason)

    def extend(self, message: Message, seconds: float) -> None:
        """Allow more time before the delivery times out."""
        self._settle([message], 4, int(seconds * 1000), "")

    def run(self, handler: Callable[[Message], None], stop: threading.Event | None = None) -> None:
        """Process messages one by one until ``stop`` is set or the consumer closes.

        Returning acknowledges the message, raising retries it, and raising
        Permanent dead-letters it. Handlers must tolerate repeats.
        """
        while not self._stop.is_set() and not (stop and stop.is_set()):
            failed: set[tuple[str, int]] = set()
            done: list[Message] = []
            for m in self.poll(100, 1.0):
                if stop and stop.is_set():
                    break
                if (m.topic, m.partition) in failed:
                    continue  # revoked together with the failed message
                try:
                    handler(m)
                    done.append(m)
                    continue
                except Exception as e:
                    error = e
                try:
                    self.ack(*done)
                    if isinstance(error, Permanent):
                        self.reject(m, str(error))
                    else:
                        self.nack(m, str(error) or type(error).__name__)
                except StaleDelivery:
                    pass
                done = []
                if self._mode != "shared":
                    failed.add((m.topic, m.partition))
            try:
                self.ack(*done)
            except StaleDelivery:
                pass

    def close(self) -> None:
        """Leave the group. Unsettled deliveries go to other members at once."""
        if self._stop.is_set():
            return
        self._stop.set()
        self._thread.join(timeout=5)
        if self.member:
            try:
                self._client._call(LEAVE, self._ref(self.member), 3)
            except Exception:
                pass
