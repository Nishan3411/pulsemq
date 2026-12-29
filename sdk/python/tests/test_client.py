"""Tests against real broker processes. Run: python -m unittest -v (from sdk/python).

PULSEMQ_BIN names the broker binary (default: bin/pulsemq in the repository).
"""

import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "sdk" / "python"))

from pulsemq import Client, Permanent, PulseMQError, Record, StaleDelivery  # noqa: E402

BIN = os.environ.get("PULSEMQ_BIN", str(ROOT / "bin" / "pulsemq"))


FIRST_PORT = int(os.environ.get("PULSEMQ_TEST_PORT", "7150"))  # uses up to 20 ports from here


reserved = set()  # a broker that is restarting has its port closed for a moment


def free_ports(n):
    ports = []
    for port in range(FIRST_PORT, FIRST_PORT + 20):
        if port in reserved:
            continue
        try:
            socket.create_server(("127.0.0.1", port)).close()
        except OSError:
            continue
        ports.append(port)
        if len(ports) == n:
            reserved.update(ports)
            return ports
    raise RuntimeError(f"no {n} free ports from {FIRST_PORT}")


class Cluster:
    def __init__(self, n, env=None):
        self.dir = tempfile.TemporaryDirectory()
        self.addresses = [f"127.0.0.1:{p}" for p in free_ports(n)]
        self.env = {**os.environ, **(env or {})}
        self.procs = [None] * n
        for i in range(n):
            self.start(i)

    def start(self, i):
        peers = ",".join(f"{k + 1}={a}" for k, a in enumerate(self.addresses))
        self.procs[i] = subprocess.Popen(
            [BIN, "broker", "-id", str(i + 1), "-listen", self.addresses[i], "-http", "off", "-peers", peers,
             "-data", f"{self.dir.name}/{i}", "-election-timeout", "500ms", "-log-level", "error"],
            stdout=subprocess.DEVNULL, env=self.env)

    def kill(self, i):
        self.procs[i].kill()
        self.procs[i].wait()

    def close(self):
        for p in self.procs:
            p.kill()
            p.wait()
        self.dir.cleanup()


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster(3)

    @classmethod
    def tearDownClass(cls):
        cls.cluster.close()

    def setUp(self):
        self.client = Client(self.cluster.addresses)
        self.addCleanup(self.client.close)
        self.topic = self.id().rsplit(".", 1)[1]

    def test_round_trip(self):
        self.client.create_topic(self.topic, partitions=2)
        with self.assertRaises(PulseMQError) as e:
            self.client.create_topic(self.topic)
        self.assertEqual(e.exception.code, 7)
        self.client.create_topic(self.topic, exist_ok=True)
        p = self.client.producer()
        at = p.send(self.topic, "héllo", key="k", headers={"h": b"\x00\xff"})
        p.send(self.topic, b"", key=b"k")
        with self.client.consumer("g-rt", self.topic) as c:
            got = []
            while len(got) < 2:
                batch = c.poll(10, 5)
                got += batch
                c.ack(*batch)
            self.assertEqual((got[0].value.decode(), got[0].key, got[0].headers, got[0].attempt), ("héllo", b"k", {"h": b"\x00\xff"}, 1))
            self.assertEqual((got[0].partition, got[0].offset), (at.partition, at.offset))
            self.assertEqual(got[1].value, b"")
            self.assertEqual(len(c.assigned), 2)
        records, _ = self.client.fetch(self.topic, at.partition, at.offset)
        self.assertEqual(records[0].value.decode(), "héllo")

    def test_retry_dead_letter_and_redrive(self):
        self.client.create_topic(self.topic, partitions=1)
        p = self.client.producer()
        p.send_batch(self.topic, [Record(b"good"), Record(b"bad"), Record(b"hopeless")])
        stop, seen = threading.Event(), []

        def handle(m):
            seen.append((m.value, m.attempt))
            if m.value == b"bad":
                raise ValueError("cannot parse")
            if m.value == b"hopeless":
                raise Permanent("never works")

        with self.client.consumer("w", self.topic, max_attempts=2, backoff_initial=0.05) as c:
            t = threading.Thread(target=c.run, args=(handle, stop))
            t.start()
            letters = {}
            deadline = time.time() + 15
            while time.time() < deadline and len(letters.get("letters", [])) < 2:
                time.sleep(0.1)
                try:
                    letters = self.client.admin("dlq.list", {"topic": f"{self.topic}.w.dlq"})
                except PulseMQError:
                    pass
            stop.set()
            t.join()
        self.assertEqual(seen, [(b"good", 1), (b"bad", 1), (b"bad", 2), (b"hopeless", 1)])
        self.assertEqual([(x["message"]["value"], x["reason"], x["attempts"]) for x in letters["letters"]],
                         [("bad", "cannot parse", 2), ("hopeless", "never works", 1)])
        self.assertEqual(self.client.admin("dlq.redrive", {"topic": f"{self.topic}.w.dlq", "all": True})["resolved"], 2)
        with self.client.consumer("w", self.topic) as c:
            self.assertEqual([m.value for m in c.poll(10, 5)], [b"bad", b"hopeless"])

    def test_stale_ack(self):
        self.client.create_topic(self.topic, partitions=1)
        self.client.producer().send(self.topic, "x")
        with self.client.consumer("g-stale", self.topic, ack_timeout=0.2, backoff_initial=0.05) as c:
            first = c.poll(1, 5)[0]
            time.sleep(0.6)
            with self.assertRaises(StaleDelivery):
                c.ack(first)
            again = c.poll(1, 5)[0]
            self.assertEqual((again.offset, again.attempt), (first.offset, 2))
            c.ack(again)

    def test_survives_broker_kill(self):
        self.client.create_topic(self.topic, partitions=3)
        total, sent = 1500, threading.Event()

        def produce():
            p = self.client.producer()
            for i in range(0, total, 10):
                p.send_batch(self.topic, [Record(str(i + k).encode(), key=str(k).encode()) for k in range(10)])
            sent.set()

        t = threading.Thread(target=produce)
        got = []
        with self.client.consumer("g-kill", self.topic) as c:
            t.start()
            deadline, killed = time.time() + 60, False
            while (len(set(got)) < total or not sent.is_set()) and time.time() < deadline:
                batch = c.poll(200, 1)
                try:
                    c.ack(*batch)
                except StaleDelivery:
                    pass
                got += [int(m.value) for m in batch]
                if not killed and len(got) > 200:
                    self.cluster.kill(0)
                    killed = True
            t.join()
            self.cluster.start(0)
        self.assertTrue(killed)
        self.assertEqual(sorted(set(got)), list(range(total)))

    def test_wrong_token(self):
        guarded = Cluster(1, {"PULSEMQ_ADMIN_TOKEN": "secret"})
        self.addCleanup(guarded.close)
        for attempt in range(50):  # wait for the broker to listen
            try:
                with Client(guarded.addresses, token="secret", request_timeout=1) as c:
                    c.admin("cluster")
                break
            except OSError:
                time.sleep(0.1)
        with Client(guarded.addresses, token="wrong") as c, self.assertRaises(PulseMQError) as e:
            c.admin("cluster")
        self.assertEqual(e.exception.code, 5)


if __name__ == "__main__":
    unittest.main()
