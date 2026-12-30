"""Records what publishers and a consumer notice when a broker fails, for the page's "Pull the plug".

    go build -o bin/pulsemq ./cmd/pulsemq && python3 site/scripts/data.py

Starts real clusters of three brokers on ports 8170 to 8182 and writes data/failure.json. Each case runs three
times; the run with the middle interruption is kept, and the range of all three is noted.
"""
import collections, json, pathlib, platform, shutil, signal, subprocess, sys, tempfile, threading, time

root = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(root / "sdk/python"))
from pulsemq import Client  # noqa: E402

PORTS, FAIL, BACK, END, EVERY = [8170, 8171, 8172], 1.5, 5.0, 7.0, 0.02
CASES = [("kill", "Kill it", signal.SIGKILL), ("freeze", "Freeze it", signal.SIGSTOP), ("stop", "Stop it properly", signal.SIGTERM)]


def broker(i: int, data: str) -> subprocess.Popen:
    peers = ",".join(f"{n + 1}=127.0.0.1:{p}" for n, p in enumerate(PORTS))
    return subprocess.Popen([root / "bin/pulsemq", "broker", "-id", str(i + 1), "-listen", f"127.0.0.1:{PORTS[i]}", "-http", f"127.0.0.1:{PORTS[i] + 10}",
                             "-data", f"{data}/{i + 1}", "-peers", peers, "-log-level", "error"])


def run(sign: signal.Signals) -> dict:
    data = tempfile.mkdtemp(prefix="pulsemq-record-")
    procs = [broker(i, data) for i in range(3)]
    acks: list[tuple[float, int, int]] = []
    got: collections.Counter = collections.Counter()
    errors: list[str] = []
    try:
        time.sleep(1)
        with Client([f"127.0.0.1:{p}" for p in PORTS], request_timeout=20) as c:
            c.create_topic("plug", partitions=3)
            for _ in range(100):
                topic = next((t for t in c.admin("cluster")["topics"] if t["name"] == "plug"), None)
                if topic and all(p["leader"] for p in topic["partitions"]):
                    break
                time.sleep(0.1)
            leaders = [p["leader"] for p in topic["partitions"]]
        # The victim leads partition 1 and nothing the clients talk to directly.
        victim = leaders[1] - 1
        alive = [f"127.0.0.1:{p}" for i, p in enumerate(PORTS) if i != victim]
        client, halt = Client(alive, request_timeout=20), threading.Event()
        consumer = client.consumer("reader", "plug")

        def read() -> None:
            while not halt.is_set() or sum(got.values()) < len(acks):
                try:
                    for m in consumer.poll(200, wait=0.3):
                        got[m.partition, m.offset] += 1
                        consumer.ack(m)
                except Exception as e:  # noqa: BLE001
                    errors.append(f"{type(e).__name__}: {e}")
                if halt.is_set() and time.monotonic() > start + END + 15:
                    return

        def write(part: int) -> None:
            producer, n = client.producer(), 0
            while (at := time.monotonic() - start) < END:
                placed = producer.send("plug", f"{part}-{n}", partition=part)
                acks.append((time.monotonic() - start, part, placed.offset))
                n += 1
                time.sleep(max(0.0, EVERY - (time.monotonic() - start - at)))

        start = time.monotonic()
        threads = [threading.Thread(target=write, args=(p,)) for p in range(3)]
        reader = threading.Thread(target=read)
        for t in [*threads, reader]:
            t.start()
        time.sleep(max(0, start + FAIL - time.monotonic()))
        failed = time.monotonic() - start
        procs[victim].send_signal(sign)
        time.sleep(max(0, start + BACK - time.monotonic()))
        if sign == signal.SIGSTOP:
            procs[victim].send_signal(signal.SIGCONT)
        else:
            procs[victim].wait(10)
            procs[victim] = broker(victim, data)
        back = time.monotonic() - start
        for t in threads:
            t.join()
        halt.set()
        reader.join()
        consumer.close()
        client.close()
    finally:
        for p in procs:
            p.send_signal(signal.SIGCONT)
            p.terminate()
        for p in procs:
            p.wait(15)
        shutil.rmtree(data)
    times = [[round(t * 1000) for t, p, _ in sorted(acks) if p == part] for part in range(3)]
    gaps = [max(b - a for a, b in zip(t, t[1:])) for t in times]
    return {"failed": round(failed * 1000), "back": round(back * 1000), "times": times, "gaps": gaps, "leaders": leaders, "victim": victim + 1, "published": len(acks),
            "missing": sum(1 for _, p, o in acks if not got[p, o]), "repeated": sum(n - 1 for n in got.values() if n > 1), "errors": len(errors)}


out = []
for key, name, sign in CASES:
    runs = sorted((run(sign) for _ in range(3)), key=lambda r: r["gaps"][1])
    out.append({"key": key, "name": name, **runs[1], "range": [runs[0]["gaps"][1], runs[2]["gaps"][1]], "allMissing": sum(r["missing"] for r in runs), "allPublished": sum(r["published"] for r in runs)})
    print(name, [(r["gaps"], r["published"], r["missing"], r["repeated"], r["errors"]) for r in runs], flush=True)
cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip() or platform.processor()
doc = {"recorded": time.strftime("%Y-%m-%d"), "machine": cpu, "end": END * 1000, "every": EVERY * 1000, "cases": out}
(root / "site/data/failure.json").write_text(json.dumps(doc, separators=(",", ":")) + "\n")
