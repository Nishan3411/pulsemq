import type { Metadata } from "next";
import { REPO } from "~/components/repo";

export const metadata: Metadata = { title: "Measurements", description: "Throughput, latency and failure tests of PulseMQ, with the conditions they were taken under." };
const rate: [string, number, number][] = [["Publish", 2603567, 44292], ["Consume and acknowledge", 3339611, 287934]], top = 3339611;
const time: [string, string, string][] = [["Publish to acknowledgement, half of the messages", "0.21 ms", "66.4 ms"], ["Publish to acknowledgement, 99 of 100", "5.2 ms", "97.8 ms"], ["Publish to delivery, half of the messages", "0.19 ms", "78.1 ms"], ["Publish to delivery, 99 of 100", "5.9 ms", "120.4 ms"]];
const crash: [string, string][] = [
  ["One broker, killed 12 times while publishing", "1,036,354 acknowledged records, all present once and in order"], ["Three brokers, killed 8 times while publishing and consuming", "34,551 acknowledged records, all consumed. 3 deliveries were repeated."],
  ["A follower returns after missing 64,550 records", "Caught up 409 ms after its start. The logs of all three brokers are identical, byte for byte."], ["A frozen leader wakes up with 5 records that only it had", "They are cut off, and the logs agree again."],
  ["A leader is frozen while another broker passes a message on to it", "The new leader stored it 1.29 s later. An election starts after 0.6 s of silence."],
  ["A consumer is killed while it holds 5 messages", "They were delivered again after 1.04 s, with a session timeout of 1 s."],
];
const full = (n: number) => n.toLocaleString("en-US");

export default function Measurements() {
  return (
    <article className="page">
      <header><h1>Measured, and how.</h1><p className="lede">All numbers come from one Apple M5 laptop with 16 GB of memory, on battery. Brokers and clients shared it, and everything went over the loopback interface, so no network is included.</p></header>
      <nav className="toc" aria-label="On this page"><a href="#rate">Messages per second</a><a href="#time">Time for one message</a><a href="#crash">Crashes</a><a href="#repeat">Repeat it</a></nav>
      <section id="rate"><h2>Messages per second</h2><p>Three brokers, six partitions, three replicas, 100-byte values, four producers with batches of 1,000, three consumers. Each value is the median of three runs.</p>
        {([["Flushed to disk every 100 ms, the default", 1], ["Flushed to disk before every answer", 2]] as const).map(([name, i]) => <div key={name}><h3>{name}</h3><ul className="bars">{rate.map((r) => <li key={r[0]} className={i === 1 ? "main" : undefined}><span>{r[0]}</span><div><i style={{ width: `${(r[i] / top) * 100}%` }} /><output>{full(r[i])}</output></div></li>)}</ul></div>)}
        <p>The runs are short: about 0.4 seconds for a million records. With other heavy work on the same machine, the default setting published 802,809 to 1,254,109 records per second.</p>
        <p>The second setting is slow because three brokers share one disk, and each answer waits until a majority has emptied its write cache. It is the one that survives a power cut of all brokers at the same moment.</p>
      </section>
      <section id="time"><h2>Time for one message</h2><p>At 2,000 messages per second, so that no queue forms.</p>
        <div className="wide-table" tabIndex={0} role="region" aria-label="Time for one message"><table><thead><tr><th scope="col">From, to</th><th scope="col" className="n">Flush every 100 ms</th><th scope="col" className="n">Flush every time</th></tr></thead><tbody>{time.map((r) => <tr key={r[0]}><th scope="row">{r[0]}</th><td className="n">{r[1]}</td><td className="n">{r[2]}</td></tr>)}</tbody></table></div>
      </section>
      <section id="crash"><h2>Crashes</h2><p>These tests start separate broker processes and kill or freeze them, without warning.</p>
        <dl className="terms">{crash.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
      </section>
      <section id="repeat"><h2>Repeat it</h2><pre tabIndex={0} aria-label="Commands to repeat the measurements">{`go build -o bin/pulsemq ./cmd/pulsemq
bin/pulsemq cluster                  # in one terminal
bin/pulsemq bench -records 1000000   # in another
make e2e                             # the crash tests`}</pre><p>PulseMQ was not compared with Kafka or any other queue. What was and was not tested is in the <a href={`${REPO}#measured-results`}>README</a>.</p></section>
    </article>
  );
}
