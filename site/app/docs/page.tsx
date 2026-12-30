import type { Metadata } from "next";
import { REPO } from "~/components/repo";

export const metadata: Metadata = { title: "Run it", description: "Start a PulseMQ cluster, publish and consume your first messages, and find your way around." };
const D = `${REPO}/blob/main/docs`, settings: [string, string][] = [
  ["PULSEMQ_ID", "The number of this broker, unique in the cluster"], ["PULSEMQ_LISTEN", "127.0.0.1:7150, for the clients"], ["PULSEMQ_HTTP", "127.0.0.1:7160, for the dashboard, the HTTP API and metrics"], ["PULSEMQ_PEERS", "All brokers as 1=host:port,2=host:port. Without it, one broker runs alone."], ["PULSEMQ_DATA_DIR", "data"],
  ["PULSEMQ_FSYNC", "interval, always or never. What a power cut can take."], ["PULSEMQ_RETENTION", "168h. How long messages are kept."], ["PULSEMQ_ADMIN_TOKEN", "None. Needed before a broker listens on anything but this computer."],
];

export default function Docs() {
  return (
    <article className="page">
      <header><h1>Run it yourself.</h1><p className="lede">You need Go 1.25 or newer. The dashboard is already built into the source, so Node.js is not needed.</p></header>
      <nav className="toc" aria-label="On this page"><a href="#shop">The shop</a><a href="#first">First message</a><a href="#dashboard">Dashboard</a><a href="#consumer">Writing a consumer</a><a href="#settings">Settings</a><a href="#more">More</a></nav>
      <section id="shop"><h2>The shop</h2><pre tabIndex={0} aria-label="Start the shop">{`git clone ${REPO}
cd pulsemq
examples/ecommerce/run.sh`}</pre><p>This starts three brokers and a small shop with made-up orders. It kills a service, brings it back, sends an order that cannot be shipped, and repairs that. Then it keeps running, and the dashboard is at <code>http://127.0.0.1:7160</code>.</p></section>
      <section id="first"><h2>First message</h2><p>An empty cluster, and the command line:</p><pre tabIndex={0} aria-label="An empty cluster and a first message">{`go build -o bin/pulsemq ./cmd/pulsemq
bin/pulsemq cluster          # three brokers, stop with Ctrl-C

# in another terminal
bin/pulsemq topic create payments -partitions 3
bin/pulsemq produce payments -m '{"order":17}' -key customer-9
bin/pulsemq consume payments -group ledger`}</pre></section>
      <section id="dashboard"><h2>Dashboard</h2><ol className="steps"><li><b>Open the playground</b> and press Start. The page itself publishes and consumes, on the real cluster.</li><li><b>Pause the consumer</b> and watch the lime part of the belts grow. Continue it.</li><li><b>Send a broken message.</b> It fails three times and appears under “Dead letters”, with its reason.</li><li><b>Open a message</b> under “Messages” to see which groups have handled it.</li></ol></section>
      <section id="consumer"><h2>Writing a consumer</h2><dl className="terms"><div><dt>Expect repeats</dt><dd>A message comes again if your program crashes before it acknowledges, or takes too long. Remember what you have done, for example by the order number.</dd></div><div><dt>Fail on purpose</dt><dd>Refuse a message to try again later. Reject it to skip the remaining attempts.</dd></div><div><dt>Choose a mode</dt><dd>“Ordered” keeps the order in each partition, and a failing message holds up those behind it. “Shared” is a plain work queue without order.</dd></div><div><dt>Ask for more time</dt><dd>A long job can extend its time to acknowledge while it runs.</dd></div></dl></section>
      <section id="settings"><h2>Settings</h2><dl className="terms">{settings.map(([k, v]) => <div key={k}><dt><code>{k}</code></dt><dd>{v}</dd></div>)}</dl></section>
      <section id="more"><h2>More</h2><p>Containers, TLS, backups and upgrades are in the <a href={`${D}/DEPLOYMENT.md`}>deployment guide</a>. How the log, the elections and the deliveries work is in the <a href={`${D}/ARCHITECTURE.md`}>architecture notes</a>. The <a href={`${D}/PROTOCOL.md`}>protocol</a> is documented for anybody who wants to write a client.</p></section>
    </article>
  );
}
