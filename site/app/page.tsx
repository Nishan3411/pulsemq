import Link from "next/link";
import { guarantees } from "@/snippets";
import { Code } from "~/components/code";
import { Plug } from "~/components/plug";
import { BASE, REPO } from "~/components/repo";
import { Story } from "~/components/story";
import failure from "~/data/failure.json";

const date = new Date(failure.recorded).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });

export default function Home() {
  return (
    <>
      <Story />
      <section className="plug" id="plug">
        <header><h2>Pull the plug.</h2><p>Not a simulation: three real broker processes, and a publisher for each partition that sends a message every 20 milliseconds. After 1.5 seconds, something happens to the broker that leads partition 1.</p></header>
        <Plug data={failure} />
        <p className="note">Recorded on one laptop ({failure.machine}) on {date}. Each line is a message that a majority had stored. The publishers were connected to the other two brokers.</p>
      </section>
      <section className="board">
        <header><h2>See where they wait.</h2><p>The dashboard is part of the program. It shows how far each group is behind, lists every message a group has in hand, and opens any stored message with everybody who has handled it. Its playground does what you just did, on your own cluster.</p></header>
        <img src={`${BASE}/app.webp`} width={2880} height={1800} alt="The playground of the dashboard. A consumer is paused, about a hundred messages wait, and the lime part of three belts shows how many." loading="lazy" />
      </section>
      <section className="rely" id="rely">
        <h2>What you can rely on.</h2>
        <dl>{guarantees.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
      </section>
      <section className="clients"><header><h2>Speaks your language.</h2><p>The clients for Python, Node.js, Go and Java are part of the repository and need no other packages.</p></header><Code /></section>
      <section className="fast">
        <h2>2.6 million messages a second, on one laptop.</h2>
        <div><p>That is publishing 100 bytes at a time in batches of 1,000, stored by a majority of three brokers that share the machine with the clients. No network was involved, and no other queue was measured.</p><p>If every message has to reach the disk before the answer, it is 44,000. Both are measured, and so is the time a single message takes.</p><p className="after"><Link className="button" href="/measurements/">All measurements</Link></p></div>
      </section>
      <section className="limits">
        <h2>What it does not do.</h2>
        <ul><li><b>It has not run in production.</b> All brokers ran on one machine so far.</li><li><b>A cluster cannot grow.</b> Brokers cannot be added, and a topic keeps its number of partitions.</li><li><b>No TLS.</b> The binary protocol needs a private network or a tunnel.</li><li><b>Two roles for the whole cluster,</b> not for each topic.</li><li><b>No compression, transactions or delayed messages.</b></li><li><b>The clients are in no package registry.</b></li></ul>
      </section>
      <section className="own"><h2>Three brokers and a small shop, in one command.</h2><div><pre tabIndex={0} aria-label="Commands to start">{`git clone ${REPO}\ncd pulsemq\nexamples/ecommerce/run.sh   # needs Go 1.25`}</pre><p className="after"><Link className="button primary" href="/docs/">Run it yourself</Link><a href={`${REPO}/blob/main/docs/ARCHITECTURE.md`}>How it works inside</a></p></div></section>
    </>
  );
}
