import type { Cluster } from '../api.ts';
import { Belt, type BeltRow } from '../belt.tsx';
import { TimeChart } from '../chart.tsx';
import { ago, bytes, count, duration, full, plural, rate } from '../format.ts';
import { attention, clusterState, list, topicState, userTopics } from '../health.ts';
import { usePrefs } from '../prefs.ts';
import { Link, speed, to, useCluster, useIsAdmin, useLive, type Note } from '../state.tsx';
import { Empty, Head, Section, Status } from '../ui.tsx';

/** How long until a group has caught up, from the last ten seconds. */
export function outlook(lag: number, change: number): string {
  if (!lag) return 'up to date';
  if (change > 0.5) return `growing by ${rate(change)}/s`;
  if (change < -0.5) return `done in ${duration((lag / -change) * 1000)}`;
  return 'steady';
}

/** One row per group that reads the topic; `partition` narrows it down. */
export function groupRows(c: Cluster, notes: Note[], topic: string, partition?: number): BeltRow[] {
  return list(c.groups).flatMap((g) => {
    const parts = list(g.partitions).filter((p) => p.topic === topic && (partition === undefined || p.partition === partition));
    if (!parts.length) return [];
    const lag = parts.reduce((n, p) => n + p.lag, 0), retrying = parts.reduce((n, p) => n + p.retrying, 0), idle = g.state !== 'active';
    const change = speed(notes, 'lag', `${g.name}/${topic}`, 10);
    return [{
      key: g.name, label: <Link href={to('groups', g.name)}>{g.name}</Link>, lag, ticks: parts.map((p) => p.lag), stopped: idle, retrying,
      numbers: <><b>{count(lag)}</b> <span>{idle ? 'nobody connected' : retrying ? `${retrying} failing` : partition === undefined ? outlook(lag, change) : lag ? 'behind' : 'up to date'}</span></>,
    }];
  });
}

export function Overview() {
  const c = useCluster();
  const { notes } = useLive();
  const { lagLimit } = usePrefs();
  const admin = useIsAdmin();
  const state = clusterState(c), todo = attention(c, lagLimit);
  const topics = userTopics(c).toSorted((a, b) => b.inRate.messages - a.inRate.messages || b.records - a.records);
  const end = Math.floor(c.at / 1000) - 1, h = list(c.history).filter((s) => s.t <= end);
  const values = (key: 'in' | 'acked' | 'failed' | 'dead') => new Map(h.map((s) => [s.t, s[key]]));
  return (
    <>
      <Head title={<Status tone={state.tone}>{state.text}</Status>} note={state.detail} />
      {todo.length > 0 && <ul className="todo" aria-label="Needs attention">{todo.map((t) => <li key={t.text}><Status tone={t.tone}>{t.text}</Status><Link href={t.href}>{t.action}</Link></li>)}</ul>}
      {!topics.length ? (
        <Empty title="No topics yet">
          <p>The playground creates one, publishes to it and consumes from it, so you can see a queue grow and drain within a minute.</p>
          <p className="buttons start"><Link className="button primary" href="/play">Open the playground</Link>{admin && <Link className="button" href="/topics?do=create">Create a topic</Link>}</p>
        </Empty>
      ) : (
        <Section title="On the belt" note="Each belt is a topic, the newest message at the left. A group’s mark shows how far behind it is: lime waits for somebody, grey is done and kept.">
          {topics.slice(0, 5).map((t, i) => {
            const rows = groupRows(c, notes, t.name), s = topicState(t);
            return (
              <Belt key={t.name} axis={i === Math.min(topics.length, 5) - 1} title={<Link href={to('topics', t.name)}><b>{t.name}</b></Link>} end={t.partitions.reduce((n, p) => n + p.hw, 0)} rate={t.inRate.messages} kept={t.records} rows={rows}
                numbers={<><b>{rate(t.inRate.messages)}/s</b> <span>{s.tone === 'good' ? `${count(t.records)} kept` : s.text}</span></>} />
            );
          })}
          {topics.length > 5 && <p className="more"><Link href="/topics">All {topics.length} topics</Link></p>}
        </Section>
      )}
      <div className="charts">
        <TimeChart title="Messages per second" unit="/s" end={end} series={[{ name: 'Published', tone: 'msg', values: values('in') }, { name: 'Acknowledged, all groups', tone: 'ink', values: values('acked') }]} />
        <TimeChart title="Trouble per second" unit="/s" end={end} series={[{ name: 'Failed or timed out', tone: 'retry', values: values('failed') }, { name: 'Given up', tone: 'dead', dash: true, values: values('dead') }]} />
      </div>
      <Section title="Brokers" actions={<Link href="/brokers">Leaders and copies</Link>}>
        <ul className="brokers">{list(c.brokers).map((b) => (
          <li key={b.id}><h3>Broker {b.id}{b.id === c.controller && <small> controller</small>}</h3>{b.up ? <Status tone="good">Up since {ago(b.startedAt ?? c.at, c.at).replace(' ago', '')}</Status> : <Status tone="critical">Not answering</Status>}
            <p>{b.up ? `Leads ${full(b.leaders)} of ${plural(b.replicas, 'copy', 'copies')}, ${bytes(b.bytes)} on disk, ${plural(b.connections, 'connection')}` : b.addr}</p></li>
        ))}</ul>
      </Section>
    </>
  );
}
