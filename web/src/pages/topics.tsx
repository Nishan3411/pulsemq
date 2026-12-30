import { useEffect, useState } from 'react';
import { at, call, type ReplicaDetail, type Topic } from '../api.ts';
import { Belt } from '../belt.tsx';
import { bytes, count, dateTime, full, plural, rate, retention } from '../format.ts';
import { list, partitionState, topicState, userTopics } from '../health.ts';
import { Publish } from '../message.tsx';
import { Link, navigate, query, to, useCluster, useFetch, useIsAdmin, useLive, useQuery } from '../state.tsx';
import { DataTable, Empty, ErrorNote, Facts, Field, FormDialog, Head, Menu, Section, Status, useToast } from '../ui.tsx';
import { groupRows } from './overview.tsx';

export function TopicsPage() {
  const c = useCluster();
  const admin = useIsAdmin();
  const [q, set] = useQuery();
  const [action, setAction] = useState<[Topic, 'publish' | 'delete'] | null>(null);
  const topics = userTopics(c), text = q.get('q') ?? '', only = q.get('only');
  const waiting = (t: Topic) => Math.max(0, ...list(c.groups).map((g) => list(g.partitions).filter((p) => p.topic === t.name).reduce((n, p) => n + p.lag, 0)));
  const shown = topics.filter((t) => t.name.toLowerCase().includes(text.toLowerCase()) && (only !== 'waiting' || waiting(t) > 0) && (only !== 'trouble' || topicState(t).tone !== 'good'));
  return (
    <>
      <Head title="Topics" note="A topic is a named log, cut into partitions. Messages stay for as long as its retention says, read or not.">
        {admin ? <button type="button" className="primary" onClick={() => set({ do: 'create' })}>Create topic</button> : <span className="muted">Creating topics needs the administrator token.</span>}
      </Head>
      {topics.length > 0 && (
        <div className="filters">
          <input type="search" aria-label="Filter topics by name" placeholder="Filter by name" value={text} onChange={(e) => set({ q: e.target.value })} />
          <select aria-label="Show" value={only ?? ''} onChange={(e) => set({ only: e.target.value })}><option value="">All topics</option><option value="waiting">With messages waiting</option><option value="trouble">With replication trouble</option></select>
        </div>
      )}
      <DataTable label="Topics" rows={shown} id={(t) => t.name} start="name" onRow={(t) => navigate(to('topics', t.name))}
        empty={topics.length ? <Empty title="No topic matches"><p><button type="button" onClick={() => set({ q: null, only: null })}>Show all {topics.length}</button></p></Empty> : <Empty title="No topics yet"><p>{admin ? 'Create one here, or let the playground do it for you.' : 'Ask an administrator to create one.'} <Link href="/play">Open the playground</Link></p></Empty>}
        columns={[
          { key: 'name', head: 'Topic', sort: (t) => t.name, cell: (t) => <Link href={to('topics', t.name)}>{t.name}</Link> },
          { key: 'state', head: 'Copies', wide: true, sort: (t) => topicState(t).tone, cell: (t) => { const s = topicState(t); return <Status tone={s.tone}>{s.text}</Status>; } },
          { key: 'parts', head: 'Partitions', num: true, wide: true, sort: (t) => t.partitions.length, cell: (t) => t.partitions.length },
          { key: 'in', head: 'In, per second', num: true, sort: (t) => t.inRate.messages, cell: (t) => rate(t.inRate.messages) },
          { key: 'wait', head: 'Waiting', num: true, tip: 'For the group that is furthest behind', sort: waiting, cell: (t) => { const n = waiting(t); return n ? <b className="msg">{count(n)}</b> : '0'; } },
          { key: 'kept', head: 'Kept', num: true, wide: true, sort: (t) => t.records, cell: (t) => <span title={full(t.records)}>{count(t.records)}</span> },
          { key: 'size', head: 'Size', num: true, wide: true, sort: (t) => t.bytes, cell: (t) => bytes(t.bytes) },
          { key: 'keep', head: 'Kept for', wide: true, sort: (t) => t.retentionMs, cell: (t) => retention(t.retentionMs, t.retentionBytes) },
          { key: 'menu', head: '', cell: (t) => <Menu label={`Actions for ${t.name}`} items={[['Publish a message', () => setAction([t, 'publish'])], ['Read messages', () => navigate(query('/messages', { topic: t.name }))], admin && ['Delete topic', () => setAction([t, 'delete'])]]} /> },
        ]} />
      {q.get('do') === 'create' && admin && <CreateTopic onClose={() => set({ do: null })} />}
      {action?.[1] === 'publish' && <Publish topic={action[0].name} onClose={() => setAction(null)} />}
      {action?.[1] === 'delete' && <DeleteTopic topic={action[0]} onClose={() => setAction(null)} />}
    </>
  );
}

function CreateTopic({ onClose }: { onClose: () => void }) {
  const { refresh } = useLive();
  const toast = useToast();
  const up = list(useCluster().brokers).length;
  return (
    <FormDialog title="Create topic" submit="Create topic" onClose={onClose} onSubmit={async (f) => {
      const name = String(f.get('name')).trim();
      await call('POST', '/api/topics', { name, partitions: Number(f.get('partitions')), replicationFactor: Number(f.get('rf')), retentionMs: Number(f.get('retention')) });
      await refresh();
      toast(`${name} is ready.`);
      setTimeout(() => navigate(to('topics', name)));
    }}>
      <Field label="Name" hint="Letters, digits, dots, dashes and underscores.">{(id) => <input id={id} name="name" required maxLength={200} pattern="[A-Za-z0-9._\-]+" autoComplete="off" spellCheck={false} />}</Field>
      <div className="pair">
        <Field label="Partitions" hint="The most consumers that can share the work in order. Cannot be changed later.">{(id) => <input id={id} name="partitions" type="number" min={1} max={256} defaultValue={6} required />}</Field>
        <Field label="Copies" hint={up > 2 ? `Three copies survive the loss of one of the ${up} brokers.` : `This cluster has ${plural(up, 'broker')}.`}>{(id) => <input id={id} name="rf" type="number" min={1} max={up} defaultValue={Math.min(3, up)} required />}</Field>
      </div>
      <Field label="Keep messages for">{(id) => <select id={id} name="retention" defaultValue={604800000}><option value={3600000}>1 hour</option><option value={86400000}>1 day</option><option value={604800000}>7 days</option><option value={2592000000}>30 days</option><option value={-1}>as long as there is space</option></select>}</Field>
    </FormDialog>
  );
}

function DeleteTopic({ topic, onClose }: { topic: Topic; onClose: () => void }) {
  const { refresh } = useLive();
  const toast = useToast();
  const [typed, setTyped] = useState('');
  return (
    <FormDialog title={`Delete ${topic.name}?`} submit="Delete topic" danger disabled={typed !== topic.name} onClose={onClose} onSubmit={async () => {
      await call('DELETE', at('topics', topic.name));
      await refresh();
      toast(`${topic.name} was deleted.`);
      setTimeout(() => navigate('/topics'));
    }}>
      <p>This removes {plural(topic.records, 'message')} from every broker. It cannot be undone.</p>
      <Field label={`Type ${topic.name} to confirm`}>{(id) => <input id={id} value={typed} onChange={(e) => setTyped(e.target.value)} autoComplete="off" spellCheck={false} />}</Field>
    </FormDialog>
  );
}

export function TopicPage({ name }: { name: string }) {
  const c = useCluster();
  const { notes } = useLive();
  const admin = useIsAdmin();
  const [q, set] = useQuery();
  const [deleting, setDeleting] = useState(false);
  const t = list(c.topics).find((x) => x.name === name);
  if (!t) return <Empty title={`There is no topic “${name}”`}><p><Link href="/topics">All topics</Link></p></Empty>;
  const s = topicState(t);
  return (
    <>
      <Head title={name} note={<Status tone={s.tone}>{s.text}</Status>}>
        <Link className="button" href={query('/messages', { topic: name })}>Read messages</Link>
        {!t.dlq && <button type="button" className="primary" onClick={() => set({ do: 'publish' })}>Publish</button>}
        {admin && <Menu label="More actions" items={[['Delete topic', () => setDeleting(true)]]} />}
      </Head>
      <Facts items={[['In', `${rate(t.inRate.messages)} messages, ${bytes(t.inRate.bytes)} per second`], ['Kept', `${full(t.records)} messages, ${bytes(t.bytes)}`], ['For', retention(t.retentionMs, t.retentionBytes)], ['Created', dateTime(t.createdAt)]]} />
      <Section title="Partitions" note="Order is kept within a partition. Messages with the same key share one.">
        {t.partitions.map((p, i) => {
          const ps = partitionState(p);
          return (
            <Belt key={p.partition} axis={i === t.partitions.length - 1} title={<Link href={to('topics', name, p.partition)}><b>Partition {p.partition}</b></Link>} end={p.hw} rate={Math.max(0, (notes.at(-1)?.hw[`${name}/${p.partition}`] ?? 0) - (notes.at(-6)?.hw[`${name}/${p.partition}`] ?? p.hw)) / 5} kept={p.records}
              rows={groupRows(c, notes, name, p.partition)} numbers={<><b>{count(p.records)}</b> <span>{ps.tone === 'good' ? (p.leader ? `led by broker ${p.leader}` : '') : ps.text}</span></>} />
          );
        })}
      </Section>
      {q.get('do') === 'publish' && !t.dlq && <Publish topic={name} onClose={() => set({ do: null })} />}
      {deleting && <DeleteTopic topic={t} onClose={() => setDeleting(false)} />}
    </>
  );
}

/** Every copy of one partition: its files, its leaders, and how far each copy has come. */
export function PartitionPage({ topic, partition }: { topic: string; partition: number }) {
  const c = useCluster();
  const { data, error } = useFetch<{ replicas: ReplicaDetail[] }>(at('topics', topic, 'partitions', partition), 3000);
  const t = list(c.topics).find((x) => x.name === topic), p = t?.partitions[partition];
  const [chosen, setChosen] = useState<number | null>(null);
  useEffect(() => setChosen(null), [topic, partition]);
  if (!t || !p) return <Empty title={`There is no partition ${partition} in “${topic}”`}><p><Link href="/topics">All topics</Link></p></Empty>;
  const s = partitionState(p), reps = data?.replicas ?? [], from = Math.min(p.start, ...reps.filter((r) => r.role !== 'offline').map((r) => r.start)), to_ = Math.max(1, p.end, ...reps.map((r) => r.end));
  const x = (o: number) => ((o - from) / Math.max(1, to_ - from)) * 100;
  const rep = reps.find((r) => r.broker === (chosen ?? p.leader)) ?? reps[0];
  const newest = Math.max(0, ...reps.map((r) => r.end)); // from the same reading as the copies; the cluster view is of another moment
  const same = reps.every((r) => r.role !== 'offline' && JSON.stringify(list(r.segments).map((g) => [g.base, g.next, g.bytes])) === JSON.stringify(list(reps[0]?.segments).map((g) => [g.base, g.next, g.bytes])));
  return (
    <>
      <Head title={<>{topic} <span className="muted">partition {partition}</span></>} note={<Status tone={s.tone}>{s.text}</Status>}>
        <nav className="steps" aria-label="Partitions">{t.partitions.map((o) => <Link key={o.partition} href={to('topics', topic, o.partition)} aria-current={o.partition === partition ? 'page' : undefined}>{o.partition}</Link>)}</nav>
        <Link className="button" href={query('/messages', { topic, partition })}>Read messages</Link>
      </Head>
      <Facts items={[['Oldest offset', full(p.start)], ['Committed up to', full(p.hw)], ['Leader', p.leader ? `broker ${p.leader}, term ${p.epoch}` : 'none'], ['Size', bytes(p.bytes)]]} />
      {error && !data && <ErrorNote>{error}</ErrorNote>}
      {rep && (
        <>
          <Section title="Copies" note={same ? 'Every copy has the same files with the same sizes. Followers store the leader’s bytes unchanged.' : 'The copies differ at the moment. A follower that is behind fetches what is missing.'}>
            <ul className="copies" aria-label="Copies of this partition">
              {reps.map((r) => (
                <li key={r.broker}>
                  <button type="button" aria-pressed={r.broker === rep.broker} onClick={() => setChosen(r.broker)}>Broker {r.broker}<small>{r.role === 'offline' ? 'not answering' : r.role}</small></button>
                  <div className="files">
                    {list(r.segments).map((g) => <i key={g.base} data-active={g.active || undefined} style={{ left: `${x(g.base)}%`, width: `max(3px, calc(${x(g.next) - x(g.base)}% - 2px))` }} title={`Segment ${full(g.base)}, ${bytes(g.bytes)}`} />)}
                    {list(r.epochs).filter((e) => e.start >= from).map((e) => <b key={e.epoch} style={{ left: `${x(e.start)}%` }} title={`Term ${e.epoch} began at offset ${full(e.start)}`} />)}
                  </div>
                  <span>{r.error ? <Status tone="critical">{r.error}</Status> : r.role === 'offline' ? '–' : r.end < newest ? `${full(newest - r.end)} behind` : `up to ${full(r.end)}`}</span>
                </li>
              ))}
            </ul>
            <p className="key"><span><i className="file" />closed segment file</span><span><i className="file active" />file being written</span><span><i className="term" />a new leader took over</span></p>
          </Section>
          <div className="halves">
            <Section title={`Files on broker ${rep.broker}`} note="Retention deletes whole closed files, never the active one.">
              <DataTable label="Segment files" rows={list(rep.segments).toReversed()} id={(g) => String(g.base)} page={12} empty={<Empty title="This broker does not answer" />} columns={[
                { key: 'base', head: 'From offset', cell: (g) => <Link href={query('/messages', { topic, partition, offset: g.base })}>{full(g.base)}</Link> },
                { key: 'n', head: 'Offsets', num: true, cell: (g) => full(g.next - g.base) }, { key: 'b', head: 'Size', num: true, cell: (g) => bytes(g.bytes) },
                { key: 't', head: 'Last write', cell: (g) => (g.lastTimestamp ? dateTime(g.lastTimestamp) : '–') }, { key: 'a', head: '', cell: (g) => (g.active ? 'active' : '') },
              ]} />
            </Section>
            <Section title="Leaders" note="Each new leader writes one empty record first, so message offsets can have gaps.">
              <DataTable label="Leader history" rows={list(rep.epochs).toReversed()} id={(e) => String(e.epoch)} page={12} empty={<Empty title="No leader has written yet" />} columns={[{ key: 'e', head: 'Term', cell: (e) => e.epoch }, { key: 's', head: 'Wrote from offset', num: true, cell: (e) => full(e.start) }]} />
            </Section>
          </div>
        </>
      )}
    </>
  );
}
