import { useEffect, useState } from 'react';
import { at, call, type Message, type Partition, type Topic } from './api.ts';
import { bytes, count, dateTime, full, plural, rate, retention } from './format.ts';
import { list, partitionState, topicState, userTopics } from './health.ts';
import { Link, navigate, to, useAction, useCluster, useIsAdmin, useLive } from './state.tsx';
import { Empty, ErrorNote, Facts, Field, FormDialog, Panel, Progress, Status, Table } from './ui.tsx';

export function TopicTable({ topics }: { topics: Topic[] }) {
  return (
    <Table label="Topics" head={['Topic', 'State', ['Partitions', 'num'], ['Published /s', 'num'], ['Messages kept', 'num'], ['Size', 'num']]}>
      {topics.map((t) => {
        const s = topicState(t);
        return (
          <tr key={t.name}>
            <th scope="row"><Link href={to('topics', t.name)}>{t.name}</Link></th>
            <td><Status tone={s.tone}>{s.text}</Status></td>
            <td className="num">{t.partitions.length}</td>
            <td className="num">{rate(t.inRate.messages)}</td>
            <td className="num" title={full(t.records)}>{count(t.records)}</td>
            <td className="num">{bytes(t.bytes)}</td>
          </tr>
        );
      })}
    </Table>
  );
}

export function TopicsPage() {
  const topics = userTopics(useCluster());
  const admin = useIsAdmin();
  const [creating, setCreating] = useState(false);
  const [query, setQuery] = useState('');
  const shown = topics.filter((t) => t.name.toLowerCase().includes(query.toLowerCase()));
  const create = admin && <button type="button" className="primary" onClick={() => setCreating(true)}>Create topic</button>;
  return (
    <>
      <div className="title">
        <h1>Topics</h1>
        {topics.length > 0 && <input type="search" aria-label="Filter topics" placeholder="Filter topics" value={query} onChange={(e) => setQuery(e.target.value)} />}
        {topics.length > 0 && create}
      </div>
      {topics.length === 0 ? (
        <Empty title="No topics yet">
          <p>A topic is a named stream of messages, split into partitions that keep their order.</p>
          {create || <p>An administrator token is needed to create one.</p>}
        </Empty>
      ) : shown.length === 0 ? <Empty title={`No topic matches “${query}”`} /> : <section className="panel"><TopicTable topics={shown} /></section>}
      {creating && <CreateTopic onClose={() => setCreating(false)} />}
    </>
  );
}

function CreateTopic({ onClose }: { onClose: () => void }) {
  const { refresh } = useLive();
  const up = list(useCluster().brokers).length;
  return (
    <FormDialog title="Create topic" submit="Create topic" onClose={onClose} onSubmit={async (f) => {
      const name = String(f.get('name')).trim();
      await call('POST', '/api/topics', {
        name, partitions: Number(f.get('partitions')), replicationFactor: Number(f.get('rf')), retentionMs: Number(f.get('retention')),
      });
      await refresh();
      navigate(to('topics', name));
    }}>
      <Field label="Name" hint="Letters, digits, dots, dashes and underscores.">{(id) => <input id={id} name="name" required maxLength={200} pattern="[A-Za-z0-9._\-]+" autoComplete="off" spellCheck={false} />}</Field>
      <div className="row">
        <Field label="Partitions" hint="Cannot be changed later.">{(id) => <input id={id} name="partitions" type="number" min={1} max={256} defaultValue={6} required />}</Field>
        <Field label="Replicas" hint={`This cluster has ${plural(up, 'broker')}.`}>{(id) => <input id={id} name="rf" type="number" min={1} max={up} defaultValue={Math.min(3, up)} required />}</Field>
      </div>
      <Field label="Keep messages for">{(id) => (
        <select id={id} name="retention" defaultValue={604800000}>
          <option value={3600000}>1 hour</option>
          <option value={86400000}>1 day</option>
          <option value={604800000}>7 days</option>
          <option value={2592000000}>30 days</option>
          <option value={-1}>As long as there is space</option>
        </select>
      )}</Field>
    </FormDialog>
  );
}

function Replicas({ p }: { p: Partition }) {
  return (
    <ul className="replicas">
      {list(p.replicas).map((r) => {
        const leader = r.broker === p.leader;
        const state = leader ? 'leader' : r.inSync ? 'in sync' : r.end < 0 ? 'not reachable' : `${full(r.lag)} behind`;
        return (
          <li key={r.broker} className={leader ? 'leader' : r.inSync ? 'synced' : 'behind'} title={r.error}>
            <b>{r.broker}</b> {state}
          </li>
        );
      })}
    </ul>
  );
}

export function TopicPage({ name }: { name: string }) {
  const cluster = useCluster();
  const { refresh } = useLive();
  const admin = useIsAdmin();
  const [dialog, setDialog] = useState<'delete' | 'publish' | null>(null);
  const [typed, setTyped] = useState('');
  const [reload, setReload] = useState(0);
  const topic = list(cluster.topics).find((t) => t.name === name);
  if (!topic) return <Empty title={`There is no topic “${name}”`}><p><Link href="/topics">Back to all topics</Link></p></Empty>;
  const state = topicState(topic);
  const groups = list(cluster.groups).map((g) => ({ g, parts: list(g.partitions).filter((p) => p.topic === name) })).filter((x) => x.parts.length > 0);
  return (
    <>
      <div className="title">
        <h1 className="name">{name}</h1>
        <Status tone={state.tone}>{state.text}</Status>
        <span className="push" />
        {!topic.dlq && <button type="button" className="primary" onClick={() => setDialog('publish')}>Publish message</button>}
        {admin && <button type="button" className="quiet" onClick={() => { setTyped(''); setDialog('delete'); }}>Delete topic</button>}
      </div>
      <Facts items={[
        ['Published', `${rate(topic.inRate.messages)} msg/s`], ['Messages kept', full(topic.records)], ['Size', bytes(topic.bytes)],
        ['Retention', retention(topic.retentionMs, topic.retentionBytes)], ['Created', dateTime(topic.createdAt)],
      ]} />
      <Panel title="Partitions" note="Offsets run from the oldest message kept to the newest one a majority of replicas has.">
        <Table label="Partitions" head={[['#', 'num'], 'State', 'Replicas by broker', ['Oldest', 'num'], ['End', 'num'], ['Size', 'num'], ['Term', 'num']]}>
          {topic.partitions.map((p) => {
            const s = partitionState(p);
            return (
              <tr key={p.partition}>
                <th scope="row" className="num">{p.partition}</th>
                <td><Status tone={s.tone}>{s.text}</Status></td>
                <td><Replicas p={p} /></td>
                <td className="num">{full(p.start)}</td>
                <td className="num">{full(p.hw)}</td>
                <td className="num">{bytes(p.bytes)}</td>
                <td className="num">{p.epoch}</td>
              </tr>
            );
          })}
        </Table>
      </Panel>
      {!topic.dlq && (
        <Panel title="Consumer progress" note="Each bar is one partition, filled up to the group's committed position.">
          {groups.length === 0 ? <Empty title="No consumer group reads this topic yet" /> : (
            <div className="lanes">
              {groups.map(({ g, parts }) => {
                const lag = parts.reduce((n, p) => n + p.lag, 0);
                return (
                  <div key={g.name} className="lane">
                    <Link href={to('groups', g.name)}>{g.name}</Link>
                    <span className="bars">
                      {parts.map((p) => {
                        const start = topic.partitions[p.partition]?.start ?? 0;
                        return <Progress key={p.partition} done={p.committed - start} total={p.hw - start} label={`Partition ${p.partition}: ${full(p.lag)} behind`} />;
                      })}
                    </span>
                    <span className="num">{lag ? `${full(lag)} behind` : 'Caught up'}</span>
                  </div>
                );
              })}
            </div>
          )}
        </Panel>
      )}
      <Messages topic={topic} reload={reload} />
      {dialog === 'publish' && <Publish topic={topic} onClose={() => setDialog(null)} onDone={() => setReload((n) => n + 1)} />}
      {dialog === 'delete' && (
        <FormDialog title="Delete topic" submit="Delete topic" danger disabled={typed !== name} onClose={() => setDialog(null)} onSubmit={async () => {
          await call('DELETE', at('topics', name));
          await refresh();
          navigate('/topics');
        }}>
          <p>This removes {plural(topic.records, 'message')} from every replica. It cannot be undone.</p>
          <Field label={`Type ${name} to confirm`}>{(id) => <input id={id} value={typed} onChange={(e) => setTyped(e.target.value)} autoComplete="off" spellCheck={false} />}</Field>
        </FormDialog>
      )}
    </>
  );
}

function Publish({ topic, onClose, onDone }: { topic: Topic; onClose: () => void; onDone: () => void }) {
  return (
    <FormDialog title={`Publish to ${topic.name}`} submit="Publish message" onClose={onClose} onSubmit={async (f) => {
      const key = String(f.get('key'));
      const partition = String(f.get('partition'));
      await call('POST', at('topics', topic.name, 'messages'), {
        messages: [{ key: key === '' ? null : key, value: String(f.get('value')) }],
        ...(partition === '' ? {} : { partition: Number(partition) }),
      });
      onDone();
    }}>
      <Field label="Value">{(id) => <textarea id={id} name="value" rows={6} required spellCheck={false} />}</Field>
      <div className="row">
        <Field label="Key (optional)" hint="Messages with the same key keep their order.">{(id) => <input id={id} name="key" autoComplete="off" spellCheck={false} />}</Field>
        <Field label="Partition">{(id) => (
          <select id={id} name="partition" defaultValue="">
            <option value="">Chosen by key</option>
            {topic.partitions.map((p) => <option key={p.partition} value={p.partition}>{p.partition}</option>)}
          </select>
        )}</Field>
      </div>
    </FormDialog>
  );
}

interface Page { messages: Message[]; next: number; start: number; end: number }

function Messages({ topic, reload }: { topic: Topic; reload: number }) {
  const [partition, setPartition] = useState(0);
  const [offset, setOffset] = useState('');
  const [page, setPage] = useState<Page | null>(null);
  const { busy, error, run } = useAction();
  const load = (from: string) => run(async () => {
    const q = new URLSearchParams({ partition: String(partition), limit: '50' });
    if (from === '') q.set('tail', 'true');
    else q.set('offset', from);
    setPage(await call<Page>('GET', `${at('topics', topic.name, 'messages')}?${q}`));
  });
  useEffect(() => {
    void load(offset);
    // the offset field is applied by the Read button
  }, [partition, topic.name, reload]);
  const rows = page ? (offset === '' ? page.messages.toReversed() : page.messages) : [];
  return (
    <Panel title="Messages" note="Reading here does not affect any consumer group.">
      <form className="filters" onSubmit={(e) => { e.preventDefault(); void load(offset); }}>
        <Field label="Partition">{(id) => (
          <select id={id} value={partition} onChange={(e) => setPartition(Number(e.target.value))}>
            {topic.partitions.map((p) => <option key={p.partition} value={p.partition}>{p.partition} ({count(p.records)})</option>)}
          </select>
        )}</Field>
        <Field label="From offset">{(id) => <input id={id} type="number" min={0} placeholder="Newest 50" value={offset} onChange={(e) => setOffset(e.target.value)} />}</Field>
        <button type="submit" disabled={busy}>{busy ? 'Reading…' : 'Read'}</button>
      </form>
      {error ? <ErrorNote>{error}</ErrorNote> : !page ? <p className="loading">Reading messages…</p> : rows.length === 0 ? <Empty title={`No messages in partition ${partition}${offset ? ` from offset ${offset}` : ''}`} /> : (
        <Table label="Messages" head={[['Offset', 'num'], 'Published', 'Key', 'Value']}>{rows.map((m) => <MessageRow key={m.offset} m={m} />)}</Table>
      )}
    </Panel>
  );
}

function pretty(s: string): string {
  try {
    return JSON.stringify(JSON.parse(s), null, 2);
  } catch {
    return s;
  }
}

export function MessageBody({ m }: { m: Message }) {
  const headers = Object.entries(m.headers ?? {});
  return (
    <details className="body">
      <summary>{m.value === '' ? <em>empty</em> : m.value.slice(0, 160)}{m.value.length > 160 && '…'}</summary>
      <pre>{m.valueBase64 ? `base64: ${m.value}` : pretty(m.value)}</pre>
      {headers.length > 0 && <dl className="headers">{headers.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>}
    </details>
  );
}

function MessageRow({ m }: { m: Message }) {
  return (
    <tr>
      <th scope="row" className="num">{full(m.offset)}</th>
      <td className="nowrap">{dateTime(m.timestamp)}</td>
      <td className="mono key-cell" title={m.key ?? undefined}>{m.key ?? <span className="faint">none</span>}</td>
      <td><MessageBody m={m} /></td>
    </tr>
  );
}
