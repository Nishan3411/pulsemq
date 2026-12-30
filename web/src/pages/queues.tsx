import { useEffect, useState } from 'react';
import { at, call, type ItemState, type Message, type WindowItem, type WindowView } from '../api.ts';
import { bytes, duration, full, plural, short } from '../format.ts';
import { list } from '../health.ts';
import { useOpenMessage } from '../message.tsx';
import { Link, to, useCluster, useFetch, useQuery } from '../state.tsx';
import { DataTable, Empty, ErrorNote, Field, Head, Section, Status, type Tone } from '../ui.tsx';
import { rules } from './groups.tsx';

export const stateText: Record<ItemState, string> = { ready: 'Next in line', 'in-flight': 'With a consumer', retrying: 'Failed, tried again later', dead: 'Given up', done: 'Done, ahead of an older one' };
const tone: Record<ItemState, Tone> = { ready: 'idle', 'in-flight': 'good', retrying: 'warning', dead: 'critical', done: 'good' };
const states = Object.keys(stateText) as ItemState[];

/** One cell per message, oldest first. Shape and fill carry the state, colour repeats it. */
export function Cells({ items, more, onPick, chosen }: { items: WindowItem[]; more: number; onPick?: (i: WindowItem) => void; chosen?: number }) {
  return (
    <div className="cells-box">
      <ol className="cells">
        {items.map((i) => {
          const text = `Offset ${full(i.offset)}: ${stateText[i.state]}${i.failures ? `, failed ${i.failures} times` : ''}`;
          return <li key={i.offset} className={`cell ${i.state}`} data-on={chosen === i.offset || undefined} title={text}>{onPick ? <button type="button" aria-label={text} onClick={() => onPick(i)}>{i.state === 'retrying' ? i.failures : ''}</button> : <span className="sr-only">{text}</span>}</li>;
        })}
        {more > 0 && <li className="more-cells">and {full(more)} more</li>}
      </ol>
      <ul className="key">{states.filter((s) => items.some((i) => i.state === s)).map((s) => <li key={s}><i className={`cell ${s}`} />{stateText[s]}</li>)}</ul>
    </div>
  );
}

/** What is going on at the head of the queue, in a sentence. */
export function headline(w: WindowView, lag: number): string {
  const first = w.items.find((i) => i.state !== 'done');
  if (!w.active) return w.total ? `Nobody is consuming. ${plural(w.total, 'message')} had failed before; the next consumer finds them again.` : 'Nobody is consuming. Messages wait in the log.';
  if (!first) return 'Nothing is waiting.';
  if (first.state === 'retrying' && w.config.mode === 'ordered') {
    const behind = Math.max(0, lag - 1), wait = (first.until ?? 0) - Date.now();
    return `Offset ${full(first.offset)} failed ${first.failures === 1 ? 'once' : `${first.failures} times`}${behind ? ` and holds up ${plural(behind, 'message')} behind it` : ''}. ${wait > 0 ? `It is tried again in ${duration(wait)}.` : 'It is being tried again.'}`;
  }
  if (first.state === 'dead') return `Offset ${full(first.offset)} is on its way to the dead letters.`;
  if (first.state === 'in-flight') return `Offset ${full(first.offset)} is with a consumer, which has ${duration(Math.max(0, (first.until ?? 0) - Date.now()))} left to acknowledge it.`;
  return `Offset ${full(first.offset)} is next in line.`;
}

export function QueuesPage() {
  const c = useCluster();
  const [q, set] = useQuery();
  const open = useOpenMessage();
  const groups = list(c.groups).filter((g) => list(g.partitions).length);
  const g = groups.find((x) => x.name === q.get('group')) ?? groups.toSorted((a, b) => b.retrying - a.retrying || b.lag - a.lag)[0];
  const parts = list(g?.partitions), p = parts.find((x) => x.topic === q.get('topic') && String(x.partition) === q.get('partition')) ?? parts.toSorted((a, b) => b.retrying - a.retrying || b.lag - a.lag)[0];
  const path = g && p ? `${at('groups', g.name, 'window')}?${new URLSearchParams({ topic: p.topic, partition: String(p.partition), limit: '400' })}` : null;
  const { data: w, error } = useFetch<WindowView>(path, 1000);
  const [chosen, setChosen] = useState<number>();
  const [problem, setProblem] = useState('');
  useEffect(() => setChosen(undefined), [path]);
  if (!g || !p) return <><Head title="Queues" /><Empty title="No group has a queue yet"><p>A queue is what a consumer group still has to do. <Link href="/play">Open the playground</Link> to see one grow.</p></Empty></>;
  const look = async (i: WindowItem) => {
    setChosen(i.offset);
    setProblem('');
    try {
      const b = await call<{ messages: Message[] }>('GET', `${at('topics', p.topic, 'messages')}?${new URLSearchParams({ partition: String(p.partition), offset: String(i.offset), limit: '1' })}`);
      if (b.messages[0]?.offset === i.offset) open({ topic: p.topic, message: b.messages[0] });
      else setProblem(`Offset ${full(i.offset)} holds no message: it is a leader’s own record, or retention has removed it.`);
    } catch (e) { setProblem((e as Error).message); }
  };
  return (
    <>
      <Head title="Queues" note="What a group still has to do in one partition, message by message, as its coordinator sees it." />
      <div className="filters">
        <Field label="Group">{(id) => <select id={id} value={g.name} onChange={(e) => set({ group: e.target.value, topic: null, partition: null })}>{groups.map((x) => <option key={x.name} value={x.name}>{x.name}{x.lag ? ` (${x.lag})` : ''}</option>)}</select>}</Field>
        <Field label="Partition">{(id) => <select id={id} value={`${p.partition} ${p.topic}`} onChange={(e) => { const [n, ...t] = e.target.value.split(' '); set({ group: g.name, topic: t.join(' '), partition: n! }); }}>{parts.map((x) => <option key={`${x.topic}/${x.partition}`} value={`${x.partition} ${x.topic}`}>{x.topic} {x.partition}{x.lag ? ` (${x.lag})` : ''}</option>)}</select>}</Field>
      </div>
      {error && !w && <ErrorNote>{error}</ErrorNote>}
      {problem && <ErrorNote>{problem}</ErrorNote>}
      {!w ? !error && <p className="loading">Asking the coordinator…</p> : (
        <>
          <p className="headline">{headline(w, p.lag)}</p>
          {w.items.length > 0 && <Cells items={w.items.slice(0, 400)} more={Math.max(0, p.lag - w.items.filter((i) => i.state !== 'done').length)} onPick={(i) => void look(i)} chosen={chosen} />}
          {w.items.length > 0 && (
            <Section title="Message by message">
              <DataTable label="Messages in the queue" rows={w.items.filter((i) => i.state !== 'ready').concat(w.items.filter((i) => i.state === 'ready').slice(0, 20))} id={(i) => String(i.offset)} selected={String(chosen)} page={30} onRow={(i) => void look(i)} columns={[
                { key: 'o', head: 'Offset', sort: (i) => i.offset, cell: (i) => <button type="button" className="bare" onClick={() => void look(i)}>{full(i.offset)}</button> },
                { key: 's', head: 'State', sort: (i) => i.state, cell: (i) => <Status tone={tone[i.state]}>{stateText[i.state]}</Status> },
                { key: 'k', head: 'Key', wide: true, cell: (i) => (i.key === null ? <span className="muted">none</span> : <code>{i.key}</code>) },
                { key: 'f', head: 'Failures', num: true, cell: (i) => i.failures ?? 0 },
                { key: 'u', head: 'Until', cell: (i) => (!i.until ? '–' : `${i.state === 'retrying' ? 'next try' : 'time left'} ${duration(Math.max(0, i.until - Date.now()))}`) },
                { key: 'm', head: 'Consumer or reason', wide: true, cell: (i) => (i.reason ? i.reason : i.member ? <code title={i.member}>{short(i.member)}</code> : '–') },
                { key: 'b', head: 'Size', num: true, wide: true, cell: (i) => (i.size ? bytes(i.size) : '–') },
              ]} />
            </Section>
          )}
          <p className="note">{w.config.mode === 'shared' ? 'Shared delivery: a failing message holds up nobody.' : 'Ordered delivery: a failing message holds up those behind it.'} {rules(w.config)} The coordinator fetches at most 2,000 messages ahead; the rest wait in <Link href={to('topics', p.topic, p.partition)}>the log</Link>.</p>
        </>
      )}
    </>
  );
}
