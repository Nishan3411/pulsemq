import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { at, call, type Message } from '../api.ts';
import { bytes, clock, dateTime, full, plural } from '../format.ts';
import { list, userTopics } from '../health.ts';
import { size, useOpenMessage } from '../message.tsx';
import { Link, useCluster, useLive, useQuery } from '../state.tsx';
import { DataTable, Empty, ErrorNote, Field, Head, Segmented, Status, save } from '../ui.tsx';

interface Batch { messages: Message[]; next: number; start: number; end: number }
type From = 'newest' | 'oldest' | 'offset' | 'time';
const limit = 100, deepest = 5000;

export function MessagesPage() {
  const c = useCluster();
  const { frozen } = useLive();
  const [q, set] = useQuery();
  const open = useOpenMessage();
  const topics = [...userTopics(c), ...list(c.topics).filter((t) => t.dlq)];
  const topic = topics.find((t) => t.name === q.get('topic')) ?? topics[0];
  const from: From = q.has('offset') ? 'offset' : q.has('time') ? 'time' : q.get('from') === 'oldest' ? 'oldest' : 'newest';
  const partition = q.get('partition'), offset = q.get('offset') ?? '', time = q.get('time') ?? '', words = q.get('find') ?? '';
  const [rows, setRows] = useState<Message[] | null>(null);
  const [error, setError] = useState('');
  const [next, setNext] = useState<Record<number, number>>({});
  const [searched, setSearched] = useState<{ read: number; of: number; done: boolean } | null>(null);
  const [follow, setFollow] = useState(false);
  const [chosen, setChosen] = useState('');
  const turn = useRef(0);
  const parts = useMemo(() => (!topic ? [] : partition !== null && topic.partitions[Number(partition)] ? [Number(partition)] : topic.partitions.map((p) => p.partition)), [topic?.name, topic?.partitions.length, partition]);
  const read = useCallback((p: number, args: Record<string, string>, n = limit) => call<Batch>('GET', `${at('topics', topic!.name, 'messages')}?${new URLSearchParams({ partition: String(p), limit: String(n), ...args })}`), [topic?.name]);
  const merge = (all: Message[]) => all.sort((a, b) => (from === 'newest' ? b.timestamp - a.timestamp || b.offset - a.offset : a.timestamp - b.timestamp || a.offset - b.offset));
  const match = useCallback((m: Message) => { const t = `${m.key ?? ''} ${m.value} ${Object.values(m.headers ?? {}).join(' ')}`.toLowerCase(); return words.toLowerCase().split(/\s+/).every((w) => t.includes(w)); }, [words]);

  const load = useCallback(async (quiet = false) => {
    if (!topic) return;
    const mine = ++turn.current;
    setError('');
    if (!quiet) { setRows(null); setSearched(null); }
    try {
      if (words) { // the brokers do not index values, so this reads backwards through the log and looks
        const found: Message[] = [];
        // The view may be a second old. The leader knows where its log ends now.
        const ends = await Promise.all(parts.map((p) => read(p, { tail: 'true' }, 1)));
        const total = ends.reduce((n, e) => n + Math.min(deepest, e.end - e.start), 0);
        let count = 0;
        await Promise.all(parts.map(async (p, i) => {
          const tp = ends[i]!, stop = Math.max(tp.start, tp.end - deepest);
          for (let end = tp.end; end > stop && turn.current === mine; end -= 500) {
            const lo = Math.max(stop, end - 500), b = await read(p, { offset: String(lo) }, end - lo);
            found.push(...b.messages.filter((m) => m.offset < end && match(m)));
            count += end - lo;
            if (turn.current === mine) { setSearched({ read: count, of: total, done: false }); setRows([...found].sort((a, b2) => b2.timestamp - a.timestamp).slice(0, 500)); }
          }
        }));
        if (turn.current === mine) { setSearched({ read: count, of: total, done: true }); setRows((r) => r ?? []); }
        return;
      }
      const args: Record<string, string> = from === 'newest' ? { tail: 'true' } : from === 'offset' ? { offset: offset || '0' } : from === 'time' ? { time: String(new Date(time).getTime() || 1) } : { offset: '0' };
      const batches = await Promise.all(parts.map((p) => read(p, args)));
      if (turn.current !== mine) return;
      setRows(merge(batches.flatMap((b) => b.messages)).slice(0, from === 'newest' ? limit : undefined));
      setNext(Object.fromEntries(batches.map((b, i) => [parts[i]!, b.next])));
    } catch (e) {
      if (turn.current === mine) { setError((e as Error).message); setRows((r) => r ?? []); }
    }
  }, [topic?.name, parts, from, offset, time, words, read, match]);
  useEffect(() => { void load(); }, [load]);
  useEffect(() => () => { turn.current++; }, []);
  const following = follow && from === 'newest' && !words && !frozen;
  useEffect(() => {
    if (!following) return;
    const t = setInterval(() => { if (!document.hidden) void load(true); }, 1000);
    return () => clearInterval(t);
  }, [following, load]);

  if (!topic) return <><Head title="Messages" /><Empty title="There is no topic to read"><p><Link href="/play">Open the playground</Link></p></Empty></>;
  const more = from !== 'newest' && !words && parts.some((p) => (next[p] ?? 0) < topic.partitions[p]!.hw);
  const older = async () => {
    const batches = await Promise.all(parts.filter((p) => next[p]! < topic.partitions[p]!.hw).map(async (p) => [p, await read(p, { offset: String(next[p]) })] as const));
    setRows((r) => merge([...(r ?? []), ...batches.flatMap(([, b]) => b.messages)]));
    setNext((n) => ({ ...n, ...Object.fromEntries(batches.map(([p, b]) => [p, b.next])) }));
  };
  return (
    <>
      <Head title="Messages" note="Reading here moves nobody’s position. Consumers do not notice.">
        {rows && rows.length > 0 && <button type="button" onClick={() => save(`${topic.name}.jsonl`, 'application/jsonl', rows.map((m) => JSON.stringify(m)).join('\n') + '\n')}>Save these {rows.length}</button>}
      </Head>
      <div className="filters">
        <Field label="Topic">{(id) => <select id={id} value={topic.name} onChange={(e) => set({ topic: e.target.value, partition: null, offset: null })}>{topics.map((t) => <option key={t.name}>{t.name}</option>)}</select>}</Field>
        <Field label="Partition">{(id) => <select id={id} value={partition ?? ''} onChange={(e) => set({ partition: e.target.value })}><option value="">All {topic.partitions.length}</option>{topic.partitions.map((p) => <option key={p.partition}>{p.partition}</option>)}</select>}</Field>
        <div className="field"><span>Start at</span><Segmented<From> label="Start at" value={from} options={[['newest', 'Newest'], ['oldest', 'Oldest'], ['offset', 'Offset'], ['time', 'Time']]} onChange={(v) => set({ offset: v === 'offset' ? '0' : null, time: v === 'time' ? new Date(Date.now() - 3_600_000 - new Date().getTimezoneOffset() * 60_000).toISOString().slice(0, 16) : null, from: v === 'oldest' ? v : null })} /></div>
        {from === 'offset' && <Field label="Offset">{(id) => <input id={id} type="number" min={0} value={offset} onChange={(e) => set({ offset: e.target.value || '0' })} />}</Field>}
        {from === 'time' && <Field label="Stored after">{(id) => <input id={id} type="datetime-local" value={time} onChange={(e) => set({ time: e.target.value })} />}</Field>}
        <form className="grow" onSubmit={(e) => { e.preventDefault(); set({ find: String(new FormData(e.currentTarget).get('find')).trim() }); }}><Field label="Find in key, value and headers">{(id) => <input id={id} name="find" type="search" key={words} defaultValue={words} placeholder={`Press Enter to search the last ${full(deepest)} of each partition`} autoComplete="off" />}</Field></form>
        {from === 'newest' && !words && <label className="check"><input type="checkbox" checked={follow} onChange={(e) => setFollow(e.target.checked)} />Follow</label>}
      </div>
      {error && <ErrorNote>{error}</ErrorNote>}
      {searched && <p className="note" role="status">{searched.done ? <>{plural(rows?.length ?? 0, 'match', 'matches')} in the newest {full(searched.read)} offsets of {topic.name}. Older ones were not searched. <button type="button" className="bare" onClick={() => set({ find: null })}>Clear</button></> : `Read ${full(searched.read)} of ${full(searched.of)}…`}</p>}
      {rows === null ? <p className="loading">Reading…</p> : (
        <DataTable label={`Messages of ${topic.name}`} rows={rows} id={(m) => `${m.partition}/${m.offset}`} selected={chosen} page={200} onRow={(m) => { setChosen(`${m.partition}/${m.offset}`); open({ topic: topic.name, message: m }); }}
          empty={!error && (!searched || searched.done) && <Empty title={words ? 'No match' : 'Nothing stored from there on'}>{!words && <p>Messages appear here once somebody publishes, and leave when retention removes them.</p>}</Empty>}
          columns={[
            { key: 'o', head: 'Offset', cell: (m) => <button type="button" className="bare" onClick={() => { setChosen(`${m.partition}/${m.offset}`); open({ topic: topic.name, message: m }); }}>{full(m.offset)}</button> },
            { key: 'p', head: 'Partition', num: true, wide: true, cell: (m) => m.partition }, { key: 't', head: 'Stored', cell: (m) => <time title={dateTime(m.timestamp)}>{Date.now() - m.timestamp < 72e6 ? clock(m.timestamp) : dateTime(m.timestamp)}</time> },
            { key: 'k', head: 'Key', wide: true, cell: (m) => (m.key === null ? <span className="muted">none</span> : <code>{m.key}</code>) },
            { key: 'v', head: 'Value', cell: (m) => <code className="value">{m.value.slice(0, 300) || '(empty)'}</code> }, { key: 's', head: 'Size', num: true, wide: true, cell: (m) => bytes(size(m)) },
          ]} />
      )}
      {more && rows && rows.length > 0 && <p className="more"><button type="button" onClick={() => void older().catch((e: Error) => setError(e.message))}>Read on</button></p>}
      {following && <p className="note"><Status tone="idle">Following, the newest {limit} are shown.</Status></p>}
    </>
  );
}
