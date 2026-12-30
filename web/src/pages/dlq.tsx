import { useCallback, useEffect, useState } from 'react';
import { at, call, type DeadLetter } from '../api.ts';
import { ago, count, dateTime, full, plural } from '../format.ts';
import { dlqTopics, list } from '../health.ts';
import { useOpenMessage } from '../message.tsx';
import { Link, navigate, to, useAction, useCluster, useIsAdmin, useLive } from '../state.tsx';
import { DataTable, Empty, ErrorNote, FormDialog, Head, save, Status, useToast } from '../ui.tsx';

export function DlqsPage() {
  const queues = dlqTopics(useCluster());
  return (
    <>
      <Head title="Dead letters" note="A message that fails every attempt of a group is set aside here with its reason, so the messages behind it can go on. Other groups are not affected." />
      <DataTable label="Dead-letter queues" rows={queues} id={(t) => t.name} start="-n" onRow={(t) => navigate(to('dlq', t.name))} empty={<Empty title="No group has given up on a message"><p>You can produce one in the <Link href="/play">playground</Link> with “Send a broken message”.</p></Empty>} columns={[
        { key: 'g', head: 'Group', sort: (t) => t.dlq!.group, cell: (t) => <Link href={to('dlq', t.name)}>{t.dlq!.group}</Link> }, { key: 't', head: 'From topic', cell: (t) => <Link href={to('topics', t.dlq!.topic)}>{t.dlq!.topic}</Link> },
        { key: 's', head: 'State', cell: (t) => (t.dlq!.pending < 0 ? <Status tone="critical">Coordinator does not answer</Status> : t.dlq!.pending ? <Status tone="critical">Needs a decision</Status> : <Status tone="good">Empty</Status>) },
        { key: 'n', head: 'Waiting', num: true, sort: (t) => t.dlq!.pending, cell: (t) => (t.dlq!.pending < 0 ? '–' : full(t.dlq!.pending)) },
      ]} />
    </>
  );
}

export function DlqPage({ name }: { name: string }) {
  const queue = dlqTopics(useCluster()).find((t) => t.name === name);
  const { refresh } = useLive();
  const admin = useIsAdmin();
  const toast = useToast();
  const open = useOpenMessage();
  const [letters, setLetters] = useState<DeadLetter[] | null>(null);
  const [chosen, setChosen] = useState<ReadonlySet<number>>(new Set());
  const [reason, setReason] = useState('');
  const [confirm, setConfirm] = useState(false);
  const { busy, error, run } = useAction();
  const pending = queue?.dlq?.pending;
  const load = useCallback(async () => {
    const got = list((await call<{ letters: DeadLetter[] | null }>('GET', `${at('dlq', name)}?limit=200`)).letters);
    setLetters(got);
    setChosen((old) => new Set(got.map((l) => l.offset).filter((o) => old.has(o))));
  }, [name]);
  useEffect(() => { void run(load); }, [load, pending]);
  if (!queue?.dlq) return <Empty title={`There are no dead letters called “${name}”`}><p><Link href="/dlq">All dead letters</Link></p></Empty>;
  const { topic, group } = queue.dlq;
  const why = (l: DeadLetter) => l.reason || 'No reason given';
  const kind = (l: DeadLetter) => why(l).replace(/\b[\w-]*\d[\w-]*\b/g, '…'); // the same failure of different messages
  const kinds = Map.groupBy(letters ?? [], kind);
  const shown = (letters ?? []).filter((l) => !reason || kind(l) === reason), all = shown.length > 0 && shown.every((l) => chosen.has(l.offset));
  const resolve = async (op: 'redrive' | 'discard') => {
    const { resolved } = await call<{ resolved: number }>('POST', at('dlq', name, op), { offsets: [...chosen] });
    toast(op === 'redrive' ? `${plural(resolved, 'message')} went back to ${topic}. Only ${group} gets ${resolved === 1 ? 'it' : 'them'}.` : `${plural(resolved, 'message')} discarded.`);
    setChosen(new Set());
    await Promise.all([load(), refresh()]);
  };
  const pick = (o: number) => { const n = new Set(chosen); if (!n.delete(o)) n.add(o); setChosen(n); };
  return (
    <>
      <Head title={<>Given up by {group}</>} note={<>From <Link href={to('topics', topic)}>{topic}</Link>. Fix <Link href={to('groups', group)}>{group}</Link> first, then send them back: a message that still fails returns here.</>}>
        {letters && letters.length > 0 && <button type="button" onClick={() => save(`${name}.jsonl`, 'application/jsonl', letters.map((l) => JSON.stringify(l)).join('\n') + '\n')}>Save all</button>}
        {admin && <button type="button" disabled={busy || !chosen.size} onClick={() => setConfirm(true)}>Discard</button>}
        {admin && <button type="button" className="primary" disabled={busy || !chosen.size} onClick={() => void run(() => resolve('redrive'))}>Send back{chosen.size > 0 && ` ${chosen.size}`}</button>}
      </Head>
      {!admin && <p className="note">Sending back and discarding need the administrator token.</p>}
      {error && <ErrorNote>{error}</ErrorNote>}
      {letters === null ? !error && <p className="loading">Reading…</p> : !letters.length ? <Empty title="Nothing is waiting here"><p>Everything {group} gave up on has been sent back or discarded.</p></Empty> : (
        <>
          {kinds.size > 1 && <ul className="kinds" aria-label="Reasons">{[...kinds].sort((a, b) => b[1].length - a[1].length).slice(0, 8).map(([k, l]) => <li key={k}><button type="button" aria-pressed={k === reason} onClick={() => setReason(k === reason ? '' : k)}><b>{count(l.length)}</b>{k}</button></li>)}</ul>}
          {admin && <label className="check"><input type="checkbox" checked={all} onChange={() => setChosen(all ? new Set() : new Set(shown.map((l) => l.offset)))} />Select {reason ? 'these' : 'all'} {shown.length}{pending! > letters.length && ` of ${full(pending!)}, the oldest first`}</label>}
          <DataTable label="Dead letters" rows={shown} id={(l) => String(l.offset)} onRow={(l) => open({ topic, message: { ...l.message, partition: l.sourcePartition, offset: l.sourceOffset } })} columns={[
            ...(admin ? [{ key: 'c', head: '', cell: (l: DeadLetter) => <input type="checkbox" aria-label={`Select offset ${l.sourceOffset} of partition ${l.sourcePartition}`} checked={chosen.has(l.offset)} onChange={() => pick(l.offset)} /> }] : []),
            { key: 'r', head: 'Reason', cell: (l) => <button type="button" className="bare" onClick={() => open({ topic, message: { ...l.message, partition: l.sourcePartition, offset: l.sourceOffset } })}>{why(l)}</button> },
            { key: 'a', head: 'Attempts', num: true, sort: (l) => l.attempts, cell: (l) => <>{l.attempts}{l.redriven > 0 && <small>, sent back {l.redriven === 1 ? 'once' : `${l.redriven} times`}</small>}</> },
            { key: 't', head: 'Given up', wide: true, sort: (l) => l.failedAt, cell: (l) => <time title={dateTime(l.failedAt)}>{ago(l.failedAt)}</time> },
            { key: 'f', head: 'Offset', num: true, wide: true, sort: (l) => l.sourceOffset, cell: (l) => <>{full(l.sourceOffset)} <small>in {l.sourcePartition}</small></> },
            { key: 'k', head: 'Key', wide: true, cell: (l) => (l.message.key === null ? <span className="muted">none</span> : <code>{l.message.key}</code>) },
            { key: 'v', head: 'Value', wide: true, cell: (l) => <code className="value">{l.message.value.slice(0, 200)}</code> },
          ]} />
        </>
      )}
      {confirm && <FormDialog title={`Discard ${plural(chosen.size, 'message')}?`} submit="Discard" danger onClose={() => setConfirm(false)} onSubmit={() => resolve('discard')}><p>{group} will never handle {chosen.size === 1 ? 'it' : 'them'}. This cannot be undone.</p></FormDialog>}
    </>
  );
}
