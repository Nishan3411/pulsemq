import { useCallback, useEffect, useState } from 'react';
import { at, call, type DeadLetter } from './api.ts';
import { dateTime, full, plural } from './format.ts';
import { dlqTopics, list } from './health.ts';
import { Link, to, useAction, useCluster, useIsAdmin, useLive } from './state.tsx';
import { MessageBody } from './topics.tsx';
import { Empty, ErrorNote, FormDialog, Panel, Status, Table } from './ui.tsx';

export function DlqsPage() {
  const queues = dlqTopics(useCluster());
  return (
    <>
      <div className="title"><h1>Dead letters</h1></div>
      {queues.length === 0 ? (
        <Empty title="No message has been given up on">
          <p>A message that fails every attempt of a consumer group is kept here, with the reason, until someone sends it back or discards it.</p>
        </Empty>
      ) : (
        <section className="panel">
          <Table label="Dead-letter queues" head={['Source topic', 'Consumer group', 'State', ['Waiting', 'num'], '']}>
            {queues.map((t) => {
              const d = t.dlq!;
              return (
                <tr key={t.name}>
                  <th scope="row"><Link href={to('topics', d.topic)}>{d.topic}</Link></th>
                  <td><Link href={to('groups', d.group)}>{d.group}</Link></td>
                  <td>{d.pending < 0 ? <Status tone="critical">Coordinator not reachable</Status> : d.pending ? <Status tone="warning">Needs a decision</Status> : <Status tone="good">Empty</Status>}</td>
                  <td className="num">{d.pending < 0 ? '–' : full(d.pending)}</td>
                  <td><Link href={to('dlq', t.name)}>Inspect</Link></td>
                </tr>
              );
            })}
          </Table>
        </section>
      )}
    </>
  );
}

export function DlqPage({ name }: { name: string }) {
  const queue = dlqTopics(useCluster()).find((t) => t.name === name);
  const { refresh } = useLive();
  const admin = useIsAdmin();
  const [letters, setLetters] = useState<DeadLetter[] | null>(null);
  const [chosen, setChosen] = useState<ReadonlySet<number>>(new Set());
  const [confirm, setConfirm] = useState(false);
  const [done, setDone] = useState('');
  const { busy, error, run } = useAction();
  const pending = queue?.dlq?.pending;
  const load = useCallback(async () => {
    const got = list((await call<{ letters: DeadLetter[] | null }>('GET', `${at('dlq', name)}?limit=200`)).letters);
    setLetters(got);
    setChosen((old) => new Set(got.map((l) => l.offset).filter((o) => old.has(o))));
  }, [name]);
  useEffect(() => { void run(load); }, [load, pending]);
  if (!queue?.dlq) return <Empty title={`There is no dead-letter queue “${name}”`}><p><Link href="/dlq">Back to dead letters</Link></p></Empty>;
  const { topic, group } = queue.dlq;
  const all = letters !== null && letters.length > 0 && chosen.size === letters.length;
  const resolve = async (op: 'redrive' | 'discard') => {
    const { resolved } = await call<{ resolved: number }>('POST', at('dlq', name, op), { offsets: [...chosen] });
    setDone(op === 'redrive' ? `${plural(resolved, 'message')} sent back to ${topic}. Only ${group} will receive ${resolved === 1 ? 'it' : 'them'}.` : `${plural(resolved, 'message')} discarded.`);
    setChosen(new Set());
    await Promise.all([load(), refresh()]);
  };
  return (
    <>
      <div className="title">
        <h1>Dead letters of <span className="name">{group}</span></h1>
      </div>
      <p className="lead">Messages from <Link href={to('topics', topic)}>{topic}</Link> that <Link href={to('groups', group)}>{group}</Link> could not process. Other groups are not affected.</p>
      <Panel title={pending && pending > 0 ? `${full(pending)} waiting` : 'Waiting'} actions={admin && letters && letters.length > 0 && (
        <>
          <button type="button" className="quiet" disabled={busy || chosen.size === 0} onClick={() => setConfirm(true)}>Discard</button>
          <button type="button" className="primary" disabled={busy || chosen.size === 0} onClick={() => void run(() => resolve('redrive'))}>Send back{chosen.size > 0 && ` ${chosen.size}`}</button>
        </>
      )}>
        {done && <p className="done" role="status">{done}</p>}
        {error && <ErrorNote>{error}</ErrorNote>}
        {letters === null ? !error && <p className="loading">Reading dead letters…</p> : letters.length === 0 ? <Empty title="Nothing is waiting here" /> : (
          <div className="scroll" role="region" aria-label="Dead letters" tabIndex={0}>
            <table>
              <thead>
                <tr>
                  {admin && <th scope="col"><input type="checkbox" aria-label="Select all" checked={all} onChange={() => setChosen(all ? new Set() : new Set(letters.map((l) => l.offset)))} /></th>}
                  <th scope="col">Reason</th><th scope="col" className="num">Attempts</th><th scope="col">Given up</th><th scope="col">From</th><th scope="col">Key</th><th scope="col">Message</th>
                </tr>
              </thead>
              <tbody>
                {letters.map((l) => (
                  <tr key={l.offset} className={chosen.has(l.offset) ? 'chosen' : undefined}>
                    {admin && (
                      <td><input type="checkbox" aria-label={`Select message ${l.sourceOffset} of partition ${l.sourcePartition}`} checked={chosen.has(l.offset)} onChange={() => {
                        const next = new Set(chosen);
                        if (!next.delete(l.offset)) next.add(l.offset);
                        setChosen(next);
                      }} /></td>
                    )}
                    <td className="reason">{l.reason || 'No reason given'}{l.redriven > 0 && <span className="faint"> (sent back {l.redriven === 1 ? 'once' : `${l.redriven} times`} before)</span>}</td>
                    <td className="num">{l.attempts}</td>
                    <td className="nowrap">{dateTime(l.failedAt)}</td>
                    <td className="nowrap">partition {l.sourcePartition}, offset {full(l.sourceOffset)}</td>
                    <td className="mono key-cell" title={l.message.key ?? undefined}>{l.message.key ?? <span className="faint">none</span>}</td>
                    <td><MessageBody m={l.message} /></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Panel>
      {confirm && (
        <FormDialog title={`Discard ${plural(chosen.size, 'message')}?`} submit="Discard" danger onClose={() => setConfirm(false)} onSubmit={() => resolve('discard')}>
          <p>{group} will never process {chosen.size === 1 ? 'it' : 'them'}. This cannot be undone.</p>
        </FormDialog>
      )}
    </>
  );
}
