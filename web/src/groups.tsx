import { useState } from 'react';
import { at, call, type Group } from './api.ts';
import { clock, duration, full, plural } from './format.ts';
import { list } from './health.ts';
import { Link, navigate, to, useCluster, useIsAdmin, useLive } from './state.tsx';
import { Empty, Facts, Field, FormDialog, Panel, Progress, Status, Table, type Tone } from './ui.tsx';

function groupState(g: Group): { tone: Tone; text: string } {
  const members = list(g.members).length;
  if (members === 0) return g.lag > 0 ? { tone: 'warning', text: 'No consumers, messages waiting' } : { tone: 'idle', text: 'No consumers' };
  if (g.retrying > 0) return { tone: 'warning', text: `${plural(g.retrying, 'message')} retrying` };
  return { tone: 'good', text: 'Consuming' };
}

export function GroupTable({ groups }: { groups: Group[] }) {
  return (
    <Table label="Consumer groups" head={['Group', 'State', 'Delivery', ['Consumers', 'num'], ['Lag', 'num'], ['In flight', 'num']]}>
      {groups.map((g) => {
        const s = groupState(g);
        return (
          <tr key={g.name}>
            <th scope="row"><Link href={to('groups', g.name)}>{g.name}</Link></th>
            <td><Status tone={s.tone}>{s.text}</Status></td>
            <td>{g.config.mode === 'shared' ? 'Shared' : 'Ordered'}</td>
            <td className="num">{list(g.members).length}</td>
            <td className="num">{full(g.lag)}</td>
            <td className="num">{full(g.inFlight)}</td>
          </tr>
        );
      })}
    </Table>
  );
}

export function GroupsPage() {
  const groups = list(useCluster().groups);
  return (
    <>
      <div className="title"><h1>Consumer groups</h1></div>
      {groups.length === 0 ? (
        <Empty title="No consumer groups yet">
          <p>A group appears when its first consumer joins. For example:</p>
          <pre>pulsemq consume TOPIC -group my-service</pre>
        </Empty>
      ) : <section className="panel"><GroupTable groups={groups} /></section>}
    </>
  );
}

export function GroupPage({ name }: { name: string }) {
  const cluster = useCluster();
  const admin = useIsAdmin();
  const { refresh } = useLive();
  const [dialog, setDialog] = useState<'reset' | 'delete' | null>(null);
  const g = list(cluster.groups).find((x) => x.name === name);
  if (!g) return <Empty title={`There is no group “${name}”`}><p><Link href="/groups">Back to all groups</Link></p></Empty>;
  const s = groupState(g);
  const members = list(g.members);
  const parts = list(g.partitions);
  const topics = [...new Set(parts.map((p) => p.topic))];
  const c = g.config;
  const busy = members.length > 0;
  return (
    <>
      <div className="title">
        <h1 className="name">{name}</h1>
        <Status tone={s.tone}>{s.text}</Status>
        <span className="push" />
        {admin && busy && <span className="note">Stop the consumers to change this group.</span>}
        {admin && <button type="button" onClick={() => setDialog('reset')} disabled={busy || topics.length === 0}>Move position</button>}
        {admin && <button type="button" className="quiet" onClick={() => setDialog('delete')} disabled={busy}>Delete group</button>}
      </div>
      <Facts items={[
        ['Lag', full(g.lag)],
        ['Delivery', c.mode === 'shared' ? 'Shared: consumers split the work, order not kept' : 'Ordered: one consumer per partition'],
        ['Attempts', c.maxAttempts > 0 ? `${c.maxAttempts}, then dead letters` : 'No limit'],
        ['Retry delay', `${duration(c.backoffInitialMs)}, ×${c.backoffFactor} up to ${duration(c.backoffMaxMs)}`],
        ['Ack timeout', duration(c.ackTimeoutMs)],
      ]} />
      <Panel title="Positions">
        {parts.length === 0 ? <Empty title="No positions committed yet" /> : (
          <Table label="Positions" head={['Topic', ['Partition', 'num'], 'Progress', ['Committed', 'num'], ['End', 'num'], ['Lag', 'num'], ['In flight', 'num'], ['Retrying', 'num'], 'Consumer']}>
            {parts.map((p) => {
              const start = list(cluster.topics).find((t) => t.name === p.topic)?.partitions[p.partition]?.start ?? 0;
              return (
                <tr key={`${p.topic}/${p.partition}`}>
                  <th scope="row"><Link href={to('topics', p.topic)}>{p.topic}</Link></th>
                  <td className="num">{p.partition}</td>
                  <td><Progress done={p.committed - start} total={p.hw - start} label={`${full(p.lag)} behind`} /></td>
                  <td className="num">{full(p.committed)}</td>
                  <td className="num">{full(p.hw)}</td>
                  <td className="num">{full(p.lag)}</td>
                  <td className="num">{full(p.inFlight)}</td>
                  <td className="num">{full(p.retrying)}</td>
                  <td className="mono">{p.owner || <span className="faint">{c.mode === 'shared' && busy ? 'any' : 'none'}</span>}</td>
                </tr>
              );
            })}
          </Table>
        )}
      </Panel>
      <Panel title="Consumers">
        {members.length === 0 ? <Empty title="No consumer is connected"><p>Messages wait in the topic until one joins, or until retention removes them.</p></Empty> : (
          <Table label="Consumers" head={['Consumer', 'Topics', ['Partitions', 'num'], 'Joined']}>
            {members.map((m) => (
              <tr key={m.id}><th scope="row" className="mono">{m.id}</th><td>{m.topics.join(', ')}</td><td className="num">{m.partitions}</td><td>{clock(m.joinedAt)}</td></tr>
            ))}
          </Table>
        )}
      </Panel>
      {dialog === 'reset' && (
        <FormDialog title="Move position" submit="Move position" onClose={() => setDialog(null)} onSubmit={async (f) => {
          await call('POST', at('groups', name, 'reset'), { topic: f.get('topic'), to: f.get('to') });
          await refresh();
        }}>
          <p>Applies to every partition of the topic.</p>
          <Field label="Topic">{(id) => <select id={id} name="topic">{topics.map((t) => <option key={t}>{t}</option>)}</select>}</Field>
          <Field label="Continue from">{(id) => (
            <select id={id} name="to">
              <option value="earliest">The oldest message kept (process everything again)</option>
              <option value="latest">The end (skip what is waiting)</option>
            </select>
          )}</Field>
        </FormDialog>
      )}
      {dialog === 'delete' && (
        <FormDialog title={`Delete ${name}?`} submit="Delete group" danger onClose={() => setDialog(null)} onSubmit={async () => {
          await call('DELETE', at('groups', name));
          await refresh();
          navigate('/groups');
        }}>
          <p>Its positions are removed. A consumer that joins under this name later starts over.</p>
        </FormDialog>
      )}
    </>
  );
}
