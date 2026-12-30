import { useState } from 'react';
import { at, call, type Group } from '../api.ts';
import { ago, count, duration, full, plural, rate, short } from '../format.ts';
import { groupState, list } from '../health.ts';
import { usePrefs } from '../prefs.ts';
import { Link, navigate, query, speed, to, useCluster, useIsAdmin, useLive, useQuery } from '../state.tsx';
import { DataTable, Empty, Facts, Field, FormDialog, Head, Section, Status, useToast } from '../ui.tsx';
import { outlook } from './overview.tsx';

export function GroupsPage() {
  const c = useCluster();
  const { notes } = useLive();
  const { lagLimit } = usePrefs();
  const [q, set] = useQuery();
  const all = list(c.groups), text = q.get('q') ?? '';
  const shown = all.filter((g) => g.name.toLowerCase().includes(text.toLowerCase()));
  return (
    <>
      <Head title="Consumer groups" note="A group is one application. It gets every message once more or less, and its consumers share the work." />
      {all.length > 5 && <div className="filters"><input type="search" aria-label="Filter groups by name" placeholder="Filter by name" value={text} onChange={(e) => set({ q: e.target.value })} /></div>}
      <DataTable label="Consumer groups" rows={shown} id={(g) => g.name} start="name" onRow={(g) => navigate(to('groups', g.name))}
        empty={all.length ? <Empty title="No group matches" /> : <Empty title="No groups yet"><p>A group appears when its first consumer joins, for example with <code>pulsemq consume TOPIC -group my-service</code>.</p></Empty>}
        columns={[
          { key: 'name', head: 'Group', sort: (g) => g.name, cell: (g) => <Link href={to('groups', g.name)}>{g.name}</Link> },
          { key: 'state', head: 'State', sort: (g) => groupState(g, lagLimit).tone, cell: (g) => { const s = groupState(g, lagLimit); return <Status tone={s.tone}>{s.text}</Status>; } },
          { key: 'lag', head: 'Waiting', num: true, sort: (g) => g.lag, cell: (g) => (g.lag ? <b className="msg">{count(g.lag)}</b> : '0') },
          { key: 'trend', head: 'Outlook', wide: true, cell: (g) => (g.state === 'active' ? outlook(g.lag, speed(notes, 'lag', g.name, 10)) : '–') },
          { key: 'done', head: 'Done, per second', num: true, wide: true, sort: (g) => speed(notes, 'committed', g.name), cell: (g) => rate(Math.max(0, speed(notes, 'committed', g.name))) },
          { key: 'fly', head: 'In hand', num: true, wide: true, tip: 'Handed to a consumer and not settled yet', sort: (g) => g.inFlight, cell: (g) => full(g.inFlight) },
          { key: 'm', head: 'Consumers', num: true, sort: (g) => list(g.members).length, cell: (g) => list(g.members).length },
          { key: 'mode', head: 'Delivery', wide: true, sort: (g) => g.config.mode, cell: (g) => (g.config.mode === 'shared' ? 'Shared' : 'Ordered') },
        ]} />
    </>
  );
}

export const rules = (c: Group['config']) => `${c.maxAttempts > 0 ? `${plural(c.maxAttempts, 'attempt')}, then dead letters` : 'Tried again without limit'}. ${duration(c.backoffInitialMs)} before the second attempt, ×${c.backoffFactor} each time, at most ${duration(c.backoffMaxMs)}.`;

export function GroupPage({ name }: { name: string }) {
  const c = useCluster();
  const admin = useIsAdmin();
  const { refresh, notes } = useLive();
  const { lagLimit } = usePrefs();
  const toast = useToast();
  const [dialog, setDialog] = useState<'move' | 'delete' | null>(null);
  const [where, setWhere] = useState('earliest');
  const g = list(c.groups).find((x) => x.name === name);
  if (!g) return <Empty title={`There is no group “${name}”`}><p><Link href="/groups">All groups</Link></p></Empty>;
  const s = groupState(g, lagLimit), members = list(g.members), parts = list(g.partitions), topics = [...new Set(parts.map((p) => p.topic))], cfg = g.config, busy = members.length > 0;
  return (
    <>
      <Head title={name} note={<Status tone={s.tone}>{s.text}</Status>}>
        {parts.length > 0 && <Link className="button" href={query('/queues', { group: name })}>See its queue</Link>}
        {admin && <button type="button" onClick={() => setDialog('move')} disabled={busy || !topics.length} title={busy ? 'Stop its consumers first' : undefined}>Move position</button>}
        {admin && <button type="button" onClick={() => setDialog('delete')} disabled={busy} title={busy ? 'Stop its consumers first' : undefined}>Delete</button>}
      </Head>
      {admin && busy && <p className="note">Its position can be moved once all its consumers have stopped.</p>}
      <Facts items={[
        ['Waiting', `${full(g.lag)}, ${busy ? outlook(g.lag, speed(notes, 'lag', name, 10)) : 'nobody is consuming'}`],
        ['Order', cfg.mode === 'shared' ? 'Not kept. Any consumer takes any message.' : 'Kept within a partition. A failing message holds up those behind it.'],
        ['Failures', rules(cfg)],
        ['Time to acknowledge', `${duration(cfg.ackTimeoutMs)}, then the message goes to somebody else`],
      ]} />
      <Section title="Positions">
        <DataTable label="Positions" rows={parts} id={(p) => `${p.topic}/${p.partition}`} empty={<Empty title="No position yet" />} columns={[
          { key: 't', head: 'Partition', sort: (p) => `${p.topic}${String(p.partition).padStart(5, '0')}`, cell: (p) => <Link href={to('topics', p.topic, p.partition)}>{p.topic} {p.partition}</Link> },
          { key: 'c', head: 'Done up to', num: true, sort: (p) => p.committed, cell: (p) => full(p.committed) }, { key: 'e', head: 'Newest', num: true, wide: true, cell: (p) => full(p.hw) },
          { key: 'l', head: 'Waiting', num: true, sort: (p) => p.lag, cell: (p) => (p.lag ? <b className="msg">{full(p.lag)}</b> : '0') },
          { key: 'i', head: 'In hand', num: true, wide: true, cell: (p) => full(p.inFlight) }, { key: 'r', head: 'Failing', num: true, cell: (p) => (p.retrying ? <b className="retry">{full(p.retrying)}</b> : '0') },
          { key: 'o', head: 'Consumer', wide: true, cell: (p) => (p.owner ? <code title={p.owner}>{short(p.owner)}</code> : <span className="muted">{cfg.mode === 'shared' && busy ? 'any' : 'none'}</span>) },
          { key: 'q', head: '', cell: (p) => <Link href={query('/queues', { group: name, topic: p.topic, partition: p.partition })}>Queue</Link> },
        ]} />
      </Section>
      <Section title="Consumers">
        <DataTable label="Consumers" rows={members} id={(m) => m.id} empty={<Empty title="Nobody is connected"><p>Messages wait in the topic until a consumer joins, or until retention removes them.</p></Empty>} columns={[
          { key: 'id', head: 'Consumer', cell: (m) => <code>{m.id}</code> }, { key: 't', head: 'Reads', cell: (m) => m.topics.join(', ') },
          { key: 'p', head: 'Partitions', num: true, cell: (m) => m.partitions }, { key: 'j', head: 'Joined', wide: true, cell: (m) => ago(m.joinedAt) },
        ]} />
      </Section>
      {dialog === 'move' && (
        <FormDialog title={`Move ${name}`} submit="Move position" onClose={() => setDialog(null)} onSubmit={async (f) => {
          const topic = String(f.get('topic')), before = parts.filter((p) => p.topic === topic);
          const value = where === 'time' ? new Date(String(f.get('time'))).getTime() : undefined;
          await call('POST', at('groups', name, 'reset'), { topic, to: where, value });
          await refresh();
          toast(`${name} continues from ${{ earliest: 'the oldest message', latest: 'the end', time: 'the chosen time' }[where]}.`, async () => {
            for (const p of before) await call('POST', at('groups', name, 'reset'), { topic, partition: p.partition, to: 'offset', value: p.committed });
            await refresh();
          });
        }}>
          <p>For every partition of the topic. Messages it has already handled will be handled again if you go back.</p>
          <Field label="Topic">{(id) => <select id={id} name="topic">{topics.map((t) => <option key={t}>{t}</option>)}</select>}</Field>
          <Field label="Continue from">{(id) => <select id={id} value={where} onChange={(e) => setWhere(e.target.value)}><option value="earliest">the oldest message kept: do everything again</option><option value="latest">the end: skip what is waiting</option><option value="time">a point in time</option></select>}</Field>
          {where === 'time' && <Field label="Messages stored after">{(id) => <input id={id} name="time" type="datetime-local" required />}</Field>}
        </FormDialog>
      )}
      {dialog === 'delete' && (
        <FormDialog title={`Delete ${name}?`} submit="Delete group" danger onClose={() => setDialog(null)} onSubmit={async () => { await call('DELETE', at('groups', name)); await refresh(); toast(`${name} was deleted.`); setTimeout(() => navigate('/groups')); }}>
          <p>Its positions are removed. No message is. A consumer that joins under this name later starts over.</p>
        </FormDialog>
      )}
    </>
  );
}
