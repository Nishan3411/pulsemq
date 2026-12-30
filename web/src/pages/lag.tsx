import { TimeChart } from '../chart.tsx';
import { count, duration, full, plural, rate } from '../format.ts';
import { groupState, list } from '../health.ts';
import { setPrefs, usePrefs } from '../prefs.ts';
import { Link, speed, to, useCluster, useLive } from '../state.tsx';
import { DataTable, Empty, Head, Section, Status } from '../ui.tsx';
import { outlook } from './overview.tsx';

export function LagPage() {
  const c = useCluster();
  const { notes } = useLive();
  const { lagLimit } = usePrefs();
  const groups = list(c.groups).toSorted((a, b) => b.lag - a.lag || a.name.localeCompare(b.name));
  const end = Math.floor(c.at / 1000), since = notes[0] ? c.at - notes[0].t : 0;
  if (!groups.length) return <><Head title="Lag" /><Empty title="Nobody consumes yet"><p>Lag is the number of messages a group has not finished. It needs a group.</p></Empty></>;
  return (
    <>
      <Head title="Lag" note="The messages a group has not finished yet. A short rise is normal; a line that keeps rising means its consumers are too slow." />
      <DataTable label="Lag by group" rows={groups} id={(g) => g.name} columns={[
        { key: 'n', head: 'Group', sort: (g) => g.name, cell: (g) => <Link href={to('groups', g.name)}>{g.name}</Link> },
        { key: 's', head: 'State', cell: (g) => { const s = groupState(g, lagLimit); return <Status tone={s.tone}>{s.text}</Status>; } },
        { key: 'l', head: 'Waiting', num: true, sort: (g) => g.lag, cell: (g) => (g.lag ? <b className="msg">{full(g.lag)}</b> : '0') },
        { key: 'i', head: 'Arrives, per second', num: true, wide: true, cell: (g) => rate([...new Set(list(g.partitions).map((p) => p.topic))].reduce((n, t) => n + Math.max(0, speed(notes, 'hw', t, 10)), 0)) },
        { key: 'd', head: 'Done, per second', num: true, wide: true, cell: (g) => rate(Math.max(0, speed(notes, 'committed', g.name, 10))) },
        { key: 'o', head: 'Outlook', cell: (g) => (g.state === 'active' ? outlook(g.lag, speed(notes, 'lag', g.name, 10)) : 'nobody connected') },
        { key: 'w', head: 'Worst partition', wide: true, cell: (g) => { const p = list(g.partitions).toSorted((a, b) => b.lag - a.lag)[0]; return p?.lag ? <Link href={to('topics', p.topic, p.partition)}>{p.topic} {p.partition}: {count(p.lag)}</Link> : '–'; } },
      ]} />
      <Section title="Over time" note={`Noted by this page since you opened it ${duration(Math.max(1000, Math.floor(since / 1000) * 1000))} ago, for up to five minutes. For longer periods, let Prometheus read pulsemq_group_lag.`}>
        <div className="charts small">{groups.slice(0, 12).map((g) => <TimeChart key={g.name} title={g.name} unit="messages" height={150} format={count} end={end} series={[{ name: 'Waiting', tone: 'msg', values: new Map(notes.filter((n) => n.lag[g.name] !== undefined).map((n) => [Math.floor(n.t / 1000), n.lag[g.name]!])) }]} />)}</div>
        {groups.length > 12 && <p className="note">The 12 groups with the most waiting of {groups.length}.</p>}
      </Section>
      <p className="note">A group counts as behind from {plural(lagLimit, 'message')}. <button type="button" className="bare" onClick={() => setPrefs({ lagLimit: lagLimit === 1000 ? 100 : 1000 })}>Use {lagLimit === 1000 ? 100 : 1000} instead</button></p>
    </>
  );
}
