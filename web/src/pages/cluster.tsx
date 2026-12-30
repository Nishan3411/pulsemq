import { useRef, useState } from 'react';
import { call, type BrokerConfig, type BrokerDetail, type Producer } from '../api.ts';
import { TimeChart } from '../chart.tsx';
import { ago, bytes, count, duration, full, plural, rate } from '../format.ts';
import { list } from '../health.ts';
import { Link, to, useAction, useCluster, useFetch, useIsAdmin, useLive } from '../state.tsx';
import { Copy, DataTable, Empty, ErrorNote, Head, Section, Segmented, Status, useToast } from '../ui.tsx';

const useDetails = (every: number) => {
  const { data, error } = useFetch<{ brokers: BrokerDetail[] }>('/api/brokers', every);
  return { brokers: data?.brokers ?? null, error };
};

export function BrokersPage() {
  const c = useCluster();
  const admin = useIsAdmin();
  const { refresh } = useLive();
  const toast = useToast();
  const { busy, error, run } = useAction();
  const brokers = list(c.brokers);
  const parts = list(c.topics).flatMap((t) => t.partitions.map((p) => ({ t, p })));
  const moved = parts.filter(({ p }) => p.leader && list(p.replicas)[0] && list(p.replicas)[0]!.broker !== p.leader && brokers.find((b) => b.id === list(p.replicas)[0]!.broker)?.up).length;
  return (
    <>
      <Head title="Replication" note="Every partition has one leader that takes writes, and followers that copy it. A message counts as safe once a majority has it.">
        {admin && brokers.length > 1 && <button type="button" disabled={busy || !moved} title={moved ? undefined : 'Every leader is where it belongs'} onClick={() => void run(async () => { const r = await call<{ moved: number }>('POST', '/api/leaders/balance'); toast(`${plural(r.moved, 'partition is', 'partitions are')} moving to the preferred leader.`); await refresh(); })}>{busy ? 'Moving…' : 'Move leaders home'}</button>}
      </Head>
      {error && <ErrorNote>{error}</ErrorNote>}
      {moved > 0 && <p className="note">{plural(moved, 'partition is', 'partitions are')} led by a stand-in. That happens after a restart and is safe; moving them back spreads the load again.</p>}
      <div className="scroll" role="region" aria-label="Partitions by broker" tabIndex={0}>
        <table className="matrix">
          <thead><tr><th scope="col">Partition</th>{brokers.map((b) => <th key={b.id} scope="col">Broker {b.id}{b.id === c.controller && <small>controller</small>}<small>{b.up ? <Status tone="good">up {duration(Math.max(0, c.at - (b.startedAt ?? c.at)))}</Status> : <Status tone="critical">not answering</Status>}</small></th>)}</tr></thead>
          <tbody>{parts.map(({ t, p }) => (
            <tr key={`${t.name}/${p.partition}`}><th scope="row"><Link href={to('topics', t.name, p.partition)}>{t.name} {p.partition}</Link></th>
              {brokers.map((b) => {
                const r = list(p.replicas).find((x) => x.broker === b.id);
                return <td key={b.id}>{!r ? <span className="muted">–</span> : r.broker === p.leader ? <span className="copy leader">Leader</span> : r.role === 'offline' ? <span className="copy off">Not reachable</span> : r.inSync ? <span className="copy">Copy</span> : <span className="copy late">{full(r.lag)} behind</span>}</td>;
              })}</tr>
          ))}</tbody>
          <tfoot><tr><th scope="row">Leads</th>{brokers.map((b) => <td key={b.id}>{b.up ? b.leaders : '–'}</td>)}</tr><tr><th scope="row">On disk</th>{brokers.map((b) => <td key={b.id}>{b.up ? bytes(b.bytes) : '–'}</td>)}</tr><tr><th scope="row">Cut back</th>{brokers.map((b) => <td key={b.id}>{b.up ? b.truncations : '–'}</td>)}</tr></tfoot>
        </table>
      </div>
      <p className="note">“Cut back” counts how often a returning broker removed messages that only it had. None of them had been acknowledged with quorum.</p>
    </>
  );
}

export function ProducersPage() {
  const { brokers, error } = useDetails(2000);
  const before = useRef(new Map<string, [number, number, number]>());
  if (!brokers) return <><Head title="Producers" />{error ? <ErrorNote>{error}</ErrorNote> : <p className="loading">Asking every broker…</p>}</>;
  const merged = new Map<string, Producer>();
  for (const p of brokers.flatMap((b) => b.producers ?? [])) { // one producer may have used several brokers
    const m = merged.get(p.id);
    if (!m) { merged.set(p.id, { ...p, topics: { ...p.topics } }); continue; }
    for (const [t, n] of Object.entries(p.topics)) m.topics[t] = (m.topics[t] ?? 0) + n;
    Object.assign(m, { messages: m.messages + p.messages, requests: m.requests + p.requests, failed: m.failed + p.failed, quorum: m.quorum + p.quorum, first: Math.min(m.first, p.first), error: p.last > m.last ? (p.error ?? m.error) : (m.error ?? p.error), addr: p.last > m.last ? p.addr : m.addr, last: Math.max(m.last, p.last) });
  }
  const now = Date.now(), rows = [...merged.values()].sort((a, b) => b.last - a.last);
  const speedOf = (p: Producer) => {
    const [n, t, r] = before.current.get(p.id) ?? [p.messages, now, p.messages / Math.max(1, (now - p.first) / 1000)];
    const v = now - t > 1500 ? ((p.messages - n) * 1000) / (now - t) : r;
    if (now - t > 1500 || !before.current.has(p.id)) before.current.set(p.id, [p.messages, now, v]);
    return now - p.last > 10_000 ? 0 : v;
  };
  return (
    <>
      <Head title="Producers" note="Who has published through these brokers since they started. The list is kept in memory: 500 per broker, and a restart clears it." />
      <DataTable label="Producers" rows={rows} id={(p) => p.id} empty={<Empty title="Nobody has published yet"><p>Send the first message in the <Link href="/play">playground</Link>, or copy a few lines from <Link href="/clients">client code</Link>.</p></Empty>} columns={[
        { key: 'id', head: 'Producer', cell: (p) => <code>{p.via === 'http' ? 'HTTP' : p.id}</code> }, { key: 'a', head: 'Address', wide: true, cell: (p) => <code>{p.addr}</code> },
        { key: 't', head: 'Publishes to', cell: (p) => Object.keys(p.topics).sort().map((t, i) => <span key={t}>{i > 0 && ', '}<Link href={to('topics', t)}>{t}</Link></span>) },
        { key: 'r', head: 'Per second', num: true, cell: (p) => rate(speedOf(p)) }, { key: 'm', head: 'Messages', num: true, sort: (p) => p.messages, cell: (p) => <span title={full(p.messages)}>{count(p.messages)}</span> },
        { key: 'q', head: 'Waits for', wide: true, tip: 'What the producer waits for before it reports success', cell: (p) => (p.quorum === p.requests ? 'a majority' : p.quorum ? `a majority in ${Math.round((p.quorum / p.requests) * 100)}%` : 'the leader only') },
        { key: 'f', head: 'Failed', num: true, sort: (p) => p.failed, cell: (p) => (p.failed ? <span title={p.error}><Status tone="warning">{full(p.failed)}</Status></span> : '0') },
        { key: 'l', head: 'Last seen', wide: true, sort: (p) => p.last, cell: (p) => ago(p.last, now) },
      ]} />
      {rows.some((p) => p.via === 'http') && <p className="note">Everybody who publishes over HTTP from one address counts as one producer.</p>}
    </>
  );
}

const apiText: Record<string, string> = { produce: 'Publish', fetch: 'Read a log', poll: 'Fetch work', settle: 'Acknowledge', join: 'Join a group', heartbeat: 'Heartbeat', leave: 'Leave a group', metadata: 'Metadata', replica_fetch: 'Copy from the leader', leader_heartbeat: 'Leader heartbeat', vote: 'Vote', peer_stats: 'Broker state', admin: 'Administration', snapshot: 'Snapshot', create_topic: 'Create topic', delete_topic: 'Delete topic' };
const waits = new Set(['fetch', 'poll', 'replica_fetch']);

export function PerformancePage() {
  const c = useCluster();
  const { brokers, error } = useDetails(3000);
  const [who, setWho] = useState('all');
  const end = Math.floor(c.at / 1000) - 1, h = list(c.history).filter((s) => s.t <= end);
  const values = (key: 'in' | 'out' | 'inBytes' | 'acked') => new Map(h.map((s) => [s.t, s[key]]));
  const up = list(brokers).filter((b) => b.up), chosen = up.filter((b) => who === 'all' || String(b.id) === who), bounds = up[0]?.bounds ?? [];
  const stats = new Map<string, { api: string; count: number; errors: number; sumMs: number; counts: number[] }>();
  for (const r of chosen.flatMap((b) => b.requests ?? [])) {
    const s = stats.get(r.api) ?? { api: r.api, count: 0, errors: 0, sumMs: 0, counts: r.counts.map(() => 0) };
    s.count += r.count; s.errors += r.errors; s.sumMs += r.sumMs;
    r.counts.forEach((n, i) => { s.counts[i]! += n; });
    stats.set(r.api, s);
  }
  const below = (s: { count: number; counts: number[] }, share: number) => { let n = 0; for (let i = 0; i < s.counts.length; i++) { n += s.counts[i]!; if (n >= s.count * share) return i < bounds.length ? `≤ ${ms(bounds[i]! * 1000)}` : `> ${ms(bounds.at(-1)! * 1000)}`; } return '–'; };
  const ms = (n: number) => (n < 1 ? `${+n.toPrecision(2)} ms` : duration(n));
  const sum = (k: string) => chosen.reduce((n, b) => n + (b.counters?.[k] ?? 0), 0);
  return (
    <>
      <Head title="Performance" note="The last five minutes from the brokers’ memory. Nothing here is an estimate or a benchmark." />
      <div className="charts">
        <TimeChart title="Messages per second" unit="/s" end={end} series={[{ name: 'Published', tone: 'msg', values: values('in') }, { name: 'Handed to consumers', tone: 'ink', values: values('out') }]} />
        <TimeChart title="Published bytes per second" unit="/s" format={bytes} end={end} series={[{ name: 'Encoded size', tone: 'msg', values: values('inBytes') }]} />
      </div>
      <Section title="Response times" note="Since each broker started, counted in fixed steps. “≤ 1 ms” means: this share of the requests took at most that long." actions={up.length > 1 && <Segmented label="Broker" value={who} options={[['all', 'All brokers'], ...up.map((b): [string, string] => [String(b.id), `Broker ${b.id}`])]} onChange={setWho} />}>
        {error && !brokers && <ErrorNote>{error}</ErrorNote>}
        {!brokers ? !error && <p className="loading">Asking every broker…</p> : (
          <DataTable label="Response times by request" rows={[...stats.values()]} id={(s) => s.api} start="-n" empty={<Empty title="No requests yet" />} columns={[
            { key: 'a', head: 'Request', sort: (s) => apiText[s.api] ?? s.api, cell: (s) => <>{apiText[s.api] ?? s.api}{waits.has(s.api) && <small> may wait for messages</small>}</> },
            { key: 'n', head: 'Count', num: true, sort: (s) => s.count, cell: (s) => <span title={full(s.count)}>{count(s.count)}</span> },
            { key: 'h', head: 'Spread', wide: true, cell: (s) => <Spread counts={s.counts} bounds={bounds} /> },
            { key: '5', head: 'Half', num: true, cell: (s) => below(s, 0.5) }, { key: '9', head: '99 of 100', num: true, cell: (s) => below(s, 0.99) },
            { key: 'm', head: 'Mean', num: true, wide: true, sort: (s) => s.sumMs / s.count, cell: (s) => ms(s.sumMs / s.count) },
            { key: 'e', head: 'Errors', num: true, sort: (s) => s.errors, cell: (s) => (s.errors ? full(s.errors) : '0') },
          ]} />
        )}
        <p className="note">Requests over HTTP, such as this dashboard’s, are not in the table.</p>
      </Section>
      {chosen.length > 0 && (
        <Section title="Counters">
          <dl className="facts">{[['Relayed to another broker', full(sum('forwarded'))], ['Repeated batches recognised', full(sum('duplicates'))], ['Damaged batches read', full(sum('corruptReads'))], ['Files removed by retention', full(sum('segmentsDeleted'))], ['Refused sign-ins', full(sum('authFailures'))], ['Memory in use', bytes(sum('heapBytes'))]].map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
        </Section>
      )}
    </>
  );
}

function Spread({ counts, bounds }: { counts: number[]; bounds: number[] }) {
  const top = Math.max(...counts), w = 8;
  return <svg className="spread" width={counts.length * w} height="24" role="img" aria-label={`Most requests took at most ${bounds[counts.indexOf(top)] !== undefined ? duration(bounds[counts.indexOf(top)]! * 1000) : 'more than 30 s'}`}>{counts.map((n, i) => <rect key={i} x={i * w} width={w - 1} y={n ? Math.min(22, 24 - (n / top) * 24) : 23} height={n ? Math.max(2, (n / top) * 24) : 1} className={n ? undefined : 'none'}><title>{`${i < bounds.length ? `up to ${bounds[i]! * 1000} ms` : 'longer'}: ${full(n)}`}</title></rect>)}</svg>;
}

const settings: [string, [keyof BrokerConfig, string, string, string, (v: never) => string][]][] = [
  ['Durability', [
    ['fsync', 'Flush to disk', 'PULSEMQ_FSYNC', 'What survives a power cut. “always” waits for the disk before every acknowledgement.', String], ['fsyncEveryMs', 'Flush period', 'PULSEMQ_FSYNC_EVERY', 'With “interval”: the most that a power cut on a majority can take.', duration],
    ['electionTimeoutMs', 'Election timeout', 'PULSEMQ_ELECTION_TIMEOUT', 'How long followers wait for a silent leader.', duration],
  ]],
  ['Defaults for new topics', [
    ['defaultPartitions', 'Partitions', 'PULSEMQ_DEFAULT_PARTITIONS', '', String], ['defaultReplicationFactor', 'Copies', 'PULSEMQ_DEFAULT_REPLICATION_FACTOR', '', String],
    ['retentionMs', 'Keep for', 'PULSEMQ_RETENTION', '', (v: number) => (v < 0 ? 'no limit' : duration(v))], ['retentionBytes', 'Keep at most', 'PULSEMQ_RETENTION_BYTES', 'Per partition.', (v: number) => (v < 0 ? 'no limit' : bytes(v))], ['segmentBytes', 'File size', 'PULSEMQ_SEGMENT_BYTES', 'A new log file begins beyond this size.', bytes],
  ]],
  ['Limits', [
    ['maxMessageBytes', 'Largest message', 'PULSEMQ_MAX_MESSAGE_BYTES', '', bytes], ['maxRequestBytes', 'Largest request', '', 'Fixed.', bytes], ['maxConnections', 'Connections', 'PULSEMQ_MAX_CONNECTIONS', '', full],
  ]],
  ['Access', [
    ['auth', 'Tokens for clients', 'PULSEMQ_ADMIN_TOKEN', 'Without a token everybody is an administrator, which is only allowed on this computer.', (v: boolean) => (v ? 'required' : 'off')], ['clusterAuth', 'Token between brokers', 'PULSEMQ_CLUSTER_TOKEN', '', (v: boolean) => (v ? 'required' : 'off')],
    ['listen', 'Binary protocol', 'PULSEMQ_LISTEN', '', String], ['http', 'HTTP and dashboard', 'PULSEMQ_HTTP', '', String], ['dataDir', 'Data folder', 'PULSEMQ_DATA_DIR', '', String],
  ]],
];
const own = new Set<keyof BrokerConfig>(['listen', 'http', 'dataDir']);

export function ConfigPage() {
  const { brokers, error } = useDetails(5000);
  if (!brokers) return <><Head title="Configuration" />{error ? <ErrorNote>{error}</ErrorNote> : <p className="loading">Asking every broker…</p>}</>;
  const up = brokers.filter((b) => b.config), differ = (k: keyof BrokerConfig) => !own.has(k) && new Set(up.map((b) => String(b.config![k]))).size > 1;
  const odd = settings.flatMap(([, s]) => s).filter(([k]) => differ(k)).length;
  return (
    <>
      <Head title="Configuration" note="Settings come from flags or environment variables when a broker starts. They are shown here and cannot be changed here."><Copy label="Copy as JSON" text={JSON.stringify(Object.fromEntries(up.map((b) => [b.id, b.config])), null, 2)} /></Head>
      <p className="headline">{odd ? <Status tone="warning">{plural(odd, 'setting differs', 'settings differ')} between brokers. That is rarely intended.</Status> : <Status tone="good">{up.length > 1 ? `All ${up.length} brokers that answer have the same settings.` : 'One broker answers.'}</Status>}</p>
      {settings.map(([title, rows]) => (
        <Section key={title} title={title}>
          <div className="scroll" role="region" aria-label={title} tabIndex={0}><table className="config"><thead><tr><th scope="col">Setting</th>{up.map((b) => <th key={b.id} scope="col">Broker {b.id}</th>)}</tr></thead>
            <tbody>{rows.map(([k, name, env, hint, show]) => <tr key={k} data-odd={differ(k) || undefined}><th scope="row">{name}<small>{hint} {env && <code>{env}</code>}</small></th>{up.map((b) => <td key={b.id}>{show(b.config![k] as never)}</td>)}</tr>)}</tbody></table></div>
        </Section>
      ))}
      <p className="note">{up.map((b) => `Broker ${b.id}: ${b.go}`).join('. ')}. New topics can set their own partitions, copies and retention.</p>
    </>
  );
}
