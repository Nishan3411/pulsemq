import '@fontsource/ibm-plex-mono/latin-400.css';
import '@fontsource/ibm-plex-sans/latin-400.css';
import '@fontsource/ibm-plex-sans/latin-500.css';
import '@fontsource/ibm-plex-sans/latin-600.css';
import './styles.css';
import { StrictMode, useCallback, useEffect, useState, type FormEvent } from 'react';
import { createRoot } from 'react-dom/client';
import { call, token, type Session } from './api.ts';
import { RateChart } from './chart.tsx';
import { DlqPage, DlqsPage } from './dlq.tsx';
import { bytes, clock, count, dateTime, full, plural, rate } from './format.ts';
import { GroupPage, GroupsPage, GroupTable } from './groups.tsx';
import { clusterState, dlqTopics, list, userTopics } from './health.ts';
import { Link, LiveProvider, useAction, useCluster, useIsAdmin, useLive, usePath } from './state.tsx';
import { TopicPage, TopicsPage, TopicTable } from './topics.tsx';
import { Empty, ErrorNote, Field, Panel, Status, Table } from './ui.tsx';

function Overview() {
  const c = useCluster();
  const state = clusterState(c);
  const history = list(c.history);
  const end = Math.floor(c.at / 1000);
  const recent = (key: 'in' | 'acked') => history.filter((s) => s.t < end && s.t >= end - 5).reduce((n, s) => n + s[key], 0) / 5;
  const topics = userTopics(c);
  const groups = list(c.groups);
  const lag = groups.reduce((n, g) => n + g.lag, 0);
  const dead = dlqTopics(c).reduce((n, t) => n + Math.max(0, t.dlq!.pending), 0);
  return (
    <>
      <div className={`headline ${state.tone}`}>
        <h1><Status tone={state.tone}>{state.text}</Status></h1>
        <p>{state.detail}</p>
      </div>
      <dl className="tiles">
        <div><dt>Published per second</dt><dd>{rate(recent('in'))}</dd></div>
        <div><dt>Acknowledged per second</dt><dd>{rate(recent('acked'))}</dd></div>
        <div><dt>Messages waiting</dt><dd title={full(lag)}>{count(lag)}</dd><p>{groups.length ? `across ${plural(groups.length, 'group')}` : 'no consumer groups'}</p></div>
        <div><dt>Dead letters</dt><dd>{count(dead)}</dd><p>{dead ? <Link href="/dlq">Decide what happens to them</Link> : 'nothing given up on'}</p></div>
      </dl>
      <div className="charts">
        <RateChart title="Messages per second" unit="per second" samples={history} now={c.at} series={[{ key: 'in', name: 'Published', slot: 1 }, { key: 'acked', name: 'Acknowledged', slot: 2 }]} />
        <RateChart title="Failed deliveries per second" unit="per second" samples={history} now={c.at} series={[{ key: 'failed', name: 'Failed or timed out', slot: 3 }]} />
      </div>
      <Panel title="Topics">{topics.length ? <TopicTable topics={topics} /> : <Empty title="No topics yet"><p><Link href="/topics">Create the first one</Link></p></Empty>}</Panel>
      <Panel title="Consumer groups">{groups.length ? <GroupTable groups={groups} /> : <Empty title="No consumer groups yet" />}</Panel>
    </>
  );
}

function BrokersPage() {
  const c = useCluster();
  const admin = useIsAdmin();
  const { refresh } = useLive();
  const { busy, error, run } = useAction();
  const [note, setNote] = useState('');
  const brokers = list(c.brokers);
  return (
    <>
      <div className="title">
        <h1>Brokers</h1>
        <span className="push" />
        {admin && brokers.length > 1 && (
          <button type="button" disabled={busy} title="Give partitions back to their preferred brokers, for example after a restart" onClick={() => void run(async () => {
            await call('POST', '/api/leaders/balance');
            setNote('Leaders are moving to their preferred brokers.');
            await refresh();
          })}>{busy ? 'Moving leaders…' : 'Rebalance leaders'}</button>
        )}
      </div>
      {note && <p className="done" role="status">{note}</p>}
      {error && <ErrorNote>{error}</ErrorNote>}
      <section className="panel">
        <Table label="Brokers" head={[['Broker', 'num'], 'State', 'Address', ['Leads', 'num'], ['Replicas', 'num'], ['Stored', 'num'], ['Connections', 'num'], 'Disk sync', ['Log truncations', 'num'], 'Started']}>
          {brokers.map((b) => (
            <tr key={b.id}>
              <th scope="row" className="num">{b.id}</th>
              <td>{b.up ? <Status tone="good">{b.id === c.controller ? 'Up, controller' : 'Up'}</Status> : <Status tone="critical">Not answering</Status>}</td>
              <td className="mono">{b.addr}</td>
              <td className="num">{b.up ? b.leaders : '–'}</td>
              <td className="num">{b.up ? b.replicas : '–'}</td>
              <td className="num">{b.up ? bytes(b.bytes) : '–'}</td>
              <td className="num">{b.up ? b.connections : '–'}</td>
              <td>{b.fsync ?? '–'}</td>
              <td className="num">{b.up ? b.truncations : '–'}</td>
              <td className="nowrap">{b.startedAt ? dateTime(b.startedAt) : '–'}</td>
            </tr>
          ))}
        </Table>
      </section>
      <p className="lead">A log truncation means a returning broker removed messages that only it had. None of them was ever acknowledged with quorum.</p>
    </>
  );
}

const sections = [['', 'Overview'], ['topics', 'Topics'], ['groups', 'Groups'], ['dlq', 'Dead letters'], ['brokers', 'Brokers']] as const;

function Shell({ onSignOut }: { onSignOut: () => void }) {
  const path = usePath();
  const { cluster, error, session } = useLive();
  const [section = '', name] = path;
  const title = name ?? sections.find(([s]) => s === section)?.[1] ?? 'Not found';
  useEffect(() => { document.title = `${title} · PulseMQ`; }, [title]);
  const dead = cluster ? dlqTopics(cluster).reduce((n, t) => n + Math.max(0, t.dlq!.pending), 0) : 0;
  let page;
  if (section === '') page = <Overview />;
  else if (section === 'topics') page = name ? <TopicPage key={name} name={name} /> : <TopicsPage />;
  else if (section === 'groups') page = name ? <GroupPage key={name} name={name} /> : <GroupsPage />;
  else if (section === 'dlq') page = name ? <DlqPage key={name} name={name} /> : <DlqsPage />;
  else if (section === 'brokers') page = <BrokersPage />;
  else page = <Empty title="There is no such page"><p><Link href="/">Go to the overview</Link></p></Empty>;
  return (
    <>
      <a className="skip" href="#main">Skip to content</a>
      <header className="bar">
        <Link href="/" className="brand"><img src="/favicon.svg" alt="" width="26" height="26" />PulseMQ</Link>
        <nav aria-label="Main">
          {sections.map(([s, label]) => (
            <Link key={s} href={`/${s}`} aria-current={s === section ? 'page' : undefined}>{label}{s === 'dlq' && dead > 0 && <span className="badge">{count(dead)}</span>}</Link>
          ))}
        </nav>
        <span className="who">{cluster && `Broker ${cluster.broker}`}{session.authRequired && <button type="button" onClick={onSignOut}>Sign out</button>}</span>
      </header>
      {error && cluster && <p className="lost" role="alert">{error} Showing the state from {clock(cluster.at)}, and trying again every second.</p>}
      <main id="main" className={error ? 'stale' : undefined}>
        {cluster ? page : error ? <Empty title="Cannot load the cluster"><p>{error} Trying again every second.</p></Empty> : <p className="loading">Loading the cluster…</p>}
      </main>
    </>
  );
}

function SignIn({ onDone }: { onDone: (s: Session) => void }) {
  const { busy, error, run } = useAction();
  const submit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const value = String(new FormData(e.currentTarget).get('token')).trim();
    void run(async () => {
      token.set(value);
      const s = await call<Session>('GET', '/api/session');
      if (s.role === 'none') {
        token.set('');
        throw new Error('The broker does not accept this token.');
      }
      onDone(s);
    });
  };
  return (
    <main className="signin">
      <form className="panel" onSubmit={submit}>
        <p className="brand"><img src="/favicon.svg" alt="" width="30" height="30" />PulseMQ</p>
        <Field label="Access token" hint="The admin token can change things, the client token can look and publish. It is kept until this tab closes.">
          {(id) => <input id={id} name="token" type="password" required autoFocus autoComplete="off" />}
        </Field>
        {error && <ErrorNote>{error}</ErrorNote>}
        <button type="submit" className="primary" disabled={busy}>{busy ? 'Checking…' : 'Sign in'}</button>
      </form>
    </main>
  );
}

function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    let timer = 0;
    const load = () => call<Session>('GET', '/api/session').then(setSession, () => {
      setFailed(true);
      timer = window.setTimeout(load, 1000);
    });
    void load();
    return () => window.clearTimeout(timer);
  }, []);
  const signOut = useCallback(() => {
    token.set('');
    setSession((s) => s && { ...s, role: 'none' });
  }, []);
  if (!session) return <main>{failed ? <Empty title="The broker does not answer"><p>Trying again every second.</p></Empty> : <p className="loading">Connecting…</p>}</main>;
  if (session.role === 'none') return <SignIn onDone={setSession} />;
  return <LiveProvider session={session} onSignedOut={signOut}><Shell onSignOut={signOut} /></LiveProvider>;
}

createRoot(document.getElementById('root')!).render(<StrictMode><App /></StrictMode>);
