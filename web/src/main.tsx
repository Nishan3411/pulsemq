import '@fontsource-variable/space-grotesk/wght.css';
import '@fontsource-variable/geist-mono/wght.css';
import './styles/tokens.css';
import './styles/shell.css';
import './styles/parts.css';
import './styles/pages.css';
import { Component, StrictMode, useCallback, useEffect, useState, type FormEvent, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';
import { call, token, type Session } from './api.ts';
import { MessageDrawer } from './message.tsx';
import { pages } from './pages.ts';
import { ClientsPage } from './pages/clients.tsx';
import { BrokersPage, ConfigPage, PerformancePage, ProducersPage } from './pages/cluster.tsx';
import { DlqPage, DlqsPage } from './pages/dlq.tsx';
import { GroupPage, GroupsPage } from './pages/groups.tsx';
import { LagPage } from './pages/lag.tsx';
import { MessagesPage } from './pages/messages.tsx';
import { Overview } from './pages/overview.tsx';
import { PlayPage } from './pages/play.tsx';
import { QueuesPage } from './pages/queues.tsx';
import { PartitionPage, TopicPage, TopicsPage } from './pages/topics.tsx';
import { apply } from './prefs.ts';
import { Logo, Shell } from './shell.tsx';
import { Link, LiveProvider, useAction, useLive, usePath } from './state.tsx';
import { Empty, ErrorNote, Field, Toasts } from './ui.tsx';

const simple: Record<string, () => ReactNode> = {
  '': Overview, play: PlayPage, topics: TopicsPage, messages: MessagesPage, producers: ProducersPage, groups: GroupsPage, queues: QueuesPage, lag: LagPage, dlq: DlqsPage,
  brokers: BrokersPage, performance: PerformancePage, config: ConfigPage, clients: ClientsPage,
};
const Missing = () => <Empty title="There is no such page"><p><Link href="/">Go to the overview</Link></p></Empty>;

function Route() {
  const { cluster, error } = useLive();
  const path = usePath(), [section = '', name, part, extra] = path;
  const page = pages.find((p) => p.path === `/${section}`);
  useEffect(() => { document.title = `${[part !== undefined ? `${name} ${part}` : name, page?.name].filter(Boolean).join(', ') || 'Not found'} · PulseMQ`; }, [name, part, page]);
  if (!cluster) return error ? <Empty title="The cluster cannot be read"><p>{error} Trying again.</p></Empty> : <p className="loading">Asking the brokers…</p>;
  const Simple = simple[section];
  if (extra !== undefined || !Simple) return <Missing />;
  if (name === undefined) return <Simple />;
  if (section === 'topics' && part !== undefined) return /^\d+$/.test(part) ? <PartitionPage topic={name} partition={Number(part)} /> : <Missing />;
  if (part !== undefined) return <Missing />;
  if (section === 'topics') return <TopicPage key={name} name={name} />;
  if (section === 'groups') return <GroupPage key={name} name={name} />;
  if (section === 'dlq') return <DlqPage key={name} name={name} />;
  return <Missing />;
}

/** A page that breaks must not take the others along. */
class Guard extends Component<{ at: string; children: ReactNode }, { error: Error | null; at: string }> {
  state = { error: null as Error | null, at: this.props.at };
  static getDerivedStateFromError = (error: Error) => ({ error });
  static getDerivedStateFromProps = (p: { at: string }, s: { at: string }) => (p.at === s.at ? null : { error: null, at: p.at });
  render() {
    return this.state.error ? <Empty title="This page failed"><p>{this.state.error.message}</p><p><button type="button" onClick={() => this.setState({ error: null })}>Try again</button></p></Empty> : this.props.children;
  }
}
const Pages = () => <Guard at={usePath().join('/')}><Route /></Guard>;

function SignIn({ onDone }: { onDone: () => Promise<void> }) {
  const { busy, error, run } = useAction();
  useEffect(() => { document.title = 'Sign in · PulseMQ'; }, []);
  const send = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const t = String(new FormData(e.currentTarget).get('token')).trim();
    void run(async () => {
      token.set(t);
      const s = await call<Session>('GET', '/api/session');
      if (s.role === 'none') { token.set(''); throw new Error('The broker does not accept this token.'); }
      await onDone();
    });
  };
  return (
    <main className="signin">
      <Logo size={44} />
      <h1>Sign in to PulseMQ</h1>
      <p>Use the administrator token to manage the cluster, or the client token to look and publish. It is kept until this tab is closed.</p>
      <form onSubmit={send}><Field label="Token">{(id) => <input id={id} name="token" type="password" required autoComplete="off" autoFocus />}</Field>{error && <ErrorNote>{error}</ErrorNote>}<button type="submit" className="primary" disabled={busy}>{busy ? 'Checking…' : 'Sign in'}</button></form>
    </main>
  );
}

function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [error, setError] = useState<string | null>(null);
  const load = useCallback(async () => {
    try { setSession(await call<Session>('GET', '/api/session')); setError(null); } catch (e) { setError((e as Error).message); }
  }, []);
  useEffect(() => { void load(); }, [load]);
  useEffect(() => { if (!session && error) { const t = setTimeout(() => void load(), 2000); return () => clearTimeout(t); } }, [session, error, load]);
  const signOut = useCallback(() => { token.set(''); void load(); }, [load]);
  if (!session) return <main className="signin">{error ? <Empty title="The broker does not answer"><p>{error} Trying again.</p></Empty> : <p className="loading">Connecting…</p>}</main>;
  if (session.role === 'none') return <SignIn onDone={load} />;
  return <LiveProvider session={session} onSignedOut={signOut}><Toasts><MessageDrawer><Shell onSignOut={signOut}><Pages /></Shell></MessageDrawer></Toasts></LiveProvider>;
}

apply();
createRoot(document.getElementById('root')!).render(<StrictMode><App /></StrictMode>);
