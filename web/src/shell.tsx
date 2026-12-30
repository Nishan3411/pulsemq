import { useEffect, useId, useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from 'react';
import { count, clock, rate } from './format.ts';
import { deadCount, dlqTopics, lagTotal, list, recent, userTopics } from './health.ts';
import { pages, sections } from './pages.ts';
import { setPrefs, usePrefs, type Prefs } from './prefs.ts';
import { Link, navigate, to, useLive, usePath } from './state.tsx';
import { Field, Icon, Segmented, useToast } from './ui.tsx';

export const Logo = ({ size = 28 }: { size?: number }) => (
  <svg className="logo" viewBox="0 0 32 32" width={size} height={size} aria-hidden="true"><path d="M7 28V6.500h11.500a7 7 0 0 1 0 14" /><path className="m" d="M13 20.500h.7" /></svg>
);

function Pulse() {
  const { cluster: c, frozen, setFrozen } = useLive();
  if (!c) return null;
  const waiting = lagTotal(c), dead = deadCount(c);
  return (
    <>
      <button type="button" className="live" aria-pressed={frozen} onClick={() => setFrozen(!frozen)} title={frozen ? 'Continue' : 'Hold the picture still. The brokers keep working.'}><Icon name={frozen ? 'play' : 'pause'} /><span>{frozen ? `Held at ${clock(c.at)}` : 'Live'}</span></button>
      <dl className="pulse">
        <div><dt>In</dt><dd>{rate(recent(c, 'in'))}<small>/s</small></dd></div>
        <div className="done"><dt>Done</dt><dd>{rate(recent(c, 'acked'))}<small>/s</small></dd></div>
        <div data-on={waiting > 0 || undefined}><dt>Waiting</dt><dd><Link href="/lag">{count(waiting)}</Link></dd></div>
        <div data-dead={dead > 0 || undefined}><dt>Dead</dt><dd><Link href="/dlq">{count(dead)}</Link></dd></div>
      </dl>
    </>
  );
}

export function Shell({ onSignOut, children }: { onSignOut: () => void; children: ReactNode }) {
  const [section = ''] = usePath();
  const path = usePath().join('/');
  const { cluster, error, session } = useLive();
  const { nav } = usePrefs();
  const [drawer, setDrawer] = useState(false);
  const [dialog, setDialog] = useState<'search' | 'prefs' | null>(null);
  const menu = useRef<HTMLButtonElement>(null);
  useEffect(() => setDrawer(false), [path]);
  useEffect(() => {
    const keys = (e: globalThis.KeyboardEvent) => {
      const typing = (e.target as Element).closest?.('input, textarea, select');
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k' || (!typing && e.key === '/')) { e.preventDefault(); setDialog('search'); }
      else if (!typing && e.key === '[' && !e.metaKey && !e.ctrlKey) setPrefs({ nav: document.documentElement.dataset.nav === 'off' });
      else if (e.key === 'Escape') setDrawer(false);
    };
    addEventListener('keydown', keys);
    return () => removeEventListener('keydown', keys);
  }, []);
  useEffect(() => { document.documentElement.dataset.nav = nav ? 'on' : 'off'; }, [nav]);
  const totals: Record<string, number> = cluster ? { '/topics': userTopics(cluster).length, '/groups': list(cluster.groups).length, '/dlq': deadCount(cluster) } : {};
  return (
    <>
      <a className="skip" href="#main">Skip to content</a>
      <header className="top">
        <button ref={menu} type="button" className="icon menu-button" aria-label="Pages" aria-expanded={drawer} aria-controls="nav" onClick={() => setDrawer(!drawer)}><Icon name="menu" /></button>
        <Link href="/" className="brand" aria-label="PulseMQ, overview"><Logo /><span>PulseMQ</span></Link>
        <Pulse />
        <button type="button" className="search" aria-label="Search" onClick={() => setDialog('search')}><Icon name="search" /><span>Search</span><kbd>{/Mac|iPhone|iPad/.test(navigator.platform) ? '⌘K' : 'Ctrl K'}</kbd></button>
        <button type="button" className="icon" aria-label="Preferences" onClick={() => setDialog('prefs')}><Icon name="sliders" /></button>
      </header>
      {error && cluster && <p className="lost" role="alert">{error} This is the state from {clock(cluster.at)}. Trying again.</p>}
      <div className="frame">
        <nav id="nav" aria-label="Pages" data-open={drawer || undefined}>
          {sections.map(([title, list]) => (
            <div key={title}><h2>{title}</h2><ul>{list.map((p) => <li key={p.path}><Link href={p.path} aria-current={p.path === `/${section}` ? 'page' : undefined}>{p.name}{totals[p.path] ? <span className={p.path === '/dlq' ? 'dead' : undefined}>{count(totals[p.path]!)}</span> : null}</Link></li>)}</ul></div>
          ))}
          <p>{cluster && `Answered by broker ${cluster.broker}`}{session.authRequired && <> as {session.role}. <button type="button" className="bare" onClick={onSignOut}>Sign out</button></>}</p>
        </nav>
        {drawer && <button type="button" className="veil" aria-label="Close pages" onClick={() => setDrawer(false)} />}
        <main id="main" tabIndex={-1} data-stale={error ? '' : undefined}>{children}</main>
      </div>
      {dialog === 'search' && <Search onClose={() => setDialog(null)} />}
      {dialog === 'prefs' && <Preferences onClose={() => setDialog(null)} />}
    </>
  );
}

interface Hit { kind: string; name: string; what?: string; run: () => void }
function Search({ onClose }: { onClose: () => void }) {
  const { cluster: c, frozen, setFrozen, session } = useLive();
  const ref = useRef<HTMLDialogElement>(null);
  const id = useId();
  const [q, setQ] = useState('');
  const [at, setAt] = useState(0);
  useEffect(() => ref.current?.showModal(), []);
  const all = useMemo(() => {
    const go = (href: string) => () => navigate(href);
    const out: Hit[] = pages.map((p) => ({ kind: 'Page', name: p.name, what: p.what, run: go(p.path) }));
    if (c) {
      for (const t of userTopics(c)) out.push({ kind: 'Topic', name: t.name, what: `${count(t.records)} messages`, run: go(to('topics', t.name)) });
      for (const g of list(c.groups)) out.push({ kind: 'Group', name: g.name, what: g.lag ? `${count(g.lag)} behind` : 'up to date', run: go(to('groups', g.name)) });
      for (const t of dlqTopics(c)) out.push({ kind: 'Dead letters', name: `${t.dlq!.group}, from ${t.dlq!.topic}`, what: `${Math.max(0, t.dlq!.pending)} waiting`, run: go(to('dlq', t.name)) });
      for (const t of userTopics(c)) out.push({ kind: 'Do', name: `Publish to ${t.name}`, run: go(`${to('topics', t.name)}?do=publish`) });
      if (session.role !== 'client') out.push({ kind: 'Do', name: 'Create a topic', run: go('/topics?do=create') });
      out.push({ kind: 'Do', name: frozen ? 'Continue live' : 'Hold the picture still', run: () => setFrozen(!frozen) });
      out.push({ kind: 'Do', name: 'Switch between dark and light', run: () => setPrefs({ theme: document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark' }) });
    }
    return out;
  }, [c, frozen, setFrozen, session.role]);
  const words = q.toLowerCase().split(/\s+/).filter(Boolean);
  const hits = all.filter((h) => words.every((w) => `${h.kind} ${h.name} ${h.what ?? ''}`.toLowerCase().includes(w))).slice(0, 40);
  const pick = Math.min(at, hits.length - 1);
  const keys = (e: KeyboardEvent) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); const n = (pick + (e.key === 'ArrowDown' ? 1 : -1) + hits.length) % hits.length; setAt(n); document.getElementById(`${id}-${n}`)?.scrollIntoView({ block: 'nearest' }); }
    if (e.key === 'Enter' && hits[pick]) { e.preventDefault(); onClose(); hits[pick].run(); }
  };
  return (
    <dialog ref={ref} className="palette" aria-label="Search" onClose={onClose} onClick={(e) => { if (e.target === e.currentTarget) onClose(); }}>
      <input type="text" role="combobox" aria-label="Search pages, topics, groups and actions" aria-expanded="true" aria-controls={`${id}-list`} aria-activedescendant={hits.length ? `${id}-${pick}` : undefined} placeholder="Page, topic, group or action" value={q} onChange={(e) => { setQ(e.target.value); setAt(0); }} onKeyDown={keys} autoFocus autoComplete="off" spellCheck={false} />
      <ul id={`${id}-list`} role="listbox" aria-label="Results">{hits.map((h, i) => <li key={`${h.kind}${h.name}`} id={`${id}-${i}`} role="option" aria-selected={i === pick} onPointerMove={() => setAt(i)} onClick={() => { onClose(); h.run(); }}><span>{h.kind}</span><b>{h.name}</b><small>{h.what}</small></li>)}</ul>
      {!hits.length && <p className="muted">Nothing is called “{q}”. Messages are searched on the page Messages.</p>}
    </dialog>
  );
}

function Preferences({ onClose }: { onClose: () => void }) {
  const p = usePrefs();
  const toast = useToast();
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => ref.current?.showModal(), []);
  return (
    <dialog ref={ref} aria-label="Preferences" onClose={onClose} onClick={(e) => { if (e.target === e.currentTarget) onClose(); }}>
      <div className="form">
        <h2>Preferences</h2>
        <p className="muted">Kept in this browser only.</p>
        <div className="field"><span>Colours</span><Segmented<Prefs['theme']> label="Colours" value={p.theme} options={[['dark', 'Dark'], ['light', 'Light'], ['system', 'Like the system']]} onChange={(theme) => setPrefs({ theme })} /></div>
        <div className="field"><span>Tables</span><Segmented<Prefs['density']> label="Tables" value={p.density} options={[['comfortable', 'Comfortable'], ['compact', 'Compact']]} onChange={(density) => setPrefs({ density })} /></div>
        <div className="field"><span>Refresh</span><Segmented label="Refresh" value={String(p.every)} options={[['1000', 'Every second'], ['5000', 'Every 5 s'], ['15000', 'Every 15 s']]} onChange={(v) => setPrefs({ every: Number(v) })} /></div>
        <Field label="Report a group as behind from" hint="messages waiting">{(id) => <input id={id} type="number" min={1} value={p.lagLimit} onChange={(e) => setPrefs({ lagLimit: Math.max(1, Number(e.target.value) || 1) })} />}</Field>
        <label className="check"><input type="checkbox" checked={p.motion} onChange={(e) => setPrefs({ motion: e.target.checked })} />Move the belts</label>
        <div className="buttons"><button type="button" onClick={() => { setPrefs(null); toast('Preferences are back to their defaults.'); }}>Use defaults</button><button type="button" className="primary" onClick={onClose}>Close</button></div>
      </div>
    </dialog>
  );
}
