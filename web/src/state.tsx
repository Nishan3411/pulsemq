import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type AnchorHTMLAttributes, type ReactNode } from 'react';
import { ApiError, call, type Cluster, type Session } from './api.ts';
import { list } from './health.ts';
import { usePrefs } from './prefs.ts';

/** What this tab noted down once per refresh. The brokers keep no history per group. */
export interface Note { t: number; lag: Record<string, number>; committed: Record<string, number>; hw: Record<string, number> }
const keepNotes = 300;

interface Live {
  cluster: Cluster | null;
  /** Set while the last refresh failed; `cluster` then holds the last known state. */
  error: string | null;
  session: Session;
  refresh: () => Promise<void>;
  notes: Note[];
  frozen: boolean;
  setFrozen: (v: boolean) => void;
}
const LiveContext = createContext<Live | null>(null);

export function useLive(): Live {
  const live = useContext(LiveContext);
  if (!live) throw new Error('LiveProvider is missing');
  return live;
}

/** The current cluster. Pages are rendered only once it is loaded. */
export function useCluster(): Cluster {
  const { cluster } = useLive();
  if (!cluster) throw new Error('rendered before the cluster was loaded');
  return cluster;
}

export const useIsAdmin = () => ['admin', 'peer'].includes(useLive().session.role);

function note(c: Cluster): Note {
  const n: Note = { t: c.at, lag: {}, committed: {}, hw: {} };
  for (const t of list(c.topics)) {
    n.hw[t.name] = t.partitions.reduce((s, p) => s + p.hw, 0);
    for (const p of t.partitions) n.hw[`${t.name}/${p.partition}`] = p.hw;
  }
  for (const g of list(c.groups)) {
    n.lag[g.name] = g.lag;
    for (const p of list(g.partitions)) {
      n.committed[g.name] = (n.committed[g.name] ?? 0) + p.committed;
      n.lag[`${g.name}/${p.topic}`] = (n.lag[`${g.name}/${p.topic}`] ?? 0) + p.lag;
    }
  }
  return n;
}

export function LiveProvider({ session, onSignedOut, children }: { session: Session; onSignedOut: () => void; children: ReactNode }) {
  const [cluster, setCluster] = useState<Cluster | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notes, setNotes] = useState<Note[]>([]);
  const [frozen, setFrozen] = useState(false);
  const { every } = usePrefs();
  const refresh = useCallback(async () => {
    try {
      const c = await call<Cluster>('GET', '/api/cluster');
      setCluster(c);
      setNotes((all) => (all.at(-1)?.t === c.at ? all : [...all.slice(1 - keepNotes), note(c)]));
      setError(null);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) onSignedOut();
      setError((e as Error).message);
    }
  }, [onSignedOut]);
  useEffect(() => {
    if (frozen) return;
    let timer = 0;
    let stopped = false;
    const loop = async () => {
      if (!document.hidden) await refresh();
      if (!stopped) timer = window.setTimeout(loop, every);
    };
    void loop();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [refresh, frozen, every]);
  const value = useMemo(() => ({ cluster, error, session, refresh, notes, frozen, setFrozen }), [cluster, error, session, refresh, notes, frozen]);
  return <LiveContext value={value}>{children}</LiveContext>;
}

/** Change per second over the last few notes. */
export function speed(notes: Note[], kind: 'committed' | 'hw' | 'lag', key: string, seconds = 5): number {
  const last = notes.at(-1);
  if (!last) return 0;
  const first = notes.find((n) => n.t >= last.t - seconds * 1000 && n[kind][key] !== undefined);
  if (!first || first === last || last[kind][key] === undefined) return 0;
  return ((last[kind][key] - first[kind][key]!) * 1000) / (last.t - first.t);
}

/** Loads a path again and again while the page is open and live. */
export function useFetch<T>(path: string | null, every = 0) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [turn, setTurn] = useState(0);
  const { frozen } = useLive();
  const shown = useRef<string | null>(null);
  useEffect(() => {
    if (!path) return;
    let timer = 0;
    let stopped = false;
    if (shown.current !== path.split('?')[0]) setData(null);
    shown.current = path.split('?')[0]!;
    const loop = async () => {
      if (!document.hidden) {
        try {
          const d = await call<T>('GET', path);
          if (stopped) return;
          setData(d);
          setError(null);
        } catch (e) {
          if (!stopped) setError((e as Error).message);
        }
      }
      if (!stopped && every && !frozen) timer = window.setTimeout(loop, every);
    };
    void loop();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [path, every, frozen, turn]);
  return { data, error, reload: useCallback(() => setTurn((n) => n + 1), []) };
}

/** Runs an action and tracks its progress and error. */
export function useAction() {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);
  const run = async (work: () => Promise<void>) => {
    setBusy(true);
    setError(null);
    try {
      await work();
    } catch (e) {
      if (mounted.current) setError((e as Error).message);
    } finally {
      if (mounted.current) setBusy(false);
    }
  };
  return { busy, error, run };
}

const navigated = 'pulsemq:navigate';

export function navigate(to: string, replace = false) {
  const samePage = to.split('?')[0] === location.pathname;
  history[replace ? 'replaceState' : 'pushState'](null, '', to);
  window.dispatchEvent(new Event(navigated));
  if (!samePage) window.scrollTo(0, 0);
}

function useLocation<T>(read: () => T): T {
  const [value, setValue] = useState(read);
  const latest = useRef(read);
  latest.current = read;
  useEffect(() => {
    const update = () => setValue(() => latest.current());
    window.addEventListener('popstate', update);
    window.addEventListener(navigated, update);
    return () => {
      window.removeEventListener('popstate', update);
      window.removeEventListener(navigated, update);
    };
  }, []);
  return value;
}

export function usePath(): string[] {
  const path = useLocation(() => location.pathname);
  return path.split('/').filter(Boolean).map((p) => {
    try {
      return decodeURIComponent(p);
    } catch {
      return p;
    }
  });
}

/** Filters live in the address, so a view can be shared and Back works. */
export function useQuery(): [URLSearchParams, (patch: Record<string, string | null>, push?: boolean) => void] {
  const search = useLocation(() => location.search);
  const q = useMemo(() => new URLSearchParams(search), [search]);
  const set = useCallback((patch: Record<string, string | null>, push = false) => {
    const next = new URLSearchParams(location.search);
    for (const [k, v] of Object.entries(patch)) {
      if (v) next.set(k, v);
      else next.delete(k);
    }
    const s = next.toString();
    navigate(location.pathname + (s ? `?${s}` : ''), !push);
  }, []);
  return [q, set];
}

export const to = (...parts: (string | number)[]) => `/${parts.map(encodeURIComponent).join('/')}`;
export const query = (path: string, q: Record<string, string | number>) => `${path}?${new URLSearchParams(Object.entries(q).map(([k, v]) => [k, String(v)]))}`;

export function Link({ href, onClick, ...rest }: AnchorHTMLAttributes<HTMLAnchorElement> & { href: string }) {
  return (
    <a
      {...rest}
      href={href}
      onClick={(e) => {
        onClick?.(e);
        if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
        e.preventDefault();
        navigate(href);
      }}
    />
  );
}
