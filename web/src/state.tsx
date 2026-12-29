import { createContext, useCallback, useContext, useEffect, useRef, useState, type AnchorHTMLAttributes, type ReactNode } from 'react';
import { ApiError, call, type Cluster, type Session } from './api.ts';

interface Live {
  cluster: Cluster | null;
  /** Set while the last refresh failed; `cluster` then holds the last known state. */
  error: string | null;
  session: Session;
  refresh: () => Promise<void>;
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

export function LiveProvider({ session, onSignedOut, children }: { session: Session; onSignedOut: () => void; children: ReactNode }) {
  const [cluster, setCluster] = useState<Cluster | null>(null);
  const [error, setError] = useState<string | null>(null);
  const refresh = useCallback(async () => {
    try {
      setCluster(await call<Cluster>('GET', '/api/cluster'));
      setError(null);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) onSignedOut();
      setError((e as Error).message);
    }
  }, [onSignedOut]);
  useEffect(() => {
    let timer = 0;
    let stopped = false;
    const loop = async () => {
      if (!document.hidden) await refresh();
      if (!stopped) timer = window.setTimeout(loop, 1000);
    };
    void loop();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [refresh]);
  return <LiveContext value={{ cluster, error, session, refresh }}>{children}</LiveContext>;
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

export function navigate(to: string) {
  history.pushState(null, '', to);
  window.dispatchEvent(new Event(navigated));
  window.scrollTo(0, 0);
}

export function usePath(): string[] {
  const [path, setPath] = useState(location.pathname);
  useEffect(() => {
    const update = () => setPath(location.pathname);
    window.addEventListener('popstate', update);
    window.addEventListener(navigated, update);
    return () => {
      window.removeEventListener('popstate', update);
      window.removeEventListener(navigated, update);
    };
  }, []);
  return path.split('/').filter(Boolean).map((p) => {
    try {
      return decodeURIComponent(p);
    } catch {
      return p;
    }
  });
}

export const to = (...parts: string[]) => `/${parts.map(encodeURIComponent).join('/')}`;

export function Link({ href, ...rest }: AnchorHTMLAttributes<HTMLAnchorElement> & { href: string }) {
  return (
    <a
      {...rest}
      href={href}
      onClick={(e) => {
        if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
        e.preventDefault();
        navigate(href);
      }}
    />
  );
}
