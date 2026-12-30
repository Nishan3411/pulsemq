import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { at, call, type Message, type WindowView } from './api.ts';
import { ago, bytes, dateTime, full } from './format.ts';
import { list } from './health.ts';
import { Link, query, to, useCluster, useLive } from './state.tsx';
import { Copy, Facts, FormDialog, Field, Icon, Status, useToast, type Tone } from './ui.tsx';

export const size = (m: Message) => new Blob([m.value, m.key ?? '']).size;

/** JSON with indentation; anything else as it is. */
export function pretty(value: string): { text: string; json: boolean } {
  if (/^\s*[[{]/.test(value)) {
    try {
      return { text: JSON.stringify(JSON.parse(value), null, 2), json: true };
    } catch { /* not JSON after all */ }
  }
  return { text: value, json: false };
}

/** Names dimmed, values in ink: enough structure without a rainbow. */
export function Json({ text }: { text: string }) {
  return <pre className="json">{text.split(/("(?:[^"\\]|\\.)*")(\s*:)/g).map((s, i) => (i % 3 === 1 ? <span key={i}>{s}</span> : s))}</pre>;
}

interface Target { topic: string; message: Message }
const Open = createContext<(t: Target | null) => void>(() => {});
export const useOpenMessage = () => useContext(Open);

export function MessageDrawer({ children }: { children: ReactNode }) {
  const [target, setTarget] = useState<Target | null>(null);
  const [copy, setCopy] = useState<Target | null>(null);
  const back = useRef<HTMLElement | null>(null);
  const open = useCallback((t: Target | null) => {
    if (t) back.current ??= document.activeElement as HTMLElement;
    else {
      back.current?.focus();
      back.current = null;
    }
    setTarget(t);
  }, []);
  return (
    <Open value={open}>
      {children}
      {target && <Drawer key={`${target.topic}/${target.message.partition}/${target.message.offset}`} {...target} onClose={() => open(null)} onCopy={() => setCopy(target)} />}
      {copy && <Publish topic={copy.topic} from={copy.message} onClose={() => setCopy(null)} />}
    </Open>
  );
}

function Drawer({ topic, message: m, onClose, onCopy }: Target & { onClose: () => void; onCopy: () => void }) {
  const box = useRef<HTMLElement>(null);
  useEffect(() => {
    box.current?.focus();
    const esc = (e: KeyboardEvent) => { if (e.key === 'Escape' && !document.querySelector('dialog[open], [popover]:popover-open')) onClose(); };
    addEventListener('keydown', esc);
    return () => removeEventListener('keydown', esc);
  }, [onClose]);
  const body = pretty(m.value);
  const t = list(useCluster().topics).find((x) => x.name === topic);
  return (
    <aside className="drawer" ref={box} tabIndex={-1} aria-label={`Message ${m.offset}`}>
      <header><h2>{full(m.offset)}<small>offset in partition {m.partition} of {topic}</small></h2><button type="button" className="icon" aria-label="Close message" onClick={onClose}><Icon name="close" /></button></header>
      <Facts items={[['Key', m.key === null ? <span className="muted">none</span> : <code>{m.key}{m.keyBase64 && ' (base64)'}</code>], ['Stored', `${dateTime(m.timestamp)}, ${ago(m.timestamp)}`], ['Size', bytes(size(m))]]} />
      <section>
        <div className="bar"><h3>Value</h3>{m.valueBase64 && <span className="muted">not text, shown as base64</span>}<Copy text={m.value} /></div>
        <Json text={body.text || '(empty)'} />
      </section>
      {m.headers && <section><h3>Headers</h3><Facts items={Object.entries(m.headers).map(([k, v]) => [k, <code key={k}>{v}</code>])} /></section>}
      {!t?.dlq && <Whereabouts topic={topic} m={m} />}
      <div className="buttons start"><button type="button" onClick={onCopy}>Publish a changed copy</button><Link className="button" href={query('/messages', { topic, partition: m.partition, offset: Math.max(0, m.offset - 10) })}>Its neighbours</Link></div>
    </aside>
  );
}

/** Which groups are done with this message? Positions answer most of it, the window the rest. */
function Whereabouts({ topic, m }: { topic: string; m: Message }) {
  const groups = list(useCluster().groups).map((g) => ({ g, p: list(g.partitions).find((p) => p.topic === topic && p.partition === m.partition) })).filter((x) => x.p);
  const open = groups.filter(({ p }) => p!.committed <= m.offset).map(({ g }) => g.name).join('\n');
  const [windows, setWindows] = useState<Record<string, WindowView>>({});
  const { notes } = useLive();
  const beat = notes.length % 3;
  useEffect(() => {
    let stop = false;
    for (const name of open.split('\n').filter(Boolean)) {
      call<WindowView>('GET', `${at('groups', name, 'window')}?${new URLSearchParams({ topic, partition: String(m.partition), limit: '1000' })}`).then((w) => { if (!stop) setWindows((o) => ({ ...o, [name]: w })); }, () => {});
    }
    return () => { stop = true; };
  }, [open, topic, m, beat]);
  if (!groups.length) return <section><h3>Who has handled it</h3><p className="muted">No consumer group reads this topic.</p></section>;
  const target = m.headers?.['pulse-target-group'];
  const say = (name: string, committed: number): [Tone, string] => {
    if (target && target !== name) return ['idle', `Not meant for this group: it was sent back to ${target}`];
    if (committed > m.offset) return ['good', 'Done'];
    const it = windows[name]?.items.find((i) => i.offset === m.offset);
    if (!it) return ['idle', windows[name] ? 'Waiting further back' : 'Waiting'];
    if (it.state === 'done') return ['good', 'Done, ahead of older ones'];
    if (it.state === 'in-flight') return ['idle', `With a consumer now, attempt ${(it.failures ?? 0) + 1}`];
    if (it.state === 'retrying') return ['warning', `Failed ${it.failures} times: ${it.reason || 'no reason given'}`];
    return it.state === 'dead' ? ['critical', 'Given up'] : ['idle', 'Next in line'];
  };
  return (
    <section>
      <h3>Who has handled it</h3>
      <dl className="facts">{groups.map(({ g, p }) => { const [tone, text] = say(g.name, p!.committed); return <div key={g.name}><dt><Link href={to('groups', g.name)}>{g.name}</Link></dt><dd><Status tone={tone}>{text}</Status></dd></div>; })}</dl>
    </section>
  );
}

export function Publish({ topic, from, onClose }: { topic: string; from?: Message; onClose: () => void }) {
  const toast = useToast();
  const { refresh } = useLive();
  const open = useOpenMessage();
  const t = list(useCluster().topics).find((x) => x.name === topic);
  const [value, setValue] = useState(from ? pretty(from.value).text : '');
  const odd = useMemo(() => { if (!/^\s*[[{]/.test(value)) return false; try { JSON.parse(value); return false; } catch { return true; } }, [value]);
  return (
    <FormDialog title={`Publish to ${topic}`} submit="Publish" onClose={onClose} onSubmit={async (f) => {
      const key = String(f.get('key')), partition = String(f.get('partition'));
      const { stored } = await call<{ stored: { partition: number; offset: number }[] }>('POST', at('topics', topic, 'messages'), {
        messages: [{ key: key === '' ? null : key, value }], acks: f.get('acks'), ...(partition === '' ? {} : { partition: Number(partition) }),
      });
      const s = stored[0]!;
      toast(`Stored in partition ${s.partition} at offset ${full(s.offset)}.`);
      await refresh();
      const got = await call<{ messages: Message[] }>('GET', `${at('topics', topic, 'messages')}?${new URLSearchParams({ partition: String(s.partition), offset: String(s.offset), limit: '1' })}`).catch(() => null);
      if (got?.messages[0]) open({ topic, message: got.messages[0] });
    }}>
      <Field label="Value" hint={odd ? 'This starts like JSON but is not valid JSON. It can still be published.' : undefined}>{(id) => <textarea id={id} rows={8} required spellCheck={false} value={value} onChange={(e) => setValue(e.target.value)} />}</Field>
      <div className="pair">
        <Field label="Key" hint="Same key, same partition, same order.">{(id) => <input id={id} name="key" defaultValue={from?.key ?? ''} autoComplete="off" spellCheck={false} />}</Field>
        <Field label="Partition">{(id) => <select id={id} name="partition" defaultValue=""><option value="">Chosen by the key</option>{t?.partitions.map((p) => <option key={p.partition} value={p.partition}>{p.partition}</option>)}</select>}</Field>
      </div>
      <Field label="Report success when">{(id) => <select id={id} name="acks" defaultValue="quorum"><option value="quorum">a majority of the replicas has it</option><option value="leader">the leader has it (faster, can be lost)</option></select>}</Field>
    </FormDialog>
  );
}
