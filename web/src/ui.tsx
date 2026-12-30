import { createContext, useCallback, useContext, useEffect, useId, useRef, useState, type FormEvent, type KeyboardEvent, type ReactNode } from 'react';
import { useAction } from './state.tsx';

export type Tone = 'good' | 'warning' | 'critical' | 'idle';

const glyphs: Record<Tone, ReactNode> = {
  good: <path d="M3.500 8.500l3 3 6-7" />,
  warning: <path d="M8 3v6.500M8 12.500v.2" />,
  critical: <path d="M4 4l8 8M12 4l-8 8" />,
  idle: <path d="M4 8h8" />,
};
const icons = {
  search: <path d="M7 12A5 5 0 1 0 7 2a5 5 0 0 0 0 10zM10.800 10.800 14 14" />, close: <path d="M4 4l8 8M12 4l-8 8" />, menu: <path d="M2.500 4.500h11M2.500 8h11M2.500 11.500h11" />,
  pause: <path d="M5.500 3.500v9M10.500 3.500v9" />, play: <path d="M5 3.500v9l7-4.500z" />, more: <path d="M3.500 8h.1M8 8h.1M12.500 8h.1" />, sliders: <path d="M2.500 5h6M11.500 5h2M2.500 11h2M7.500 11h6M10 3.500v3M6 9.500v3" />,
  side: <path d="M2.500 3h11v10h-11zM6.500 3v10" />, down: <path d="M8 3v8M4.500 8 8 11.500 11.500 8M3 13.500h10" />,
};
export const Icon = ({ name }: { name: keyof typeof icons }) => <svg className={`i i-${name}`} viewBox="0 0 16 16" aria-hidden="true">{icons[name]}</svg>;

/** State is always a shape and a word, never colour alone. */
export function Status({ tone, children }: { tone: Tone; children: ReactNode }) {
  return <span className={`status ${tone}`}><svg className="i" viewBox="0 0 16 16" aria-hidden="true">{glyphs[tone]}</svg>{children}</span>;
}

export const Head = ({ title, note, children }: { title: ReactNode; note?: ReactNode; children?: ReactNode }) => (
  <div className="head"><div><h1>{title}</h1>{note && <p>{note}</p>}</div>{children && <div className="actions">{children}</div>}</div>
);

export function Section({ title, note, actions, children }: { title: string; note?: ReactNode; actions?: ReactNode; children: ReactNode }) {
  const id = useId();
  return (
    <section className="section" aria-labelledby={id}>
      <header><div><h2 id={id}>{title}</h2>{note && <p>{note}</p>}</div>{actions && <div className="actions">{actions}</div>}</header>
      {children}
    </section>
  );
}

export interface Column<T> {
  key: string; head: string; cell: (row: T) => ReactNode; sort?: (row: T) => number | string; num?: boolean;
  /** Hidden when the table is narrow; the detail page repeats it. */
  wide?: boolean; tip?: string;
}
export function DataTable<T>({ label, columns, rows, id, start, selected, onRow, empty, page = 50 }: {
  label: string; columns: Column<T>[]; rows: T[]; id: (row: T) => string; start?: string; selected?: string; onRow?: (row: T) => void; empty?: ReactNode; page?: number;
}) {
  const [order, setOrder] = useState<[string, 1 | -1] | null>(start ? [start.replace('-', ''), start.startsWith('-') ? -1 : 1] : null);
  const [shown, setShown] = useState(page);
  const by = order && columns.find((c) => c.key === order[0])?.sort;
  const sorted = by ? [...rows].sort((a, b) => { const x = by(a), y = by(b); return (x < y ? -1 : x > y ? 1 : 0) * order[1]; }) : rows;
  if (!rows.length) return <>{empty}</>;
  return (
    <div className="scroll" role="region" aria-label={label} tabIndex={0}>
      <table>
        <caption className="sr-only">{label}</caption>
        <thead><tr>{columns.map((c) => {
          const on = order?.[0] === c.key;
          return (
            <th key={c.key} scope="col" className={[c.num && 'num', c.wide && 'wide'].filter(Boolean).join(' ') || undefined} title={c.tip} aria-sort={on ? (order[1] === 1 ? 'ascending' : 'descending') : undefined}>
              {c.sort ? <button type="button" className="sort" onClick={() => setOrder(on ? [c.key, order[1] === 1 ? -1 : 1] : [c.key, c.num ? -1 : 1])}>{c.head}<span aria-hidden="true">{on ? (order[1] === 1 ? '↑' : '↓') : ''}</span></button> : c.head}
            </th>
          );
        })}</tr></thead>
        <tbody>{sorted.slice(0, shown).map((row) => (
          <tr key={id(row)} data-on={selected === id(row) || undefined} data-row={onRow ? '' : undefined} onClick={onRow && ((e) => { if (!(e.target as Element).closest('a, button, input, label') && !getSelection()?.toString()) onRow(row); })}>
            {columns.map((c, i) => { const cls = [c.num && 'num', c.wide && 'wide'].filter(Boolean).join(' ') || undefined; return i === 0 ? <th key={c.key} scope="row" className={cls}>{c.cell(row)}</th> : <td key={c.key} className={cls}>{c.cell(row)}</td>; })}
          </tr>
        ))}</tbody>
      </table>
      {sorted.length > shown && <p className="more"><button type="button" onClick={() => setShown(shown + page)}>Show more</button> {shown} of {sorted.length}</p>}
    </div>
  );
}

export const Empty = ({ title, children }: { title: string; children?: ReactNode }) => <div className="empty"><h2>{title}</h2>{children}</div>;
export const Facts = ({ items }: { items: [string, ReactNode][] }) => <dl className="facts">{items.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>;

export function Field({ label, hint, children }: { label: string; hint?: ReactNode; children: (id: string) => ReactNode }) {
  const id = useId();
  return <div className="field"><label htmlFor={id}>{label}</label>{children(id)}{hint && <p>{hint}</p>}</div>;
}

export function Segmented<T extends string>({ label, value, options, onChange }: { label: string; value: T; options: [T, string][]; onChange: (v: T) => void }) {
  return <div className="segmented" role="group" aria-label={label}>{options.map(([v, text]) => <button key={v} type="button" aria-pressed={v === value} onClick={() => onChange(v)}>{text}</button>)}</div>;
}

export const ErrorNote = ({ children }: { children: ReactNode }) => <p className="error" role="alert"><Status tone="critical">{children}</Status></p>;

/** A modal form. The browser's dialog element traps focus and closes on Escape. */
export function FormDialog({ title, submit, danger, onSubmit, onClose, children, disabled }: {
  title: string; submit: string; danger?: boolean; disabled?: boolean; onSubmit: (data: FormData) => Promise<void>; onClose: () => void; children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const id = useId();
  const { busy, error, run } = useAction();
  useEffect(() => ref.current?.showModal(), []);
  const send = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const data = new FormData(e.currentTarget);
    void run(async () => { await onSubmit(data); onClose(); });
  };
  return (
    <dialog ref={ref} aria-labelledby={id} onClose={onClose} onClick={(e) => { if (e.target === e.currentTarget) onClose(); }}>
      <form onSubmit={send}>
        <h2 id={id}>{title}</h2>
        {children}
        {error && <ErrorNote>{error}</ErrorNote>}
        <div className="buttons">
          <button type="button" onClick={onClose}>Cancel</button>
          <button type="submit" className={danger ? 'danger' : 'primary'} disabled={busy || disabled}>{busy ? 'Working…' : submit}</button>
        </div>
      </form>
    </dialog>
  );
}

/** Row actions. Arrow keys move, Escape closes. */
export function Menu({ label, items }: { label: string; items: ([string, () => void] | false)[] }) {
  const id = useId();
  const list = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const place = () => {
    const b = button.current!.getBoundingClientRect(), m = list.current!;
    m.style.left = `${Math.max(8, Math.min(b.right - m.offsetWidth, innerWidth - m.offsetWidth - 8))}px`;
    m.style.top = `${b.bottom + m.offsetHeight + 8 > innerHeight ? b.top - m.offsetHeight - 4 : b.bottom + 4}px`;
  };
  const keys = (e: KeyboardEvent) => {
    const all = [...list.current!.querySelectorAll('button')];
    const at = all.indexOf(document.activeElement as HTMLButtonElement);
    const go = { ArrowDown: at + 1, ArrowUp: at - 1 + all.length, Home: 0, End: all.length - 1 }[e.key];
    if (go !== undefined) { e.preventDefault(); all[go % all.length]?.focus(); }
  };
  return (
    <>
      <button ref={button} type="button" className="icon" aria-label={label} popoverTarget={id}><Icon name="more" /></button>
      <div ref={list} id={id} popover="auto" className="menu" role="menu" aria-label={label} onKeyDown={keys} onToggle={(e) => { if (e.newState === 'open') { place(); list.current!.querySelector('button')?.focus(); } }}>
        {items.map((it) => it && <button key={it[0]} type="button" role="menuitem" onClick={() => { list.current!.hidePopover(); it[1](); }}>{it[0]}</button>)}
      </div>
    </>
  );
}

interface Toast { id: number; text: string; undo?: () => Promise<void> }
const ToastContext = createContext<(text: string, undo?: () => Promise<void>) => void>(() => {});
export const useToast = () => useContext(ToastContext);
export function Toasts({ children }: { children: ReactNode }) {
  const [toast, setToast] = useState<Toast | null>(null);
  const say = useCallback((text: string, undo?: () => Promise<void>) => setToast({ id: Date.now(), text, undo }), []);
  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => setToast(null), toast.undo ? 9000 : 4500);
    return () => clearTimeout(t);
  }, [toast]);
  return (
    <ToastContext value={say}>
      {children}
      <div className="toast" role="status" data-on={toast ? '' : undefined}>
        {toast && <><span>{toast.text}</span>{toast.undo && <button type="button" className="bare" onClick={() => { const u = toast.undo!; setToast(null); u().then(() => say('Undone.'), (e: Error) => say(e.message)); }}>Undo</button>}<button type="button" className="icon" aria-label="Close message" onClick={() => setToast(null)}><Icon name="close" /></button></>}
      </div>
    </ToastContext>
  );
}

export function Copy({ text, label = 'Copy' }: { text: string; label?: string }) {
  const [done, setDone] = useState(false);
  return <button type="button" className="bare small" onClick={() => { void navigator.clipboard?.writeText(text).then(() => { setDone(true); setTimeout(() => setDone(false), 1500); }); }}>{done ? 'Copied' : label}</button>;
}

export function save(name: string, type: string, text: string) {
  const url = URL.createObjectURL(new Blob([text], { type }));
  Object.assign(document.createElement('a'), { href: url, download: name }).click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export function useWidth<E extends HTMLElement>(start = 600) {
  const ref = useRef<E>(null);
  const [width, setWidth] = useState(start);
  useEffect(() => {
    if (!ref.current) return;
    const watch = new ResizeObserver(([e]) => e && setWidth(e.contentRect.width));
    watch.observe(ref.current);
    return () => watch.disconnect();
  }, []);
  return [ref, width] as const;
}
