import { useEffect, useId, useRef, type FormEvent, type ReactNode } from 'react';
import { useAction } from './state.tsx';

export type Tone = 'good' | 'warning' | 'critical' | 'idle';

const glyphs: Record<Tone, ReactNode> = {
  good: <path d="M4 8.5l2.6 2.6L12 5.5" />,
  warning: <path d="M8 4v5M8 11.8v.2" />,
  critical: <path d="M5 5l6 6M11 5l-6 6" />,
  idle: <path d="M4.5 8h7" />,
};

/** State is always an icon and a word, never colour alone. */
export function Status({ tone, children }: { tone: Tone; children: ReactNode }) {
  return (
    <span className={`status ${tone}`}>
      <svg viewBox="0 0 16 16" aria-hidden="true">{glyphs[tone]}</svg>
      {children}
    </span>
  );
}

export function Panel({ title, note, actions, children }: { title: string; note?: ReactNode; actions?: ReactNode; children: ReactNode }) {
  const id = useId();
  return (
    <section className="panel" aria-labelledby={id}>
      <header>
        <div>
          <h2 id={id}>{title}</h2>
          {note && <p className="note">{note}</p>}
        </div>
        {actions && <div className="actions">{actions}</div>}
      </header>
      {children}
    </section>
  );
}

export function Table({ label, head, children }: { label: string; head: (string | [string, 'num'])[]; children: ReactNode }) {
  return (
    <div className="scroll" role="region" aria-label={label} tabIndex={0}>
      <table>
        <thead>
          <tr>{head.map((h) => (typeof h === 'string' ? <th key={h} scope="col">{h}</th> : <th key={h[0]} scope="col" className="num">{h[0]}</th>))}</tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="empty">
      <p className="empty-title">{title}</p>
      {children}
    </div>
  );
}

export function Facts({ items }: { items: [string, ReactNode][] }) {
  return (
    <dl className="facts">
      {items.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}
    </dl>
  );
}

export function Field({ label, hint, children }: { label: string; hint?: string; children: (id: string) => ReactNode }) {
  const id = useId();
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      {children(id)}
      {hint && <p className="note">{hint}</p>}
    </div>
  );
}

export function ErrorNote({ children }: { children: ReactNode }) {
  return <p className="error" role="alert">{children}</p>;
}

/** A modal form. The browser's dialog element traps focus and closes on Escape. */
export function FormDialog({ title, submit, danger, onSubmit, onClose, children, disabled }: {
  title: string; submit: string; danger?: boolean; disabled?: boolean;
  onSubmit: (data: FormData) => Promise<void>; onClose: () => void; children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const id = useId();
  const { busy, error, run } = useAction();
  useEffect(() => ref.current?.showModal(), []);
  const send = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const data = new FormData(e.currentTarget);
    void run(async () => {
      await onSubmit(data);
      onClose();
    });
  };
  return (
    <dialog ref={ref} aria-labelledby={id} onClose={onClose}>
      <form onSubmit={send}>
        <h2 id={id}>{title}</h2>
        {children}
        {error && <ErrorNote>{error}</ErrorNote>}
        <div className="buttons">
          <button type="button" className="quiet" onClick={onClose}>Cancel</button>
          <button type="submit" className={danger ? 'danger' : 'primary'} disabled={busy || disabled}>{busy ? 'Working…' : submit}</button>
        </div>
      </form>
    </dialog>
  );
}

/** A progress meter from the start of a log to its end. */
export function Progress({ done, total, label }: { done: number; total: number; label: string }) {
  const share = total <= 0 ? 1 : Math.min(1, Math.max(0, done / total));
  return (
    <span className="progress" role="img" aria-label={label} title={label}>
      <span style={{ width: `${share * 100}%` }} />
    </span>
  );
}
