import { useState, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react';
import { axis, clock, count, rate } from './format.ts';
import { useWidth } from './ui.tsx';

export interface Series { name: string; tone: 'msg' | 'ink' | 'retry' | 'dead'; dash?: boolean; values: Map<number, number> }

const pad = { top: 14, right: 8, bottom: 26, left: 44 };

/** Lines per second over the last minutes, with a crosshair, keyboard reading and a table. */
export function TimeChart({ title, note, series, end, span = 300, height = 190, format = rate, unit }: {
  title: string; note?: ReactNode; series: Series[]; end: number; span?: number; height?: number; format?: (n: number) => string; unit: string;
}) {
  const [box, w0] = useWidth<HTMLDivElement>();
  const [hover, setHover] = useState<number | null>(null);
  const width = Math.max(240, w0), from = end - span + 1, w = width - pad.left - pad.right, h = height - pad.top - pad.bottom;
  const seen = series.flatMap((s) => [...s.values].filter(([t]) => t >= from && t <= end));
  const ticks = axis(Math.max(0, ...seen.map(([, v]) => v))), max = ticks[2]!;
  const x = (t: number) => pad.left + ((t - from) / (span - 1)) * w, y = (v: number) => pad.top + h - (v / max) * h;
  const line = (s: Series) => { // no data is not zero: the line breaks there
    let d = '', open = false, last = -9;
    for (const [t, v] of [...s.values].sort((a, b) => a[0] - b[0])) {
      if (t < from || t > end) continue;
      if (t - last > 6) open = false;
      d += `${open ? 'L' : 'M'}${x(t).toFixed(1)} ${y(v).toFixed(1)}`;
      open = true;
      last = t;
    }
    return d;
  };
  const near = (s: Series, t: number) => { for (let k = 0; k < 6; k++) for (const u of [t - k, t + k]) if (s.values.has(u)) return s.values.get(u)!; return null; };
  const move = (e: PointerEvent) => { const r = e.currentTarget.getBoundingClientRect(); setHover(Math.round(from + ((e.clientX - r.left - pad.left) / w) * (span - 1))); };
  const keys = (e: KeyboardEvent) => {
    const step = { ArrowLeft: -5, ArrowRight: 5 }[e.key];
    if (step) { e.preventDefault(); setHover((t) => Math.min(end, Math.max(from, (t ?? end) + step))); }
  };
  const at = hover === null ? null : Math.min(end, Math.max(from, hover));
  const minutes = Array.from({ length: Math.floor(span / 60) + 1 }, (_, i) => i).filter((m) => width > 420 || m % 2 === 0 || span <= 120);
  return (
    <figure className="chart">
      <figcaption>
        <h3>{title}</h3>{note && <p>{note}</p>}
        <ul className="legend">{series.map((s) => <li key={s.name}><svg width="18" height="8" aria-hidden="true"><path className={`line ${s.tone}`} d="M1 4h16" strokeDasharray={s.dash ? '4 3' : undefined} /></svg>{s.name}<output>{at === null ? '' : (() => { const v = near(s, at); return v === null ? 'no data' : format(v); })()}</output></li>)}{at !== null && <li className="when">{clock(at * 1000)}</li>}</ul>
      </figcaption>
      <div ref={box}>
        <svg width={width} height={height} role="group" tabIndex={0} aria-label={`${title}. Use the left and right arrow keys to read values.`} onPointerMove={move} onPointerLeave={() => setHover(null)} onKeyDown={keys} onBlur={() => setHover(null)}>
          {ticks.map((t) => <g key={t}><path className="grid" d={`M${pad.left} ${y(t)}H${width - pad.right}`} /><text x={pad.left - 8} y={y(t) + 4} textAnchor="end">{format === rate ? count(t) : format(t)}</text></g>)}
          {minutes.map((m) => <text key={m} x={x(end - m * 60)} y={height - 6} textAnchor={m === 0 ? 'end' : 'middle'}>{m === 0 ? 'now' : `−${m} min`}</text>)}
          {series.map((s) => <path key={s.name} className={`line ${s.tone}`} d={line(s)} strokeDasharray={s.dash ? '4 3' : undefined} />)}
          {at !== null && <path className="cross" d={`M${x(at)} ${pad.top}V${pad.top + h}`} />}
        </svg>
      </div>
      <details><summary>Show as a table</summary><div className="scroll" tabIndex={0} role="region" aria-label={`${title}, table`}><table><thead><tr><th scope="col">Time</th>{series.map((s) => <th key={s.name} scope="col" className="num">{s.name} ({unit})</th>)}</tr></thead><tbody>{Array.from({ length: Math.floor(span / 15) }, (_, i) => end - i * 15).map((t) => <tr key={t}><th scope="row">{clock(t * 1000)}</th>{series.map((s) => { const v = near(s, t); return <td key={s.name} className="num">{v === null ? '–' : format(v)}</td>; })}</tr>)}</tbody></table></div></details>
    </figure>
  );
}
