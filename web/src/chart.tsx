import { useEffect, useRef, useState, type KeyboardEvent, type PointerEvent } from 'react';
import type { Sample } from './api.ts';
import { axis, clock, count, full } from './format.ts';

export interface Series { key: 'in' | 'acked' | 'failed'; name: string; slot: 1 | 2 | 3 }

const height = 200;
const pad = { top: 12, right: 12, bottom: 26, left: 48 };

/** Per-second lines over the last five minutes, with a crosshair readout and a table view. */
export function RateChart({ title, unit, series, samples, now }: { title: string; unit: string; series: Series[]; samples: Sample[]; now: number }) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(600);
  const [hover, setHover] = useState<number | null>(null);
  const [table, setTable] = useState(false);
  useEffect(() => {
    if (!box.current) return;
    const watch = new ResizeObserver(([e]) => e && setWidth(Math.max(240, e.contentRect.width)));
    watch.observe(box.current);
    return () => watch.disconnect();
  }, [table]);

  const span = 300;
  const last = Math.floor(now / 1000) - 1; // the current second is incomplete
  const bySecond = new Map(samples.map((s) => [s.t, s]));
  const from = last - span + 1;
  const value = (t: number, key: Series['key']) => bySecond.get(t)?.[key] ?? 0;
  // Nothing is drawn for the time before the first sample: no data is not zero.
  const first = Math.max(from, Math.min(last, samples[0]?.t ?? last));
  const seconds = Array.from({ length: last - first + 1 }, (_, i) => first + i);
  const ticks = axis(Math.max(0, ...seconds.flatMap((t) => series.map((s) => value(t, s.key)))));
  const max = ticks[2]!;
  const w = width - pad.left - pad.right;
  const h = height - pad.top - pad.bottom;
  const x = (t: number) => pad.left + ((t - from) / (span - 1)) * w;
  const y = (v: number) => pad.top + h - (v / max) * h;
  const t = hover === null ? null : last - Math.min(hover, last - first); // counted from the right, so the readout stays under the pointer

  const clamp = (ago: number) => Math.min(last - first, Math.max(0, ago));
  const move = (e: PointerEvent<SVGSVGElement>) => {
    const px = e.clientX - e.currentTarget.getBoundingClientRect().left;
    setHover(clamp(span - 1 - Math.round(((px - pad.left) / w) * (span - 1))));
  };
  const keys = (e: KeyboardEvent) => {
    const step = { ArrowLeft: 5, ArrowRight: -5 }[e.key];
    if (step === undefined) return;
    e.preventDefault();
    setHover((c) => clamp((c ?? 0) + step));
  };

  return (
    <figure className="chart">
      <figcaption>
        <h2>{title}</h2>
        {series.length > 1 && (
          <ul className="legend">
            {series.map((s) => <li key={s.key}><i className={`key s${s.slot}`} />{s.name}</li>)}
          </ul>
        )}
        <button type="button" className="quiet small" aria-pressed={table} onClick={() => setTable(!table)}>{table ? 'Show chart' : 'Show table'}</button>
      </figcaption>
      {table ? (
        <div className="scroll chart-table" role="region" aria-label={title} tabIndex={0}>
          <table>
            <thead><tr><th scope="col">Time (10 s average)</th>{series.map((s) => <th key={s.key} scope="col" className="num">{s.name}, {unit}</th>)}</tr></thead>
            <tbody>
              {Array.from({ length: span / 10 }, (_, i) => last - i * 10).filter((end) => end - 9 >= first).map((end) => (
                <tr key={end}>
                  <td>{clock(end * 1000)}</td>
                  {series.map((s) => <td key={s.key} className="num">{full(Math.round(Array.from({ length: 10 }, (_, k) => value(end - k, s.key)).reduce((a, b) => a + b) / 10))}</td>)}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div ref={box} className="plot">
          <svg width={width} height={height} role="img" tabIndex={0}
            aria-label={`${title}. Latest: ${series.map((s) => `${s.name} ${full(value(last, s.key))} ${unit}`).join(', ')}. Use the arrow keys to read earlier values.`}
            onPointerMove={move} onPointerLeave={() => setHover(null)} onKeyDown={keys} onBlur={() => setHover(null)}>
            {ticks.map((v) => (
              <g key={v}>
                <line x1={pad.left} x2={width - pad.right} y1={y(v)} y2={y(v)} className={v === 0 ? 'base' : 'grid'} />
                <text x={pad.left - 8} y={y(v)} dy="0.32em" textAnchor="end">{count(v)}</text>
              </g>
            ))}
            {(width < 420 ? [300, 180, 60, 0] : [300, 240, 180, 120, 60, 0]).map((ago) => (
              <text key={ago} x={x(last - Math.min(ago, span - 1))} y={height - 6} textAnchor={ago === 300 ? 'start' : ago === 0 ? 'end' : 'middle'}>
                {ago === 0 ? 'now' : `${ago / 60} min ago`.replace(width < 520 ? ' ago' : '\0', '')}
              </text>
            ))}
            {series.map((s) => (
              <g key={s.key} className={`line s${s.slot}`}>
                {series.length === 1 && <path className="area" d={`M${x(first)},${y(0)}${seconds.map((k) => `L${x(k).toFixed(1)},${y(value(k, s.key)).toFixed(1)}`).join('')}L${x(last)},${y(0)}Z`} />}
                <polyline points={seconds.map((k) => `${x(k).toFixed(1)},${y(value(k, s.key)).toFixed(1)}`).join(' ')} />
              </g>
            ))}
            {t !== null && (
              <g>
                <line x1={x(t)} x2={x(t)} y1={pad.top} y2={pad.top + h} className="cross" />
                {series.map((s) => <circle key={s.key} cx={x(t)} cy={y(value(t, s.key))} r="4.5" className={`dot s${s.slot}`} />)}
              </g>
            )}
          </svg>
          {t !== null && (
            <div className="tip" role="status" style={x(t) > width / 2 ? { right: width - x(t) + 10 } : { left: x(t) + 10 }}>
              <span className="tip-time">{clock(t * 1000)}</span>
              {series.map((s) => <span key={s.key}><i className={`key s${s.slot}`} /><b>{full(value(t, s.key))}</b> {s.name.toLowerCase()}</span>)}
            </div>
          )}
        </div>
      )}
    </figure>
  );
}
