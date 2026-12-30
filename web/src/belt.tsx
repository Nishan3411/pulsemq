import { useEffect, useRef, type ReactNode } from 'react';
import { count, full, plural } from './format.ts';
import { usePrefs } from './prefs.ts';
import { useLive } from './state.tsx';
import { useWidth } from './ui.tsx';

/**
 * A log drawn as a belt. The newest message is at the left edge, and distance to the right is
 * "messages behind the newest" on a logarithmic scale. A consumer group is a mark on that scale, so
 * its lag is a length. Lime blocks still wait for somebody; grey ones are done with, but kept.
 */
export interface BeltRow {
  key: string; label: ReactNode; lag: number; numbers: ReactNode;
  /** The lag of single partitions, drawn as small ticks. */
  ticks?: number[]; stopped?: boolean; retrying?: number;
}

export const scale = (behind: number, depth: number) => Math.log10(1 + Math.max(0, behind)) / Math.log10(1 + depth);

const css = (name: string) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

/** Blocks of 1, 10, 100… messages. They sit at fixed offsets, so they move right exactly as fast as messages arrive. */
function paint(ctx: CanvasRenderingContext2D, w: number, h: number, end: number, depth: number, waiting: number, kept: number, colours: [string, string]) {
  ctx.clearRect(0, 0, w, h);
  for (let unit = 1; unit <= depth; unit *= 10) {
    const from = unit === 1 ? 0 : unit, until = Math.min(unit * 10, depth);
    for (let k = Math.floor((end - from) / unit); ; k--) { // block k holds the offsets k*unit up to (k+1)*unit
      const near = Math.max(from, end - (k + 1) * unit), far = Math.min(until, end - k * unit);
      if (near >= until || (k + 1) * unit <= 0) break;
      if (far <= near) continue;
      const a = scale(near, depth) * w, b = scale(Math.min(far, kept), depth) * w;
      if (near >= kept || b - a < 0.8) continue;
      ctx.fillStyle = near < waiting ? colours[0] : colours[1];
      const gap = Math.min(3, (b - a) * 0.3);
      ctx.beginPath();
      ctx.roundRect(a + gap / 2, 0, b - a - gap, h, Math.min(h / 2, (b - a - gap) / 2, 5));
      ctx.fill();
    }
  }
}

function Track({ end, rate, depth, waiting, kept }: { end: number; rate: number; depth: number; waiting: number; kept: number }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const [box, width] = useWidth<HTMLDivElement>();
  const { frozen } = useLive();
  const { theme, motion } = usePrefs();
  const s = useRef({ end, rate, depth, waiting, kept, shown: end });
  Object.assign(s.current, { end, rate, depth, waiting, kept });
  const still = frozen || !motion;
  useEffect(() => {
    const c = canvas.current!, ctx = c.getContext('2d')!, h = 18, dpr = Math.min(devicePixelRatio, 2);
    c.width = Math.round(width * dpr);
    c.height = h * dpr;
    const colours: [string, string] = [css('--msg'), css('--spent')];
    let raf = 0, last = performance.now(), visible = true;
    const reduced = matchMedia('(prefers-reduced-motion: reduce)');
    const draw = (now: number) => {
      const v = s.current, dt = Math.min(0.1, (now - last) / 1000);
      last = now;
      if (still || reduced.matches || Math.abs(v.end - v.shown) > Math.max(50, v.rate * 5)) v.shown = v.end;
      else v.shown = Math.max(v.shown, Math.min(v.end + v.rate, v.shown + (v.rate + (v.end - v.shown) * 0.6) * dt));
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      paint(ctx, width, h, v.shown, v.depth, v.waiting, v.kept, colours);
      if (visible && !still && !reduced.matches) raf = requestAnimationFrame(draw);
    };
    const watch = new IntersectionObserver(([e]) => {
      visible = !!e?.isIntersecting;
      cancelAnimationFrame(raf);
      if (visible) { last = performance.now(); raf = requestAnimationFrame(draw); }
    });
    watch.observe(c);
    draw(last);
    return () => { cancelAnimationFrame(raf); watch.disconnect(); };
    // Without animation the canvas is redrawn whenever the numbers change.
  }, [width, still, theme, ...(still || matchMedia('(prefers-reduced-motion: reduce)').matches ? [end, waiting, depth] : [])]);
  return <div className="track" ref={box}><canvas ref={canvas} aria-hidden="true" /></div>;
}

export function Belt({ title, end, rate, kept, rows, numbers, axis = true }: {
  title: ReactNode; end: number; rate: number; kept: number; rows: BeltRow[]; numbers?: ReactNode; axis?: boolean;
}) {
  const most = Math.max(0, ...rows.map((r) => r.lag));
  const depth = Math.max(1000, 10 ** Math.ceil(Math.log10(Math.max(1, kept, most))));
  const marks: number[] = [];
  for (let m = 10; m < depth; m *= 10) marks.push(m);
  return (
    <div className="belt">
      <div className="belt-row log">
        <div className="belt-name">{title}</div>
        <Track end={end} rate={rate} depth={depth} waiting={rows.length ? most : 0} kept={kept} />
        <div className="belt-numbers">{numbers}</div>
      </div>
      {rows.map((r) => (
        <div className="belt-row" key={r.key} data-stopped={r.stopped || undefined}>
          <div className="belt-name">{r.label}</div>
          <div className="lane" role="img" aria-label={r.lag ? `${plural(r.lag, 'message')} behind` : 'up to date'}>
            {r.lag > 0 && <span className="gap" style={{ width: `${scale(r.lag, depth) * 100}%` }} />}
            {r.ticks && r.ticks.length > 1 && r.lag > 0 && r.ticks.map((t, i) => <i key={i} style={{ left: `${scale(t, depth) * 100}%` }} title={`Partition ${i}: ${full(t)} behind`} />)}
            <b className={r.retrying ? 'retry' : undefined} style={{ left: `${scale(r.lag, depth) * 100}%` }} />
          </div>
          <div className="belt-numbers">{r.numbers}</div>
        </div>
      ))}
      {axis && <div className="belt-row axis" aria-hidden="true"><div className="belt-name">Messages behind</div><div className="lane"><span style={{ left: 0 }}>0</span>{marks.map((m) => <span key={m} style={{ left: `${scale(m, depth) * 100}%` }}>{count(m)}</span>)}</div><div className="belt-numbers" /></div>}
    </div>
  );
}
