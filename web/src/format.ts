const integer = new Intl.NumberFormat('en-US');

/** 9,999 in full, larger numbers as 12.9K or 4.2M. */
export function count(n: number): string {
  if (Math.abs(n) < 10_000) return integer.format(Math.round(n));
  for (const [size, unit] of [[1e9, 'B'], [1e6, 'M'], [1e3, 'K']] as const) {
    if (Math.abs(n) >= size * 0.99995) return trim(n / size) + unit;
  }
  return integer.format(n);
}

const trim = (n: number) => (Math.abs(n) >= 100 ? n.toFixed(0) : n.toFixed(1).replace(/\.0$/, ''));

/** Rates below 10 keep one decimal, because 0.4/s is not nothing. */
export function rate(n: number): string {
  return n > 0 && n < 10 ? trim(Math.max(n, 0.1)) : count(n);
}

export const full = (n: number) => integer.format(n);

export function bytes(n: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  while (n >= 999.5 && i < units.length - 1) {
    n /= 1000;
    i++;
  }
  return `${i === 0 ? n : trim(n)} ${units[i]}`;
}

export function duration(ms: number): string {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  const s = ms / 1000;
  if (s < 60) return `${trim(s)} s`;
  const parts: [number, string][] = [[86400, 'd'], [3600, 'h'], [60, 'min'], [1, 's']];
  let rest = Math.round(s);
  const out: string[] = [];
  for (const [size, unit] of parts) {
    const n = Math.floor(rest / size);
    if (n > 0) out.push(`${n} ${unit}`);
    else if (out.length > 0) break;
    rest -= n * size;
    if (out.length === 2) break;
  }
  return out.join(' ');
}

export function retention(ms: number, size: number): string {
  const limits = [ms > 0 ? duration(ms) : '', size > 0 ? `${bytes(size)} per partition` : ''].filter(Boolean);
  return limits.length ? limits.join(', or ') : 'unlimited';
}

export const clock = (ms: number) => new Date(ms).toLocaleTimeString('en-GB');
export const dateTime = (ms: number) =>
  `${new Date(ms).toLocaleDateString('en-GB', { day: 'numeric', month: 'short' })} ${clock(ms)}`;

/** A clean axis maximum with its ticks: 0, 1/2, 1. */
export function axis(max: number): number[] {
  if (max <= 2) return [0, 1, 2];
  const magnitude = 10 ** Math.floor(Math.log10(max));
  const top = [1, 2, 4, 5, 6, 8, 10].map((k) => k * magnitude).find((v) => v >= max && (v / 2) % 1 === 0) ?? 10 * magnitude;
  return [0, top / 2, top];
}

export const plural = (n: number, one: string, many = `${one}s`) => `${full(n)} ${n === 1 ? one : many}`;

/** "4 s ago", for times that are read at a glance. */
export function ago(ms: number, now = Date.now()): string {
  const d = Math.max(0, now - ms);
  return d < 1500 ? 'just now' : `${duration(Math.floor(d / 1000) * 1000)} ago`;
}

/** Long random IDs, shortened in the middle: payment-e168…2dc1. */
export const short = (id: string, keep = 22) => (id.length <= keep ? id : `${id.slice(0, keep - 5)}…${id.slice(-4)}`);
