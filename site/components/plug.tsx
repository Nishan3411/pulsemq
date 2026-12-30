"use client";

import { useEffect, useRef, useState } from "react";
import type data from "~/data/failure.json";

type Data = typeof data;
const sec = (ms: number) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`);
const words: Record<string, { did: string; back: string; why: string }> = {
  kill: { did: "killed", back: "started again", why: "The process is gone at once (SIGKILL). The other two wait one second for a sign of life, then elect a new leader for partition 1." },
  freeze: { did: "frozen", back: "woken up", why: "The process still exists and its connections stay open, but it says nothing (SIGSTOP). When it wakes up it finds a new leader and follows." },
  stop: { did: "stopped", back: "started again", why: "It gets a normal stop signal (SIGTERM), hands its partitions over, and leaves. Upgrades work like this." },
};

/** Every acknowledged message of a recorded run, at the time its publisher got the answer. */
export function Plug({ data }: { data: Data }) {
  const [key, setKey] = useState("kill"), [play, setPlay] = useState(0), [at, setAt] = useState(data.end), box = useRef<HTMLDivElement>(null);
  const run = data.cases.find((c) => c.key === key)!, w = words[key]!, x = (ms: number) => (ms / data.end) * 100, silent = run.times[1]!;
  const hole = silent.reduce((best, t, i) => (i && t - silent[i - 1]! > best[1]! - best[0]! ? [silent[i - 1]!, t] : best), [0, 0]) as [number, number];
  useEffect(() => {
    if (!play) return;
    let f = 0; const began = performance.now(), step = () => { const t = performance.now() - began; setAt(Math.min(data.end, t)); if (t < data.end) f = requestAnimationFrame(step); else setPlay(0); };
    f = requestAnimationFrame(step); return () => cancelAnimationFrame(f);
  }, [play, data.end]);
  const pick = (k: string) => { setKey(k); setPlay(0); setAt(data.end); };
  const count = (list: number[]) => list.reduce((n, t) => n + (t <= at ? 1 : 0), 0), counts = run.times.map(count);
  return (
    <div className="plug-out" ref={box}>
      <div className="plug-bar">
        <div className="seg" role="group" aria-label="What happens to the broker">{data.cases.map((c) => <button key={c.key} type="button" aria-pressed={c.key === key} onClick={() => pick(c.key)}>{c.name}</button>)}</div>
        <button type="button" className="play" onClick={() => { if (play) { setPlay(0); setAt(data.end); } else { setAt(0); setPlay(1); } }}>{play ? "Show all" : "Play in real time"}</button>
      </div>
      <figure className="lanes" aria-label={`${run.published} acknowledged messages in 7 seconds. Partition 1 got no answer for ${sec(run.gaps[1]!)}. The other partitions never waited longer than ${sec(Math.max(run.gaps[0]!, run.gaps[2]!))}.`}>
        <div className="events" aria-hidden="true"><span style={{ left: `${x(run.failed)}%` }}>{w.did}</span><span style={{ left: `${x(run.back)}%` }}>{w.back}</span></div>
        {run.times.map((list, i) => (
          <div className="lane3" key={i}>
            <span>Partition {i}</span>
            <div><svg viewBox={`0 0 ${data.end} 10`} preserveAspectRatio="none" aria-hidden="true"><path d={list.map((t) => (t <= at ? `M${t} 0V10` : "")).join("")} /></svg>
              {i === 1 && at >= hole[1] && <b style={{ left: `${x(hole[0])}%`, width: `${x(hole[1] - hole[0])}%` }} data-tight={hole[1] - hole[0] < 500 || undefined}><span>{sec(hole[1] - hole[0])}</span></b>}
              <i style={{ left: `${x(run.failed)}%` }} /><i style={{ left: `${x(run.back)}%` }} />{at < data.end && <i className="now" style={{ left: `${x(at)}%` }} />}
            </div>
            <output aria-hidden="true">{counts[i]}</output>
          </div>
        ))}
        <div className="secs" aria-hidden="true">{[0, 1, 2, 3, 4, 5, 6, 7].map((n) => <span key={n} style={{ left: `${(n / 7) * 100}%` }}>{n}{n === 7 && " s"}</span>)}</div>
      </figure>
      <div className="plug-say"><p>{w.why}</p>
        <dl><div><dt>Partition 1 was silent for</dt><dd>{sec(run.gaps[1]!)}<small>{sec(run.range[0]!)} to {sec(run.range[1]!)} in three runs</small></dd></div><div><dt>Longest pause elsewhere</dt><dd>{sec(Math.max(run.gaps[0]!, run.gaps[2]!))}</dd></div><div><dt>Acknowledged</dt><dd>{run.published}</dd></div><div><dt>Lost</dt><dd>{run.missing}<small>{run.allMissing} of {run.allPublished.toLocaleString("en-US")} in all three runs</small></dd></div></dl>
      </div>
    </div>
  );
}
