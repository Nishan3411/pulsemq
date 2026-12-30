"use client";

import { useEffect, useState } from "react";
import { type Flow, GROUPS } from "~/scene/flow";

/** The controls of the last chapter. They drive the same simulation that the picture shows, and work without the picture. */
export function Lab({ flow, on, alone, nudge }: { flow: Flow; on: boolean; alone: boolean; nudge(dt: number): void }) {
  const [rate, setRate] = useState(6), [paused, setPaused] = useState<boolean[]>(GROUPS.map(() => false)), [now, setNow] = useState({ waiting: GROUPS.map(() => 0), dead: 0, trouble: false, done: GROUPS.map(() => 0) }), [said, say] = useState("");
  useEffect(() => { if (on) { flow.rate = rate; flow.paused = [...paused]; } }, [flow, on, rate, paused]);
  useEffect(() => {
    if (!on) return;
    const t = setInterval(() => {
      if (alone && !document.hidden) nudge(0.25);
      setNow({ waiting: GROUPS.map((_, g) => flow.waiting(g)), dead: flow.dead.length, done: [...flow.total], trouble: flow.lanes.some((l) => l.msgs.some((m) => m.broken && !m.dead)) });
    }, 250);
    return () => clearInterval(t);
  }, [flow, on, alone, nudge]);
  return (
    <div className="lab">
      <label>{rate ? <><b>{rate}</b> messages per second</> : "Nobody publishes"}<input type="range" min={0} max={18} value={rate} onChange={(e) => setRate(Number(e.target.value))} /></label>
      <ul>
        {GROUPS.map((g, i) => (
          <li key={g} data-off={paused[i] || undefined}>
            <span>{g}</span><i aria-hidden="true"><i style={{ width: `${(Math.log10(1 + now.waiting[i]!) / 3) * 100}%` }} /></i><b>{now.waiting[i]}<span className="sr-only"> waiting</span></b>
            <button type="button" aria-label={`${paused[i] ? "Start" : "Stop"} ${g}`} onClick={() => { setPaused((p) => p.map((x, j) => (j === i ? !x : x))); say(paused[i] ? `${g} works through what has piled up.` : `${g} stops. The others go on.`); }}>{paused[i] ? "Start" : "Stop"}</button>
          </li>
        ))}
      </ul>
      <div className="lab-row">
        <button type="button" disabled={now.trouble} onClick={() => say(flow.spoil() ? "Shipping cannot handle one message. It gets three attempts." : "There is no message to break. Publish some first.")}>Break a message</button>
        <button type="button" disabled={!now.dead} onClick={() => { flow.sendBack(); say("It goes back to the topic, and only shipping gets it."); }}>Send back{now.dead > 0 && <b> {now.dead}</b>}</button>
      </div>
      <p className="lab-said" role="status">{said || "The number is how many messages wait for that group."}</p>
    </div>
  );
}
