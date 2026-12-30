"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { Flow } from "~/scene/flow";
import type { Scene } from "~/scene/scene";
import { Lab } from "./lab";
import { BASE } from "./repo";

const LAST = 9, LABELS = 6;
const stages: [string, React.ReactNode][] = [
  ["A message arrives.", <>Follow customer-9, the one with the white ring. A publisher can send to any broker. If another one is responsible, the message is passed on.</>],
  ["The key picks the partition.", <>The same key always takes the same way. So everything about customer-9 stays in one partition, in the order it was sent.</>],
  ["It is written down.", <>A partition is a file that only grows at its end. Each message gets a number, its offset, and stays for as long as you decide, read or not.</>],
  ["Two of three brokers have it.", <>Every partition has a leader, and the other brokers copy from it. The message lights up, and the publisher gets its answer, once a majority has stored it.</>],
  ["Four groups read, each at its own place.", <>Every group gets every message. Lime means that somebody still has to handle it. Behind the last group it turns grey: done, but kept.</>],
  ["One stops. The others do not notice.", <>The notification service is down. Its readers drift back with the belt, and the lime part grows. When it returns, it goes on where it stopped.</>],
  ["One message fails.", <>Shipping cannot handle it. It tries again, and waits longer each time. Order counts here, so the messages behind it in this partition wait too.</>],
  ["Then it is set aside.", <>After the last attempt it goes to the dead letters with its reason, and the queue moves on. Fix the cause, send it back, and only shipping gets it again.</>],
];

export function Story() {
  const root = useRef<HTMLDivElement>(null), canvas = useRef<HTMLCanvasElement>(null), names = useRef<HTMLDivElement>(null), scene = useRef<Scene>(undefined);
  const [flow] = useState(() => new Flow()), [mode, setMode] = useState<"wait" | "live" | "none">("wait"), [here, setHere] = useState(0), [calm, setCalm] = useState(false);

  useEffect(() => {
    const box = root.current!, cv = canvas.current!, still = matchMedia("(prefers-reduced-motion: reduce)").matches;
    let gone = false, visible = true; setCalm(still);
    const progress = () => { const r = box.getBoundingClientRect(); return Math.max(0, Math.min(1, -r.top / Math.max(1, r.height - innerHeight))) * LAST; };
    const update = () => { const p = progress(); setHere(Math.round(p)); scene.current?.set(p); };
    const run = () => scene.current?.run(visible && !document.hidden);
    const start = async () => {
      try {
        if (!document.createElement("canvas").getContext("webgl2")) throw new Error("no WebGL");
        const { createScene } = await import("~/scene/scene");
        if (gone) return;
        const made = await createScene(cv, flow, { still, small: innerWidth < 760, onReady: () => setMode("live"), onFrame: (list) => list.forEach((m, i) => {
          const e = names.current?.children[i] as HTMLElement | undefined; if (!e) return;
          e.style.opacity = String(m.show); e.style.visibility = m.show > 0.02 ? "visible" : "hidden";
          if (m.show) { if (e.firstChild!.textContent !== m.text) e.firstChild!.textContent = m.text; e.style.transform = `translate(${m.x.toFixed(1)}px, ${m.y.toFixed(1)}px)`; }
        }) });
        if (gone) { made.dispose(); return; }
        scene.current = made; made.resize(); made.set(progress(), true); run();
      } catch { if (!gone) setMode("none"); }
    };
    const idle = "requestIdleCallback" in window ? requestIdleCallback(() => void start(), { timeout: 1200 }) : setTimeout(() => void start(), 200);
    const seen = new IntersectionObserver(([e]) => { visible = !!e?.isIntersecting; run(); }, { rootMargin: "80px" }); seen.observe(box);
    const size = new ResizeObserver(() => { scene.current?.resize(); update(); }); size.observe(cv);
    const move = (e: PointerEvent) => { if (e.pointerType === "mouse") scene.current?.pointer((e.clientX / innerWidth) * 2 - 1, 1 - (e.clientY / innerHeight) * 2); };
    const lost = (e: Event) => { e.preventDefault(); setMode("none"); scene.current?.run(false); };
    addEventListener("scroll", update, { passive: true }); addEventListener("pointermove", move, { passive: true }); document.addEventListener("visibilitychange", run); cv.addEventListener("webglcontextlost", lost);
    update();
    return () => {
      gone = true; if ("cancelIdleCallback" in window) cancelIdleCallback(idle as number); else clearTimeout(idle);
      seen.disconnect(); size.disconnect(); removeEventListener("scroll", update); removeEventListener("pointermove", move); document.removeEventListener("visibilitychange", run); cv.removeEventListener("webglcontextlost", lost);
      scene.current?.dispose(); scene.current = undefined;
    };
  }, [flow]);
  const nudge = useCallback((dt: number) => { if (scene.current) scene.current.nudge(dt); else flow.run(dt); }, [flow]);

  return (
    <div className="story" ref={root} data-story data-mode={mode} data-here={here}>
      <div className="stage">
        {mode === "none" && <img className="poster" src={`${BASE}/poster.webp`} alt="Lime capsules move through a black machine onto three long belts." />}
        <canvas ref={canvas} aria-hidden="true" />
        <i className="veil" />
        <div className="names-3d" ref={names} aria-hidden="true">{Array.from({ length: LABELS }, (_, i) => <span key={i}><b>&nbsp;</b></span>)}</div>
      </div>
      <section className="chapter hero">
        <h1>Keep every message moving.</h1>
        <div>
          <p>PulseMQ is a message queue written from scratch in Go. It keeps messages in an ordered, replicated log, and looks after each delivery until it is done.</p>
          <p className="after"><a className="button primary" href="#try">Try it</a><Link href="/docs/">Run it yourself</Link></p>
        </div>
      </section>
      {stages.map(([title, text]) => <section className="chapter" key={title}><div><h2>{title}</h2><p>{text}</p></div></section>)}
      <section className="chapter try" id="try"><div><h2>Your turn.</h2><p>This is a simulation in your browser. The dashboard has the same controls for a real cluster.</p><Lab flow={flow} on={here === LAST} alone={mode !== "live" || calm} nudge={nudge} /></div></section>
    </div>
  );
}
