import { useEffect, useSyncExternalStore } from 'react';
import { at, type WindowView } from '../api.ts';
import { Belt } from '../belt.tsx';
import { clock, count, duration, plural } from '../format.ts';
import { list } from '../health.ts';
import { ACK_MS, ATTEMPTS, GROUP, lab, SESSION_MS, TOPIC, type Lesson } from '../lab.ts';
import { Link, query, to, useCluster, useFetch, useIsAdmin, useLive } from '../state.tsx';
import { Empty, ErrorNote, Head, Section, Segmented } from '../ui.tsx';
import { groupRows } from './overview.tsx';
import { Cells } from './queues.tsx';

const lessons: Record<Lesson, [string, string]> = {
  start: ['', ''],
  flow: ['The queue is short because the work is done faster than it arrives.', 'Pause the consumer to see what a queue is for.'],
  paused: ['Publishing goes on. Nothing is lost and the producer notices nothing; the lime part of the belt grows.', 'Let it grow, then continue the consumer.'],
  resumed: ['It starts where it stopped, oldest first, and works through what has piled up.', 'Add a second consumer to halve the time, or crash one.'],
  crashed: [`The brokers wait ${duration(SESSION_MS)} for a heartbeat. Then its partitions, and the message it was working on, go to somebody else. That message may be handled twice: this is “at least once”.`, 'Restart it, or let another consumer take over.'],
  broken: [`It fails every time. With ordered delivery the messages behind it in its partition wait, because overtaking would break the order. After ${ATTEMPTS} attempts it is set aside.`, 'Find it in the dead letters. Then try the same with shared delivery.'],
  slow: ['More arrives than the consumers can do. The queue grows until you add consumers, speed them up, or publish less.', 'Each of the 3 partitions can have its own consumer.'],
};

export function PlayPage() {
  const v = useSyncExternalStore(lab.subscribe, lab.get);
  const c = useCluster();
  const { notes, refresh } = useLive();
  const admin = useIsAdmin();
  useEffect(() => () => { void lab.stop(); }, []);
  useEffect(() => { const bye = () => void lab.stop(); addEventListener('pagehide', bye); return () => removeEventListener('pagehide', bye); }, []);
  const t = list(c.topics).find((x) => x.name === TOPIC), g = list(c.groups).find((x) => x.name === GROUP), dead = list(c.topics).find((x) => x.dlq?.group === GROUP);
  const worst = list(g?.partitions).toSorted((a, b) => b.retrying - a.retrying || b.lag - a.lag)[0];
  const { data: w } = useFetch<WindowView>(v.on && worst ? `${at('groups', GROUP, 'window')}?${new URLSearchParams({ topic: TOPIC, partition: String(worst.partition), limit: '120' })}` : null, 1000);
  if (!v.on) return (
    <>
      <Head title="Playground" />
      <Empty title="A real queue, driven from this page">
        <p>This tab becomes a producer and up to three consumers. It publishes to the topic <code>{TOPIC}</code> on this cluster and works in the group <code>{GROUP}</code>, so everything you see here is also on the other pages.</p>
        <p>You will pause a consumer, watch the queue grow, continue it, crash it, and send a message that cannot be handled.</p>
        {v.error && <ErrorNote>{v.error}</ErrorNote>}
        {admin || t ? <p className="buttons start"><button type="button" className="primary" disabled={v.busy} onClick={() => void lab.start().then(refresh)}>{v.busy ? 'One moment…' : 'Start'}</button>{t && admin && <button type="button" disabled={v.busy} onClick={() => void lab.wipe(dead?.name).then(refresh)}>Remove what is left of the last time</button>}</p> : <p>The topic does not exist yet, and creating it needs the administrator token.</p>}
      </Empty>
    </>
  );
  const [what, next] = lessons[v.lesson], lag = g?.lag ?? 0, blocked = v.lesson === 'broken' && v.mode === 'shared';
  return (
    <>
      <Head title="Playground" note={<>Publishing to <Link href={to('topics', TOPIC)}>{TOPIC}</Link>, consuming as <Link href={to('groups', GROUP)}>{GROUP}</Link>. This stops when you leave the page.</>}>
        <button type="button" onClick={() => void lab.stop().then(refresh)}>Stop</button>
        {admin && <button type="button" disabled={v.busy} onClick={() => void lab.wipe(dead?.name).then(refresh)}>Stop and remove everything</button>}
      </Head>
      {v.error && <ErrorNote>{v.error}</ErrorNote>}
      <div className="lab">
        <div className="lab-side">
          <section aria-labelledby="lab-p">
            <h2 id="lab-p">Producer</h2>
            <label>Publishes <b>{v.rate}</b> per second<input type="range" min={0} max={60} value={v.rate} onChange={(e) => lab.tune({ rate: Number(e.target.value) })} /></label>
            <button type="button" onClick={() => lab.sendBroken()}>Send a broken message</button>
          </section>
          <section aria-labelledby="lab-c">
            <h2 id="lab-c">Consumers</h2>
            <label>Each message takes <b>{duration(v.work)}</b><input type="range" min={0} max={1000} step={20} value={v.work} onChange={(e) => lab.tune({ work: Number(e.target.value) })} /></label>
            <ul className="workers">
              {v.workers.map((x) => (
                <li key={x.name} data-doing={x.doing}>
                  <b>{x.name}</b><span>{x.doing === 'working' ? `works on ${x.on}` : { joining: 'joins…', waiting: 'waits for work', paused: 'paused', crashed: 'crashed' }[x.doing]}<small>{count(x.done)} done</small></span>
                  <div>{x.doing === 'paused' ? <button type="button" className="primary" onClick={() => lab.resume(x.name)}>Continue</button> : x.doing === 'crashed' ? <button type="button" className="primary" onClick={() => lab.restart(x.name)}>Restart</button> : <button type="button" disabled={x.doing === 'joining'} onClick={() => lab.pause(x.name)}>Pause</button>}
                    {x.doing !== 'crashed' && <button type="button" disabled={x.doing === 'joining'} onClick={() => lab.crash(x.name)}>Crash</button>}</div>
                </li>
              ))}
            </ul>
            <div className="buttons start">{v.workers.length < 3 && <button type="button" onClick={() => void lab.add()}>Add a consumer</button>}{v.workers.length > 1 && <button type="button" onClick={() => void lab.leave(v.workers.at(-1)!.name)}>Send {v.workers.at(-1)!.name} home</button>}</div>
            <div className="field"><span>Delivery</span><Segmented label="Delivery" value={v.mode} options={[['ordered', 'Ordered'], ['shared', 'Shared']]} onChange={(m) => void lab.setMode(m)} /></div>
          </section>
        </div>
        <div className="lab-main">
          <div className="lesson" role="status"><p>{blocked ? `It fails every time. With shared delivery nobody waits for it: the others overtake. After ${ATTEMPTS} attempts it is set aside.` : what}</p><p>{blocked ? 'Find it in the dead letters. Then try the same with ordered delivery.' : next}</p></div>
          {t && t.partitions.map((p, i) => <Belt key={p.partition} axis={i === 2} title={<Link href={to('topics', TOPIC, p.partition)}>Partition {p.partition}</Link>} end={p.hw} rate={v.rate / 3} kept={p.records} rows={groupRows(c, notes, TOPIC, p.partition).map((r) => ({ ...r, label: 'Workers' }))} numbers={<><b>{count(p.records)}</b> <span>kept</span></>} />)}
          <Section title={worst ? `The queue in partition ${worst.partition}` : 'The queue'} note={lag ? `${plural(lag, 'message')} waiting in all partitions.` : 'Nothing is waiting.'} actions={worst && <Link href={query('/queues', { group: GROUP, topic: TOPIC, partition: worst.partition })}>Open in Queues</Link>}>
            {w && w.items.length > 0 ? <Cells items={w.items.slice(0, 120)} more={Math.max(0, (worst?.lag ?? 0) - w.items.slice(0, 120).filter((i) => i.state !== 'done').length)} /> : <p className="muted">Every message is done as soon as it arrives.</p>}
          </Section>
          {dead && dead.dlq!.pending > 0 && <p className="note"><Link href={to('dlq', dead.name)}>{plural(dead.dlq!.pending, 'dead letter')}</Link>: send it back or discard it there.</p>}
          <Section title="What happened" note={`Times are measured in this tab. A consumer has ${duration(ACK_MS)} to acknowledge.`}>
            <ol className="events">{v.log.map((e) => <li key={e.id} className={e.kind}><time>{clock(e.t)}</time>{e.text}</li>)}</ol>
          </Section>
        </div>
      </div>
    </>
  );
}
