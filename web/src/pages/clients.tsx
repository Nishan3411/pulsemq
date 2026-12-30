import { useState } from 'react';
import { list, userTopics } from '../health.ts';
import { guarantees, snippets } from '../snippets.ts';
import { useCluster, useLive } from '../state.tsx';
import { Copy, Field, Head, Section, Segmented } from '../ui.tsx';

export function ClientsPage() {
  const c = useCluster();
  const { session } = useLive();
  const topics = userTopics(c);
  const [topic, setTopic] = useState(topics[0]?.name ?? 'payments');
  const [group, setGroup] = useState('my-service');
  const all = snippets(list(c.brokers).map((b) => b.addr), location.origin, topic, group.trim() || 'my-service');
  const [name, setName] = useState(all[0]!.name);
  const s = all.find((x) => x.name === name)!;
  return (
    <>
      <Head title="Client code" note="With the addresses of this cluster filled in." />
      <div className="filters">
        <Field label="Topic">{(id) => (topics.length ? <select id={id} value={topic} onChange={(e) => setTopic(e.target.value)}>{topics.map((t) => <option key={t.name}>{t.name}</option>)}</select> : <input id={id} value={topic} onChange={(e) => setTopic(e.target.value)} />)}</Field>
        <Field label="Consumer group">{(id) => <input id={id} value={group} onChange={(e) => setGroup(e.target.value.replace(/[^\w.-]/g, '-'))} spellCheck={false} autoComplete="off" />}</Field>
      </div>
      <Segmented label="Language" value={name} options={all.map((x): [string, string] => [x.name, x.name])} onChange={setName} />
      <p className="note">{s.note} Install from the repository: <code>{s.install}</code>. The clients are not in any package registry.{session.authRequired && ' This cluster needs a token: see the README of the client for the option.'}</p>
      <div className="halves">
        {([['Publish', s.publish], ['Consume', s.consume]] as const).map(([title, code]) => <Section key={title} title={title} actions={<Copy text={code} />}><pre tabIndex={0}>{code}</pre></Section>)}
      </div>
      <Section title="What you can rely on"><dl className="promises">{guarantees.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl></Section>
    </>
  );
}
