import type { Cluster, Group, Partition, Topic } from './api.ts';
import type { Tone } from './ui.tsx';
import { count, plural } from './format.ts';

export const list = <T>(v: T[] | null | undefined): T[] => v ?? [];

/** Topics users created. Dead-letter topics have their own page. */
export const userTopics = (c: Cluster): Topic[] => list(c.topics).filter((t) => !t.dlq);
export const dlqTopics = (c: Cluster): Topic[] => list(c.topics).filter((t) => t.dlq);
export const deadCount = (c: Cluster) => dlqTopics(c).reduce((n, t) => n + Math.max(0, t.dlq!.pending), 0);
export const lagTotal = (c: Cluster) => list(c.groups).reduce((n, g) => n + g.lag, 0);

/** Mean of a history series over the last five full seconds. */
export function recent(c: Cluster, key: 'in' | 'inBytes' | 'out' | 'acked' | 'failed' | 'dead'): number {
  const end = Math.floor(c.at / 1000);
  return list(c.history).filter((s) => s.t < end && s.t >= end - 5).reduce((n, s) => n + s[key], 0) / 5;
}

export function partitionState(p: Partition): { tone: Tone; text: string } {
  if (!p.leader) return { tone: 'critical', text: 'No leader' };
  const behind = list(p.replicas).filter((r) => !r.inSync).length;
  return behind ? { tone: 'warning', text: `${plural(behind, 'replica')} behind` } : { tone: 'good', text: 'In sync' };
}

export function topicState(t: Topic): { tone: Tone; text: string } {
  if (t.offline) return { tone: 'critical', text: `${plural(t.offline, 'partition')} without a leader` };
  if (t.underReplicated) return { tone: 'warning', text: `${plural(t.underReplicated, 'partition')} under-replicated` };
  return { tone: 'good', text: 'In sync' };
}

export function groupState(g: Group, limit: number): { tone: Tone; text: string } {
  if (g.state !== 'active') return g.lag ? { tone: 'warning', text: 'Nobody connected' } : { tone: 'idle', text: 'Nobody connected' };
  if (g.retrying) return { tone: 'warning', text: `${plural(g.retrying, 'message')} failing` };
  if (g.lag > limit) return { tone: 'warning', text: 'Behind' };
  return { tone: 'good', text: g.lag ? 'Working' : 'Up to date' };
}

/** The one sentence an operator wants first. */
export function clusterState(c: Cluster): { tone: Tone; text: string; detail: string } {
  const topics = list(c.topics);
  const partitions = topics.reduce((n, t) => n + t.partitions.length, 0);
  const offline = topics.reduce((n, t) => n + t.offline, 0);
  const under = topics.reduce((n, t) => n + t.underReplicated, 0);
  const brokers = list(c.brokers);
  const down = brokers.filter((b) => !b.up);
  const who = down.length ? `${down.length === 1 ? 'Broker' : 'Brokers'} ${down.map((b) => b.id).join(' and ')} ${down.length === 1 ? 'does' : 'do'} not answer. ` : '';
  if (!c.controller) return { tone: 'critical', text: 'The cluster has no controller', detail: `${who}Topics cannot be created or deleted until a majority of brokers is back.` };
  if (offline) return { tone: 'critical', text: `${plural(offline, 'partition has', 'partitions have')} no leader`, detail: `${who}These partitions accept no messages until a majority of their replicas is back.` };
  if (under || down.length) {
    return {
      tone: 'warning',
      text: under ? `${plural(under, 'partition is', 'partitions are')} missing a replica` : `${who.trim().replace(/\.$/, '')}`,
      detail: `${under ? who : ''}Messages still flow. A replica that returns catches up on its own.`,
    };
  }
  if (!partitions) return { tone: 'good', text: 'The cluster is ready', detail: `${plural(brokers.length, 'broker')} running, no topics yet.` };
  return {
    tone: 'good', text: 'Every message has its copies',
    detail: `${plural(partitions, 'partition')} on ${plural(brokers.length, 'broker')}, all replicas in sync. Broker ${c.controller} is the controller.`,
  };
}

/** What needs a person, most urgent first. The cluster's own state has its sentence above. */
export function attention(c: Cluster, limit: number): { tone: Tone; text: string; href: string; action: string }[] {
  const out: { tone: Tone; text: string; href: string; action: string }[] = [];
  for (const t of dlqTopics(c)) {
    if (t.dlq!.pending > 0) out.push({ tone: 'critical', text: `${t.dlq!.group} gave up on ${plural(t.dlq!.pending, 'message')} of ${t.dlq!.topic}.`, href: `/dlq/${encodeURIComponent(t.name)}`, action: 'Decide' });
  }
  for (const g of list(c.groups)) {
    const href = `/groups/${encodeURIComponent(g.name)}`;
    if (g.state !== 'active' && g.lag) out.push({ tone: 'warning', text: `Nobody is consuming for ${g.name}, and ${count(g.lag)} messages wait.`, href, action: 'Look' });
    else if (g.retrying) out.push({ tone: 'warning', text: `${plural(g.retrying, 'message')} of ${g.name} failed and will be tried again.`, href: `/queues?group=${encodeURIComponent(g.name)}`, action: 'See which' });
    else if (g.lag > limit) out.push({ tone: 'warning', text: `${g.name} is ${count(g.lag)} messages behind.`, href: '/lag', action: 'See the trend' });
  }
  return out;
}
