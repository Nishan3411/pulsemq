import type { Cluster, Partition, Topic } from './api.ts';
import type { Tone } from './ui.tsx';
import { plural } from './format.ts';

export const list = <T>(v: T[] | null | undefined): T[] => v ?? [];

/** Topics users created. Dead-letter topics have their own page. */
export const userTopics = (c: Cluster): Topic[] => list(c.topics).filter((t) => !t.dlq);
export const dlqTopics = (c: Cluster): Topic[] => list(c.topics).filter((t) => t.dlq);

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
    tone: 'good', text: 'Everything is replicated and in sync',
    detail: `${plural(partitions, 'partition')} on ${plural(brokers.length, 'broker')}. Broker ${c.controller} is the controller.`,
  };
}
