// Types mirror ClusterView in internal/broker/view.go.
export interface Rate { messages: number; bytes: number }
export interface Broker {
  id: number; addr: string; http?: string; up: boolean; startedAt?: number; fsync?: string;
  connections: number; leaders: number; replicas: number; truncations: number; bytes: number;
}
export interface Replica { broker: number; role: string; end: number; lag: number; inSync: boolean; error?: string }
export interface Partition {
  partition: number; leader: number; epoch: number; start: number; hw: number; end: number;
  bytes: number; segments: number; records: number; replicas: Replica[] | null;
}
export interface Topic {
  name: string; id: number; createdAt: number; retentionMs: number; retentionBytes: number; segmentBytes: number;
  partitions: Partition[]; records: number; bytes: number; inRate: Rate; underReplicated: number; offline: number;
  dlq?: { topic: string; group: string; pending: number };
}
export interface Member { id: string; topics: string[]; joinedAt: number; partitions: number }
export interface GroupPartition {
  topic: string; partition: number; committed: number; hw: number; lag: number; inFlight: number; retrying: number; owner?: string;
}
export interface Group {
  name: string; state: string; generation: number; lag: number; inFlight: number; retrying: number;
  config: {
    mode: 'ordered' | 'shared'; start: string; maxAttempts: number; ackTimeoutMs: number;
    backoffInitialMs: number; backoffMaxMs: number; backoffFactor: number;
  };
  members: Member[] | null; partitions: GroupPartition[] | null;
}
export interface Sample { t: number; in: number; inBytes: number; out: number; acked: number; failed: number; dead: number }
export interface Cluster {
  at: number; broker: number; controller: number;
  brokers: Broker[] | null; topics: Topic[] | null; groups: Group[] | null; history: Sample[] | null;
}
export interface Message {
  partition: number; offset: number; timestamp: number; key: string | null; value: string;
  headers?: Record<string, string>; keyBase64?: boolean; valueBase64?: boolean;
}
export interface DeadLetter {
  offset: number; sourcePartition: number; sourceOffset: number; attempts: number; reason: string;
  failedAt: number; redriven: number; message: Message;
}
/** GET /api/brokers, see internal/broker/detail.go. */
export interface BrokerConfig {
  listen: string; advertise: string; http: string; dataDir: string; fsync: string; fsyncEveryMs: number; electionTimeoutMs: number;
  defaultPartitions: number; defaultReplicationFactor: number; retentionMs: number; retentionBytes: number; segmentBytes: number; retentionEveryMs: number;
  maxMessageBytes: number; maxRequestBytes: number; maxConnections: number; snapshotEvery: number; auth: boolean; clusterAuth: boolean;
}
export interface RequestStat { api: string; count: number; errors: number; sumMs: number; counts: number[] }
export interface GroupCounters { name: string; delivered: number; acked: number; nacked: number; timeouts: number; stale: number; deadLettered: number; expired: number; sessionsLost: number }
export interface Producer {
  id: string; via: 'tcp' | 'http'; addr: string; topics: Record<string, number>; messages: number; requests: number; failed: number; quorum: number;
  first: number; last: number; error?: string;
}
export interface BrokerDetail {
  id: number; up: boolean; go?: string; config?: BrokerConfig; counters?: Record<string, number>; bounds?: number[];
  requests?: RequestStat[]; groups?: GroupCounters[]; producers?: Producer[];
}
export interface Segment { base: number; next: number; bytes: number; lastTimestamp?: number; indexEntries: number; active: boolean }
export interface ReplicaDetail {
  broker: number; role: string; epoch: number; start: number; hw: number; end: number; error?: string;
  segments: Segment[] | null; epochs: { epoch: number; start: number }[] | null;
}
export type ItemState = 'ready' | 'in-flight' | 'retrying' | 'dead' | 'done';
export interface WindowItem { offset: number; state: ItemState; failures?: number; member?: string; until?: number; reason?: string; key: string | null; keyBase64?: boolean; size?: number }
export interface WindowView {
  active: boolean; owner?: string; committed: number; next: number; total: number; items: WindowItem[];
  config: Group['config']; counts: Partial<Record<ItemState, number>>; now: number;
}
export interface Session { authRequired: boolean; role: 'none' | 'client' | 'admin' | 'peer'; broker: number }

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

const tokenKey = 'pulsemq-token';
export const token = {
  get: () => sessionStorage.getItem(tokenKey) ?? '',
  set: (t: string) => (t ? sessionStorage.setItem(tokenKey, t) : sessionStorage.removeItem(tokenKey)),
};

export async function call<T>(method: 'GET' | 'POST' | 'DELETE', path: string, body?: unknown): Promise<T> {
  const headers: Record<string, string> = {};
  if (token.get()) headers.Authorization = `Bearer ${token.get()}`;
  if (method === 'POST') headers['Content-Type'] = 'application/json';
  let res: Response;
  try {
    res = await fetch(path, { method, headers, body: method === 'POST' ? JSON.stringify(body ?? {}) : undefined, signal: AbortSignal.timeout(50_000) });
  } catch {
    throw new ApiError(0, 'The broker does not answer.');
  }
  const data = await res.json().catch(() => ({ error: `The broker answered with status ${res.status}.` }));
  if (!res.ok) throw new ApiError(res.status, sentence(String(data.error ?? res.statusText)));
  return data as T;
}

function sentence(s: string): string {
  const t = s.charAt(0).toUpperCase() + s.slice(1);
  return /[.!?]$/.test(t) ? t : `${t}.`;
}

export const at = (...parts: (string | number)[]) => `/api/${parts.map((p) => encodeURIComponent(p)).join('/')}`;
