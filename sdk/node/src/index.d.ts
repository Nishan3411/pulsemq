export declare const ErrorCode: Readonly<Record<
  | 'internal' | 'notLeader' | 'unknownTopic' | 'unknownMember' | 'unauthorized' | 'badRequest' | 'topicExists'
  | 'tooLarge' | 'timeout' | 'notReady' | 'offsetOutOfRange' | 'corrupt' | 'forbidden' | 'conflict', number>>;

export declare class PulseMQError extends Error { readonly code: number; }
export declare class ConnectionError extends Error {}
export declare class StaleDeliveryError extends Error {}
export declare class PermanentError extends Error {}

export interface NewRecord {
  value: Uint8Array | string;
  key?: Uint8Array | string | null;
  headers?: Record<string, Uint8Array | string>;
  /** Unix milliseconds; defaults to now. */
  timestamp?: number;
}
export interface Placement { partition: number; offset: number; }
export interface StoredRecord {
  topic: string;
  partition: number;
  offset: number;
  key: Buffer | null;
  value: Buffer;
  headers: Record<string, Buffer>;
  timestamp: number;
}
export interface Message extends StoredRecord {
  attempt: number;
  readonly tag: bigint;
  readonly member: string;
}
export interface ConsumerOptions {
  group: string;
  topics: string | string[];
  mode?: 'ordered' | 'shared';
  start?: 'earliest' | 'latest';
  /** -1 retries forever. */
  maxAttempts?: number;
  ackTimeoutMs?: number;
  backoffInitialMs?: number;
  backoffMaxMs?: number;
  backoffFactor?: number;
  sessionTimeoutMs?: number;
}

export declare class Client {
  constructor(options?: { brokers?: string | string[]; token?: string; clientId?: string; requestTimeoutMs?: number });
  close(): void;
  createTopic(name: string, options?: {
    partitions?: number; replicationFactor?: number; retentionMs?: number; retentionBytes?: number;
    segmentBytes?: number; existOk?: boolean;
  }): Promise<void>;
  deleteTopic(name: string): Promise<void>;
  fetch(topic: string, partition: number, offset: number, options?: { maxBytes?: number; waitMs?: number }):
    Promise<{ messages: StoredRecord[]; start: number; end: number; next: number }>;
  admin(operation: string, body?: object): Promise<any>;
  producer(options?: { acks?: 'quorum' | 'leader' }): Producer;
  consumer(options: ConsumerOptions): Promise<Consumer>;
}
export declare class Producer {
  send(topic: string, record: NewRecord, options?: { partition?: number }): Promise<Placement>;
  sendBatch(topic: string, records: NewRecord[], options?: { partition?: number }): Promise<Placement[]>;
}
export declare class Consumer {
  readonly group: string;
  readonly member: string;
  readonly assigned: { topic: string; partition: number }[];
  poll(options?: { max?: number; waitMs?: number }): Promise<Message[]>;
  ack(...messages: Message[]): Promise<void>;
  nack(message: Message, reason?: string, options?: { delayMs?: number }): Promise<void>;
  reject(message: Message, reason?: string): Promise<void>;
  extend(message: Message, ms: number): Promise<void>;
  run(handler: (message: Message) => unknown, options?: { signal?: AbortSignal }): Promise<void>;
  close(): Promise<void>;
}
