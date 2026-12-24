import type { OnDeadLetterHook } from "./consumer.types.js";

export type ExchangeType = "direct" | "fanout" | "topic" | "headers" | string;

export interface ExchangeDefinition {
  name: string;
  type: ExchangeType;
  durable?: boolean;
}

export interface QueueBindingDefinition {
  exchange: string;
  routingKey?: string;
  arguments?: Record<string, unknown>;
}

export interface PartitionConfig {
  enabled: boolean;
  /** Number of partition queues (p0 .. p{N-1}). */
  partitionCount: number;
  /** Direct exchange used for partition routing. */
  exchange: string;
  /** Prefix for partition queues (creates `${queuePrefix}.p0`, etc.). */
  queuePrefix: string;
  /** Enable RabbitMQ x-single-active-consumer for automatic pod failover. */
  singleActiveConsumer?: boolean;
}

export interface QueueDefinition {
  name: string;
  options?: QueueAssertOptions;
  bindings?: QueueBindingDefinition[];
}

export interface RequiredRabbitMqConfig {
  /** Unique service/application identifier (used for retry isolation and DLQ metadata). */
  appName: string;
  /** RabbitMQ connection string (e.g. amqp://user:pass@host:5672). */
  connectionUrl: string;
}

export interface OptionalRabbitMqConfig {
  username?: string;
  password?: string;
  heartbeatInterval: number;
  reconnectDelayMs: number;
  maxReconnectTries: number;
  reconnectPolicy: boolean;

  primaryExchange: string;
  primaryExchangeType: ExchangeType;
  primaryQueue: string;
  primaryBindingKey: string;
  primaryRetryBindingKey?: string;

  retryExchange: string;
  retryExchangeType: ExchangeType;
  retryQueue: string;
  retryBindingKey: string;
  retryMessageTtl: number;

  errorExchange: string;
  errorExchangeType: ExchangeType;
  errorQueue: string;
  errorRoutingKey: string;
  /** Whether configureConsumer() should assert & bind errorQueue (default: true). */
  assertErrorQueue: boolean;
  /** Validation mode: 'consumer' requires queue/retry/error fields; 'producer' only requires exchange. */
  mode: 'producer' | 'consumer';

  prefetchCount: number;
  immediateRetries: number;
  delayedRetries: number;

  /** Additional dynamic exchanges to assert. */
  exchanges?: ExchangeDefinition[];
  /** Additional dynamic queues and their bindings to assert. */
  queues?: QueueDefinition[];
  /** Global callback invoked whenever a message is moved to the dead-letter queue. */
  onDeadLetter?: OnDeadLetterHook;
  /** Optional partitioned message processing config (hash-direct). */
  partition?: PartitionConfig;
}

export type RabbitMqConfig = RequiredRabbitMqConfig &
  Partial<OptionalRabbitMqConfig>;

export type ResolvedRabbitMqConfig = RequiredRabbitMqConfig &
  OptionalRabbitMqConfig;

export interface QueueAssertOptions {
  durable?: boolean;
  deadLetterExchange?: string;
  deadLetterRoutingKey?: string;
  messageTtl?: number;
  [key: string]: unknown;
}
