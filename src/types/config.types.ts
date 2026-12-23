import type { OnDeadLetterHook } from './consumer.types.js';

export type ExchangeType = 'direct' | 'fanout' | 'topic' | 'headers' | string;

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

  retryExchange: string;
  retryExchangeType: ExchangeType;
  retryQueue: string;
  retryBindingKey: string;
  retryMessageTtl: number;

  errorExchange: string;
  errorExchangeType: ExchangeType;
  errorQueue: string;
  errorRoutingKey: string;

  prefetchCount: number;
  immediateRetries: number;
  delayedRetries: number;

  /** Additional dynamic exchanges to assert. */
  exchanges?: ExchangeDefinition[];
  /** Additional dynamic queues and their bindings to assert. */
  queues?: QueueDefinition[];
  /** Global callback invoked whenever a message is moved to the dead-letter queue. */
  onDeadLetter?: OnDeadLetterHook;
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
