import type * as amqplib from 'amqplib';
import type { InboundMessage, PoisonMessage } from './message.types.js';

export interface MessageActions {
  /** Acknowledge the message immediately and stop further processing. */
  ack(): void;
  /** Send the message to the retry queue immediately. */
  requeue(reason?: string): void;
  /** Move the message to the dead-letter queue immediately. */
  moveToDeadLetter(reason?: string): void | Promise<void>;
}

export type OnDeadLetterHook<TContext = unknown> = (
  poisonMessage: PoisonMessage,
  raw: amqplib.ConsumeMessage,
  context?: TContext,
) => void | Promise<void>;

export type SkipPredicate<TContext = unknown> = (
  message: InboundMessage,
  context?: TContext,
) => boolean | Promise<boolean>;

export type OrderingKeyResolver<TContext = unknown> = (
  message: InboundMessage,
  context?: TContext,
) => string | undefined | Promise<string | undefined>;

export interface OrderingOptions<TContext = unknown> {
  mode: 'none' | 'keyed' | 'strict';
  getOrderingKey?: OrderingKeyResolver<TContext>;
}

export interface MessageHandler<
  TPayload extends Record<string, unknown> = Record<string, unknown>,
  TContext = unknown,
> {
  getHandlerName(): string;
  handleEvent(event: {
    messageId: string;
    body: TPayload;
    context?: TContext;
    actions?: MessageActions;
  }): Promise<void>;
}

export type HandlerRegistry<TContext = unknown> = Record<
  string,
  Array<MessageHandler<Record<string, unknown>, TContext> | Promise<MessageHandler<Record<string, unknown>, TContext>>>
>;

export interface ConsumerOptions<TContext = unknown> {
  /** Override the queue name to consume from (defaults to config.primaryQueue). */
  queue?: string;
  /** Override prefetchCount for this consumer instance. */
  prefetchCount?: number;
  /** Override retry exchange for this consumer. */
  retryExchange?: string;
  /** Override retry routing/binding key for this consumer. */
  retryBindingKey?: string;
  /** Override error (DLQ) exchange for this consumer. */
  errorExchange?: string;
  /** Override error (DLQ) routing key for this consumer. */
  errorRoutingKey?: string;
  /** Override immediate in-memory retries for this consumer. */
  immediateRetries?: number;
  /** Override delayed RabbitMQ retries for this consumer. */
  delayedRetries?: number;
  /** Optional multi-tenant or custom context passed to adapters, handlers, and predicates. */
  context?: TContext;
  /** Per-consumer ordering strategy. */
  ordering?: OrderingOptions<TContext>;
  /** Custom skip predicate(s). If any returns true, message is acked and skipped. */
  shouldSkipMessage?: SkipPredicate<TContext> | Array<SkipPredicate<TContext>>;
  /** Callback invoked whenever a message is moved to the dead-letter queue. */
  onDeadLetter?: OnDeadLetterHook<TContext>;
}
