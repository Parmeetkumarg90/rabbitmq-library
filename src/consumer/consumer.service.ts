import type * as amqplib from 'amqplib';
import type { ConnectionManager } from '../config/rabbitmq-connection.service.js';
import type { DeadLetterManager } from '../dlq/dead-letter.service.js';
import type { TopologyConfigurer } from '../config/rabbitmq-configurer.service.js';
import type { LoggerAdapter } from '../types/adapter.types.js';
import type {
  ConsumerOptions,
  SkipPredicate,
} from '../types/consumer.types.js';
import type { InboundMessage } from '../types/message.types.js';
import { parseMessagePayload } from '../utils/json-payload-parser.js';
import type { MessageDispatcher } from './message-dispatcher.service.js';
import { OrderedQueueRunner } from './ordered-queue-runner.service.js';

/**
 * Consumes messages from the primary queue with per-consumer prefetch,
 * configurable skip predicates, keyed/strict ordering, two-tier retries, and DLQ routing.
 */
export class MessageConsumer<TContext = unknown> {
  private readonly orderedRunner = new OrderedQueueRunner();
  private readonly skipPredicates: Array<SkipPredicate<TContext>>;
  private readonly prefetchCount: number;
  private channel: amqplib.Channel | null = null;

  constructor(
    private readonly connectionManager: ConnectionManager,
    private readonly topologyConfigurer: TopologyConfigurer,
    private readonly dispatcher: MessageDispatcher<TContext>,
    private readonly deadLetterManager: DeadLetterManager,
    private readonly options: ConsumerOptions<TContext> = {},
    private readonly logger?: LoggerAdapter,
  ) {
    const config = this.connectionManager.getConfig();
    this.prefetchCount =
      options.ordering?.mode === 'strict'
        ? 1
        : (options.prefetchCount ?? config.prefetchCount);

    this.skipPredicates = Array.isArray(options.shouldSkipMessage)
      ? options.shouldSkipMessage
      : options.shouldSkipMessage
        ? [options.shouldSkipMessage]
        : [];

    this.connectionManager.events.on('connected', () => void this.onConnected());
  }

  async start(): Promise<void> {
    await this.connectionManager.connect();
  }

  private async onConnected(): Promise<void> {
    this.channel = this.connectionManager.getChannel();
    if (!this.channel) return;

    const config = this.connectionManager.getConfig();
    const queueName = this.options.queue ?? config.primaryQueue;
    await this.channel.prefetch(this.prefetchCount);
    await this.topologyConfigurer.configureConsumer();

    await this.channel.consume(
      queueName,
      (raw) => void this.handleDelivery(raw),
    );

    this.logger?.log(
      `Consuming from ${queueName} (prefetch=${this.prefetchCount}, ordering=${this.options.ordering?.mode ?? 'none'})`,
      MessageConsumer.name,
    );
  }

  private async handleDelivery(
    raw: amqplib.ConsumeMessage | null,
  ): Promise<void> {
    if (!raw) return;

    const headers = (raw.properties.headers ??= {});
    const messageId = String(raw.properties.messageId || '');
    const type = String(raw.properties.type || headers['type'] || '');

    const inbound: InboundMessage = {
      messageId,
      type,
      payload: parseMessagePayload(raw.content),
      headers,
      properties: raw.properties,
      fields: raw.fields,
      raw,
    };

    for (const predicate of this.skipPredicates) {
      if (await predicate(inbound, this.options.context)) {
        this.channel?.ack(raw);
        return;
      }
    }

    const orderingKey =
      this.options.ordering?.mode === 'keyed' &&
      this.options.ordering.getOrderingKey
        ? await this.options.ordering.getOrderingKey(
            inbound,
            this.options.context,
          )
        : undefined;

    await this.orderedRunner.run(orderingKey, async () => {
      const config = this.connectionManager.getConfig();
      const redeliveryCount = Number(headers['redelivery_count'] || 0);
      let manualAction: 'ack' | 'requeue' | 'dlq' | null = null;
      let manualReason: string | undefined;

      const actions = {
        ack: () => {
          manualAction = 'ack';
        },
        requeue: (reason?: string) => {
          manualAction = 'requeue';
          manualReason = reason;
        },
        moveToDeadLetter: (reason?: string) => {
          manualAction = 'dlq';
          manualReason = reason;
        },
      };

      try {
        await this.dispatcher.dispatch(
          inbound,
          this.options.immediateRetries ?? config.immediateRetries,
          this.options.context,
          actions,
        );

        if (manualAction === 'requeue') {
          this.publishRetry(raw, redeliveryCount, [
            new Error(manualReason || 'Manually requeued by handler'),
          ]);
        } else if (manualAction === 'dlq') {
          await this.sendToDeadLetter(raw, [
            new Error(manualReason || 'Manually moved to DLQ by handler'),
          ]);
        }
      } catch (error) {
        const errors = Array.isArray(error)
          ? error
          : [error instanceof Error ? error : new Error(String(error))];

        const maxDelayed = this.options.delayedRetries ?? config.delayedRetries;
        if (manualAction === 'ack') {
          // Handler explicitly acked despite error
        } else if (manualAction === 'dlq' || redeliveryCount >= maxDelayed) {
          await this.sendToDeadLetter(raw, errors);
        } else {
          this.publishRetry(raw, redeliveryCount, errors);
        }
      } finally {
        this.channel?.ack(raw);
      }
    });
  }

  private async sendToDeadLetter(
    raw: amqplib.ConsumeMessage,
    errors: Error[],
  ): Promise<void> {
    const config = this.connectionManager.getConfig();
    const { poison } = this.deadLetterManager.sendToDlq(raw, errors, {
      errorExchange: this.options.errorExchange,
      errorRoutingKey: this.options.errorRoutingKey,
    });

    const hook = this.options.onDeadLetter ?? config.onDeadLetter;
    if (hook) {
      await hook(poison, raw, this.options.context);
    }
  }

  private publishRetry(
    raw: amqplib.ConsumeMessage,
    redeliveryCount: number,
    errors: Error[],
  ): void {
    const config = this.connectionManager.getConfig();
    const headers = raw.properties.headers ?? {};
    headers['redelivery_count'] = redeliveryCount + 1;
    headers['retry_endpoint'] = config.appName;

    this.logger?.warn(
      `Rescheduling message ${raw.properties.messageId} (attempt ${redeliveryCount + 1}) due to: ${errors.map((e) => e.message).join('; ')}`,
      MessageConsumer.name,
    );

    this.connectionManager.publish({
      exchange: this.options.retryExchange ?? config.retryExchange,
      routingKey: this.options.retryBindingKey ?? config.retryBindingKey,
      content: raw.content,
      properties: {
        ...raw.properties,
        headers,
        expiration: String((redeliveryCount + 1) * 2000),
        persistent: true,
      },
    });
  }
}
