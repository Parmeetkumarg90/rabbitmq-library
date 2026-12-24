import type * as amqplib from "amqplib";
import type { ConnectionManager } from "../config/rabbitmq-connection.service.js";
import type { TopologyConfigurer } from "../config/rabbitmq-configurer.service.js";
import type { LoggerAdapter, OutboxAdapter } from "../types/adapter.types.js";
import type {
  BaseOutboxMessage,
  OutboundMessage,
} from "../types/message.types.js";
import { defaultLogger } from "../utils/default-logger.js";
import { hashKey } from "../utils/hash.js";

/**
 * Publishes persistent messages to RabbitMQ and optionally notifies an OutboxAdapter.
 */
export class MessagePublisher<
  TMessage extends BaseOutboxMessage = BaseOutboxMessage,
  TContext = unknown,
> {
  constructor(
    private readonly connectionManager: ConnectionManager,
    private readonly topologyConfigurer: TopologyConfigurer,
    private readonly outboxAdapter?: OutboxAdapter<TMessage, TContext>,
    private readonly logger: LoggerAdapter = defaultLogger,
  ) {}

  static publishToChannel(
    channel: amqplib.Channel | null,
    message: OutboundMessage,
  ): boolean {
    if (!channel) return false;
    const buffer = Buffer.isBuffer(message.content)
      ? message.content
      : Buffer.from(
          typeof message.content === "string"
            ? message.content
            : JSON.stringify(message.content),
        );

    return channel.publish(
      message.exchange,
      message.routingKey,
      buffer,
      message.properties,
    );
  }

  async publishBatch(
    messages: TMessage[],
    context?: TContext,
    closeChannelAfter = true,
  ): Promise<number> {
    await this.connectionManager.connect();
    await this.topologyConfigurer.configurePublisher();

    let published = 0;
    for (const msg of messages) {
      const ok = await this.publishOne(msg, context);
      if (ok) published++;
    }

    if (closeChannelAfter) {
      await this.connectionManager.closeChannel();
    }

    return published;
  }

  async publishOne(message: TMessage, context?: TContext): Promise<boolean> {
    const config = this.connectionManager.getConfig();
    try {
      let exchange = message.exchange || config.primaryExchange;
      let routingKey = message.routingKey ?? "";

      if (
        message.partitionKey &&
        config.partition?.enabled &&
        config.partition.partitionCount > 0
      ) {
        const idx =
          hashKey(message.partitionKey) % config.partition.partitionCount;
        exchange = config.partition.exchange;
        routingKey = `${config.partition.queuePrefix}.p${idx}`;
      }

      const ok = MessagePublisher.publishToChannel(
        this.connectionManager.getChannel(),
        {
          exchange,
          routingKey,
          content: JSON.stringify(message.body),
          properties: {
            ...message.properties,
            messageId: message.properties?.messageId ?? message.messageId,
            type: message.properties?.type ?? message.type,
            persistent: true,
          },
        },
      );

      if (!ok) {
        throw new Error(
          "Channel publish returned false (backpressure or closed channel).",
        );
      }

      await this.connectionManager.getChannel()?.waitForConfirms();

      if (this.outboxAdapter) {
        await this.outboxAdapter.markAsSent(message, context);
      }

      return true;
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      this.logger?.error(
        `Error publishing message ${message.type} (${message.messageId}): ${msg}`,
        error instanceof Error ? error.stack : undefined,
        MessagePublisher.name,
      );
      return false;
    }
  }
}
