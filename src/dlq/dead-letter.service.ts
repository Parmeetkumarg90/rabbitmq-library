import type * as amqplib from "amqplib";
import { defaultLogger } from "../utils/default-logger.js";
import type { ConnectionManager } from "../config/rabbitmq-connection.service.js";
import type { LoggerAdapter } from "../types/adapter.types.js";
import type {
  OutboundMessage,
  PoisonMessage,
  PoisonMessageHeaders,
} from "../types/message.types.js";
import { MessagePublisher } from "../producer/producer.service.js";
import { parseMessagePayload } from "../utils/json-payload-parser.js";

/**
 * Handles dead-lettering failed messages with structured error metadata,
 * and requeueing edited poison messages back to their original exchange.
 */
export class DeadLetterManager {
  constructor(
    private readonly connectionManager: ConnectionManager,
    private readonly logger: LoggerAdapter = defaultLogger,
  ) {}

  private get config() {
    return this.connectionManager.getConfig();
  }

  sendToDlq(
    message: amqplib.ConsumeMessage,
    errors: Error[],
    overrides?: { errorExchange?: string; errorRoutingKey?: string },
  ): { published: boolean; poison: PoisonMessage } {
    const poison = this.toPoisonMessage(message, errors);

    this.logger?.error(
      `Moving message ${message.properties.messageId} to error queue`,
      undefined,
      DeadLetterManager.name,
    );

    const outbound: OutboundMessage = {
      exchange: overrides?.errorExchange ?? this.config.errorExchange,
      routingKey: overrides?.errorRoutingKey ?? this.config.errorRoutingKey,
      content: JSON.stringify(poison.payload),
      properties: {
        ...message.properties,
        headers: poison.headers,
        persistent: true,
      },
    };

    return {
      published: MessagePublisher.publishToChannel(
        this.connectionManager.getChannel(),
        outbound,
      ),
      poison,
    };
  }

  requeueFromDlq(
    poisonMessage: PoisonMessage,
    editedPayload?: Record<string, unknown>,
  ): boolean {
    const meta = poisonMessage.headers.endpoint?.delivery_metadata;
    const exchange = meta?.exchange || this.config.primaryExchange;
    const routingKey = meta?.routing_key ?? this.config.primaryBindingKey;

    const cleanHeaders: Record<string, unknown> = { ...poisonMessage.headers };
    delete cleanHeaders["exception_details"];
    cleanHeaders["redelivery_count"] = 0;

    return MessagePublisher.publishToChannel(
      this.connectionManager.getChannel(),
      {
        exchange,
        routingKey,
        content: JSON.stringify(editedPayload ?? poisonMessage.payload),
        properties: {
          headers: cleanHeaders,
          type:
            typeof meta?.message_type === "string"
              ? meta.message_type
              : undefined,
          persistent: true,
        },
      },
    );
  }

  toPoisonMessage(
    message: amqplib.ConsumeMessage,
    errors: Error[],
  ): PoisonMessage {
    const payload = parseMessagePayload(message.content);
    const headers: PoisonMessageHeaders = {
      ...(message.properties.headers ?? {}),
      exception_details: errors.map((err) => ({
        exception_type: err.message,
        stack_trace: err.stack,
        failed_at: new Date().toISOString(),
      })),
      endpoint: {
        name: this.config.appName,
        delivery_metadata: {
          message_type:
            message.properties.type || message.properties.headers?.type,
          exchange: message.fields.exchange,
          routing_key: message.fields.routingKey,
        },
      },
    };

    return { payload, headers };
  }
}
