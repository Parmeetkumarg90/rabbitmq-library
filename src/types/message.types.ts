import type * as amqplib from "amqplib";

export interface BaseOutboxMessage {
  messageId: string;
  type: string;
  body: Record<string, unknown>;
  exchange?: string;
  routingKey?: string;
  /** Optional key used to deterministically route to a partition queue. */
  partitionKey?: string;
  properties?: amqplib.Options.Publish;
}

export interface OutboundMessage<
  TPayload extends Record<string, unknown> = Record<string, unknown>,
> {
  exchange: string;
  routingKey: string;
  content: string | Buffer | TPayload;
  properties?: amqplib.Options.Publish;
}

export interface InboundMessage<
  TPayload extends Record<string, unknown> = Record<string, unknown>,
> {
  messageId: string;
  type: string;
  payload: TPayload;
  headers: Record<string, unknown>;
  properties: amqplib.MessageProperties;
  fields: amqplib.MessageFields;
  raw: amqplib.ConsumeMessage;
}

export interface ExceptionDetail {
  exception_type: string;
  stack_trace?: string;
  failed_at: string;
}

export interface PoisonMessageHeaders extends Record<string, unknown> {
  exception_details: ExceptionDetail[];
  endpoint: {
    name: string;
    delivery_metadata: {
      message_type?: unknown;
      exchange: string;
      routing_key: string;
    };
  };
}

export interface PoisonMessage<
  TPayload extends Record<string, unknown> = Record<string, unknown>,
> {
  payload: TPayload;
  headers: PoisonMessageHeaders;
}
