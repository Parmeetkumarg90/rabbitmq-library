import type { BaseOutboxMessage } from "./message.types.js";

export interface LoggerAdapter {
  log(message: string, context?: string): void;
  warn(message: string, context?: string): void;
  error(message: string, trace?: string, context?: string): void;
}

export interface OutboxAdapter<
  TMessage extends BaseOutboxMessage = BaseOutboxMessage,
  TContext = unknown,
> {
  fetchPending?(limit: number, context?: TContext): Promise<TMessage[]>;
  markAsSent(message: TMessage, context?: TContext): Promise<void>;
}

export interface InboxAdapter<TContext = unknown> {
  isProcessed(
    messageId: string,
    handlerName: string,
    context?: TContext,
  ): Promise<boolean>;
  markAsProcessed?(
    messageId: string,
    handlerName: string,
    metadata?: Record<string, unknown>,
    context?: TContext,
  ): Promise<void>;
}
