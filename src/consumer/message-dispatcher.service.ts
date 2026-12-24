import type { InboxAdapter, LoggerAdapter } from "../types/adapter.types.js";
import { defaultLogger } from "../utils/default-logger.js";
import type {
  HandlerRegistry,
  MessageActions,
} from "../types/consumer.types.js";
import type { InboundMessage } from "../types/message.types.js";

/**
 * Dispatches an inbound message to all registered handlers for its type,
 * checking InboxAdapter for idempotency and retrying each handler in-memory.
 */
export class MessageDispatcher<TContext = unknown> {
  constructor(
    private readonly handlers: HandlerRegistry<TContext>,
    private readonly inboxAdapter?: InboxAdapter<TContext>,
    private readonly logger: LoggerAdapter = defaultLogger,
  ) {}

  getRegisteredTypes(): string[] {
    return Object.keys(this.handlers);
  }

  async dispatch(
    message: InboundMessage,
    immediateRetries: number,
    context?: TContext,
    actions?: MessageActions,
    unwrapPayload = true,
  ): Promise<void> {
    const typeHandlers = this.handlers[message.type] ?? [];
    if (typeHandlers.length === 0) {
      this.logger?.warn(
        `No registered handlers for message type: ${message.type}`,
        MessageDispatcher.name,
      );
      return;
    }

    const payload = (
      unwrapPayload
        ? (message.payload.payload ?? message.payload)
        : message.payload
    ) as Record<string, unknown>;

    const results = await Promise.allSettled(
      typeHandlers.map(async (entry) => {
        const handler =
          typeof entry === "function"
            ? entry.prototype?.handleEvent
              ? new (entry as new () => import("../types/consumer.types.js").MessageHandler<
                  Record<string, unknown>,
                  TContext
                >)()
              : await (
                  entry as () => Promise<
                    import("../types/consumer.types.js").MessageHandler<
                      Record<string, unknown>,
                      TContext
                    >
                  >
                )()
            : await entry;
        const handlerName = handler.getHandlerName();

        if (this.inboxAdapter) {
          const alreadyProcessed = await this.inboxAdapter.isProcessed(
            message.messageId,
            handlerName,
            context,
          );
          if (alreadyProcessed) {
            this.logger?.log(
              `Message ${message.messageId} already handled by ${handlerName}. Duplicate ignored.`,
              MessageDispatcher.name,
            );
            return;
          }
        }

        let remaining = immediateRetries;
        let lastError: unknown = new Error("Message processing failed");

        while (remaining >= 0) {
          try {
            await handler.handleEvent({
              messageId: message.messageId,
              body: payload,
              context,
              actions,
            });
            await this.inboxAdapter?.markAsProcessed?.(
              message.messageId,
              handlerName,
              { type: message.type },
              context,
            );
            return;
          } catch (error) {
            remaining--;
            lastError = error;
          }
        }

        throw lastError;
      }),
    );

    const errors = results
      .filter((r): r is PromiseRejectedResult => r.status === "rejected")
      .map((r) =>
        r.reason instanceof Error ? r.reason : new Error(String(r.reason)),
      );

    if (errors.length > 0) {
      throw errors;
    }
  }
}
