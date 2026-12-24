import type { OutboxAdapter } from "../types/adapter.types.js";
import type { BaseOutboxMessage } from "../types/message.types.js";
import type { MessagePublisher } from "./producer.service.js";

/**
 * Generic Transactional Outbox relay: fetches pending messages from an OutboxAdapter
 * and publishes them via MessagePublisher.
 */
export class OutboxRelay<
  TMessage extends BaseOutboxMessage = BaseOutboxMessage,
  TContext = unknown,
> {
  constructor(
    private readonly publisher: MessagePublisher<TMessage, TContext>,
    private readonly outboxAdapter: OutboxAdapter<TMessage, TContext>,
  ) {}

  async relay(
    limit = 10,
    context?: TContext,
    closeChannelAfter = true,
  ): Promise<number> {
    if (!this.outboxAdapter.fetchPending) {
      throw new Error(
        "OutboxRelay requires outboxAdapter.fetchPending(limit, context) to be implemented.",
      );
    }

    const pending = await this.outboxAdapter.fetchPending(limit, context);
    if (pending.length === 0) return 0;

    return this.publisher.publishBatch(pending, context, closeChannelAfter);
  }
}
