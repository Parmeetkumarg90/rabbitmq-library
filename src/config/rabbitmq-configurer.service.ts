import type { ConnectionManager } from './rabbitmq-connection.service.js';
import type {
  ExchangeDefinition,
  QueueDefinition,
} from '../types/config.types.js';

/**
 * Declares exchanges, primary queue, retry queue (with TTL + DLX back to primary),
 * dead-letter error queue, and any number of dynamic exchanges/queues/bindings.
 */
export class TopologyConfigurer {
  constructor(private readonly connectionManager: ConnectionManager) {}

  async configurePublisher(): Promise<void> {
    const config = this.connectionManager.getConfig();
    if (config.primaryExchange && config.primaryExchangeType) {
      await this.connectionManager.assertExchange(
        config.primaryExchange,
        config.primaryExchangeType,
      );
    }
    await this.configureCustomTopology(config.exchanges, config.queues);
  }

  async configureConsumer(): Promise<void> {
    const config = this.connectionManager.getConfig();

    await this.connectionManager.assertExchange(
      config.primaryExchange,
      config.primaryExchangeType,
    );
    await this.connectionManager.assertExchange(
      config.retryExchange,
      config.retryExchangeType,
    );
    await this.connectionManager.assertExchange(
      config.errorExchange,
      config.errorExchangeType,
    );

    await this.connectionManager.assertAndBindQueue(
      config.primaryExchange,
      config.primaryQueue,
      { durable: true },
      config.primaryBindingKey,
    );

    await this.connectionManager.assertAndBindQueue(
      config.retryExchange,
      config.retryQueue,
      {
        durable: true,
        deadLetterExchange: config.primaryExchange,
        messageTtl: config.retryMessageTtl,
        ...(config.primaryBindingKey
          ? { deadLetterRoutingKey: config.primaryBindingKey }
          : {}),
      },
      config.retryBindingKey,
    );

    await this.connectionManager.assertAndBindQueue(
      config.errorExchange,
      config.errorQueue,
      { durable: true },
      config.errorRoutingKey,
    );

    await this.configureCustomTopology(config.exchanges, config.queues);
  }

  async configureCustomTopology(
    exchanges: ExchangeDefinition[] = [],
    queues: QueueDefinition[] = [],
  ): Promise<void> {
    for (const ex of exchanges) {
      await this.connectionManager.assertExchange(ex.name, ex.type);
    }

    const channel = this.connectionManager.getChannel();
    if (!channel) return;

    for (const q of queues) {
      await channel.assertQueue(q.name, q.options ?? { durable: true });
      for (const binding of q.bindings ?? []) {
        await channel.bindQueue(
          q.name,
          binding.exchange,
          binding.routingKey ?? '',
          binding.arguments,
        );
      }
    }
  }
}
