import type { ConnectionManager } from "./rabbitmq-connection.service.js";
import type {
  ExchangeDefinition,
  QueueDefinition,
} from "../types/config.types.js";

/**
 * Declares exchanges, primary queue, retry queue (with TTL + DLX back to primary),
 * dead-letter error queue, and any number of dynamic exchanges/queues/bindings.
 */
export class TopologyConfigurer {
  constructor(private readonly connectionManager: ConnectionManager) {}

  async configurePublisher(): Promise<void> {
    const config = this.connectionManager.getConfig();
    const defaultExchanges: ExchangeDefinition[] =
      config.primaryExchange && config.primaryExchangeType
        ? [{ name: config.primaryExchange, type: config.primaryExchangeType }]
        : [];

    await this.configureCustomTopology(
      [...defaultExchanges, ...(config.exchanges ?? [])],
      config.queues,
    );

    await this.configurePartitions();
  }

  async configureConsumer(): Promise<void> {
    const config = this.connectionManager.getConfig();

    const defaultExchanges: ExchangeDefinition[] = [
      { name: config.primaryExchange, type: config.primaryExchangeType },
      { name: config.retryExchange, type: config.retryExchangeType },
      { name: config.errorExchange, type: config.errorExchangeType },
    ];

    const defaultQueues: QueueDefinition[] = [
      {
        name: config.primaryQueue,
        bindings: [
          {
            exchange: config.primaryExchange,
            routingKey: config.primaryBindingKey,
          },
        ],
      },
      {
        name: config.retryQueue,
        options: {
          durable: true,
          deadLetterExchange: config.primaryExchange,
          messageTtl: config.retryMessageTtl,
          ...(config.primaryRetryBindingKey
            ? { deadLetterRoutingKey: config.primaryRetryBindingKey }
            : {}),
        },
        bindings: [
          {
            exchange: config.retryExchange,
            routingKey: config.retryBindingKey,
          },
        ],
      },
      {
        name: config.errorQueue,
        bindings: [
          {
            exchange: config.errorExchange,
            routingKey: config.errorRoutingKey,
          },
        ],
      },
    ];

    await this.configureCustomTopology(
      [...defaultExchanges, ...(config.exchanges ?? [])],
      [...defaultQueues, ...(config.queues ?? [])],
    );

    await this.configurePartitions();
  }

  async configureCustomTopology(
    exchanges: ExchangeDefinition[] = [],
    queues: QueueDefinition[] = [],
  ): Promise<void> {
    const channel = this.connectionManager.getChannel();
    if (!channel) return;

    for (const ex of exchanges) {
      await channel.assertExchange(ex.name, ex.type, {
        durable: ex.durable ?? true,
      });
    }

    for (const q of queues) {
      await channel.assertQueue(q.name, q.options ?? { durable: true });
      for (const binding of q.bindings ?? []) {
        await channel.bindQueue(
          q.name,
          binding.exchange,
          binding.routingKey ?? "",
          binding.arguments,
        );
      }
    }
  }

  async configurePartitions(): Promise<void> {
    const partition = this.connectionManager.getConfig().partition;
    if (!partition?.enabled || partition.partitionCount <= 0) return;

    const queues: QueueDefinition[] = [];
    for (let i = 0; i < partition.partitionCount; i++) {
      const queueName = `${partition.queuePrefix}.p${i}`;
      queues.push({
        name: queueName,
        options: {
          durable: true,
          ...(partition.singleActiveConsumer
            ? { arguments: { "x-single-active-consumer": true } }
            : {}),
        },
        bindings: [{ exchange: partition.exchange, routingKey: queueName }],
      });
    }

    await this.configureCustomTopology(
      [{ name: partition.exchange, type: "direct" }],
      queues,
    );
  }
}
