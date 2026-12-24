import type {
  RabbitMqConfig,
  ResolvedRabbitMqConfig,
} from "../types/config.types.js";

/**
 * Validates required fields and merges user-provided configuration with defaults.
 */
export function resolveRabbitMqConfig(
  config: RabbitMqConfig,
  overrides?: Partial<RabbitMqConfig>,
): ResolvedRabbitMqConfig {
  const merged = { ...config, ...overrides };

  if (!merged.appName || !merged.appName.trim()) {
    throw new Error(
      'RabbitMqConfig error: "appName" is required and cannot be empty.',
    );
  }
  if (!merged.connectionUrl || !merged.connectionUrl.trim()) {
    throw new Error(
      'RabbitMqConfig error: "connectionUrl" is required and cannot be empty.',
    );
  }

  const appName = merged.appName.trim();

  const mode = merged.mode ?? "consumer";
  if (
    mode === "consumer" &&
    merged.primaryQueue !== undefined &&
    !merged.primaryQueue.trim()
  ) {
    throw new Error(
      'RabbitMqConfig error: "primaryQueue" cannot be empty in consumer mode.',
    );
  }

  return {
    appName,
    connectionUrl: merged.connectionUrl.trim(),
    mode,
    username: merged.username,
    password: merged.password,
    heartbeatInterval: merged.heartbeatInterval ?? 30,
    reconnectDelayMs: merged.reconnectDelayMs ?? 5000,
    maxReconnectTries: merged.maxReconnectTries ?? 3,
    reconnectPolicy: merged.reconnectPolicy ?? true,

    primaryExchange: merged.primaryExchange ?? `${appName}.events`,
    primaryExchangeType: merged.primaryExchangeType ?? "fanout",
    primaryQueue: merged.primaryQueue ?? `${appName}.primary`,
    primaryBindingKey: merged.primaryBindingKey ?? "",
    primaryRetryBindingKey:
      merged.primaryRetryBindingKey ?? merged.primaryBindingKey ?? "",

    retryExchange: merged.retryExchange ?? `${appName}.retry`,
    retryExchangeType: merged.retryExchangeType ?? "direct",
    retryQueue: merged.retryQueue ?? `${appName}.retry`,
    retryBindingKey: merged.retryBindingKey ?? `${appName}.retry`,
    retryMessageTtl: merged.retryMessageTtl ?? 10000,

    errorExchange: merged.errorExchange ?? `${appName}.error`,
    errorExchangeType: merged.errorExchangeType ?? "direct",
    errorQueue: merged.errorQueue ?? `${appName}.error`,
    errorRoutingKey: merged.errorRoutingKey ?? `${appName}.dead-letter`,
    assertErrorQueue: merged.assertErrorQueue ?? true,

    prefetchCount: merged.prefetchCount ?? 10,
    immediateRetries: merged.immediateRetries ?? 3,
    delayedRetries: merged.delayedRetries ?? 3,

    exchanges: merged.exchanges,
    queues: merged.queues,
    onDeadLetter: merged.onDeadLetter,
    partition: merged.partition,
  };
}
