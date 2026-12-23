export * from './types/config.types.js';
export * from './types/message.types.js';
export * from './types/adapter.types.js';
export * from './types/consumer.types.js';

export { resolveRabbitMqConfig } from './config/rabbitmq-config.service.js';
export { ConnectionManager } from './config/rabbitmq-connection.service.js';
export { TopologyConfigurer } from './config/rabbitmq-configurer.service.js';
export { MessagePublisher } from './producer/producer.service.js';
export { MessageConsumer } from './consumer/consumer.service.js';
export { MessageDispatcher } from './consumer/message-dispatcher.service.js';
export { OrderedQueueRunner } from './consumer/ordered-queue-runner.service.js';
export { DeadLetterManager } from './dlq/dead-letter.service.js';
export { parseMessagePayload } from './utils/json-payload-parser.js';

import type { SkipPredicate } from './types/consumer.types.js';

export const skipIfMissingMessageId: SkipPredicate = (msg) => !msg.messageId;

export const skipIfUnregisteredType =
  (registeredTypes: string[]): SkipPredicate =>
  (msg) =>
    !msg.type ||
    (registeredTypes.length > 0 && !registeredTypes.includes(msg.type));

export const skipIfDifferentRetryApp =
  (appName: string): SkipPredicate =>
  (msg) => {
    const redeliveryCount = Number(msg.headers['redelivery_count'] || 0);
    const retryEndpoint = String(msg.headers['retry_endpoint'] || '');
    return redeliveryCount > 0 && retryEndpoint !== appName;
  };
